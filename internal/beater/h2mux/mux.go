// Licensed to Elasticsearch B.V. under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Elasticsearch B.V. licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

// Package h2mux serves gRPC and ordinary HTTP on one listener.
//
// gRPC needs the raw HTTP/2 connection, so this package sniffs the first
// headers and hands application/grpc connections to a net.Listener for
// grpc.Server.Serve. Every other request stays on the http.Server.
//
// Adapted from github.com/elastic/gmux. On Go 1.27, http2.ConfigureServer
// registers net/http's built-in HTTP/2 server, and conn.serve then ignores a
// later TLSNextProto["h2"] replacement. The Go 1.27 backend therefore installs
// that handler itself and does not call ConfigureServer.
package h2mux

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
)

const (
	http2FrameHeaderLength = 9

	grpcContentType = "application/grpc"

	// backendInitialSettingsTimeout bounds the one-time startup probe that
	// introspects the backend server's initial HTTP/2 SETTINGS frame.
	backendInitialSettingsTimeout = 5 * time.Second
)

// mux supports multiplexing plain-old HTTP/2 and gRPC traffic
// on a single listener.
type mux struct {
	backend         backend
	grpcListener    *chanListener
	initialSettings []http2.Setting
}

// backend serves the HTTP/2 connections that are not gRPC.
type backend interface {
	initialSettings() ([]http2.Setting, error)
	serveHTTP(ctx context.Context, srv *http.Server, conn net.Conn, closed <-chan struct{}, handler http.Handler)
	close()
}

// Configure configures srv to identify gRPC connections and send them to the
// returned net.Listener, suitable for passing to grpc.Server.Serve, while all
// other HTTP requests are handled by srv.
//
// When TLS is enabled, Configure installs an ALPN "h2" handler. That handler
// reads the first request's content-type and routes application/grpc
// connections to the returned listener. The listener returns the already-secure
// connection, so the gRPC server must not also wrap it with TLS.
//
// When TLS is not enabled, Configure treats every h2c prior-knowledge
// connection as gRPC. srv.Handler must be set before calling Configure.
//
// The returned listener is closed when srv.Shutdown is called. Its Addr method
// does not correspond to srv's listener and cannot be used to form a URL.
func Configure(srv *http.Server) (grpcListener net.Listener, _ error) {
	b, err := newBackend(srv)
	if err != nil {
		return nil, err
	}
	initialSettings, err := b.initialSettings()
	if err != nil {
		b.close()
		return nil, fmt.Errorf("failed to probe backend initial HTTP/2 settings: %w", err)
	}
	glis := newChanListener()
	m := &mux{
		backend:         b,
		grpcListener:    glis,
		initialSettings: initialSettings,
	}
	srv.Handler = m.withGRPCInsecure(srv.Handler, srv.ErrorLog)
	if srv.TLSNextProto == nil {
		srv.TLSNextProto = make(map[string]func(*http.Server, *tls.Conn, http.Handler))
	}
	srv.TLSNextProto[http2.NextProtoTLS] = func(srv *http.Server, conn *tls.Conn, h http.Handler) {
		err := m.handleH2(srv, conn, h)
		if err != nil && srv.ErrorLog != nil {
			srv.ErrorLog.Printf("handleH2 (%s) returned an error: %s", conn.RemoteAddr(), err)
		}
	}
	srv.RegisterOnShutdown(func() {
		glis.Close()
		b.close()
	})
	return glis, nil
}

// withGRPCInsecure wraps next such that h2c (HTTP/2 Cleartext) gRPC requests
// are hijacked and sent to the gRPC listener, and all other HTTP requests are
// handled by next.
//
// See https://httpwg.org/specs/rfc7540.html#rfc.section.3.4
func (m *mux) withGRPCInsecure(next http.Handler, errLog *log.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil && r.Method == "PRI" && len(r.Header) == 0 && r.URL.Path == "*" && r.Proto == "HTTP/2.0" {
			hijacker, ok := w.(http.Hijacker)
			if ok {
				conn, rw, err := hijacker.Hijack()
				if err != nil {
					panic(fmt.Sprintf("Hijack failed: %v", err))
				}
				defer conn.Close()

				// Prior-knowledge h2c is handed to the gRPC server as-is.
				// Non-gRPC h2c is not supported.
				preface := "PRI * HTTP/2.0\r\n\r\n"
				r := io.MultiReader(strings.NewReader(preface), rw, conn)
				pc, closed := newProxyConn(conn, r, conn)
				err = m.handleGRPC(pc, closed)
				if err != nil && errLog != nil {
					errLog.Printf("h2c handleGRPC (%s) returned an error: %s", conn.RemoteAddr(), err)
				}
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func (m *mux) handleH2(srv *http.Server, conn net.Conn, handler http.Handler) error {
	var clientReadBuf bytes.Buffer
	connHandler, err := m.getConnHandler(conn, &clientReadBuf)
	if err != nil {
		return err
	}
	// The client's first SETTINGS is handled twice: once while sniffing, and
	// once by the backend. Sniffing ACKs that SETTINGS, so drop the backend's
	// ACK for the same frame before it reaches the client.
	rpipe, wpipe := io.Pipe()
	go func() {
		if err := copyFramesUntilSettingsAck(conn, rpipe); err != nil {
			rpipe.CloseWithError(err)
			return
		}
		_, err := io.Copy(conn, rpipe)
		rpipe.CloseWithError(err)
	}()
	proxyConn, closed := newProxyConn(conn, io.MultiReader(&clientReadBuf, conn), wpipe)
	err = connHandler(srv, proxyConn, closed, handler)
	wpipe.CloseWithError(err)
	return err
}

// copyFramesUntilSettingsAck copies http/2 frames from r to w
// up until (but excluding) the first settings ACK frame.
func copyFramesUntilSettingsAck(w io.Writer, r io.Reader) error {
	var frameBuf bytes.Buffer
	framer := http2.NewFramer(w, io.TeeReader(r, &frameBuf))
	framer.SetReuseFrames()
	var haveFirstSettingsACK bool
	for !haveFirstSettingsACK {
		f, err := framer.ReadFrame()
		if err != nil {
			return err
		}
		switch f := f.(type) {
		case *http2.SettingsFrame:
			if !haveFirstSettingsACK && f.IsAck() {
				haveFirstSettingsACK = true
				frameBuf.Truncate(frameBuf.Len() - int(f.Length) - http2FrameHeaderLength)
				break
			}
		}
	}
	_, err := io.Copy(w, &frameBuf)
	return err
}

// getConnHandler handles a new client connection, writing a SETTINGS
// frame to the client, followed by reading the HTTP/2 client preface,
// and then looking for a Content-Type header to determine which
// connection handler to return.
//
// All data read from the client is written to buf and replayed to the
// backend HTTP/2 server.
func (m *mux) getConnHandler(conn net.Conn, buf *bytes.Buffer) (connHandlerFunc, error) {
	rbuf := io.TeeReader(conn, buf)
	framer := http2.NewFramer(conn, rbuf)
	framer.SetReuseFrames()

	// The client expects SETTINGS first. Mirror the backend's initial SETTINGS
	// so the sniffing frame and the backend frame advertise the same values.
	// https://github.com/golang/go/issues/77947
	if err := framer.WriteSettings(m.initialSettings...); err != nil {
		return nil, err
	}

	// The backend verifies the client preface.
	var preface [len(http2.ClientPreface)]byte
	if _, err := io.ReadFull(rbuf, preface[:]); err != nil {
		return nil, err
	}

	contentType, err := m.getContentType(framer, buf)
	if err != nil {
		return nil, err
	}
	connHandler := m.handleHTTP
	if contentType == grpcContentType {
		connHandler = m.handleGRPCConn
	}
	return connHandler, nil
}

// probeInitialSettings returns the initial SETTINGS values emitted by serve
// on a new connection.
func probeInitialSettings(serve func(net.Conn)) (_ []http2.Setting, retErr error) {
	serverConn, clientConn := net.Pipe()
	serverDone := make(chan struct{})
	clientWriteDone := make(chan error, 1)
	go func() {
		defer close(serverDone)
		serve(serverConn)
	}()
	go func() {
		// Complete enough of the client handshake that the server does not
		// fail the probe while it is being torn down.
		if _, err := io.WriteString(clientConn, http2.ClientPreface); err != nil {
			clientWriteDone <- err
			return
		}
		writeFramer := http2.NewFramer(clientConn, nil)
		clientWriteDone <- writeFramer.WriteSettings()
	}()
	defer func() {
		var deferErrs []error
		select {
		case err := <-clientWriteDone:
			if err != nil && !errors.Is(err, net.ErrClosed) && !errors.Is(err, io.ErrClosedPipe) {
				deferErrs = append(deferErrs, fmt.Errorf("writing probe client preface/settings: %w", err))
			}
		case <-time.After(backendInitialSettingsTimeout):
			deferErrs = append(deferErrs, fmt.Errorf("probe client write timeout"))
		}
		if err := serverConn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			deferErrs = append(deferErrs, fmt.Errorf("closing probe server pipe: %w", err))
		}
		if err := clientConn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			deferErrs = append(deferErrs, fmt.Errorf("closing probe client pipe: %w", err))
		}
		select {
		case <-serverDone:
		case <-time.After(backendInitialSettingsTimeout):
			deferErrs = append(deferErrs, fmt.Errorf("serve conn timeout"))
		}

		if len(deferErrs) > 0 {
			retErr = errors.Join(append([]error{retErr}, deferErrs...)...)
		}
	}()

	if err := clientConn.SetReadDeadline(time.Now().Add(backendInitialSettingsTimeout)); err != nil {
		return nil, fmt.Errorf("setting probe read deadline: %w", err)
	}
	framer := http2.NewFramer(nil, clientConn)
	frame, err := framer.ReadFrame()
	if err != nil {
		return nil, fmt.Errorf("reading initial settings frame: %w", err)
	}
	settingsFrame, ok := frame.(*http2.SettingsFrame)
	if !ok {
		return nil, fmt.Errorf("unexpected first frame type %T", frame)
	}

	var settings []http2.Setting
	if err := settingsFrame.ForeachSetting(func(s http2.Setting) error {
		settings = append(settings, s)
		return nil
	}); err != nil {
		return nil, fmt.Errorf("decoding initial settings: %w", err)
	}
	return settings, nil
}

var decoderPool = sync.Pool{
	New: func() interface{} {
		out := &decoder{}
		out.d = hpack.NewDecoder(4096, func(hf hpack.HeaderField) {
			if hf.Name == "content-type" {
				out.contentType = hf.Value
			}
		})
		return out
	},
}

type decoder struct {
	d           *hpack.Decoder
	contentType string
}

func (m *mux) getContentType(framer *http2.Framer, framesBuf *bytes.Buffer) (contentType string, _ error) {
	// Code based on https://github.com/soheilhy/cmux
	//
	// Copyright 2016 The CMux Authors. All rights reserved.
	dec := decoderPool.Get().(*decoder)

	// Read frames until we have the content-type header, or we know there isn't one.
	var haveFirstSettings bool
	var haveFirstSettingsACK bool
	var haveEndHeaders bool
	for (dec.contentType == "" && !haveEndHeaders) || !haveFirstSettings || !haveFirstSettingsACK {
		f, err := framer.ReadFrame()
		if err != nil {
			return "", err
		}

		switch f := f.(type) {
		case *http2.SettingsFrame:
			switch {
			case !haveFirstSettingsACK && f.IsAck():
				haveFirstSettingsACK = true
				// Accept the ACK, and omit it from the frames written to the backend.
				framesBuf.Truncate(framesBuf.Len() - int(f.Length) - http2FrameHeaderLength)
			case !haveFirstSettings && !f.IsAck():
				haveFirstSettings = true
				// ACK the client's first SETTINGS so it can send HEADERS.
				// The backend's ACK of the same frame is dropped later.
				if err := framer.WriteSettingsAck(); err != nil {
					return "", err
				}
			}
		case *http2.ContinuationFrame:
			if _, err := dec.d.Write(f.HeaderBlockFragment()); err != nil {
				return "", err
			}
			haveEndHeaders = f.FrameHeader.Flags&http2.FlagHeadersEndHeaders != 0
		case *http2.HeadersFrame:
			if _, err := dec.d.Write(f.HeaderBlockFragment()); err != nil {
				return "", err
			}
			haveEndHeaders = f.FrameHeader.Flags&http2.FlagHeadersEndHeaders != 0
		}
	}
	contentType = dec.contentType
	if dec.d.Close() == nil {
		dec.contentType = ""
		decoderPool.Put(dec)
	}
	return contentType, nil
}

type connHandlerFunc func(srv *http.Server, conn net.Conn, closed <-chan struct{}, handler http.Handler) error

func (m *mux) handleHTTP(srv *http.Server, conn net.Conn, closed <-chan struct{}, handler http.Handler) error {
	// TLSNextProto predates contexts. net/http passes the per-connection base
	// context through an unexported method on the Handler.
	var ctx context.Context
	type baseContexter interface {
		BaseContext() context.Context
	}
	if bc, ok := handler.(baseContexter); ok {
		ctx = bc.BaseContext()
	}
	m.backend.serveHTTP(ctx, srv, conn, closed, handler)
	return nil
}

func (m *mux) handleGRPCConn(_ *http.Server, conn net.Conn, closed <-chan struct{}, _ http.Handler) error {
	return m.handleGRPC(conn, closed)
}

func (m *mux) handleGRPC(conn net.Conn, closed <-chan struct{}) error {
	select {
	case <-m.grpcListener.closed:
		return errors.New("grpc listener closed")
	case m.grpcListener.conns <- conn:
	case <-closed:
		// Connection closed before it could be handled.
		return nil
	}
	<-closed
	return nil
}
