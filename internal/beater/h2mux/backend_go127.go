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

//go:build go1.27

package h2mux

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"slices"
	"sync"

	"golang.org/x/net/http2"
)

// go127Backend serves non-gRPC HTTP/2 through a dedicated http.Server.
//
// http2.ConfigureServer on Go 1.27 registers net/http's built-in HTTP/2
// implementation. conn.serve then dispatches ALPN "h2" to that implementation
// and never calls TLSNextProto["h2"], so the sniffer would not run and gRPC
// would hit the HTTP handler. This backend configures ALPN itself and feeds
// already-handshaken connections to a server that has no "h2" handler of its own.
type go127Backend struct {
	server   *http.Server
	listener *chanListener
}

func newBackend(srv *http.Server) (backend, error) {
	if srv.TLSNextProto != nil {
		if _, ok := srv.TLSNextProto[http2.NextProtoTLS]; ok {
			return nil, errors.New(`h2mux: srv already has an "h2" TLSNextProto handler; do not call golang.org/x/net/http2.ConfigureServer before h2mux.Configure`)
		}
	}
	if srv.TLSConfig == nil {
		srv.TLSConfig = new(tls.Config)
	}
	if err := checkCipherSuites(srv.TLSConfig); err != nil {
		return nil, err
	}
	// Ignored by crypto/tls, and still set so this matches ConfigureServer.
	srv.TLSConfig.PreferServerCipherSuites = true
	for _, proto := range []string{http2.NextProtoTLS, "http/1.1"} {
		if !slices.Contains(srv.TLSConfig.NextProtos, proto) {
			srv.TLSConfig.NextProtos = append(srv.TLSConfig.NextProtos, proto)
		}
	}

	var http2Config *http.HTTP2Config
	if srv.HTTP2 != nil {
		c := *srv.HTTP2
		http2Config = &c
	}
	lis := newChanListener()
	backendServer := &http.Server{
		// Read srv.Handler per request, as net/http does, so a later replacement
		// is visible. Configure wraps srv.Handler before any connection arrives.
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handler := srv.Handler
			if handler == nil {
				handler = http.DefaultServeMux
			}
			handler.ServeHTTP(w, r)
		}),
		ReadTimeout:           srv.ReadTimeout,
		ReadHeaderTimeout:     srv.ReadHeaderTimeout,
		WriteTimeout:          srv.WriteTimeout,
		IdleTimeout:           srv.IdleTimeout,
		MaxHeaderBytes:        srv.MaxHeaderBytes,
		MaxHeaderValueCount:   srv.MaxHeaderValueCount,
		DisableClientPriority: srv.DisableClientPriority,
		ErrorLog:              srv.ErrorLog,
		HTTP2:                 http2Config,
		ConnState: func(c net.Conn, state http.ConnState) {
			if bc, ok := c.(*backendConn); ok && bc.probe {
				return
			}
			if f := srv.ConnState; f != nil {
				f(c, state)
			}
		},
		ConnContext: func(ctx context.Context, c net.Conn) context.Context {
			if bc, ok := c.(*backendConn); ok && bc.ctx != nil {
				return bc.ctx
			}
			return ctx
		},
		// TLSConfig stays nil. net/http enables HTTP/2 for Serve when it is
		// unset, and these connections are already handshaken.
	}
	go backendServer.Serve(lis) // returns http.ErrServerClosed on shutdown
	return &go127Backend{server: backendServer, listener: lis}, nil
}

func checkCipherSuites(cfg *tls.Config) error {
	if cfg.CipherSuites == nil || cfg.MinVersion >= tls.VersionTLS13 {
		return nil
	}
	for _, cs := range cfg.CipherSuites {
		switch cs {
		case tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
			tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256:
			return nil
		}
	}
	return errors.New("h2mux: TLSConfig.CipherSuites is missing an HTTP/2-required AES_128_GCM_SHA256 cipher " +
		"(need at least one of TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256 or TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256)")
}

// backendConn carries the TLS state of the client connection so net/http
// serves it as HTTP/2, plus the base context captured from the configured server.
type backendConn struct {
	net.Conn
	ctx       context.Context
	state     tls.ConnectionState
	probe     bool
	closeOnce sync.Once
	closed    chan struct{}
}

func (c *backendConn) ConnectionState() tls.ConnectionState { return c.state }

func (c *backendConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

func (b *go127Backend) initialSettings() ([]http2.Setting, error) {
	return probeInitialSettings(b.probeServe)
}

// probeTLSState is presented to the backend for the SETTINGS probe. net/http
// requires TLS 1.2 or later and a permitted cipher before it serves HTTP/2.
var probeTLSState = tls.ConnectionState{
	Version:            tls.VersionTLS13,
	HandshakeComplete:  true,
	CipherSuite:        tls.TLS_AES_128_GCM_SHA256,
	NegotiatedProtocol: http2.NextProtoTLS,
}

func (b *go127Backend) probeServe(conn net.Conn) {
	b.serve(&backendConn{Conn: conn, state: probeTLSState, probe: true, closed: make(chan struct{})}, nil)
}

func (b *go127Backend) serveHTTP(ctx context.Context, _ *http.Server, conn net.Conn, closed <-chan struct{}, _ http.Handler) {
	var state tls.ConnectionState
	if cs, ok := conn.(connectionStater); ok {
		state = cs.ConnectionState()
	}
	b.serve(&backendConn{Conn: conn, ctx: ctx, state: state, closed: make(chan struct{})}, closed)
}

func (b *go127Backend) serve(conn *backendConn, closed <-chan struct{}) {
	select {
	case b.listener.conns <- conn:
	case <-b.listener.closed:
		conn.Close()
		return
	case <-closed:
		return
	}
	<-conn.closed
}

func (b *go127Backend) close() {
	b.listener.Close()
	b.server.Shutdown(context.Background())
}
