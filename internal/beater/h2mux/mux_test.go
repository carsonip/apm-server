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

package h2mux

import (
	"bytes"
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

func TestHTTP1ReachesHandler(t *testing.T) {
	var sawHTTP atomic.Bool
	srv, _ := startServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawHTTP.Store(true)
		assert.Equal(t, 1, r.ProtoMajor)
		w.WriteHeader(http.StatusNoContent)
	}), false)

	resp, err := srv.Client().Get(srv.URL)
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusNoContent, resp.StatusCode)
	assert.True(t, sawHTTP.Load())
}

func TestHTTP2OverTLSReachesHandler(t *testing.T) {
	var sawHTTP atomic.Bool
	srv, _ := startServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawHTTP.Store(true)
		assert.Equal(t, 2, r.ProtoMajor)
		assert.NotNil(t, r.TLS)
		w.WriteHeader(http.StatusNoContent)
	}), true)

	client := srv.Client()
	client.Transport.(*http.Transport).ForceAttemptHTTP2 = true
	resp, err := client.Get(srv.URL)
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusNoContent, resp.StatusCode)
	assert.Equal(t, 2, resp.ProtoMajor)
	assert.True(t, sawHTTP.Load())
}

func TestGRPCOverTLSReachesGRPCServer(t *testing.T) {
	var sawHTTP atomic.Bool
	srv, grpcLis := startServer(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		sawHTTP.Store(true)
	}), true)
	startGRPC(t, grpcLis)

	conn, err := grpc.NewClient(srv.Listener.Addr().String(),
		grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
			InsecureSkipVerify: true,
			NextProtos:         []string{"h2"},
		})))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	err = conn.Invoke(context.Background(), "/test.Service/Method", &emptypb.Empty{}, &emptypb.Empty{})
	require.Error(t, err)
	assert.Equal(t, codes.Unimplemented, status.Code(err))
	assert.False(t, sawHTTP.Load(), "gRPC connection was served by the HTTP handler")
}

func TestH2CReachesGRPCServer(t *testing.T) {
	var sawHTTP atomic.Bool
	srv, grpcLis := startServer(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		sawHTTP.Store(true)
	}), false)
	startGRPC(t, grpcLis)

	conn, err := grpc.NewClient(srv.Listener.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	err = conn.Invoke(context.Background(), "/test.Service/Method", &emptypb.Empty{}, &emptypb.Empty{})
	require.Error(t, err)
	assert.Equal(t, codes.Unimplemented, status.Code(err))
	assert.False(t, sawHTTP.Load(), "h2c gRPC connection was served by the HTTP handler")
}

func TestHTTP2SettingsStayConsistent(t *testing.T) {
	srv, _ := startServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}), true)

	tlsConf := srv.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	tlsConf.NextProtos = []string{http2.NextProtoTLS}
	var (
		mu       sync.Mutex
		recorded *recordingConn
	)
	client := &http.Client{
		Transport: &http2.Transport{
			TLSClientConfig: tlsConf,
			DialTLSContext: func(ctx context.Context, network, addr string, cfg *tls.Config) (net.Conn, error) {
				conn, err := tls.Dial(network, addr, cfg)
				if err != nil {
					return nil, err
				}
				rc := &recordingConn{Conn: conn}
				mu.Lock()
				recorded = rc
				mu.Unlock()
				return rc, nil
			},
		},
		Timeout: 5 * time.Second,
	}
	resp, err := client.Get(srv.URL)
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, 2, resp.ProtoMajor)

	mu.Lock()
	require.NotNil(t, recorded)
	frames := recorded.bytes()
	mu.Unlock()

	settings := nonACKSettings(t, frames)
	require.GreaterOrEqual(t, len(settings), 2, "expected sniffing and backend SETTINGS frames")
	for i := 1; i < len(settings); i++ {
		assert.Equal(t, settings[0], settings[i], "SETTINGS frame %d differs from the first", i+1)
	}
}

func TestShutdownClosesGRPCListener(t *testing.T) {
	srv, grpcLis := startServer(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}), true)
	require.NoError(t, srv.Config.Shutdown(context.Background()))
	_, err := grpcLis.Accept()
	require.Error(t, err)
}

func startServer(t *testing.T, h http.Handler, tls bool) (*httptest.Server, net.Listener) {
	t.Helper()
	srv := httptest.NewUnstartedServer(h)
	lis, err := Configure(srv.Config)
	require.NoError(t, err)
	if tls {
		// httptest advertises ALPN from Server.TLS, not from http.Server.TLSConfig.
		// EnableHTTP2 makes that list include "h2". ServeTLS does this itself.
		srv.EnableHTTP2 = true
		srv.StartTLS()
	} else {
		srv.Start()
	}
	t.Cleanup(srv.Close)
	return srv, lis
}

func startGRPC(t *testing.T, lis net.Listener) {
	t.Helper()
	gs := grpc.NewServer(grpc.UnknownServiceHandler(func(any, grpc.ServerStream) error {
		return status.Error(codes.Unimplemented, "unknown service")
	}))
	go gs.Serve(lis)
	t.Cleanup(gs.Stop)
}

type recordingConn struct {
	net.Conn
	mu  sync.Mutex
	buf bytes.Buffer
}

func (c *recordingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.mu.Lock()
		_, _ = c.buf.Write(p[:n])
		c.mu.Unlock()
	}
	return n, err
}

func (c *recordingConn) bytes() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]byte(nil), c.buf.Bytes()...)
}

func nonACKSettings(t *testing.T, data []byte) [][]http2.Setting {
	t.Helper()
	var (
		out         [][]http2.Setting
		headerBlock bytes.Buffer
		done        bool
	)
	decoder := hpack.NewDecoder(4096, func(hf hpack.HeaderField) {
		if hf.Name == ":status" {
			_, err := strconv.Atoi(hf.Value)
			require.NoError(t, err)
		}
	})
	framer := http2.NewFramer(io.Discard, bytes.NewReader(data))
	for !done {
		f, err := framer.ReadFrame()
		require.NoError(t, err)
		switch f := f.(type) {
		case *http2.SettingsFrame:
			if f.IsAck() {
				continue
			}
			var settings []http2.Setting
			require.NoError(t, f.ForeachSetting(func(s http2.Setting) error {
				settings = append(settings, s)
				return nil
			}))
			out = append(out, settings)
		case *http2.HeadersFrame:
			_, err := headerBlock.Write(f.HeaderBlockFragment())
			require.NoError(t, err)
			if f.HeadersEnded() {
				_, err := decoder.Write(headerBlock.Bytes())
				require.NoError(t, err)
				require.NoError(t, decoder.Close())
				done = true
			}
		case *http2.ContinuationFrame:
			_, err := headerBlock.Write(f.HeaderBlockFragment())
			require.NoError(t, err)
		}
	}
	return out
}
