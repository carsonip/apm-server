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

//go:build !go1.27

package h2mux

import (
	"context"
	"net"
	"net/http"

	"golang.org/x/net/http2"
)

// legacyBackend is the pre-Go 1.27 HTTP/2 server. ConfigureServer still honors
// a TLSNextProto["h2"] handler installed after it returns, which is what lets
// the sniffer run before HTTP/2 is served.
type legacyBackend struct {
	conf *http2.Server
}

func newBackend(srv *http.Server) (backend, error) {
	// ConfigureServer enables HTTP/2, checks the cipher suites, and registers
	// "h2". The handler it installs is replaced by Configure.
	if err := http2.ConfigureServer(srv, nil); err != nil {
		return nil, err
	}
	return &legacyBackend{conf: new(http2.Server)}, nil
}

func (b *legacyBackend) initialSettings() ([]http2.Setting, error) {
	return probeInitialSettings(func(conn net.Conn) {
		b.conf.ServeConn(conn, &http2.ServeConnOpts{
			BaseConfig: &http.Server{},
			Handler:    http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}),
		})
	})
}

func (b *legacyBackend) serveHTTP(ctx context.Context, srv *http.Server, conn net.Conn, _ <-chan struct{}, handler http.Handler) {
	b.conf.ServeConn(conn, &http2.ServeConnOpts{
		Context:    ctx,
		Handler:    handler,
		BaseConfig: srv,
	})
}

func (b *legacyBackend) close() {}
