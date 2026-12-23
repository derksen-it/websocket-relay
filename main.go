// SPDX-License-Identifier: Apache-2.0
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"sync"
	"syscall"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var version, commit = "dev", "unknown"

func main() {
	show := flag.Bool("version", false, "print version and commit")
	flag.Usage = func() {
		fmt.Fprintln(flag.CommandLine.Output(), "Usage: websocket-relay [--version] (see README for RELAY_* variables)")
		flag.PrintDefaults()
	}
	flag.Parse()
	if flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, v := range info.Settings {
			if v.Key == "vcs.revision" && commit == "unknown" {
				commit = v.Value
			}
		}
		if version == "dev" && info.Main.Version != "" && info.Main.Version != "(devel)" {
			version = info.Main.Version
		}
	}
	if *show {
		fmt.Println(version, commit)
		return
	}
	c, err := loadConfig()
	if err != nil {
		slog.Error("invalid configuration", "error", err)
		os.Exit(1)
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: c.level})))
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, c); err != nil {
		slog.Error("relay stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, c config) error {
	pub, err := net.Listen("tcp", c.listen)
	if err != nil {
		return err
	}
	defer pub.Close()
	admin, err := net.Listen("tcp", c.admin)
	if err != nil {
		return err
	}
	defer admin.Close()
	slog.Info("relay started", "version", version, "commit", commit)
	return newRelay(c).serve(ctx, pub, admin)
}

func (s *relay) adminHandler() http.Handler {
	metrics := promhttp.HandlerFor(s.m.registry, promhttp.HandlerOpts{MaxRequestsInFlight: 2})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" {
			http.NotFound(w, r)
			return
		}
		switch r.URL.Path {
		case "/metrics":
			metrics.ServeHTTP(w, r)
		case "/healthz":
			w.WriteHeader(200)
		case "/readyz":
			s.mu.Lock()
			draining := s.draining
			s.mu.Unlock()
			if draining {
				w.WriteHeader(503)
				return
			}
			w.WriteHeader(200)
		default:
			http.NotFound(w, r)
		}
	})
}

// Bound raw HTTP sockets too, including clients still sending headers.
// Retain a way to interrupt hijacked sockets at the shutdown deadline.
type listener struct {
	net.Listener
	slots chan struct{}
	force context.Context
}

type socket struct {
	net.Conn
	once    sync.Once
	release func()
}

func (c *socket) Close() error {
	err := c.Conn.Close()
	c.once.Do(c.release)
	return err
}

func (l *listener) Accept() (net.Conn, error) {
	for {
		c, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		select {
		case l.slots <- struct{}{}:
			stop := context.AfterFunc(l.force, func() { c.Close() })
			return &socket{Conn: c, release: func() { stop(); <-l.slots }}, nil
		default:
			c.Close()
		}
	}
}

func (s *relay) serve(ctx context.Context, pub, admin net.Listener) error {
	force, cancel := context.WithCancel(context.Background())
	defer cancel()
	start := func(h http.Handler, l net.Listener, max int, errs chan<- error) *http.Server {
		srv := &http.Server{Handler: h, ReadHeaderTimeout: s.c.handshake, ReadTimeout: s.c.handshake,
			WriteTimeout: s.c.handshake, IdleTimeout: s.c.handshake, MaxHeaderBytes: 8192,
			DisableGeneralOptionsHandler: true,
			ErrorLog:                     log.New(io.Discard, "", 0)}
		go func() { errs <- srv.Serve(&listener{l, make(chan struct{}, max), force}) }()
		return srv
	}
	errs := make(chan error, 2)
	public := start(s, pub, s.c.maxConnections+64, errs)
	private := start(s.adminHandler(), admin, 32, errs)
	var err error
	select {
	case <-ctx.Done():
	case err = <-errs:
	}
	slog.Info("draining relay")
	s.mu.Lock()
	s.draining = true
	for _, r := range s.rooms {
		for p := range r.clients {
			p.stop("shutdown")
		}
	}
	s.mu.Unlock()
	deadline, stop := context.WithTimeout(context.Background(), s.c.shutdown)
	defer stop()
	drained := make(chan struct{})
	go func() {
		public.Shutdown(deadline)
		s.handlers.Wait()
		private.Shutdown(deadline)
		close(drained)
	}()
	select {
	case <-drained:
		return err
	case <-deadline.Done():
		cancel()
		public.Close()
		private.Close()
		<-drained
		return deadline.Err()
	}
}
