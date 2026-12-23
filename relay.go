// SPDX-License-Identifier: Apache-2.0
package main

import (
	"context"
	"encoding/hex"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/coder/websocket"
)

type message struct {
	kind websocket.MessageType
	data []byte
}

type client struct {
	ws          *websocket.Conn
	out         chan message
	done        chan struct{}
	once        sync.Once
	reason      string // published by closing done
	outstanding int
}

func (p *client) stop(reason string) {
	p.once.Do(func() { p.reason = reason; close(p.done) })
}

func (p *client) stopped() bool {
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

type room struct {
	reserved int // includes pending upgrades
	clients  map[*client]bool
}

type relay struct {
	c                     config
	m                     metrics
	limits                admission
	mu                    sync.Mutex
	rooms                 map[string]*room
	reserved, outstanding int
	draining              bool
	handlers              sync.WaitGroup
}

func newRelay(c config) *relay {
	return &relay{c: c, m: newMetrics(), rooms: make(map[string]*room),
		limits: newAdmission(c)}
}

func (s *relay) reserve(id string) (*room, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.draining {
		return nil, "shutdown"
	}
	if s.reserved >= s.c.maxConnections {
		return nil, "connections"
	}
	r := s.rooms[id]
	if r == nil {
		if len(s.rooms) >= s.c.maxChannels {
			return nil, "channels"
		}
		r = &room{clients: make(map[*client]bool)}
		s.rooms[id] = r
	}
	if r.reserved >= s.c.perChannel {
		return nil, "channel_full"
	}
	r.reserved++
	s.reserved++
	s.handlers.Add(1)
	return r, ""
}

func (s *relay) join(r *room, p *client) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(r.clients) == 0 {
		s.m.channels.Inc()
	}
	r.clients[p] = true
	s.m.connections.Inc()
	s.m.accepted.Inc()
	if s.draining {
		p.stop("shutdown")
	}
}

func (s *relay) release(id string, r *room, p *client) {
	defer s.handlers.Done()
	s.mu.Lock()
	defer s.mu.Unlock()
	if p != nil {
		delete(r.clients, p)
		if len(r.clients) == 0 {
			s.m.channels.Dec()
		}
		s.m.connections.Dec()
		s.m.disconnected.WithLabelValues(p.reason).Inc()
		for len(p.out) > 0 {
			s.refund(p, <-p.out)
		}
	}
	s.reserved--
	r.reserved--
	if r.reserved == 0 {
		delete(s.rooms, id)
	}
}

// All accounting is protected by mu. Charge each recipient the entire
// payload until its write finishes, even though the backing slice is shared.
func (s *relay) refund(p *client, m message) {
	n := len(m.data)
	p.outstanding -= n
	s.outstanding -= n
	s.m.queued.Dec()
	s.m.queuedBytes.Sub(float64(n))
}

func (s *relay) broadcast(r *room, from *client, m message) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if from.stopped() {
		return
	}
	n := len(m.data)
	for p := range r.clients {
		if p == from || p.stopped() {
			continue
		}
		if n > s.c.queueBytes-p.outstanding || n > s.c.globalBytes-s.outstanding {
			p.stop("backpressure")
			continue
		}
		select {
		case p.out <- m:
			p.outstanding += n
			s.outstanding += n
			s.m.queued.Inc()
			s.m.queuedBytes.Add(float64(n))
		default:
			p.stop("backpressure")
		}
	}
	s.m.received.Inc()
	s.m.receivedBytes.Add(float64(n))
}

func (s *relay) readLoop(r *room, p *client) {
	messages, bytes := bucket(s.c.messages), bucket(s.c.bytes)
	for !p.stopped() {
		kind, data, err := p.ws.Read(context.Background())
		if err != nil {
			switch {
			case errors.Is(err, websocket.ErrMessageTooBig):
				p.stop("too_large")
			case websocket.CloseStatus(err) == websocket.StatusNormalClosure || websocket.CloseStatus(err) == websocket.StatusGoingAway:
				p.stop("peer")
			default:
				p.stop("protocol_or_read")
			}
			return
		}
		if kind == websocket.MessageText && !utf8.Valid(data) {
			p.stop("invalid_text")
			return
		}
		if !messages.Allow() {
			p.stop("message_rate")
			return
		}
		if !bytes.AllowN(time.Now(), len(data)) {
			p.stop("byte_rate")
			return
		}
		s.broadcast(r, p, message{kind, data})
	}
}

// Ping waits for the reader to process a pong. Keep that wait independent
// of outgoing deliveries, with only one outstanding ping per connection.
func (s *relay) pingLoop(p *client) {
	ticker := time.NewTicker(s.c.ping)
	defer ticker.Stop()
	for !p.stopped() {
		select {
		case <-p.done:
			return
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(context.Background(), s.c.pong)
			err := p.ws.Ping(ctx)
			cancel()
			if err != nil {
				p.stop("ping")
			}
		}
	}
}

func (s *relay) writeLoop(p *client) {
	for !p.stopped() {
		select {
		case <-p.done:
		case m := <-p.out:
			ctx, cancel := context.WithTimeout(context.Background(), s.c.write)
			err := p.ws.Write(ctx, m.kind, m.data)
			cancel()
			s.mu.Lock()
			s.refund(p, m)
			s.mu.Unlock()
			if err != nil {
				p.stop("write")
				continue
			}
			s.m.sent.Inc()
			s.m.sentBytes.Add(float64(len(m.data)))
		}
	}
	switch p.reason {
	case "shutdown":
		p.ws.Close(websocket.StatusGoingAway, "")
	case "message_rate", "byte_rate":
		p.ws.Close(websocket.StatusPolicyViolation, "")
	case "invalid_text":
		p.ws.Close(websocket.StatusInvalidFramePayloadData, "")
	default:
		p.ws.CloseNow()
	}
}

func validPath(path string) bool {
	if len(path) != 65 || path[0] != '/' || strings.ToLower(path) != path {
		return false
	}
	var id [32]byte
	_, err := hex.Decode(id[:], []byte(path[1:]))
	return err == nil
}

// Discard diagnostics from the upgrade library that could reflect input.
type upgradeWriter struct{ http.ResponseWriter }

func (w upgradeWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w upgradeWriter) Write(b []byte) (int, error) { return len(b), nil }

func (s *relay) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	w.Header().Set("Connection", "close")
	reject := func(code int, reason string) {
		s.m.rejected.WithLabelValues(reason).Inc()
		http.Error(w, http.StatusText(code), code)
	}
	ip := s.c.clientIP(req)
	if !ip.IsValid() {
		reject(400, "address")
		return
	}
	if reason := s.limits.allow(s.c, ip, time.Now()); reason != "" {
		reject(429, reason)
		return
	}
	if !validPath(req.RequestURI) || req.Method != "GET" || req.ContentLength != 0 || len(req.TransferEncoding) > 0 {
		reject(400, "request")
		return
	}
	if origins := req.Header.Values("Origin"); len(origins) > 0 && (len(origins) != 1 || !s.c.origins[origins[0]]) {
		reject(403, "origin")
		return
	}
	id := req.RequestURI[1:]
	r, reason := s.reserve(id)
	if r == nil {
		reject(503, reason)
		return
	}
	var p *client
	defer func() { s.release(id, r, p) }()
	// Exact origin validation above replaces the library's same-host policy.
	ws, err := websocket.Accept(upgradeWriter{w}, req, &websocket.AcceptOptions{InsecureSkipVerify: true, CompressionMode: websocket.CompressionDisabled})
	if err != nil {
		s.m.rejected.WithLabelValues("upgrade").Inc()
		return
	}
	ws.SetReadLimit(int64(s.c.maxMessage))
	p = &client{ws: ws, out: make(chan message, s.c.queueMessages), done: make(chan struct{})}
	s.join(r, p)
	var workers sync.WaitGroup
	workers.Go(func() { s.readLoop(r, p) })
	workers.Go(func() { s.pingLoop(p) })
	// Closing the socket unblocks both reads and any outstanding ping.
	s.writeLoop(p)
	workers.Wait()
	slog.Debug("disconnected", "reason", p.reason)
}
