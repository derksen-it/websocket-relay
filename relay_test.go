// SPDX-License-Identifier: Apache-2.0
package main

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	dto "github.com/prometheus/client_model/go"
)

var pathA = "/" + strings.Repeat("a", 64)

func defaults() config {
	c, err := parseConfig(func(string) (string, bool) { return "", false })
	if err != nil {
		panic(err)
	}
	c.handshakes = 10000
	c.perIP = 10000
	return c
}

func eventually(t *testing.T, ok func() bool) {
	t.Helper()
	until := time.Now().Add(4 * time.Second)
	for !ok() {
		if time.Now().After(until) {
			t.Fatal("condition timed out")
		}
		time.Sleep(time.Millisecond)
	}
}

func count(s *relay, n int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	total := 0
	for _, r := range s.rooms {
		total += len(r.clients)
	}
	return total == n && s.reserved == n && (n != 0 || len(s.rooms) == 0 && s.outstanding == 0)
}

func start(t *testing.T, c config) (*relay, string) {
	s := newRelay(c)
	h := httptest.NewServer(s)
	t.Cleanup(func() { h.Close(); eventually(t, func() bool { return count(s, 0) }) })
	return s, "ws" + h.URL[4:]
}

func dial(t *testing.T, url string) *websocket.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	p, _, err := websocket.Dial(ctx, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.CloseNow() })
	return p
}

func send(t *testing.T, p *websocket.Conn, k websocket.MessageType, b []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := p.Write(ctx, k, b); err != nil {
		t.Fatal(err)
	}
}

func receive(t *testing.T, p *websocket.Conn, k websocket.MessageType, b []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	kind, data, err := p.Read(ctx)
	if err != nil || kind != k || !bytes.Equal(b, data) {
		t.Fatalf("unexpected delivery: kind %d length %d error %v", kind, len(data), err)
	}
}

func closed(t *testing.T, p *websocket.Conn, want websocket.StatusCode) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	_, _, err := p.Read(ctx)
	if websocket.CloseStatus(err) != want {
		t.Fatalf("expected close %d, got %v", want, err)
	}
}

func TestRouting(t *testing.T) {
	s, url := start(t, defaults())
	a := dial(t, url+pathA)
	send(t, a, websocket.MessageText, []byte("discard"))
	eventually(t, func() bool {
		var metric dto.Metric
		return s.m.received.Write(&metric) == nil && metric.GetCounter().GetValue() == 1
	})
	b, c := dial(t, url+pathA), dial(t, url+pathA)
	eventually(t, func() bool { return count(s, 3) })
	for _, k := range []websocket.MessageType{websocket.MessageText, websocket.MessageBinary} {
		data := []byte("test🌍")
		if k == websocket.MessageBinary {
			data = []byte{0, 255, 1}
		}
		send(t, a, k, data)
		receive(t, b, k, data)
		receive(t, c, k, data)
		data = append(data, 42)
		send(t, b, k, data)
		receive(t, a, k, data)
		receive(t, c, k, data)
	}
	if err := a.Close(websocket.StatusNormalClosure, ""); err != nil {
		t.Fatal(err)
	}
	b.CloseNow()
	eventually(t, func() bool { return count(s, 1) })
	w := httptest.NewRecorder()
	s.adminHandler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	body := w.Body.String()
	if strings.Contains(body, pathA[1:]) || strings.Contains(body, "discard") {
		t.Fatal("metrics leak")
	}
	for _, key := range []string{"relay_channels 1\n", "relay_connections 1\n", "relay_received_messages_total 5\n", "relay_forwarded_messages_total 8\n", "go_goroutines ", "process_cpu_seconds_total "} {
		if !strings.Contains(body, key) {
			t.Error(key)
		}
	}
}

func TestRequests(t *testing.T) {
	c := defaults()
	c.origins["https://example.org"] = true
	_, url := start(t, c)
	for _, p := range []string{"/", "/healthz", "/readyz", "/metrics", strings.ToUpper(pathA), pathA + "/", pathA + "?", pathA + "?x", pathA + "/x", "/%61" + pathA[2:], pathA[:64], pathA + "0", "//" + pathA[1:]} {
		res, err := http.Get("http" + url[2:] + p)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != 400 {
			t.Errorf("path %q: %d", p, res.StatusCode)
		}
	}
	res, err := http.Get("http" + url[2:] + pathA)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode < 400 {
		t.Fatal("missing upgrade")
	}
	for _, origin := range []string{"", "https://example.org.evil", "https://example.org", "null"} {
		p, res, err := websocket.Dial(t.Context(), url+pathA, &websocket.DialOptions{HTTPHeader: http.Header{"Origin": {origin}}})
		if origin == "https://example.org" {
			if err != nil {
				t.Fatal(err)
			}
			p.CloseNow()
		} else if err == nil || res == nil || res.StatusCode != 403 {
			t.Fatalf("origin %q", origin)
		}
	}
}

func TestDefaultPayloadLimits(t *testing.T) {
	c := defaults()
	if c.maxMessage != 4096 || c.bytes != 65536 {
		t.Fatalf("unexpected defaults: message=%d bytes/s=%d", c.maxMessage, c.bytes)
	}
	s, url := start(t, c)
	a, b := dial(t, url+pathA), dial(t, url+pathA)
	eventually(t, func() bool { return count(s, 2) })
	data := make([]byte, 4096)
	// A full second of bandwidth fits in 16 maximum-size messages.
	for i := range 16 {
		data[0] = byte(i)
		send(t, a, websocket.MessageBinary, data)
		receive(t, b, websocket.MessageBinary, data)
	}
	send(t, a, websocket.MessageBinary, make([]byte, 4097))
	closed(t, a, websocket.StatusMessageTooBig)
}

func TestFragmentAndRates(t *testing.T) {
	for _, test := range []string{"fragment", "size", "message", "byte"} {
		t.Run(test, func(t *testing.T) {
			c := defaults()
			c.maxMessage = 8
			if test == "message" {
				c.messages = 1
			}
			if test == "byte" {
				c.bytes = 8
			}
			s, url := start(t, c)
			a, b := dial(t, url+pathA), dial(t, url+pathA)
			eventually(t, func() bool { return count(s, 2) })
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			w, err := a.Writer(ctx, websocket.MessageBinary)
			if err != nil {
				t.Fatal(err)
			}
			w.Write([]byte("abcd"))
			w.Write([]byte("efgh"))
			if test == "size" {
				w.Write([]byte("i"))
				w.Close()
				closed(t, a, websocket.StatusMessageTooBig)
				return
			}
			if err = w.Close(); err != nil {
				t.Fatal(err)
			}
			receive(t, b, websocket.MessageBinary, []byte("abcdefgh"))
			if test != "fragment" {
				send(t, a, websocket.MessageBinary, make([]byte, 8))
				closed(t, a, websocket.StatusPolicyViolation)
			}
		})
	}
}

func TestAdmission(t *testing.T) {
	c := defaults()
	c.perIP = 1
	c.maxIPs = 1
	c.handshakes = 3
	c.proxies = []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}
	req := httptest.NewRequest("GET", "/", nil)
	req.Header.Set("X-Forwarded-For", "192.0.2.9, 192.0.2.1, 10.1.1.1")
	req.RemoteAddr = "192.0.2.2:1"
	ip := c.clientIP(req)
	if ip.String() != "192.0.2.2" {
		t.Fatal(ip)
	}
	req.RemoteAddr = "10.0.0.1:2"
	other := c.clientIP(req)
	if other.String() != "192.0.2.1" {
		t.Fatal(other)
	}
	s := newRelay(c)
	now := time.Now()
	for _, tc := range []struct {
		addr netip.Addr
		want string
	}{{ip, ""}, {ip, "ip_rate"}, {other, "ip_capacity"}, {other, "global_rate"}} {
		if got := s.limits.allow(c, tc.addr, now); got != tc.want {
			t.Fatal(got)
		}
	}
	if s.limits.allow(c, other, now.Add(c.ttl)) != "" || len(s.limits.entries) != 1 {
		t.Fatal("expiry")
	}
}

func TestConcurrentReservations(t *testing.T) {
	for _, limit := range []string{"channel", "global", "rooms"} {
		c := defaults()
		switch limit {
		case "channel":
			c.perChannel = 1
		case "global":
			c.maxConnections = 1
		case "rooms":
			c.maxChannels = 1
		}
		_, url := start(t, c)
		var wg sync.WaitGroup
		winners := make(chan *websocket.Conn, 20)
		for i := range 20 {
			wg.Go(func() {
				path := fmt.Sprintf("/%064x", i)
				if limit == "channel" {
					path = pathA
				}
				p, res, err := websocket.Dial(t.Context(), url+path, nil)
				if err == nil {
					winners <- p
				} else if res == nil || res.StatusCode != 503 {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		close(winners)
		if len(winners) != 1 {
			t.Error(limit, len(winners))
		}
		for p := range winners {
			p.CloseNow()
		}
	}
}

func TestDeliveryWhileAwaitingPong(t *testing.T) {
	c := defaults()
	c.ping = 30 * time.Millisecond
	c.pong = 4 * time.Second
	s, url := start(t, c)
	ping := make(chan struct{}, 1)
	receiver, _, err := websocket.Dial(t.Context(), url+pathA, &websocket.DialOptions{
		OnPingReceived: func(context.Context, []byte) bool {
			select {
			case ping <- struct{}{}:
			default:
			}
			return false
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer receiver.CloseNow()
	sender := dial(t, url+pathA)
	eventually(t, func() bool { return count(s, 2) })
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		kind, data, err := receiver.Read(ctx)
		if err == nil && (kind != websocket.MessageBinary || string(data) != "update") {
			err = fmt.Errorf("unexpected delivery")
		}
		result <- err
	}()
	select {
	case <-ping:
	case <-ctx.Done():
		t.Fatal("no ping received")
	}
	send(t, sender, websocket.MessageBinary, []byte("update"))
	if err := <-result; err != nil {
		t.Fatal("delivery stalled during ping", err)
	}
}

func TestPongTimeoutReleasesChannel(t *testing.T) {
	c := defaults()
	c.perChannel = 1
	c.ping = 50 * time.Millisecond
	c.pong = 100 * time.Millisecond
	s, url := start(t, c)
	// Without a reader this client never responds to a ping.
	dial(t, url+pathA)
	eventually(t, func() bool { return count(s, 1) })
	eventually(t, func() bool { return count(s, 0) })
	var m dto.Metric
	if err := s.m.disconnected.WithLabelValues("ping").Write(&m); err != nil || m.GetCounter().GetValue() != 1 {
		t.Fatal("expected one ping timeout", err)
	}
	dial(t, url+pathA)
}

func TestShutdown(t *testing.T) {
	c := defaults()
	c.ping = 20 * time.Millisecond
	c.pong = time.Second
	s := newRelay(c)
	listen := func() net.Listener {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	pub, admin := listen(), listen()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.serve(ctx, pub, admin) }()
	p := dial(t, "ws://"+pub.Addr().String()+pathA)
	for path, status := range map[string]int{"/readyz": 200, "/healthz": 200, "/other": 404} {
		res, err := http.Get("http://" + admin.Addr().String() + path)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != status {
			t.Error(path)
		}
	}
	time.AfterFunc(100*time.Millisecond, cancel)
	closed(t, p, websocket.StatusGoingAway)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	s.adminHandler().ServeHTTP(w, httptest.NewRequest("GET", "/readyz", nil))
	if w.Code != 503 || !count(s, 0) {
		t.Fatal("shutdown")
	}
}

func TestSlowReceiver(t *testing.T) {
	c := defaults()
	// Fill the socket buffer reliably regardless of the production message limit.
	c.maxMessage = 64 << 10
	c.messages = 1000
	c.bytes = 64 << 20
	c.write = 2 * time.Second
	s, url := start(t, c)
	a, b := dial(t, url+pathA), dial(t, url+pathA)
	b.SetReadLimit(int64(c.maxMessage))
	transport := &http.Transport{DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := (&net.Dialer{}).DialContext(ctx, network, addr)
		if err == nil {
			conn.(*net.TCPConn).SetReadBuffer(1024)
		}
		return conn, err
	}}
	slow, _, err := websocket.Dial(t.Context(), url+pathA, &websocket.DialOptions{HTTPClient: &http.Client{Transport: transport}})
	if err != nil {
		t.Fatal(err)
	}
	defer slow.CloseNow()
	eventually(t, func() bool { return count(s, 3) })
	data := make([]byte, c.maxMessage)
	for i := range 160 {
		data[0] = byte(i)
		send(t, a, websocket.MessageBinary, data)
		receive(t, b, websocket.MessageBinary, data)
		s.mu.Lock()
		if s.outstanding > c.globalBytes {
			t.Error("budget exceeded")
		}
		s.mu.Unlock()
	}
	eventually(t, func() bool { return count(s, 2) })
	var m dto.Metric
	s.m.disconnected.WithLabelValues("backpressure").Write(&m)
	if m.GetCounter().GetValue() != 1 {
		t.Error("slow client was not dropped on queue overflow")
	}
}

func TestReconnectIsolation(t *testing.T) {
	c := defaults()
	s, url := start(t, c)
	for round := range 5 {
		var wg sync.WaitGroup
		for i := range 12 {
			wg.Go(func() {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				id := fmt.Sprintf("%064x", i)
				a, _, err := websocket.Dial(ctx, url+"/"+id, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer a.CloseNow()
				b, _, err := websocket.Dial(ctx, url+"/"+id, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer b.CloseNow()
				for {
					s.mu.Lock()
					ready := s.rooms[id] != nil && len(s.rooms[id].clients) == 2
					s.mu.Unlock()
					if ready {
						break
					}
					if ctx.Err() != nil {
						t.Error(ctx.Err())
						return
					}
					time.Sleep(time.Millisecond)
				}
				for j := range 6 {
					data := fmt.Appendf(nil, "%d/%d/%d", round, i, j)
					if err := a.Write(ctx, websocket.MessageText, data); err != nil {
						t.Error(err)
						return
					}
				}
				for j := range 6 {
					_, data, err := b.Read(ctx)
					if err != nil || string(data) != fmt.Sprintf("%d/%d/%d", round, i, j) {
						t.Error("delivery or isolation failure", err)
						return
					}
				}
			})
		}
		wg.Wait()
		eventually(t, func() bool { return count(s, 0) })
	}
}

func TestConfig(t *testing.T) {
	for k, v := range map[string]string{"MAX_CONNECTIONS": "0", "IP_TTL": "1ms", "ALLOWED_ORIGINS": "*", "TRUSTED_PROXIES": "0.0.0.0/0", "QUEUE_BYTES_GLOBAL": "1024", "LOG_LEVEL": "hello", "PING_INTERVAL": "-1s", "LISTEN": ":8081"} {
		_, err := parseConfig(func(key string) (string, bool) { return v, key == "RELAY_"+k })
		if err == nil {
			t.Error(k)
		}
	}
}

func TestQueueAccounting(t *testing.T) {
	for _, limit := range []string{"messages", "client", "global"} {
		c := defaults()
		switch limit {
		case "messages":
			c.queueMessages = 1
		case "client":
			c.queueBytes = 8
		case "global":
			c.globalBytes = 16
		}
		s := newRelay(c)
		r := &room{clients: map[*client]bool{}}
		add := func() *client {
			p := &client{out: make(chan message, c.queueMessages), done: make(chan struct{})}
			r.clients[p] = true
			return p
		}
		sender, first, second := add(), add(), add()
		msg := message{websocket.MessageBinary, make([]byte, 8)}
		s.broadcast(r, sender, msg)
		if s.outstanding != 16 || len(sender.out) != 0 {
			t.Fatal("fan-out accounting")
		}
		s.broadcast(r, sender, msg)
		if !first.stopped() || !second.stopped() || s.outstanding != 16 {
			t.Fatal("overflow", limit)
		}
		for _, p := range []*client{first, second} {
			s.refund(p, <-p.out)
			if p.outstanding != 0 {
				t.Fatal("client budget retained")
			}
		}
		if s.outstanding != 0 {
			t.Fatal("global budget retained")
		}
	}
}

func TestForcedShutdown(t *testing.T) {
	c := defaults()
	c.shutdown = 100 * time.Millisecond
	s := newRelay(c)
	listen := func() net.Listener {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	pub, admin := listen(), listen()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.serve(ctx, pub, admin) }()
	dial(t, "ws://"+pub.Addr().String()+pathA)
	eventually(t, func() bool { return count(s, 1) })
	cancel()
	select {
	case <-done:
		if !count(s, 0) {
			t.Fatal("connection not released")
		}
	case <-time.After(time.Second):
		t.Fatal("stalled close exceeded deadline")
	}
}
