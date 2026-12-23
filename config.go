// SPDX-License-Identifier: Apache-2.0
package main

import (
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

type config struct {
	listen, admin                                       string
	level                                               slog.Level
	maxConnections, maxChannels, perChannel, maxMessage int
	queueMessages, queueBytes, globalBytes              int
	messages, bytes, handshakes, perIP, maxIPs          int
	ping, pong, write, shutdown, handshake, ttl         time.Duration
	origins                                             map[string]bool
	proxies                                             []netip.Prefix
}

func loadConfig() (config, error) { return parseConfig(os.LookupEnv) }

func parseConfig(lookup func(string) (string, bool)) (config, error) {
	var err error
	get := func(key, fallback string) string {
		if s, ok := lookup("RELAY_" + key); ok {
			return s
		}
		return fallback
	}
	number := func(key string, fallback, max int) int {
		n, e := strconv.Atoi(get(key, strconv.Itoa(fallback)))
		if e != nil || n < 1 || n > max {
			err = fmt.Errorf("RELAY_%s must be between 1 and %d", key, max)
		}
		return n
	}
	duration := func(key, fallback string) time.Duration {
		d, e := time.ParseDuration(get(key, fallback))
		if e != nil || d < time.Millisecond || d > 24*time.Hour {
			err = fmt.Errorf("invalid RELAY_%s (1ms to 24h)", key)
		}
		return d
	}
	c := config{
		listen:         get("LISTEN", ":8080"),
		admin:          get("ADMIN_LISTEN", ":8081"),
		maxConnections: number("MAX_CONNECTIONS", 1000, 100000),
		maxChannels:    number("MAX_CHANNELS", 1000, 100000),
		perChannel:     number("MAX_CONNECTIONS_PER_CHANNEL", 5, 10000),
		maxMessage:     number("MAX_MESSAGE_BYTES", 65536, 16<<20),
		queueMessages:  number("QUEUE_MESSAGES", 8, 4096),
		queueBytes:     number("QUEUE_BYTES_PER_CLIENT", 262144, 1<<30),
		globalBytes:    number("QUEUE_BYTES_GLOBAL", 33554432, 1<<30),
		messages:       number("MESSAGES_PER_SECOND", 20, 100000),
		bytes:          number("BYTES_PER_SECOND", 262144, 1<<30),
		handshakes:     number("HANDSHAKES_PER_SECOND", 100, 100000),
		perIP:          number("HANDSHAKES_PER_IP_PER_SECOND", 5, 100000),
		maxIPs:         number("MAX_IPS", 10000, 1000000),
		ping:           duration("PING_INTERVAL", "30s"),
		pong:           duration("PONG_TIMEOUT", "10s"),
		write:          duration("WRITE_TIMEOUT", "5s"),
		shutdown:       duration("SHUTDOWN_TIMEOUT", "15s"),
		handshake:      duration("HANDSHAKE_TIMEOUT", "5s"),
		ttl:            duration("IP_TTL", "5m"),
		origins:        map[string]bool{},
	}
	if err != nil {
		return c, err
	}
	if c.ttl < time.Second || c.maxMessage > min(c.queueBytes, c.globalBytes, c.bytes) {
		return c, fmt.Errorf("IP TTL must be >=1s and one maximum message must fit all byte budgets")
	}
	for _, addr := range []string{c.listen, c.admin} {
		_, port, e := net.SplitHostPort(addr)
		n, pe := strconv.Atoi(port)
		if e != nil || pe != nil || n < 1 || n > 65535 || c.listen == c.admin {
			return c, fmt.Errorf("invalid or duplicate listener")
		}
	}
	switch strings.ToLower(get("LOG_LEVEL", "info")) {
	case "debug":
		c.level = slog.LevelDebug
	case "info":
		c.level = slog.LevelInfo
	case "warn":
		c.level = slog.LevelWarn
	case "error":
		c.level = slog.LevelError
	default:
		return c, fmt.Errorf("invalid RELAY_LOG_LEVEL")
	}
	if s := get("ALLOWED_ORIGINS", ""); s != "" {
		for _, v := range strings.Split(s, ",") {
			u, e := url.Parse(v)
			if e != nil || u.Hostname() == "" || u.User != nil || (u.Scheme != "https" && u.Scheme != "http") || v != u.Scheme+"://"+u.Host || strings.ContainsAny(v, "* \t") {
				return c, fmt.Errorf("invalid RELAY_ALLOWED_ORIGINS")
			}
			c.origins[v] = true
		}
	}
	if s := get("TRUSTED_PROXIES", ""); s != "" {
		for _, v := range strings.Split(s, ",") {
			p, e := netip.ParsePrefix(v)
			if e != nil || p.Bits() == 0 || p != p.Masked() {
				return c, fmt.Errorf("invalid RELAY_TRUSTED_PROXIES")
			}
			c.proxies = append(c.proxies, p)
		}
	}
	return c, nil
}
