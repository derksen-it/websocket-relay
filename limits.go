// SPDX-License-Identifier: Apache-2.0
package main

import (
	"container/list"
	"net/http"
	"net/netip"
	"strings"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

func (c config) trusted(ip netip.Addr) bool {
	for _, p := range c.proxies {
		if p.Contains(ip) {
			return true
		}
	}
	return false
}

func (c config) clientIP(r *http.Request) netip.Addr {
	peer, err := netip.ParseAddrPort(r.RemoteAddr)
	if err != nil {
		return netip.Addr{}
	}
	ip := peer.Addr().Unmap()
	if !c.trusted(ip) {
		return ip
	}
	chain := strings.Split(strings.Join(r.Header.Values("X-Forwarded-For"), ","), ",")
	for i := len(chain) - 1; i >= 0 && c.trusted(ip); i-- {
		next, e := netip.ParseAddr(strings.TrimSpace(chain[i]))
		if e != nil || next.Zone() != "" {
			return netip.Addr{}
		}
		ip = next.Unmap()
	}
	return ip
}

func bucket(n int) *rate.Limiter { return rate.NewLimiter(rate.Limit(n), n) }

type ipEntry struct {
	ip      netip.Addr
	limiter *rate.Limiter
	last    time.Time
}

type admission struct {
	sync.Mutex
	global  *rate.Limiter
	entries map[netip.Addr]*list.Element
	recent  list.List
}

func newAdmission(c config) admission {
	return admission{global: bucket(c.handshakes), entries: make(map[netip.Addr]*list.Element)}
}

// Expire entries lazily in last-use order. A full table rejects new
// addresses rather than resetting an existing client's token bucket.
func (a *admission) allow(c config, ip netip.Addr, now time.Time) string {
	a.Lock()
	defer a.Unlock()
	// Concurrent handlers may acquire the lock in a different order.
	if front := a.recent.Front(); front != nil && now.Before(front.Value.(*ipEntry).last) {
		now = front.Value.(*ipEntry).last
	}
	for el := a.recent.Back(); el != nil; el = a.recent.Back() {
		entry := el.Value.(*ipEntry)
		if now.Sub(entry.last) < c.ttl {
			break
		}
		delete(a.entries, entry.ip)
		a.recent.Remove(el)
	}
	if !a.global.AllowN(now, 1) {
		return "global_rate"
	}
	el := a.entries[ip]
	if el == nil {
		if len(a.entries) >= c.maxIPs {
			return "ip_capacity"
		}
		el = a.recent.PushFront(&ipEntry{ip: ip, limiter: bucket(c.perIP)})
		a.entries[ip] = el
	}
	a.recent.MoveToFront(el)
	entry := el.Value.(*ipEntry)
	entry.last = now
	if !entry.limiter.AllowN(now, 1) {
		return "ip_rate"
	}
	return ""
}
