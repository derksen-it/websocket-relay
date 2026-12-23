// SPDX-License-Identifier: Apache-2.0
package main

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

type metrics struct {
	registry                                           *prometheus.Registry
	connections, channels, queued, queuedBytes         prometheus.Gauge
	accepted, received, receivedBytes, sent, sentBytes prometheus.Counter
	rejected, disconnected                             *prometheus.CounterVec
}

func newMetrics() metrics {
	r := prometheus.NewRegistry()
	r.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	gauge := func(name, help string) prometheus.Gauge {
		g := prometheus.NewGauge(prometheus.GaugeOpts{Name: "relay_" + name, Help: help})
		r.MustRegister(g)
		return g
	}
	counter := func(name, help string) prometheus.Counter {
		c := prometheus.NewCounter(prometheus.CounterOpts{Name: "relay_" + name + "_total", Help: help})
		r.MustRegister(c)
		return c
	}
	reasons := func(name, help string) *prometheus.CounterVec {
		v := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "relay_" + name + "_total", Help: help}, []string{"reason"})
		r.MustRegister(v)
		return v
	}
	return metrics{registry: r,
		connections: gauge("connections", "Active clients."), channels: gauge("channels", "Active channels."),
		queued:        gauge("queued_messages", "Outstanding deliveries including writes."),
		queuedBytes:   gauge("queued_bytes", "Outstanding payload bytes including writes."),
		accepted:      counter("accepted", "Successful upgrades."),
		received:      counter("received_messages", "Accepted incoming messages."),
		receivedBytes: counter("received_bytes", "Accepted incoming payload bytes."),
		sent:          counter("forwarded_messages", "Successful recipient writes."),
		sentBytes:     counter("forwarded_bytes", "Payload bytes written across recipients."),
		rejected:      reasons("rejected", "Rejected requests by reason."),
		disconnected:  reasons("disconnects", "Closed clients by reason.")}
}
