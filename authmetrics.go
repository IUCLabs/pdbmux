package main

import (
	"fmt"
	"net/http"
	"sync/atomic"
)

// selfMetricsPath serves pdbmux's own Prometheus metrics; /metrics/ belongs to
// the merged PuppetDB Jolokia surface.
const selfMetricsPath = "/pdbmux/metrics"

const (
	authOK      = "ok"
	authMissing = "missing"
	authInvalid = "invalid"
	authExpired = "expired"
	authRevoked = "revoked"
	authError   = "error"
)

var (
	authResults      = []string{authOK, authMissing, authInvalid, authExpired, authRevoked, authError}
	adminAuthResults = []string{authOK, authMissing, authInvalid}
)

// resultCounters is a counter per fixed result label; unknown labels are ignored.
type resultCounters struct {
	results []string
	counts  []atomic.Uint64
}

func newResultCounters(results []string) *resultCounters {
	return &resultCounters{results: results, counts: make([]atomic.Uint64, len(results))}
}

func (c *resultCounters) inc(result string) {
	for i, r := range c.results {
		if r == result {
			c.counts[i].Add(1)
			return
		}
	}
}

func (c *resultCounters) get(result string) uint64 {
	for i, r := range c.results {
		if r == result {
			return c.counts[i].Load()
		}
	}
	return 0
}

func (c *resultCounters) write(w http.ResponseWriter, name, help string) {
	_, _ = fmt.Fprintf(w, "# HELP %s %s\n", name, help)
	_, _ = fmt.Fprintf(w, "# TYPE %s counter\n", name)
	for _, result := range c.results {
		_, _ = fmt.Fprintf(w, "%s{result=%q} %d\n", name, result, c.get(result))
	}
}

func (s *Server) handleSelfMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	s.authCounts.write(w, "pdbmux_auth_total", "Bearer token authentication attempts by result.")
	s.adminAuthCounts.write(w, "pdbmux_admin_auth_total", "Admin API authentication attempts by result.")
}
