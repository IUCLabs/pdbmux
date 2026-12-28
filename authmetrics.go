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

var authResults = [...]string{authOK, authMissing, authInvalid, authExpired, authRevoked, authError}

type authCounters struct {
	counts [len(authResults)]atomic.Uint64
}

func (c *authCounters) inc(result string) {
	for i, r := range authResults {
		if r == result {
			c.counts[i].Add(1)
			return
		}
	}
}

func (c *authCounters) get(result string) uint64 {
	for i, r := range authResults {
		if r == result {
			return c.counts[i].Load()
		}
	}
	return 0
}

func (s *Server) handleSelfMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = fmt.Fprintln(w, "# HELP pdbmux_auth_total Bearer token authentication attempts by result.")
	_, _ = fmt.Fprintln(w, "# TYPE pdbmux_auth_total counter")
	for _, result := range authResults {
		_, _ = fmt.Fprintf(w, "pdbmux_auth_total{result=%q} %d\n", result, s.authCounts.get(result))
	}
}
