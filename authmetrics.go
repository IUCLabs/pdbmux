package main

import (
	"cmp"
	"fmt"
	"net/http"
	"slices"
	"sync"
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

// opKey labels are bounded: operation and result are fixed sets and backend is
// a configured name or empty.
type opKey struct{ operation, backend, result string }

type opCounters struct {
	mu     sync.Mutex
	counts map[opKey]uint64
}

func (c *opCounters) inc(operation, backend, result string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.counts == nil {
		c.counts = map[opKey]uint64{}
	}
	c.counts[opKey{operation, backend, result}]++
}

func (c *opCounters) get(operation, backend, result string) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.counts[opKey{operation, backend, result}]
}

func (c *opCounters) snapshot() ([]opKey, map[opKey]uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	keys := make([]opKey, 0, len(c.counts))
	vals := make(map[opKey]uint64, len(c.counts))
	for k, v := range c.counts {
		keys = append(keys, k)
		vals[k] = v
	}
	slices.SortFunc(keys, func(a, b opKey) int {
		return cmp.Or(cmp.Compare(a.operation, b.operation), cmp.Compare(a.backend, b.backend), cmp.Compare(a.result, b.result))
	})
	return keys, vals
}

func (s *Server) handleSelfMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	s.authCounts.write(w, "pdbmux_auth_total", "Bearer token authentication attempts by result.")
	s.adminAuthCounts.write(w, "pdbmux_admin_auth_total", "Admin API authentication attempts by result.")
	_, _ = fmt.Fprintln(w, "# HELP pdbmux_operation_total Authenticated node operations by operation, backend and result.")
	_, _ = fmt.Fprintln(w, "# TYPE pdbmux_operation_total counter")
	keys, vals := s.opCounts.snapshot()
	for _, k := range keys {
		_, _ = fmt.Fprintf(w, "pdbmux_operation_total{operation=%q,backend=%q,result=%q} %d\n", k.operation, k.backend, k.result, vals[k])
	}
}
