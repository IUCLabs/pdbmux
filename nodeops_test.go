package main

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"log"
	"maps"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"
)

var opToken = testToken('n')

type testPKI struct {
	caPEM      []byte
	caPool     *x509.CertPool
	serverCert tls.Certificate
	caFile     string
	certFile   string
	keyFile    string
}

func newTestPKI(t *testing.T) *testPKI {
	t.Helper()
	caKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, _ := x509.ParseCertificate(caDER)
	p := &testPKI{caPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), caPool: x509.NewCertPool()}
	p.caPool.AddCert(caCert)

	issue := func(serial int64, cn string, usage x509.ExtKeyUsage, ips []net.IP) ([]byte, []byte) {
		key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: cn},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{usage},
			IPAddresses:  ips,
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &key.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		keyDER, _ := x509.MarshalECPrivateKey(key)
		return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
			pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	}
	srvCert, srvKey := issue(2, "pdb.test", x509.ExtKeyUsageServerAuth, []net.IP{net.ParseIP("127.0.0.1")})
	p.serverCert, err = tls.X509KeyPair(srvCert, srvKey)
	if err != nil {
		t.Fatal(err)
	}
	cliCert, cliKey := issue(3, "pdbmux.test", x509.ExtKeyUsageClientAuth, nil)
	dir := t.TempDir()
	p.caFile, p.certFile, p.keyFile = filepath.Join(dir, "ca.pem"), filepath.Join(dir, "client.pem"), filepath.Join(dir, "client.key")
	for path, data := range map[string][]byte{p.caFile: p.caPEM, p.certFile: cliCert, p.keyFile: cliKey} {
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return p
}

type upstreamCall struct {
	method, path, rawQuery, contentType, clientCN string
	body                                          []byte
}

// fakePDB is one backend: PuppetDB query, command and admin endpoints and the
// CA clean endpoint, all on one listener.
type fakePDB struct {
	srv *httptest.Server

	mu          sync.Mutex
	nodes       map[string]string // certname -> report_timestamp
	deactivated map[string]string // certname -> deactivated timestamp
	calls       []upstreamCall

	// lookupStatusAfterCmd, when set, answers node lookups made after a
	// command with that status.
	lookupStatusAfterCmd int
	cmdSeen              bool
	// lagLookups is how many lookups after a command still see the
	// deactivation state from before it, as a lagging read replica would.
	lagLookups  int
	preCmdDeact map[string]string
	// hangAfter, when hang is set, is how many lookups after a command are
	// answered before the rest hang until the caller gives up.
	hang      bool
	hangAfter int

	cmdStatus   int
	cmdBody     string
	cmdLocation string
	adminStatus int
	caStatus    int
	caBody      string
}

const testCmdUUID = "5f0c3a52-8d4e-4b1f-a6c7-9e2d1b3f4a58"

func newFakePDB(t *testing.T, pki *testPKI, nodes map[string]string) *fakePDB {
	t.Helper()
	f := &fakePDB{nodes: nodes, deactivated: map[string]string{}, cmdStatus: 200, cmdBody: `{"uuid":"` + testCmdUUID + `","processed":true,"timed_out":false}`,
		adminStatus: 200, caStatus: 200, caBody: "Successfully cleaned all certs."}
	f.srv = httptest.NewUnstartedServer(http.HandlerFunc(f.serve))
	if pki != nil {
		f.srv.TLS = &tls.Config{
			Certificates: []tls.Certificate{pki.serverCert},
			ClientAuth:   tls.RequireAndVerifyClientCert,
			ClientCAs:    pki.caPool,
		}
		f.srv.StartTLS()
	} else {
		f.srv.Start()
	}
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakePDB) serve(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	c := upstreamCall{method: r.Method, path: r.URL.Path, rawQuery: r.URL.RawQuery, contentType: r.Header.Get("Content-Type"), body: body}
	if r.TLS != nil && len(r.TLS.PeerCertificates) > 0 {
		c.clientCN = r.TLS.PeerCertificates[0].Subject.CommonName
	}
	f.mu.Lock()
	f.calls = append(f.calls, c)
	f.mu.Unlock()
	switch {
	case r.Method == http.MethodGet && r.URL.Path == nodesPath:
		cn, anyState := parseNodeLookup(r.URL.Query().Get("query"))
		out := []map[string]any{}
		f.mu.Lock()
		failStatus := 0
		if f.cmdSeen {
			failStatus = f.lookupStatusAfterCmd
		}
		if f.cmdSeen && f.hang {
			if f.hangAfter == 0 {
				f.mu.Unlock()
				<-r.Context().Done()
				return
			}
			f.hangAfter--
		}
		deactivated := f.deactivated
		if f.cmdSeen && f.lagLookups > 0 {
			f.lagLookups--
			deactivated = f.preCmdDeact
		}
		if ts, ok := f.nodes[cn]; ok && (anyState || deactivated[cn] == "") {
			var deact any
			if d := deactivated[cn]; d != "" {
				deact = d
			}
			var report any
			if ts != "" {
				report = ts
			}
			out = append(out, map[string]any{"certname": cn, "report_timestamp": report, "deactivated": deact})
		}
		f.mu.Unlock()
		if failStatus != 0 {
			http.Error(w, "lookup failed", failStatus)
			return
		}
		w.Header().Set("Content-Type", jsonContentType)
		_ = json.NewEncoder(w).Encode(out)
	case r.Method == http.MethodPost && r.URL.Path == pdbCommandPath:
		if f.cmdLocation != "" {
			w.Header().Set("Location", f.cmdLocation)
		}
		var payload struct {
			ProducerTimestamp string `json:"producer_timestamp"`
		}
		_ = json.Unmarshal(body, &payload)
		f.mu.Lock()
		f.cmdSeen = true
		f.preCmdDeact = maps.Clone(f.deactivated)
		if f.cmdStatus == http.StatusOK {
			f.applyDeactivate(r.URL.Query().Get("certname"), payload.ProducerTimestamp)
		}
		f.mu.Unlock()
		w.WriteHeader(f.cmdStatus)
		_, _ = io.WriteString(w, f.cmdBody)
	case r.Method == http.MethodPost && r.URL.Path == pdbAdminCommandPath:
		w.WriteHeader(f.adminStatus)
		_, _ = io.WriteString(w, `{"deleted":"x"}`)
	case r.Method == http.MethodPut && r.URL.Path == caCleanPath:
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(f.caStatus)
		_, _ = io.WriteString(w, f.caBody)
	default:
		http.NotFound(w, r)
	}
}

// pdbWireTime is how openvoxdb renders timestamps in query results.
const pdbWireTime = "2006-01-02T15:04:05.000Z"

// applyDeactivate follows openvoxdb: an existing deactivation no older than the
// command's stands, and a node with a report newer than the command is left
// active, the command dropped as stale.
func (f *fakePDB) applyDeactivate(certname, producerTimestamp string) {
	sent := parseTimestamp(producerTimestamp)
	if sent.IsZero() {
		return
	}
	if d := parseTimestamp(f.deactivated[certname]); !d.IsZero() && !d.Before(sent) {
		return
	}
	if r := parseTimestamp(f.nodes[certname]); r.After(sent) {
		return
	}
	f.deactivated[certname] = sent.UTC().Format(pdbWireTime)
}

// parseNodeLookup mirrors openvoxdb: /nodes answers only active nodes unless
// the query carries ["=","node_state","any"].
func parseNodeLookup(query string) (string, bool) {
	var q []any
	_ = json.Unmarshal([]byte(query), &q)
	var cn string
	var anyState bool
	clauses := []any{q}
	if len(q) > 0 && q[0] == "and" {
		clauses = q[1:]
	}
	for _, c := range clauses {
		eq, ok := c.([]any)
		if !ok || len(eq) != 3 || eq[0] != "=" {
			continue
		}
		switch eq[1] {
		case "certname":
			cn, _ = eq[2].(string)
		case "node_state":
			anyState = eq[2] == "any"
		}
	}
	return cn, anyState
}

func (f *fakePDB) mutations() []upstreamCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []upstreamCall
	for _, c := range f.calls {
		if c.method != http.MethodGet {
			out = append(out, c)
		}
	}
	return out
}

func (f *fakePDB) lookupsAfterCommand() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n, seen := 0, false
	for _, c := range f.calls {
		switch {
		case c.path == pdbCommandPath:
			seen = true
		case seen && c.method == http.MethodGet:
			n++
		}
	}
	return n
}

func (f *fakePDB) lookups() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.calls {
		if c.method == http.MethodGet {
			n++
		}
	}
	return n
}

type opsEnv struct {
	srv      *Server
	store    *fakeTokenStore
	h        http.Handler
	logs     *bytes.Buffer
	new, old *fakePDB
}

func newOpsEnv(t *testing.T, newNodes, oldNodes map[string]string, mutate func(*Config)) *opsEnv {
	t.Helper()
	e := &opsEnv{new: newFakePDB(t, nil, newNodes), old: newFakePDB(t, nil, oldNodes), logs: &bytes.Buffer{}}
	cfg := authConfig()
	cfg.Backends = []Backend{
		{Name: "new", URL: e.new.srv.URL, PuppetCAURL: e.new.srv.URL},
		{Name: "old", URL: e.old.srv.URL, PuppetCAURL: e.old.srv.URL},
	}
	cfg.SourceFactEnabled = false
	if mutate != nil {
		mutate(&cfg)
	}
	e.srv = NewServer(cfg, log.New(e.logs, "", 0))
	e.srv.now = func() time.Time { return testNow }
	e.store = newFakeTokenStore()
	e.srv.tokens = e.store
	e.h = e.srv.Handler()
	e.grant(allOps(), []string{"new", "old"}, []string{"*.example"})
	return e
}

func allOps() []string { return []string{opDeactivate, opDelete, opCAClean, opClean} }

func (e *opsEnv) grant(ops, backends, patterns []string) {
	e.store.put(tokenRecord{ID: "tok-1", Subject: "vault:pdbmux:decomm", TokenHash: hashToken(opToken, testPepper),
		Operations: ops, Backends: backends, CertnamePatterns: patterns, ExpiresAt: testNow.Add(time.Hour)})
}

func (e *opsEnv) post(t *testing.T, target string) (int, opResponse) {
	t.Helper()
	rec := do(t, e.h, http.MethodPost, target, opToken, "")
	var resp opResponse
	if rec.Header().Get("Content-Type") == "application/json" {
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode %q: %v", rec.Body.String(), err)
		}
	}
	return rec.Code, resp
}

func (e *opsEnv) raw(t *testing.T, target string) (int, string) {
	t.Helper()
	rec := do(t, e.h, http.MethodPost, target, opToken, "")
	return rec.Code, rec.Body.String()
}

func nodeOp(certname, op string) string { return apiV1Prefix + "nodes/" + certname + "/" + op }

func TestNodeOpDeactivateOverMutualTLS(t *testing.T) {
	pki := newTestPKI(t)
	pdb := newFakePDB(t, pki, map[string]string{"web1.example": "2026-06-01T00:00:00Z"})
	cfg := authConfig()
	cfg.SourceFactEnabled = false
	cfg.Backends = []Backend{{Name: "new", URL: pdb.srv.URL, TLSCertFile: pki.certFile, TLSKeyFile: pki.keyFile, TLSCAFile: pki.caFile}}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	srv, store := newAuthServer(t, cfg)
	store.put(tokenRecord{ID: "tok-1", Subject: "vault:pdbmux:decomm", TokenHash: hashToken(opToken, testPepper),
		Operations: []string{opDeactivate}, Backends: []string{"new"}, CertnamePatterns: []string{"*.example"}, ExpiresAt: testNow.Add(time.Hour)})

	rec := do(t, srv.Handler(), http.MethodPost, nodeOp("web1.example", opDeactivate), opToken, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
	}
	var resp opResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	want := opResponse{Operation: opDeactivate, Certname: "web1.example", Backend: "new", Status: opResultOK, UpstreamStatus: 200, Detail: "command processed " + testCmdUUID}
	if resp.Operation != want.Operation || resp.Certname != want.Certname || resp.Backend != want.Backend ||
		resp.Status != want.Status || resp.UpstreamStatus != want.UpstreamStatus || resp.Detail != want.Detail {
		t.Fatalf("response %+v, want %+v", resp, want)
	}
	muts := pdb.mutations()
	if len(muts) != 1 {
		t.Fatalf("mutations %+v", muts)
	}
	c := muts[0]
	if c.clientCN != "pdbmux.test" {
		t.Fatalf("client certificate CN %q", c.clientCN)
	}
	if c.rawQuery != "command=deactivate%20node&version=3&certname=web1.example&secondsToWaitForCompletion=8" {
		t.Fatalf("query %q", c.rawQuery)
	}
	if c.contentType != "application/json" {
		t.Fatalf("content type %q", c.contentType)
	}
	var body map[string]string
	if err := json.Unmarshal(c.body, &body); err != nil {
		t.Fatal(err)
	}
	if len(body) != 2 || body["certname"] != "web1.example" || body["producer_timestamp"] != testNow.Format(time.RFC3339Nano) {
		t.Fatalf("body %v", body)
	}
}

func TestNodeOpTLSWithoutClientCertFails(t *testing.T) {
	pki := newTestPKI(t)
	pdb := newFakePDB(t, pki, map[string]string{"web1.example": "2026-06-01T00:00:00Z"})
	cfg := authConfig()
	cfg.SourceFactEnabled = false
	cfg.Backends = []Backend{{Name: "new", URL: pdb.srv.URL, TLSCAFile: pki.caFile}}
	srv, store := newAuthServer(t, cfg)
	store.put(tokenRecord{ID: "tok-1", Subject: "vault:pdbmux:decomm", TokenHash: hashToken(opToken, testPepper),
		Operations: []string{opDeactivate}, Backends: []string{"new"}, CertnamePatterns: []string{"*.example"}, ExpiresAt: testNow.Add(time.Hour)})
	rec := do(t, srv.Handler(), http.MethodPost, nodeOp("web1.example", opDeactivate)+"?backend=new", opToken, "")
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "127.0.0.1") {
		t.Fatalf("backend address leaked: %s", rec.Body.String())
	}
	if len(pdb.mutations()) != 0 {
		t.Fatal("a command reached the backend without a client certificate")
	}
}

func TestNodeOpReadPathOverMutualTLS(t *testing.T) {
	pki := newTestPKI(t)
	pdb := newFakePDB(t, pki, map[string]string{"web1.example": "2026-06-01T00:00:00Z"})
	cfg := authConfig()
	cfg.SourceFactEnabled = false
	cfg.Backends = []Backend{{Name: "new", URL: pdb.srv.URL, TLSCertFile: pki.certFile, TLSKeyFile: pki.keyFile, TLSCAFile: pki.caFile}}
	srv := NewServer(cfg, log.New(io.Discard, "", 0))
	recs, _, err := srv.queryBackend(t.Context(), cfg.Backends[0], nodesPath, nodeLookupQuery("web1.example"))
	if err != nil || len(recs) != 1 || recs[0].Certname != "web1.example" {
		t.Fatalf("records %+v err %v", recs, err)
	}
}

func TestNodeOpDelete(t *testing.T) {
	e := newOpsEnv(t, map[string]string{"web1.example": "2026-06-01T00:00:00Z"}, nil, nil)
	code, resp := e.post(t, nodeOp("web1.example", opDelete))
	if code != http.StatusOK || resp.Status != opResultOK || resp.Backend != "new" {
		t.Fatalf("%d %+v", code, resp)
	}
	muts := e.new.mutations()
	if len(muts) != 1 || muts[0].path != pdbAdminCommandPath || muts[0].rawQuery != "" {
		t.Fatalf("mutations %+v", muts)
	}
	var body map[string]any
	_ = json.Unmarshal(muts[0].body, &body)
	payload, _ := body["payload"].(map[string]any)
	if body["command"] != "delete" || body["version"] != float64(1) || payload["certname"] != "web1.example" || len(payload) != 1 {
		t.Fatalf("body %s", muts[0].body)
	}
}

func TestNodeOpCAClean(t *testing.T) {
	cases := []struct {
		name     string
		caBody   string
		caStatus int
		code     int
		status   string
	}{
		{"cleaned", "Successfully cleaned all certs.", 200, http.StatusOK, opResultOK},
		{"missing", `The following certs do not exist and cannot be revoked: ["web1.example"]`, 200, http.StatusNotFound, opResultNotFound},
		{"ca error", "Error while cleaning certs: boom", 500, http.StatusBadGateway, opResultUpstreamError},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newOpsEnv(t, map[string]string{"web1.example": "2026-06-01T00:00:00Z"}, nil, nil)
			e.new.caBody, e.new.caStatus = tc.caBody, tc.caStatus
			code, resp := e.post(t, nodeOp("web1.example", opCAClean))
			if code != tc.code || resp.Status != tc.status || resp.UpstreamStatus != tc.caStatus {
				t.Fatalf("%d %+v", code, resp)
			}
			muts := e.new.mutations()
			if len(muts) != 1 || muts[0].method != http.MethodPut || muts[0].path != caCleanPath {
				t.Fatalf("mutations %+v", muts)
			}
			if string(muts[0].body) != `{"certnames":["web1.example"]}` {
				t.Fatalf("body %s", muts[0].body)
			}
		})
	}
}

func TestNodeOpOwnerRouting(t *testing.T) {
	cases := []struct {
		name     string
		newNodes map[string]string
		oldNodes map[string]string
		target   string
		code     int
		backend  string
	}{
		{"only old holds it", nil, map[string]string{"web1.example": "2026-01-01T00:00:00Z"},
			nodeOp("web1.example", opDeactivate), http.StatusOK, "old"},
		{"newest report wins", map[string]string{"web1.example": "2026-01-01T00:00:00Z"}, map[string]string{"web1.example": "2026-05-01T00:00:00Z"},
			nodeOp("web1.example", opDeactivate), http.StatusOK, "old"},
		{"explicit backend", map[string]string{"web1.example": "2026-01-01T00:00:00Z"}, map[string]string{"web1.example": "2026-05-01T00:00:00Z"},
			nodeOp("web1.example", opDeactivate) + "?backend=new", http.StatusOK, "new"},
		{"explicit backend without the node", map[string]string{"web1.example": "2026-01-01T00:00:00Z"}, nil,
			nodeOp("web1.example", opDelete) + "?backend=old", http.StatusNotFound, "old"},
		{"unknown node deactivate", nil, nil, nodeOp("web1.example", opDeactivate), http.StatusNotFound, ""},
		{"unknown node delete", nil, nil, nodeOp("web1.example", opDelete), http.StatusNotFound, ""},
		{"unknown node ca-clean needs backend", nil, nil, nodeOp("web1.example", opCAClean), http.StatusBadRequest, ""},
		{"unknown node ca-clean with backend", nil, nil, nodeOp("web1.example", opCAClean) + "?backend=old", http.StatusOK, "old"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newOpsEnv(t, tc.newNodes, tc.oldNodes, nil)
			code, resp := e.post(t, tc.target)
			if code != tc.code || resp.Backend != tc.backend {
				t.Fatalf("%d %+v, want %d backend %q", code, resp, tc.code, tc.backend)
			}
			wantNew, wantOld := 0, 0
			if code == http.StatusOK {
				if tc.backend == "new" {
					wantNew = 1
				} else {
					wantOld = 1
				}
			}
			if n, o := len(e.new.mutations()), len(e.old.mutations()); n != wantNew || o != wantOld {
				t.Fatalf("mutations new=%d old=%d, want %d/%d", n, o, wantNew, wantOld)
			}
		})
	}
}

func TestNodeOpLookupFindsDeactivatedNodes(t *testing.T) {
	q := nodeLookupQuery("web1.example").Get("query")
	if q != `["and",["=","certname","web1.example"],["=","node_state","any"]]` {
		t.Fatalf("query %s", q)
	}
}

func TestNodeOpLookupFailure(t *testing.T) {
	cases := []struct {
		name     string
		newNodes map[string]string
		target   string
		backend  string
		detail   string
	}{
		{"nobody holds it", nil, nodeOp("web1.example", opDeactivate), "", "node lookup failed on a backend; pass ?backend="},
		{"holder answers, another backend does not", map[string]string{"web1.example": "2026-01-01T00:00:00Z"}, nodeOp("web1.example", opDeactivate),
			"", "node lookup failed on a backend; pass ?backend="},
		{"holder answers, clean", map[string]string{"web1.example": "2026-01-01T00:00:00Z"}, nodeOp("web1.example", opClean),
			"", "node lookup failed on a backend"},
		{"holder answers, ca-clean", map[string]string{"web1.example": "2026-01-01T00:00:00Z"}, nodeOp("web1.example", opCAClean),
			"", "node lookup failed on a backend"},
		{"explicit backend unreachable", map[string]string{"web1.example": "2026-01-01T00:00:00Z"}, nodeOp("web1.example", opDeactivate) + "?backend=old",
			"old", "node lookup failed on backend"},
		{"explicit backend unreachable, clean", map[string]string{"web1.example": "2026-01-01T00:00:00Z"}, nodeOp("web1.example", opClean) + "?backend=old",
			"old", "node lookup failed on a backend"},
		{"other backend unreachable, explicit ca-clean", map[string]string{"web1.example": "2026-01-01T00:00:00Z"}, nodeOp("web1.example", opCAClean) + "?backend=new",
			"new", "node lookup failed on a backend"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newOpsEnv(t, tc.newNodes, nil, func(c *Config) { c.Backends[1].URL = "http://127.0.0.1:1" })
			code, resp := e.post(t, tc.target)
			if code != http.StatusBadGateway || resp.Status != opResultUpstreamError || resp.Backend != tc.backend {
				t.Fatalf("%d %+v", code, resp)
			}
			if resp.Detail != tc.detail {
				t.Fatalf("detail %q, want %q", resp.Detail, tc.detail)
			}
			if len(e.new.mutations())+len(e.old.mutations()) != 0 {
				t.Fatal("acted without knowing the owner")
			}
		})
	}
}

func TestNodeOpTransportErrorDetailIsFixed(t *testing.T) {
	e := newOpsEnv(t, map[string]string{"web1.example": "2026-01-01T00:00:00Z"}, nil, func(c *Config) { c.Backends[0].PuppetCAURL = "http://127.0.0.1:1" })
	code, resp := e.post(t, nodeOp("web1.example", opCAClean)+"?backend=new")
	if code != http.StatusBadGateway || resp.Status != opResultUpstreamError || resp.Detail != "backend unreachable" {
		t.Fatalf("%d %+v", code, resp)
	}
	if !strings.Contains(e.logs.String(), "127.0.0.1:1") {
		t.Fatalf("transport error not logged:\n%s", e.logs.String())
	}

	code, resp = e.post(t, nodeOp("web1.example", opClean)+"?backend=new")
	if code != http.StatusBadGateway || resp.Status != opResultPartial || len(resp.Steps) != 2 || resp.Steps[1].Detail != "backend unreachable" {
		t.Fatalf("%d %+v", code, resp)
	}
}

func TestNodeOpMutationsDoNotFollowRedirects(t *testing.T) {
	e := newOpsEnv(t, map[string]string{"web1.example": "2026-01-01T00:00:00Z"}, nil, nil)
	e.new.cmdStatus, e.new.cmdBody, e.new.cmdLocation = http.StatusTemporaryRedirect, "", e.old.srv.URL+pdbCommandPath
	code, resp := e.post(t, nodeOp("web1.example", opDeactivate)+"?backend=new")
	if code != http.StatusBadGateway || resp.Status != opResultUpstreamError || resp.UpstreamStatus != http.StatusTemporaryRedirect {
		t.Fatalf("%d %+v", code, resp)
	}
	if n, o := len(e.new.mutations()), len(e.old.mutations()); n != 1 || o != 0 {
		t.Fatalf("mutations new=%d old=%d, want 1/0", n, o)
	}
}

func TestNodeOpDeactivateNotProcessedInTime(t *testing.T) {
	e := newOpsEnv(t, map[string]string{"web1.example": "2026-01-01T00:00:00Z"}, nil, nil)
	e.new.cmdStatus, e.new.cmdBody = http.StatusServiceUnavailable, `{"uuid":"0b6f5d1e-7c2a-4e3b-9f10-2a4c6d8e0f12","processed":false,"timed_out":true}`
	code, resp := e.post(t, nodeOp("web1.example", opClean))
	if code != http.StatusBadGateway || resp.Status != opResultUpstreamError || len(resp.Steps) != 1 {
		t.Fatalf("%d %+v", code, resp)
	}
	if want := "deactivation queued 0b6f5d1e-7c2a-4e3b-9f10-2a4c6d8e0f12 but not processed within 8s; it may still apply"; resp.Steps[0].Detail != want {
		t.Fatalf("detail %q, want %q", resp.Steps[0].Detail, want)
	}
	if len(e.new.mutations()) != 1 {
		t.Fatal("cleaned the certificate after an unconfirmed deactivation")
	}
}

func TestNodeOpDeleteDeactivatedNode(t *testing.T) {
	e := newOpsEnv(t, nil, map[string]string{"web1.example": "2026-01-01T00:00:00Z"}, nil)
	e.old.deactivated["web1.example"] = "2026-01-02T00:00:00.000Z"
	code, resp := e.post(t, nodeOp("web1.example", opDelete))
	if code != http.StatusOK || resp.Status != opResultOK || resp.Backend != "old" {
		t.Fatalf("%d %+v", code, resp)
	}
	if len(e.old.mutations()) != 1 || len(e.new.mutations()) != 0 {
		t.Fatal("delete did not reach the deactivated node's backend")
	}
}

func TestNodeOpAuthorization(t *testing.T) {
	held := map[string]string{"web1.example": "2026-01-01T00:00:00Z", "puppet1.example": "2026-01-01T00:00:00Z"}
	cases := []struct {
		name     string
		ops      []string
		backends []string
		patterns []string
		target   string
		reason   error
		backend  string
	}{
		{"operation not granted", []string{opDeactivate}, []string{"new", "old"}, []string{"*.example"},
			nodeOp("web1.example", opDelete), errOperationDenied, ""},
		{"certname not granted", allOps(), []string{"new", "old"}, []string{"db*.example"},
			nodeOp("web1.example", opDeactivate), errCertnameDenied, ""},
		{"protected certname", allOps(), []string{"new", "old"}, []string{"*.example"},
			nodeOp("puppet1.example", opDeactivate), errCertnameProtected, ""},
		{"explicit backend not granted", allOps(), []string{"old"}, []string{"*.example"},
			nodeOp("web1.example", opDeactivate) + "?backend=new", errBackendDenied, "new"},
		{"non-canonical certname", allOps(), []string{"new", "old"}, []string{"*.example"},
			nodeOp("WEB1.Example", opDeactivate), errCertnameInvalid, ""},
		{"non-canonical certname explicit backend", allOps(), []string{"new", "old"}, []string{"*.example"},
			nodeOp("web1.example.", opDeactivate) + "?backend=new", errCertnameInvalid, "new"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newOpsEnv(t, held, nil, nil)
			e.grant(tc.ops, tc.backends, tc.patterns)
			code, resp := e.post(t, tc.target)
			if code != http.StatusForbidden || resp.Status != opResultDenied || resp.Detail != "forbidden" || resp.Backend != tc.backend {
				t.Fatalf("%d %+v", code, resp)
			}
			if want := fmt.Sprintf("reason=%q", tc.reason.Error()); !strings.Contains(e.logs.String(), want) {
				t.Fatalf("audit lacks %s:\n%s", want, e.logs.String())
			}
			if len(e.new.mutations())+len(e.old.mutations()) != 0 {
				t.Fatal("a denied request reached a backend")
			}
			if e.new.lookups()+e.old.lookups() != 0 {
				t.Fatal("a denied request looked the node up")
			}
			if c := e.srv.opCounts.get(opDeactivate, resp.Backend, opResultDenied) + e.srv.opCounts.get(opDelete, resp.Backend, opResultDenied); c != 1 {
				t.Fatalf("denied counter %d", c)
			}
		})
	}
}

// A node held only on a backend the token is not granted answers exactly as a
// node held nowhere, and the ungranted backend is never asked.
// ca-clean and clean are the exceptions, see TestNodeOpScopedOwner.
func TestNodeOpUngrantedHolderLooksUnknown(t *testing.T) {
	for _, op := range []string{opDeactivate, opDelete} {
		t.Run(op, func(t *testing.T) {
			e := newOpsEnv(t, map[string]string{"web1.example": "2026-01-01T00:00:00Z"}, nil, nil)
			e.grant(allOps(), []string{"old"}, []string{"*.example"})
			heldCode, heldBody := e.raw(t, nodeOp("web1.example", op))
			unknownCode, unknownBody := e.raw(t, nodeOp("web2.example", op))
			if heldCode != unknownCode || strings.ReplaceAll(heldBody, "web1", "web2") != unknownBody {
				t.Fatalf("held elsewhere %d %s; unknown %d %s", heldCode, heldBody, unknownCode, unknownBody)
			}
			if heldCode != http.StatusNotFound && heldCode != http.StatusBadRequest {
				t.Fatalf("status %d", heldCode)
			}
			if e.new.lookups() != 0 || len(e.new.mutations()) != 0 {
				t.Fatal("the ungranted backend was asked")
			}
		})
	}
}

func TestNodeOpClean(t *testing.T) {
	cases := []struct {
		name      string
		cmdStatus int
		caStatus  int
		caBody    string
		code      int
		status    string
		steps     []string
	}{
		{"both steps", 200, 200, "Successfully cleaned all certs.", http.StatusOK, opResultOK, []string{opResultOK, opResultOK}},
		{"cert already gone", 200, 200, `The following certs do not exist and cannot be revoked: ["web1.example"]`,
			http.StatusOK, opResultOK, []string{opResultOK, opResultNotFound}},
		{"ca fails after deactivate", 200, 500, "Error while cleaning certs: disk", http.StatusBadGateway, opResultPartial,
			[]string{opResultOK, opResultUpstreamError}},
		{"deactivate fails", 503, 200, "", http.StatusBadGateway, opResultUpstreamError, []string{opResultUpstreamError}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newOpsEnv(t, map[string]string{"web1.example": "2026-01-01T00:00:00Z"}, nil, nil)
			e.grant([]string{opClean}, []string{"new"}, []string{"web*.example"})
			e.new.cmdStatus, e.new.caStatus, e.new.caBody = tc.cmdStatus, tc.caStatus, tc.caBody
			code, resp := e.post(t, nodeOp("web1.example", opClean))
			if code != tc.code || resp.Status != tc.status || resp.Operation != opClean {
				t.Fatalf("%d %+v", code, resp)
			}
			var got []string
			for _, st := range resp.Steps {
				got = append(got, st.Status)
			}
			if strings.Join(got, ",") != strings.Join(tc.steps, ",") {
				t.Fatalf("steps %+v, want %v", resp.Steps, tc.steps)
			}
			muts := e.new.mutations()
			if len(muts) != len(tc.steps) || muts[0].path != pdbCommandPath || (len(muts) == 2 && muts[1].path != caCleanPath) {
				t.Fatalf("mutations %+v", muts)
			}
		})
	}
}

func TestNodeOpCleanNeedsPuppetCA(t *testing.T) {
	e := newOpsEnv(t, map[string]string{"web1.example": "2026-01-01T00:00:00Z"}, nil, func(c *Config) { c.Backends[0].PuppetCAURL = "" })
	code, resp := e.post(t, nodeOp("web1.example", opClean))
	if code != http.StatusBadRequest || resp.Backend != "new" {
		t.Fatalf("%d %+v", code, resp)
	}
	if len(e.new.mutations()) != 0 {
		t.Fatal("deactivated a node whose certificate cannot be cleaned")
	}
}

func TestNodeOpMethodsAndRoutes(t *testing.T) {
	e := newOpsEnv(t, map[string]string{"web1.example": "2026-01-01T00:00:00Z"}, nil, nil)
	for _, m := range []string{http.MethodGet, http.MethodPut, http.MethodDelete} {
		rec := do(t, e.h, m, nodeOp("web1.example", opDeactivate), opToken, "")
		if rec.Code != http.StatusMethodNotAllowed || rec.Header().Get("Allow") != http.MethodPost {
			t.Fatalf("%s: %d allow=%q", m, rec.Code, rec.Header().Get("Allow"))
		}
	}
	if rec := do(t, e.h, http.MethodPost, nodeOp("web1.example", "reboot"), opToken, ""); rec.Code != http.StatusNotFound {
		t.Fatalf("unknown operation: %d", rec.Code)
	}
	if rec := do(t, e.h, http.MethodPost, nodeOp("web1.example", opDeactivate), "", ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("no token: %d", rec.Code)
	}
	if len(e.new.mutations()) != 0 {
		t.Fatal("a rejected request reached the backend")
	}
}

func TestNodeOpAuditAndMetrics(t *testing.T) {
	e := newOpsEnv(t, map[string]string{"web1.example": "2026-01-01T00:00:00Z"}, nil, nil)
	if code, _ := e.post(t, nodeOp("web1.example", opDeactivate)); code != http.StatusOK {
		t.Fatalf("status %d", code)
	}
	e.grant([]string{opDelete}, []string{"new"}, []string{"*.example"})
	if code, _ := e.post(t, nodeOp("web1.example", opDeactivate)+"?backend=new"); code != http.StatusForbidden {
		t.Fatalf("status %d", code)
	}
	logs := e.logs.String()
	if strings.Contains(logs, opToken) || strings.Contains(logs, hashToken(opToken, testPepper)) {
		t.Fatalf("audit log carries the token: %s", logs)
	}
	for _, want := range []string{
		`audit: subject="vault:pdbmux:decomm" token_id="tok-1" operation=deactivate certname="web1.example" backend="new" result=ok http_status=200 upstream_status=200`,
		`audit: subject="vault:pdbmux:decomm" token_id="tok-1" operation=deactivate certname="web1.example" backend="new" result=denied http_status=403 upstream_status=0 reason="forbidden: operation not granted"`,
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("audit line %q missing from:\n%s", want, logs)
		}
	}
	rec := do(t, e.h, http.MethodGet, selfMetricsPath, "", "")
	for _, want := range []string{
		`pdbmux_operation_total{operation="deactivate",backend="new",result="denied"} 1`,
		`pdbmux_operation_total{operation="deactivate",backend="new",result="ok"} 1`,
	} {
		if !strings.Contains(rec.Body.String(), want) {
			t.Fatalf("metric %q missing from:\n%s", want, rec.Body.String())
		}
	}
}

func TestCertReloaderPicksUpRotation(t *testing.T) {
	first, second := newTestPKI(t), newTestPKI(t)
	r, err := newCertReloader(first.certFile, first.keyFile)
	if err != nil {
		t.Fatal(err)
	}
	a, _ := r.getClientCertificate(nil)
	for _, pair := range [][2]string{{second.certFile, first.certFile}, {second.keyFile, first.keyFile}} {
		data, _ := os.ReadFile(pair[0])
		if err := os.WriteFile(pair[1], data, 0o600); err != nil {
			t.Fatal(err)
		}
		future := time.Now().Add(time.Minute)
		_ = os.Chtimes(pair[1], future, future)
	}
	b, err := r.getClientCertificate(nil)
	if err != nil || bytes.Equal(a.Certificate[0], b.Certificate[0]) {
		t.Fatalf("certificate not reloaded (err %v)", err)
	}
	_ = os.Remove(first.certFile)
	c, err := r.getClientCertificate(nil)
	if err != nil || !bytes.Equal(b.Certificate[0], c.Certificate[0]) {
		t.Fatalf("last good certificate not kept (err %v)", err)
	}
}

func TestNodeOpUnknownBackendIsDenied(t *testing.T) {
	e := newOpsEnv(t, map[string]string{"web1.example": "2026-01-01T00:00:00Z"}, nil, nil)
	e.grant(allOps(), []string{"old"}, []string{"*.example"})
	unknownCode, unknownBody := e.raw(t, nodeOp("web1.example", opDeactivate)+"?backend=nope")
	ungrantedCode, ungrantedBody := e.raw(t, nodeOp("web1.example", opDeactivate)+"?backend=new")
	if unknownCode != http.StatusForbidden || unknownCode != ungrantedCode ||
		strings.ReplaceAll(unknownBody, `"nope"`, `"new"`) != ungrantedBody {
		t.Fatalf("unknown %d %s; ungranted %d %s", unknownCode, unknownBody, ungrantedCode, ungrantedBody)
	}
	logs := e.logs.String()
	if !strings.Contains(logs, `backend="nope" result=denied http_status=403 upstream_status=0 reason="forbidden: unknown backend"`) {
		t.Fatalf("audit lacks the unknown backend:\n%s", logs)
	}
	if e.new.lookups()+e.old.lookups()+len(e.new.mutations())+len(e.old.mutations()) != 0 {
		t.Fatal("an unknown backend request reached a backend")
	}
	if c := e.srv.opCounts.get(opDeactivate, "", opResultDenied); c != 1 {
		t.Fatalf("unknown backend counted under its own label: %d", c)
	}

	code, _ := e.post(t, nodeOp("WEB1.example", opDeactivate)+"?backend=nope")
	if code != http.StatusForbidden || !strings.Contains(e.logs.String(), fmt.Sprintf("reason=%q", errCertnameInvalid.Error())) {
		t.Fatalf("backend-independent checks did not run first: %d\n%s", code, e.logs.String())
	}
}

// Backends may share a CA, so ca-clean asks every backend who owns the node and
// requires the token to be granted the owner.
func TestNodeOpCACleanOwnerScope(t *testing.T) {
	older, newer := "2026-01-01T00:00:00Z", "2026-05-01T00:00:00Z"
	cases := []struct {
		name               string
		newNodes, oldNodes map[string]string
		granted            []string
		query              string
		newDown            bool
		code               int
		backend            string
	}{
		{"owner ungranted, explicit granted backend", map[string]string{"web1.example": older}, nil, []string{"old"}, "?backend=old", false,
			http.StatusForbidden, "old"},
		{"owner ungranted", map[string]string{"web1.example": older}, nil, []string{"old"}, "", false, http.StatusForbidden, ""},
		{"owner ungranted, stale copy on granted backend", map[string]string{"web1.example": newer}, map[string]string{"web1.example": older},
			[]string{"old"}, "", false, http.StatusForbidden, ""},
		{"owner granted, stale copy on ungranted backend", map[string]string{"web1.example": older}, map[string]string{"web1.example": newer},
			[]string{"old"}, "", false, http.StatusOK, "old"},
		{"held nowhere, explicit backend", nil, nil, []string{"old"}, "?backend=old", false, http.StatusOK, "old"},
		{"held nowhere", nil, nil, []string{"old"}, "", false, http.StatusBadRequest, ""},
		{"owner granted, explicit other backend", map[string]string{"web1.example": older}, nil, []string{"new", "old"}, "?backend=old", false,
			http.StatusOK, "old"},
		{"ungranted backend unreachable", nil, nil, []string{"old"}, "?backend=old", true, http.StatusBadGateway, "old"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newOpsEnv(t, tc.newNodes, tc.oldNodes, func(c *Config) {
				c.Backends[1].PuppetCAURL = c.Backends[0].PuppetCAURL
				if tc.newDown {
					c.Backends[0].URL = "http://127.0.0.1:1"
				}
			})
			e.grant([]string{opCAClean}, tc.granted, []string{"*.example"})
			code, resp := e.post(t, nodeOp("web1.example", opCAClean)+tc.query)
			if code != tc.code || resp.Backend != tc.backend {
				t.Fatalf("%d %+v, want %d backend %q", code, resp, tc.code, tc.backend)
			}
			wantMuts := 0
			if code == http.StatusOK {
				wantMuts = 1
			}
			if n := len(e.new.mutations()) + len(e.old.mutations()); n != wantMuts {
				t.Fatalf("mutations %d, want %d", n, wantMuts)
			}
			if code == http.StatusForbidden {
				if resp.Detail != "forbidden" || !strings.Contains(e.logs.String(), fmt.Sprintf("reason=%q", errOwnerDenied.Error())) {
					t.Fatalf("detail %q\n%s", resp.Detail, e.logs.String())
				}
			}
		})
	}
}

func TestNodeOpDeactivateReplyMustConfirm(t *testing.T) {
	frames := `"clojure.core$fn__1.invoke(core.clj:1)"`
	trace := func(n int) string { return "[" + strings.TrimSuffix(strings.Repeat(frames+",", n), ",") + "]" }
	cases := []struct {
		name   string
		status int
		body   func(e *opsEnv) string
		detail string
	}{
		{"processed with error", http.StatusServiceUnavailable, func(e *opsEnv) string {
			return `{"uuid":"u3","processed":true,"timed_out":false,"error":"java.sql.SQLException: connect ` + e.new.srv.URL +
				` refused","stack_trace":` + trace(2000) + `}`
		}, "command failed on backend"},
		{"reply beyond the read limit", http.StatusServiceUnavailable, func(*opsEnv) string {
			return `{"uuid":"u4","processed":true,"timed_out":false,"error":"boom","stack_trace":` + trace(20000) + `}`
		}, "unreadable command reply"},
		{"not json", http.StatusServiceUnavailable, func(*opsEnv) string { return "<html>at clojure.core</html>" }, "unreadable command reply"},
		{"ok status, not processed", http.StatusOK, func(*opsEnv) string { return `{"uuid":"u5","processed":false,"timed_out":false}` },
			"command not confirmed as processed"},
		{"ok status, empty object", http.StatusOK, func(*opsEnv) string { return `{}` }, "command not confirmed as processed"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newOpsEnv(t, map[string]string{"web1.example": "2026-01-01T00:00:00Z"}, nil, nil)
			e.new.cmdStatus, e.new.cmdBody = tc.status, tc.body(e)
			code, resp := e.post(t, nodeOp("web1.example", opClean))
			if code != http.StatusBadGateway || resp.Status != opResultUpstreamError || len(resp.Steps) != 1 ||
				resp.Steps[0].Status != opResultUpstreamError || resp.Steps[0].UpstreamStatus != tc.status {
				t.Fatalf("%d %+v", code, resp)
			}
			if resp.Steps[0].Detail != tc.detail {
				t.Fatalf("detail %q, want %q", resp.Steps[0].Detail, tc.detail)
			}
			if raw := fmt.Sprintf("%+v", resp); strings.Contains(raw, "clojure") || strings.Contains(raw, "stack_trace") {
				t.Fatalf("stack trace leaked: %s", raw)
			}
			if muts := e.new.mutations(); len(muts) != 1 || muts[0].path != pdbCommandPath {
				t.Fatalf("mutations %+v", muts)
			}
		})
	}
}

// clean deactivates then revokes the certificate, so it is held to the same
// all-backends owner check as ca-clean: a token granted only old must not
// revoke, through a stale copy on old, the live certificate of a node new owns.
func TestNodeOpCleanOwnerScope(t *testing.T) {
	older, newer := "2026-01-01T00:00:00Z", "2026-05-01T00:00:00Z"
	cases := []struct {
		name               string
		newNodes, oldNodes map[string]string
		granted            []string
		query              string
		newDown            bool
		code               int
		backend            string
	}{
		{"owner ungranted, stale copy on granted backend", map[string]string{"web1.example": newer}, map[string]string{"web1.example": older},
			[]string{"old"}, "", false, http.StatusForbidden, ""},
		{"owner ungranted, stale copy on explicit granted backend", map[string]string{"web1.example": newer}, map[string]string{"web1.example": older},
			[]string{"old"}, "?backend=old", false, http.StatusForbidden, "old"},
		{"owner ungranted, held nowhere else", map[string]string{"web1.example": older}, nil, []string{"old"}, "", false, http.StatusForbidden, ""},
		{"owner granted, stale copy on ungranted backend", map[string]string{"web1.example": older}, map[string]string{"web1.example": newer},
			[]string{"old"}, "", false, http.StatusOK, "old"},
		{"owner granted, explicit holder", map[string]string{"web1.example": older}, map[string]string{"web1.example": newer},
			[]string{"new", "old"}, "?backend=new", false, http.StatusOK, "new"},
		{"owner granted, explicit backend without the node", map[string]string{"web1.example": older}, nil,
			[]string{"new", "old"}, "?backend=old", false, http.StatusNotFound, "old"},
		{"held nowhere", nil, nil, []string{"old"}, "", false, http.StatusNotFound, ""},
		{"held nowhere, explicit backend", nil, nil, []string{"old"}, "?backend=old", false, http.StatusNotFound, "old"},
		{"ungranted backend unreachable", nil, map[string]string{"web1.example": newer}, []string{"old"}, "?backend=old", true,
			http.StatusBadGateway, "old"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newOpsEnv(t, tc.newNodes, tc.oldNodes, func(c *Config) {
				c.Backends[1].PuppetCAURL = c.Backends[0].PuppetCAURL
				if tc.newDown {
					c.Backends[0].URL = "http://127.0.0.1:1"
				}
			})
			e.grant([]string{opClean}, tc.granted, []string{"*.example"})
			code, resp := e.post(t, nodeOp("web1.example", opClean)+tc.query)
			if code != tc.code || resp.Backend != tc.backend {
				t.Fatalf("%d %+v, want %d backend %q", code, resp, tc.code, tc.backend)
			}
			pdb := map[string]*fakePDB{"new": e.new, "old": e.old}
			var deacts, cleans int
			for _, f := range pdb {
				for _, m := range f.mutations() {
					switch m.path {
					case pdbCommandPath:
						deacts++
					case caCleanPath:
						cleans++
					}
				}
			}
			if code != http.StatusOK {
				if deacts+cleans != 0 {
					t.Fatalf("refused request mutated: deactivations %d, cleans %d", deacts, cleans)
				}
			} else {
				if deacts != 1 || cleans != 1 {
					t.Fatalf("deactivations %d, cleans %d, want 1/1", deacts, cleans)
				}
				if muts := pdb[tc.backend].mutations(); len(muts) == 0 || muts[0].path != pdbCommandPath {
					t.Fatalf("deactivation not sent to %s: %+v", tc.backend, muts)
				}
			}
			if code == http.StatusForbidden {
				if resp.Detail != "forbidden" || !strings.Contains(e.logs.String(), fmt.Sprintf("reason=%q", errOwnerDenied.Error())) {
					t.Fatalf("detail %q\n%s", resp.Detail, e.logs.String())
				}
			}
		})
	}
}

// When the owner is uncertain — a holder without a report timestamp, or a tie
// for the newest — ca-clean and clean require every holder to be granted.
func TestNodeOpUncertainOwnerNeedsEveryHolder(t *testing.T) {
	older, newer := "2026-01-01T00:00:00Z", "2026-05-01T00:00:00Z"
	cases := []struct {
		name               string
		newNodes, oldNodes map[string]string
		granted            []string
		code               int
	}{
		{"tie, only first granted", map[string]string{"web1.example": newer}, map[string]string{"web1.example": newer}, []string{"new"}, http.StatusForbidden},
		{"tie, only second granted", map[string]string{"web1.example": newer}, map[string]string{"web1.example": newer}, []string{"old"}, http.StatusForbidden},
		{"tie, both granted", map[string]string{"web1.example": newer}, map[string]string{"web1.example": newer}, []string{"new", "old"}, http.StatusOK},
		{"null timestamp, dated holder granted", map[string]string{"web1.example": ""}, map[string]string{"web1.example": older}, []string{"old"}, http.StatusForbidden},
		{"null timestamp holder granted alone", map[string]string{"web1.example": ""}, map[string]string{"web1.example": older}, []string{"new"}, http.StatusForbidden},
		{"null timestamp, both granted", map[string]string{"web1.example": ""}, map[string]string{"web1.example": older}, []string{"new", "old"}, http.StatusOK},
		{"single holder without timestamp", nil, map[string]string{"web1.example": ""}, []string{"old"}, http.StatusOK},
	}
	for _, op := range []string{opCAClean, opClean} {
		for _, tc := range cases {
			t.Run(op+"/"+tc.name, func(t *testing.T) {
				e := newOpsEnv(t, tc.newNodes, tc.oldNodes, func(c *Config) { c.Backends[1].PuppetCAURL = c.Backends[0].PuppetCAURL })
				e.grant([]string{op}, tc.granted, []string{"*.example"})
				code, resp := e.post(t, nodeOp("web1.example", op))
				if code != tc.code {
					t.Fatalf("%d %+v, want %d", code, resp, tc.code)
				}
				if n := len(e.new.mutations()) + len(e.old.mutations()); code != http.StatusOK && n != 0 {
					t.Fatalf("refused request mutated %d times", n)
				}
			})
		}
	}
}

func TestOwnerOf(t *testing.T) {
	res := func(name, ts string) backendResult {
		return backendResult{name: name, records: []record{{Certname: "web1.example", ReportTimestamp: ts}}}
	}
	cases := []struct {
		name     string
		holders  []backendResult
		owner    string
		required []string
	}{
		{"single", []backendResult{res("a", "2026-01-01T00:00:00Z")}, "a", []string{"a"}},
		{"newest wins", []backendResult{res("a", "2026-01-01T00:00:00Z"), res("b", "2026-02-01T00:00:00Z")}, "b", []string{"b"}},
		{"tie", []backendResult{res("a", "2026-02-01T00:00:00Z"), res("b", "2026-02-01T00:00:00Z")}, "a", []string{"a", "b"}},
		{"tie below the newest", []backendResult{res("a", "2026-01-01T00:00:00Z"), res("b", "2026-01-01T00:00:00Z"), res("c", "2026-03-01T00:00:00Z")},
			"c", []string{"c"}},
		{"tie broken by a newer later holder", []backendResult{res("a", "2026-01-01T00:00:00Z"), res("b", "2026-01-01T00:00:00Z"), res("c", "2026-03-01T00:00:00Z"), res("d", "2026-02-01T00:00:00Z")},
			"c", []string{"c"}},
		{"missing timestamp", []backendResult{res("a", ""), res("b", "2026-01-01T00:00:00Z")}, "b", []string{"a", "b"}},
		{"unparsable timestamp", []backendResult{res("a", "2026-01-01T00:00:00Z"), res("b", "yesterday")}, "a", []string{"a", "b"}},
		{"none dated", []backendResult{res("a", ""), res("b", "")}, "a", []string{"a", "b"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			owner, required := ownerOf(tc.holders, "web1.example")
			if owner != tc.owner || strings.Join(required, ",") != strings.Join(tc.required, ",") {
				t.Fatalf("owner %q required %v, want %q %v", owner, required, tc.owner, tc.required)
			}
		})
	}
}

// openvoxdb answers a deactivation it drops as stale processed all the same,
// and reads may come from a lagging replica, so the node is looked up until the
// deactivation shows or the timeout runs out.
func TestNodeOpDeactivationMustApply(t *testing.T) {
	const short = time.Second
	cases := []struct {
		name         string
		report       string
		priorDeact   string
		lag          int
		lookupStatus int
		timeout      time.Duration
		ok           bool
		lookups      int
		stepDetail   string
		cleanDetail  string
	}{
		{"applied", "2026-01-01T00:00:00.000Z", "", 0, 0, 0, true, 1, "command processed " + testCmdUUID, "deactivated and certificate cleaned"},
		{"replica shows it on the 2nd lookup", "2026-01-01T00:00:00.000Z", "", 1, 0, 0, true, 2,
			"command processed " + testCmdUUID, "deactivated and certificate cleaned"},
		{"replica shows it on the 3rd lookup", "2026-01-01T00:00:00.000Z", "", 2, 0, 0, true, 3,
			"command processed " + testCmdUUID, "deactivated and certificate cleaned"},
		{"replica never catches up", "2026-01-01T00:00:00.000Z", "", 1 << 20, 0, short, false, 0,
			"command processed " + testCmdUUID + " but deactivation not confirmed", "deactivation not confirmed; certificate not cleaned"},
		{"pdbmux clock behind the node's last report", "2026-06-01T12:00:00.500Z", "", 0, 0, short, false, 0,
			"command processed " + testCmdUUID + " but deactivation not confirmed", "deactivation not confirmed; certificate not cleaned"},
		{"stale, older deactivation stands", "2026-06-01T12:30:00.000Z", "2026-05-31T12:00:00.000Z", 0, 0, short, false, 0,
			"command processed " + testCmdUUID + " but deactivation not confirmed", "deactivation not confirmed; certificate not cleaned"},
		{"newer deactivation stands", "2026-01-01T00:00:00.000Z", "2026-06-01T13:00:00.000Z", 0, 0, 0, true, 1,
			"command processed " + testCmdUUID, "deactivated and certificate cleaned"},
		{"verification lookup fails", "2026-01-01T00:00:00.000Z", "", 0, http.StatusInternalServerError, short, false, 0,
			"deactivation could not be verified", "deactivate failed; certificate not cleaned"},
	}
	for _, tc := range cases {
		for _, op := range []string{opDeactivate, opClean} {
			t.Run(op+"/"+tc.name, func(t *testing.T) {
				e := newOpsEnv(t, map[string]string{"web1.example": tc.report}, nil, func(c *Config) {
					if tc.timeout != 0 {
						c.Timeout = tc.timeout
					}
				})
				e.new.lagLookups, e.new.lookupStatusAfterCmd = tc.lag, tc.lookupStatus
				if tc.priorDeact != "" {
					e.new.deactivated["web1.example"] = tc.priorDeact
				}
				start := time.Now()
				code, resp := e.post(t, nodeOp("web1.example", op))
				if elapsed := time.Since(start); elapsed > e.srv.cfg.Timeout+time.Second {
					t.Fatalf("took %s with timeout %s", elapsed, e.srv.cfg.Timeout)
				}
				wantCode, wantStatus := http.StatusOK, opResultOK
				if !tc.ok {
					wantCode, wantStatus = http.StatusBadGateway, opResultUpstreamError
				}
				if code != wantCode || resp.Status != wantStatus {
					t.Fatalf("%d %+v", code, resp)
				}
				step, detail := resp.Detail, ""
				if op == opClean {
					step, detail = resp.Steps[0].Detail, resp.Detail
				}
				if step != tc.stepDetail || (op == opClean && detail != tc.cleanDetail) {
					t.Fatalf("detail %q / %q, want %q / %q", step, detail, tc.stepDetail, tc.cleanDetail)
				}
				n := e.new.lookupsAfterCommand()
				if tc.lookups != 0 && n != tc.lookups {
					t.Fatalf("verification lookups %d, want %d", n, tc.lookups)
				}
				if !tc.ok && n < 2 {
					t.Fatalf("gave up after %d lookups", n)
				}
				var cleans int
				for _, m := range e.new.mutations() {
					if m.path == caCleanPath {
						cleans++
					}
				}
				if want := map[bool]int{true: 1, false: 0}[op == opClean && tc.ok]; cleans != want {
					t.Fatalf("certificate cleans %d, want %d", cleans, want)
				}
			})
		}
	}
}

// A lookup the verification deadline cuts short says nothing, so the lookup
// before it decides the outcome.
func TestNodeOpDeactivationLookupCutByDeadline(t *testing.T) {
	cases := []struct {
		name      string
		hangAfter int
		detail    string
	}{
		{"after a lookup that answered", 1, "command processed " + testCmdUUID + " but deactivation not confirmed"},
		{"with no lookup answered", 0, "deactivation could not be verified"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newOpsEnv(t, map[string]string{"web1.example": "2026-01-01T00:00:00.000Z"}, nil, func(c *Config) {
				c.Timeout = time.Second
			})
			e.new.lagLookups, e.new.hang, e.new.hangAfter = 1<<20, true, tc.hangAfter
			code, resp := e.post(t, nodeOp("web1.example", opDeactivate))
			if code != http.StatusBadGateway || resp.Detail != tc.detail {
				t.Fatalf("%d %+v, want detail %q", code, resp, tc.detail)
			}
			if n := e.new.lookupsAfterCommand(); n != tc.hangAfter+1 {
				t.Fatalf("verification lookups %d, want %d", n, tc.hangAfter+1)
			}
		})
	}
}

// Polling stops rather than start a lookup with too little time left to
// answer.
func TestAwaitDeactivationLeavesLookupsTime(t *testing.T) {
	e := newOpsEnv(t, map[string]string{"web1.example": "2026-01-01T00:00:00.000Z"}, nil, nil)
	e.new.cmdSeen, e.new.lagLookups = true, 1<<20
	b := e.srv.cfg.Backends[0]
	budget := verifyFirstDelay + verifyMinBudget/2
	applied, err := e.srv.awaitDeactivation(t.Context(), b, "web1.example", testNow, time.Now().Add(budget))
	if applied || err != nil {
		t.Fatalf("applied %v err %v", applied, err)
	}
	e.new.mu.Lock()
	n := len(e.new.calls)
	e.new.mu.Unlock()
	if n != 1 {
		t.Fatalf("%d lookups with %s left, want 1", n, budget)
	}
}

func TestNodeOpDeactivateTimestampMilliseconds(t *testing.T) {
	e := newOpsEnv(t, map[string]string{"web1.example": "2026-01-01T00:00:00Z"}, nil, nil)
	e.srv.now = func() time.Time { return testNow.Add(123456789 * time.Nanosecond) }
	code, resp := e.post(t, nodeOp("web1.example", opDeactivate))
	if code != http.StatusOK {
		t.Fatalf("%d %+v", code, resp)
	}
	var body map[string]string
	_ = json.Unmarshal(e.new.mutations()[0].body, &body)
	if body["producer_timestamp"] != "2026-06-01T12:00:00.123Z" {
		t.Fatalf("producer_timestamp %q", body["producer_timestamp"])
	}
	if d := e.new.deactivated["web1.example"]; d != "2026-06-01T12:00:00.123Z" {
		t.Fatalf("deactivated %q", d)
	}
}

func TestNodeOpCommandUUIDMustBeUUID(t *testing.T) {
	cases := []struct {
		name, body, detail string
	}{
		{"processed, uuid", `{"uuid":"` + testCmdUUID + `","processed":true,"timed_out":false}`, "command processed " + testCmdUUID},
		{"processed, not a uuid", `{"uuid":"see http://10.0.0.5:8080/x","processed":true,"timed_out":false}`, "command processed"},
		{"timed out, not a uuid", `{"uuid":"<b>x</b>","processed":false,"timed_out":true}`,
			"deactivation queued but not processed within 8s; it may still apply"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newOpsEnv(t, map[string]string{"web1.example": "2026-01-01T00:00:00Z"}, nil, nil)
			e.new.cmdBody = tc.body
			_, resp := e.post(t, nodeOp("web1.example", opDeactivate))
			if resp.Detail != tc.detail {
				t.Fatalf("detail %q, want %q", resp.Detail, tc.detail)
			}
		})
	}
}

func TestNodeOpCommandErrorGoesToLog(t *testing.T) {
	e := newOpsEnv(t, map[string]string{"web1.example": "2026-01-01T00:00:00Z"}, nil, nil)
	e.new.cmdStatus = http.StatusServiceUnavailable
	e.new.cmdBody = `{"uuid":"u","processed":true,"timed_out":false,"error":"org.postgresql.util.PSQLException: Connection to db1.internal:5432 refused"}`
	code, resp := e.post(t, nodeOp("web1.example", opDeactivate))
	if code != http.StatusBadGateway || resp.Detail != "command failed on backend" {
		t.Fatalf("%d %+v", code, resp)
	}
	if !strings.Contains(e.logs.String(), "db1.internal:5432") {
		t.Fatalf("command error not logged:\n%s", e.logs.String())
	}
}

func TestRedactDetailKeepsRunesWhole(t *testing.T) {
	srv := NewServer(authConfig(), log.New(io.Discard, "", 0))
	got := srv.redactDetail(strings.Repeat("€", opDetailLimit))
	if !utf8.ValidString(got) || len(got) > opDetailLimit || len(got) != opDetailLimit/3*3 {
		t.Fatalf("len %d valid %v", len(got), utf8.ValidString(got))
	}
	if short := srv.redactDetail("héllo"); short != "héllo" {
		t.Fatalf("short text changed: %q", short)
	}
}
