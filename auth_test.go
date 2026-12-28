package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

const (
	testAdminToken = "admin-secret-token"
	testPepper     = "pepper-for-tests"
)

var testNow = time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

type fakeTokenStore struct {
	mu      sync.Mutex
	byID    map[string]tokenRecord
	err     error
	touched chan string
}

func newFakeTokenStore() *fakeTokenStore {
	return &fakeTokenStore{byID: map[string]tokenRecord{}, touched: make(chan string, 16)}
}

func (f *fakeTokenStore) CreateToken(_ context.Context, t tokenRecord) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	f.byID[t.ID] = t
	return nil
}

func (f *fakeTokenStore) FindTokenByHash(_ context.Context, hash string) (tokenRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return tokenRecord{}, f.err
	}
	for _, t := range f.byID {
		if t.TokenHash == hash {
			return t, nil
		}
	}
	return tokenRecord{}, errTokenNotFound
}

func (f *fakeTokenStore) ListTokens(_ context.Context, prefix string) ([]tokenRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []tokenRecord
	for _, t := range f.byID {
		if strings.HasPrefix(t.Subject, prefix) {
			out = append(out, t)
		}
	}
	return out, f.err
}

func (f *fakeTokenStore) RevokeToken(_ context.Context, id string, at time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if t, ok := f.byID[id]; ok && t.RevokedAt == nil {
		t.RevokedAt = &at
		f.byID[id] = t
	}
	return f.err
}

func (f *fakeTokenStore) TouchToken(_ context.Context, id string, _ time.Time) error {
	f.touched <- id
	return nil
}

func (f *fakeTokenStore) PurgeExpiredTokens(context.Context, time.Time) (int64, error) {
	return 0, nil
}

func (f *fakeTokenStore) put(t tokenRecord) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.byID[t.ID] = t
}

func authConfig() Config {
	cfg := DefaultConfig()
	cfg.HealthProbe = false
	cfg.Backends = []Backend{{Name: "new", URL: "http://pdb-new.example"}, {Name: "old", URL: "http://pdb-old.example"}}
	cfg.DatabaseURL = "postgres://unused"
	cfg.AdminToken = testAdminToken
	cfg.TokenPepper = testPepper
	cfg.ProtectedCertnames = []string{"puppet*.example", "ca.example"}
	return cfg
}

func newAuthServer(t *testing.T, cfg Config) (*Server, *fakeTokenStore) {
	t.Helper()
	srv := NewServer(cfg, log.New(io.Discard, "", 0))
	srv.now = func() time.Time { return testNow }
	store := newFakeTokenStore()
	if cfg.authEnabled() {
		srv.tokens = store
	}
	return srv, store
}

func do(t *testing.T, h http.Handler, method, target, bearer, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestGenerateToken(t *testing.T) {
	a, err := generateToken()
	if err != nil {
		t.Fatal(err)
	}
	b, _ := generateToken()
	if a == b {
		t.Fatal("two tokens are identical")
	}
	raw, ok := strings.CutPrefix(a, tokenPrefix)
	if !ok {
		t.Fatalf("token %q lacks prefix %q", a, tokenPrefix)
	}
	decoded, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil || len(decoded) != tokenEntropyBytes {
		t.Fatalf("token body: %d bytes, err %v", len(decoded), err)
	}
}

func TestHashToken(t *testing.T) {
	// HMAC-SHA256("pdbm_x", "pepper") computed independently.
	const want = "2134c2c5d94e9e753de41e3581c5363a779e343d9d3a672e903b0f9ec8955012"
	if got := hashToken("pdbm_x", "pepper"); got != want {
		t.Fatalf("hashToken = %s, want %s", got, want)
	}
	if hashToken("pdbm_x", "other") == want {
		t.Fatal("pepper does not change the digest")
	}
	if strings.Contains(hashToken("pdbm_x", "pepper"), "pdbm_x") {
		t.Fatal("digest leaks plaintext")
	}
}

func TestAdminAuth(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*Config)
		auth   string
		want   int
	}{
		{"no database", func(c *Config) { c.DatabaseURL = ""; c.AdminToken = "" }, testAdminToken, http.StatusNotFound},
		{"admin token unset", func(c *Config) { c.AdminToken = "" }, testAdminToken, http.StatusNotFound},
		{"missing header", nil, "", http.StatusUnauthorized},
		{"wrong scheme", nil, "Basic " + testAdminToken, http.StatusUnauthorized},
		{"wrong token same length", nil, "Bearer " + strings.Repeat("x", len(testAdminToken)), http.StatusUnauthorized},
		{"prefix of token", nil, "Bearer " + testAdminToken[:5], http.StatusUnauthorized},
		{"token with suffix", nil, "Bearer " + testAdminToken + "x", http.StatusUnauthorized},
		{"ok", nil, "Bearer " + testAdminToken, http.StatusOK},
		{"ok lowercase scheme", nil, "bearer " + testAdminToken, http.StatusOK},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := authConfig()
			if tc.mutate != nil {
				tc.mutate(&cfg)
			}
			srv, _ := newAuthServer(t, cfg)
			var sawForwarded bool
			h := srv.adminAuth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				sawForwarded = r.Header.Get("X-Forwarded-User") != "" || r.Header.Get("X-Auth-Request-Email") != ""
			}))
			req := httptest.NewRequest(http.MethodGet, "/api/admin/tokens", nil)
			req.Header.Set("X-Forwarded-User", "mallory")
			req.Header.Set("X-Auth-Request-Email", "mallory@example")
			if tc.auth != "" {
				req.Header.Set("Authorization", tc.auth)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("status %d, want %d", rec.Code, tc.want)
			}
			if sawForwarded {
				t.Fatal("forwarded identity headers reached the handler")
			}
		})
	}
}

func validMintBody() map[string]any {
	return map[string]any{
		"subject":           "vault:pdbmux:decomm:alice",
		"operations":        []string{"deactivate", "clean"},
		"backends":          []string{"new"},
		"certname_patterns": []string{"*.example"},
		"label":             "decomm run",
		"ttl_seconds":       900,
	}
}

func mintBody(t *testing.T, mutate func(map[string]any)) string {
	t.Helper()
	b := validMintBody()
	if mutate != nil {
		mutate(b)
	}
	out, err := json.Marshal(b)
	if err != nil {
		t.Fatal(err)
	}
	return string(out)
}

func TestAdminMintValidation(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(map[string]any)
		want   int
	}{
		{"valid", nil, http.StatusCreated},
		{"subject without namespace", func(b map[string]any) { b["subject"] = "alice" }, http.StatusBadRequest},
		{"subject other namespace", func(b map[string]any) { b["subject"] = "vault:arrstack:alice" }, http.StatusBadRequest},
		{"subject bare prefix", func(b map[string]any) { b["subject"] = "vault:pdbmux:" }, http.StatusBadRequest},
		{"no operations", func(b map[string]any) { b["operations"] = []string{} }, http.StatusBadRequest},
		{"unknown operation", func(b map[string]any) { b["operations"] = []string{"deactivate", "purge"} }, http.StatusBadRequest},
		{"no backends", func(b map[string]any) { delete(b, "backends") }, http.StatusBadRequest},
		{"unknown backend", func(b map[string]any) { b["backends"] = []string{"new", "nope"} }, http.StatusBadRequest},
		{"no patterns", func(b map[string]any) { b["certname_patterns"] = []string{} }, http.StatusBadRequest},
		{"empty pattern", func(b map[string]any) { b["certname_patterns"] = []string{""} }, http.StatusBadRequest},
		{"malformed pattern", func(b map[string]any) { b["certname_patterns"] = []string{"[a-"} }, http.StatusBadRequest},
		{"pattern with slash", func(b map[string]any) { b["certname_patterns"] = []string{"a/*"} }, http.StatusBadRequest},
		{"bare star with clean", func(b map[string]any) { b["certname_patterns"] = []string{"*"} }, http.StatusBadRequest},
		{"double star with ca-clean", func(b map[string]any) {
			b["operations"] = []string{"ca-clean"}
			b["certname_patterns"] = []string{"host*.example", "**"}
		}, http.StatusBadRequest},
		{"bare star without clean", func(b map[string]any) {
			b["operations"] = []string{"deactivate", "delete"}
			b["certname_patterns"] = []string{"*"}
		}, http.StatusCreated},
		{"zero ttl", func(b map[string]any) { b["ttl_seconds"] = 0 }, http.StatusBadRequest},
		{"negative ttl", func(b map[string]any) { b["ttl_seconds"] = -5 }, http.StatusBadRequest},
		{"long label", func(b map[string]any) { b["label"] = strings.Repeat("l", maxLabelLength+1) }, http.StatusBadRequest},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, store := newAuthServer(t, authConfig())
			rec := do(t, srv.Handler(), http.MethodPost, "/api/admin/tokens", testAdminToken, mintBody(t, tc.mutate))
			if rec.Code != tc.want {
				t.Fatalf("status %d (%s), want %d", rec.Code, strings.TrimSpace(rec.Body.String()), tc.want)
			}
			if tc.want != http.StatusCreated && len(store.byID) != 0 {
				t.Fatal("rejected mint stored a token")
			}
		})
	}
	t.Run("malformed json", func(t *testing.T) {
		srv, _ := newAuthServer(t, authConfig())
		if rec := do(t, srv.Handler(), http.MethodPost, "/api/admin/tokens", testAdminToken, "{"); rec.Code != http.StatusBadRequest {
			t.Fatalf("status %d", rec.Code)
		}
	})
}

func TestAdminMintStoresOnlyHash(t *testing.T) {
	srv, store := newAuthServer(t, authConfig())
	rec := do(t, srv.Handler(), http.MethodPost, "/api/admin/tokens", testAdminToken, mintBody(t, func(b map[string]any) {
		b["operations"] = []string{"clean", "deactivate", "clean"}
		b["certname_patterns"] = []string{"Web*.Example", "web*.example"}
	}))
	if rec.Code != http.StatusCreated {
		t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp) != 3 {
		t.Fatalf("response keys = %v, want id, token, expires_at", resp)
	}
	id, _ := resp["id"].(string)
	if _, err := uuid.Parse(id); err != nil {
		t.Fatalf("id %q is not a uuid", id)
	}
	plaintext, _ := resp["token"].(string)
	if !strings.HasPrefix(plaintext, tokenPrefix) {
		t.Fatalf("token %q lacks prefix", plaintext)
	}
	if resp["expires_at"] != testNow.Add(900*time.Second).Format(time.RFC3339) {
		t.Fatalf("expires_at = %v", resp["expires_at"])
	}
	stored := store.byID[id]
	if stored.TokenHash != hashToken(plaintext, testPepper) {
		t.Fatal("stored hash does not match HMAC of the plaintext")
	}
	if !slices.Equal(stored.Operations, []string{"clean", "deactivate"}) {
		t.Fatalf("operations = %v", stored.Operations)
	}
	if !slices.Equal(stored.CertnamePatterns, []string{"web*.example"}) {
		t.Fatalf("patterns = %v", stored.CertnamePatterns)
	}

	list := do(t, srv.Handler(), http.MethodGet, "/api/admin/tokens", testAdminToken, "")
	if list.Code != http.StatusOK {
		t.Fatalf("list status %d", list.Code)
	}
	if strings.Contains(list.Body.String(), plaintext) || strings.Contains(list.Body.String(), stored.TokenHash) {
		t.Fatal("list leaks the token or its hash")
	}
	if !strings.Contains(list.Body.String(), id) {
		t.Fatal("list is missing the minted token")
	}
}

func TestAdminMintStoreError(t *testing.T) {
	srv, store := newAuthServer(t, authConfig())
	store.err = errors.New("db down")
	if rec := do(t, srv.Handler(), http.MethodPost, "/api/admin/tokens", testAdminToken, mintBody(t, nil)); rec.Code != http.StatusInternalServerError {
		t.Fatalf("status %d", rec.Code)
	}
}

func TestAdminRevoke(t *testing.T) {
	srv, store := newAuthServer(t, authConfig())
	id := uuid.NewString()
	store.put(tokenRecord{ID: id, Subject: "vault:pdbmux:r", ExpiresAt: testNow.Add(time.Hour)})
	for i := range 2 {
		if rec := do(t, srv.Handler(), http.MethodDelete, "/api/admin/tokens/"+id, testAdminToken, ""); rec.Code != http.StatusNoContent {
			t.Fatalf("revoke %d: status %d", i, rec.Code)
		}
	}
	if store.byID[id].RevokedAt == nil {
		t.Fatal("token not revoked")
	}
	if rec := do(t, srv.Handler(), http.MethodDelete, "/api/admin/tokens/"+uuid.NewString(), testAdminToken, ""); rec.Code != http.StatusNoContent {
		t.Fatalf("unknown id: status %d", rec.Code)
	}
	if rec := do(t, srv.Handler(), http.MethodDelete, "/api/admin/tokens/not-a-uuid", testAdminToken, ""); rec.Code != http.StatusBadRequest {
		t.Fatalf("malformed id: status %d", rec.Code)
	}
	if rec := do(t, srv.Handler(), http.MethodDelete, "/api/admin/tokens/"+id, "", ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("no auth: status %d", rec.Code)
	}
}

func TestAuthorize(t *testing.T) {
	srv, _ := newAuthServer(t, authConfig())
	p := &principal{
		Operations:       []string{opDeactivate, opClean},
		Backends:         []string{"new"},
		CertnamePatterns: []string{"web*.example", "db1.example"},
	}
	cases := []struct {
		op, backend, certname string
		want                  error
	}{
		{opDeactivate, "new", "web1.example", nil},
		{opClean, "new", "db1.example", nil},
		{opDeactivate, "new", "WEB2.Example", nil},
		{opDelete, "new", "web1.example", errOperationDenied},
		{opDeactivate, "old", "web1.example", errBackendDenied},
		{opDeactivate, "new", "db2.example", errCertnameDenied},
		{opDeactivate, "new", "web1.example.evil", errCertnameDenied},
		{opDeactivate, "new", "", errCertnameUnreadable},
		{opDeactivate, "new", "web/1.example", errCertnameUnreadable},
		{opDeactivate, "new", "ca.example", errCertnameProtected},
		{opDeactivate, "new", "puppet01.example", errCertnameProtected},
	}
	for _, tc := range cases {
		t.Run(tc.op+"/"+tc.backend+"/"+tc.certname, func(t *testing.T) {
			err := srv.authorize(p, tc.op, tc.backend, tc.certname)
			if !errors.Is(err, tc.want) {
				t.Fatalf("authorize = %v, want %v", err, tc.want)
			}
			if err != nil && !errors.Is(err, errForbidden) {
				t.Fatalf("%v does not map to forbidden", err)
			}
		})
	}

	wide := &principal{Operations: []string{opDeactivate}, Backends: []string{"new"}, CertnamePatterns: []string{"*"}}
	if err := srv.authorize(wide, opDeactivate, "new", "puppet.example"); !errors.Is(err, errCertnameProtected) {
		t.Fatalf("protected name allowed by wildcard role: %v", err)
	}
	if err := srv.authorize(nil, opDeactivate, "new", "web1.example"); !errors.Is(err, errForbidden) {
		t.Fatalf("nil principal: %v", err)
	}
}

func TestRequireToken(t *testing.T) {
	const live = "pdbm_live"
	cases := []struct {
		name   string
		bearer string
		want   int
		result string
	}{
		{"missing", "", http.StatusUnauthorized, authMissing},
		{"unknown", "pdbm_unknown", http.StatusUnauthorized, authInvalid},
		{"expired", "pdbm_expired", http.StatusUnauthorized, authExpired},
		{"revoked", "pdbm_revoked", http.StatusUnauthorized, authRevoked},
		{"valid", live, http.StatusOK, authOK},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, store := newAuthServer(t, authConfig())
			revokedAt := testNow.Add(-time.Minute)
			store.put(tokenRecord{ID: "live", Subject: "vault:pdbmux:r", TokenHash: hashToken(live, testPepper),
				Operations: []string{opDeactivate}, Backends: []string{"new"}, CertnamePatterns: []string{"*.example"},
				ExpiresAt: testNow.Add(time.Minute)})
			store.put(tokenRecord{ID: "expired", TokenHash: hashToken("pdbm_expired", testPepper), ExpiresAt: testNow})
			store.put(tokenRecord{ID: "revoked", TokenHash: hashToken("pdbm_revoked", testPepper), ExpiresAt: testNow.Add(time.Hour), RevokedAt: &revokedAt})

			var got *principal
			h := srv.requireToken(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				got, _ = principalFrom(r.Context())
			}))
			rec := do(t, h, http.MethodPost, apiV1Prefix+"nodes/x", tc.bearer, "")
			if rec.Code != tc.want {
				t.Fatalf("status %d, want %d", rec.Code, tc.want)
			}
			if c := srv.authCounts.get(tc.result); c != 1 {
				t.Fatalf("pdbmux_auth_total{result=%q} = %d, want 1", tc.result, c)
			}
			if tc.want == http.StatusUnauthorized {
				if rec.Header().Get("WWW-Authenticate") == "" {
					t.Fatal("401 without WWW-Authenticate")
				}
				if got != nil {
					t.Fatal("handler ran for a rejected token")
				}
				return
			}
			if got == nil || got.ID != "live" || got.Subject != "vault:pdbmux:r" || !slices.Equal(got.Operations, []string{opDeactivate}) {
				t.Fatalf("principal = %+v", got)
			}
			select {
			case id := <-store.touched:
				if id != "live" {
					t.Fatalf("touched %q", id)
				}
			case <-time.After(time.Second):
				t.Fatal("last_used not recorded")
			}
		})
	}
}

func TestRequireTokenStoreError(t *testing.T) {
	srv, store := newAuthServer(t, authConfig())
	store.err = errors.New("db down")
	rec := do(t, srv.Handler(), http.MethodPost, apiV1Prefix+"anything", "pdbm_x", "")
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status %d", rec.Code)
	}
	if srv.authCounts.get(authError) != 1 {
		t.Fatal("store error not counted")
	}
}

func TestAuthDisabledByDefault(t *testing.T) {
	cfg := authConfig()
	cfg.DatabaseURL, cfg.AdminToken = "", ""
	srv, _ := newAuthServer(t, cfg)
	h := srv.Handler()
	if rec := do(t, h, http.MethodPost, "/api/admin/tokens", testAdminToken, mintBody(t, nil)); rec.Code != http.StatusNotFound {
		t.Fatalf("admin mint: status %d", rec.Code)
	}
	if rec := do(t, h, http.MethodGet, "/api/admin/tokens", testAdminToken, ""); rec.Code != http.StatusNotFound {
		t.Fatalf("admin list: status %d", rec.Code)
	}
	if rec := do(t, h, http.MethodPost, apiV1Prefix+"nodes/x/deactivate", "pdbm_x", ""); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("v1: status %d", rec.Code)
	}
}

func TestSelfMetrics(t *testing.T) {
	srv, _ := newAuthServer(t, authConfig())
	h := srv.Handler()
	do(t, h, http.MethodPost, apiV1Prefix+"x", "", "")
	do(t, h, http.MethodPost, apiV1Prefix+"x", "pdbm_nope", "")
	rec := do(t, h, http.MethodGet, selfMetricsPath, "", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"# TYPE pdbmux_auth_total counter",
		`pdbmux_auth_total{result="missing"} 1`,
		`pdbmux_auth_total{result="invalid"} 1`,
		`pdbmux_auth_total{result="ok"} 0`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics missing %q:\n%s", want, body)
		}
	}
}
