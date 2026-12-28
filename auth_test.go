package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
)

const (
	testAdminToken = "admin-secret-token-0123456789abcdef"
	testPepper     = "pepper-for-tests-0123456789abcdef"
)

// testToken is a well-formed token whose body is c repeated.
func testToken(c byte) string {
	return tokenPrefix + strings.Repeat(string(c), tokenLength-len(tokenPrefix)-1) + "A"
}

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

func (f *fakeTokenStore) ListTokens(_ context.Context, prefix string, activeAt time.Time) ([]tokenRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []tokenRecord
	for _, t := range f.byID {
		if !strings.HasPrefix(t.Subject, prefix) {
			continue
		}
		if !activeAt.IsZero() && (t.RevokedAt != nil || !t.ExpiresAt.After(activeAt)) {
			continue
		}
		out = append(out, t)
	}
	return out, f.err
}

func (f *fakeTokenStore) RevokeToken(_ context.Context, id string, at time.Time) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return false, f.err
	}
	if t, ok := f.byID[id]; ok && t.RevokedAt == nil {
		t.RevokedAt = &at
		f.byID[id] = t
		return true, nil
	}
	return false, nil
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
		"certname_patterns": []string{"*.example.com"},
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
			b["certname_patterns"] = []string{"host*.example.com", "**"}
		}, http.StatusBadRequest},
		{"one bad pattern among good with clean", func(b map[string]any) {
			b["certname_patterns"] = []string{"web*.example.com", "*.com"}
		}, http.StatusBadRequest},
		{"bare star without clean", func(b map[string]any) {
			b["operations"] = []string{"deactivate", "delete"}
			b["certname_patterns"] = []string{"*"}
		}, http.StatusCreated},
		{"literal certname with clean", func(b map[string]any) { b["certname_patterns"] = []string{"db1.example.com"} }, http.StatusCreated},
		{"ttl at max", func(b map[string]any) { b["ttl_seconds"] = int64(defaultMaxTokenTTL / time.Second) }, http.StatusCreated},
		{"ttl over max", func(b map[string]any) { b["ttl_seconds"] = int64(defaultMaxTokenTTL/time.Second) + 1 }, http.StatusBadRequest},
		{"ttl overflowing duration", func(b map[string]any) { b["ttl_seconds"] = int64(math.MaxInt64/int64(time.Second)) + 1 }, http.StatusBadRequest},
		{"ttl max int64", func(b map[string]any) { b["ttl_seconds"] = int64(math.MaxInt64) }, http.StatusBadRequest},
		{"zero ttl", func(b map[string]any) { b["ttl_seconds"] = 0 }, http.StatusBadRequest},
		{"negative ttl", func(b map[string]any) { b["ttl_seconds"] = -5 }, http.StatusBadRequest},
		{"min int64 ttl", func(b map[string]any) { b["ttl_seconds"] = int64(math.MinInt64) }, http.StatusBadRequest},
		{"long label", func(b map[string]any) { b["label"] = strings.Repeat("l", maxLabelLength+1) }, http.StatusBadRequest},
		{"label with control char", func(b map[string]any) { b["label"] = "decomm\nforged log line" }, http.StatusBadRequest},
		{"long subject", func(b map[string]any) { b["subject"] = subjectPrefix + strings.Repeat("s", maxSubjectLength) }, http.StatusBadRequest},
		{"subject with control char", func(b map[string]any) { b["subject"] = subjectPrefix + "alice\x00" }, http.StatusBadRequest},
		{"subject with newline", func(b map[string]any) { b["subject"] = subjectPrefix + "alice\nadmin: revoked" }, http.StatusBadRequest},
		{"pattern with NUL", func(b map[string]any) { b["certname_patterns"] = []string{"web\x00.example.com"} }, http.StatusBadRequest},
		{"pattern with space", func(b map[string]any) { b["certname_patterns"] = []string{"web .example.com"} }, http.StatusBadRequest},
		{"pattern with non-ascii", func(b map[string]any) { b["certname_patterns"] = []string{"wéb.example.com"} }, http.StatusBadRequest},
		{"pattern with percent", func(b map[string]any) { b["certname_patterns"] = []string{"web%.example.com"} }, http.StatusBadRequest},
		{"pattern with every allowed metachar", func(b map[string]any) {
			b["operations"] = []string{"deactivate"}
			b["certname_patterns"] = []string{"[!^a-c]?\\x*_.example.com"}
		}, http.StatusCreated},
		{"unknown field", func(b map[string]any) { b["admin"] = true }, http.StatusBadRequest},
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
	for name, trailer := range map[string]string{"second object": " {}", "garbage": "x", "array": "[]"} {
		t.Run("trailing "+name, func(t *testing.T) {
			srv, store := newAuthServer(t, authConfig())
			if rec := do(t, srv.Handler(), http.MethodPost, "/api/admin/tokens", testAdminToken, mintBody(t, nil)+trailer); rec.Code != http.StatusBadRequest {
				t.Fatalf("status %d", rec.Code)
			}
			if len(store.byID) != 0 {
				t.Fatal("rejected mint stored a token")
			}
		})
	}
	t.Run("trailing whitespace", func(t *testing.T) {
		srv, _ := newAuthServer(t, authConfig())
		if rec := do(t, srv.Handler(), http.MethodPost, "/api/admin/tokens", testAdminToken, mintBody(t, nil)+"\n\t "); rec.Code != http.StatusCreated {
			t.Fatalf("status %d", rec.Code)
		}
	})
	for field, value := range map[string]string{"subject": subjectPrefix + "alice\xff", "label": "decomm\xfe"} {
		t.Run("invalid utf-8 "+field, func(t *testing.T) {
			srv, store := newAuthServer(t, authConfig())
			placeholder := "UTF8PLACEHOLDER"
			body := strings.Replace(mintBody(t, func(b map[string]any) { b[field] = placeholder }), placeholder, value, 1)
			if rec := do(t, srv.Handler(), http.MethodPost, "/api/admin/tokens", testAdminToken, body); rec.Code != http.StatusBadRequest {
				t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
			}
			if len(store.byID) != 0 {
				t.Fatal("rejected mint stored a token")
			}
		})
	}
}

func TestCleanText(t *testing.T) {
	for s, want := range map[string]bool{"vault:pdbmux:alice": true, "café": true, "a\xff": false, "a\nb": false, "a\x00": false} {
		if got := cleanText(s); got != want {
			t.Errorf("cleanText(%q) = %v, want %v", s, got, want)
		}
	}
}

func TestMintExpiryNeverShortensTTL(t *testing.T) {
	srv, store := newAuthServer(t, authConfig())
	minted := testNow.Add(700 * time.Millisecond)
	srv.now = func() time.Time { return minted }
	rec := do(t, srv.Handler(), http.MethodPost, "/api/admin/tokens", testAdminToken, mintBody(t, func(b map[string]any) { b["ttl_seconds"] = 1 }))
	if rec.Code != http.StatusCreated {
		t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
	}
	var resp map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	stored := store.byID[resp["id"]]
	if stored.ExpiresAt.Before(minted.Add(time.Second)) {
		t.Fatalf("expires_at %s is less than 1s after mint at %s", stored.ExpiresAt, minted)
	}
	if want := testNow.Add(2 * time.Second); !stored.ExpiresAt.Equal(want) {
		t.Fatalf("expires_at = %s, want %s (rounded up)", stored.ExpiresAt, want)
	}
	if resp["expires_at"] != stored.ExpiresAt.Format(time.RFC3339) {
		t.Fatalf("response expires_at %q != stored %s", resp["expires_at"], stored.ExpiresAt)
	}
	if !stored.CreatedAt.Equal(testNow) {
		t.Fatalf("created_at = %s", stored.CreatedAt)
	}
}

func TestCeilSecond(t *testing.T) {
	for in, want := range map[time.Time]time.Time{
		testNow:                             testNow,
		testNow.Add(time.Nanosecond):        testNow.Add(time.Second),
		testNow.Add(999 * time.Millisecond): testNow.Add(time.Second),
	} {
		if got := ceilSecond(in); !got.Equal(want) {
			t.Errorf("ceilSecond(%s) = %s, want %s", in, got, want)
		}
	}
}

func TestAdminMintStoresOnlyHash(t *testing.T) {
	srv, store := newAuthServer(t, authConfig())
	rec := do(t, srv.Handler(), http.MethodPost, "/api/admin/tokens", testAdminToken, mintBody(t, func(b map[string]any) {
		b["operations"] = []string{"clean", "deactivate", "clean"}
		b["certname_patterns"] = []string{"Web*.Example.com", "web*.example.com"}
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
	if !slices.Equal(stored.CertnamePatterns, []string{"web*.example.com"}) {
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
	var logs strings.Builder
	srv, store := newAuthServer(t, authConfig())
	srv.log = log.New(&logs, "", 0)
	id := uuid.NewString()
	store.put(tokenRecord{ID: id, Subject: "vault:pdbmux:r", ExpiresAt: testNow.Add(time.Hour)})
	for i, want := range []string{"admin: revoked token id=" + id, "admin: revoke no-op id=" + id} {
		logs.Reset()
		if rec := do(t, srv.Handler(), http.MethodDelete, "/api/admin/tokens/"+id, testAdminToken, ""); rec.Code != http.StatusNoContent {
			t.Fatalf("revoke %d: status %d", i, rec.Code)
		}
		if !strings.Contains(logs.String(), want) {
			t.Fatalf("revoke %d log = %q, want %q", i, logs.String(), want)
		}
	}
	if store.byID[id].RevokedAt == nil {
		t.Fatal("token not revoked")
	}
	unknown := uuid.NewString()
	logs.Reset()
	if rec := do(t, srv.Handler(), http.MethodDelete, "/api/admin/tokens/"+unknown, testAdminToken, ""); rec.Code != http.StatusNoContent {
		t.Fatalf("unknown id: status %d", rec.Code)
	}
	if !strings.Contains(logs.String(), "revoke no-op id="+unknown) {
		t.Fatalf("unknown id log = %q", logs.String())
	}
	store.err = errors.New("db down")
	if rec := do(t, srv.Handler(), http.MethodDelete, "/api/admin/tokens/"+id, testAdminToken, ""); rec.Code != http.StatusInternalServerError {
		t.Fatalf("store error: status %d", rec.Code)
	}
	store.err = nil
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
		{opDeactivate, "new", "WEB2.Example", errCertnameInvalid},
		{opDeactivate, "new", " web1.example", errCertnameInvalid},
		{opDeactivate, "new", "web1.example ", errCertnameInvalid},
		{opDeactivate, "new", "web1.example.", errCertnameInvalid},
		{opDeactivate, "new", ".web1.example", errCertnameInvalid},
		{opDeactivate, "new", "-web1.example", errCertnameInvalid},
		{opDeactivate, "new", "web1..example", errCertnameInvalid},
		{opDeactivate, "new", "web1.example%00", errCertnameInvalid},
		{opDeactivate, "new", "web*.example", errCertnameInvalid},
		{opDeactivate, "new", "web_1-a.example", nil},
		{opDelete, "new", "web1.example", errOperationDenied},
		{opDeactivate, "old", "web1.example", errBackendDenied},
		{opDeactivate, "new", "db2.example", errCertnameDenied},
		{opDeactivate, "new", "web1.example.evil", errCertnameDenied},
		{opDeactivate, "new", "", errCertnameUnreadable},
		{opDeactivate, "new", "web/1.example", errCertnameInvalid},
		{opDeactivate, "new", "ca.example", errCertnameDenied},
		{opDeactivate, "new", "puppet01.example", errCertnameDenied},
	}
	for _, tc := range cases {
		t.Run(tc.op+"/"+tc.backend+"/"+tc.certname, func(t *testing.T) {
			got, err := srv.authorize(p, tc.op, tc.backend, tc.certname)
			if !errors.Is(err, tc.want) {
				t.Fatalf("authorize = %v, want %v", err, tc.want)
			}
			if err != nil {
				if !errors.Is(err, errForbidden) {
					t.Fatalf("%v does not map to forbidden", err)
				}
				if got != "" {
					t.Fatalf("denied authorize returned certname %q", got)
				}
				return
			}
			if got != tc.certname {
				t.Fatalf("canonical certname = %q, want %q", got, tc.certname)
			}
		})
	}

	wide := &principal{Operations: []string{opDeactivate}, Backends: []string{"new"}, CertnamePatterns: []string{"*"}}
	if _, err := srv.authorize(wide, opDeactivate, "new", "puppet.example"); !errors.Is(err, errCertnameProtected) {
		t.Fatalf("protected name allowed by wildcard role: %v", err)
	}
	if _, err := srv.authorize(nil, opDeactivate, "new", "web1.example"); !errors.Is(err, errForbidden) {
		t.Fatalf("nil principal: %v", err)
	}
}

func TestAuthorizeProtectedNormalisedByNewServer(t *testing.T) {
	cfg := authConfig()
	cfg.ProtectedCertnames = []string{" Puppet*.Example ", "CA.example"}
	srv, _ := newAuthServer(t, cfg)
	wide := &principal{Operations: []string{opDeactivate}, Backends: []string{"new"}, CertnamePatterns: []string{"*"}}
	for _, name := range []string{"puppet01.example", "ca.example"} {
		if _, err := srv.authorize(wide, opDeactivate, "new", name); !errors.Is(err, errCertnameProtected) {
			t.Fatalf("%s: %v, want protected", name, err)
		}
	}
}

func TestCleanSafePattern(t *testing.T) {
	cases := map[string]bool{
		"*.ci.example.com":   true,
		"*.example.com":      true,
		"web*.example.com":   true,
		"web?.example.com":   true,
		"[a-z]*.example.com": true,
		"db1.example.com":    true,
		"db1":                true,
		"*":                  false,
		"**":                 false,
		"?*":                 false,
		"*?":                 false,
		"*.*":                false,
		"*.*.*":              false,
		"[!.]*":              false,
		"[a-z0-9]*":          false,
		"*.com":              false,
		"*.example":          false,
		"*example.com":       false,
		"*.example.co?":      false,
		"*.example.[a-z]*":   false,
		"*.ex[a]mple.com":    false,
		"*.example.com*":     false,
		"*.*.example.com":    true,
		"*.z.example":        true,
		"*.invalid":          false,
		"*.zz.invalid":       true,
		"*.example..com":     false,
		"*.-example.com":     false,
		"*\\.example.com":    true,
		"web*.example.com\\": false,
	}
	for p, want := range cases {
		if got := cleanSafePattern(p); got != want {
			t.Errorf("cleanSafePattern(%q) = %v, want %v", p, got, want)
		}
	}
}

func TestMintRejectsWidePatternsWithClean(t *testing.T) {
	wide := []string{"*", "**", "?*", "*?", "*.*", "[!.]*", "[a-z0-9]*", "*.com", "*.example"}
	for _, op := range cleanOperations {
		for _, p := range wide {
			srv, store := newAuthServer(t, authConfig())
			body := mintBody(t, func(b map[string]any) {
				b["operations"] = []string{op}
				b["certname_patterns"] = []string{p}
			})
			if rec := do(t, srv.Handler(), http.MethodPost, "/api/admin/tokens", testAdminToken, body); rec.Code != http.StatusBadRequest {
				t.Errorf("%s with %q: status %d, want 400", op, p, rec.Code)
			}
			if len(store.byID) != 0 {
				t.Errorf("%s with %q stored a token", op, p)
			}
		}
	}
}

func TestRequireToken(t *testing.T) {
	live, expired, revoked := testToken('l'), testToken('e'), testToken('r')
	cases := []struct {
		name   string
		bearer string
		want   int
		result string
	}{
		{"missing", "", http.StatusUnauthorized, authMissing},
		{"too short", "pdbm_unknown", http.StatusUnauthorized, authInvalid},
		{"too long", live + "A", http.StatusUnauthorized, authInvalid},
		{"wrong prefix", "pdbx_" + live[len(tokenPrefix):], http.StatusUnauthorized, authInvalid},
		{"not base64url", live[:len(live)-1] + "+", http.StatusUnauthorized, authInvalid},
		{"unknown", testToken('u'), http.StatusUnauthorized, authInvalid},
		{"expired", expired, http.StatusUnauthorized, authExpired},
		{"revoked", revoked, http.StatusUnauthorized, authRevoked},
		{"valid", live, http.StatusOK, authOK},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, store := newAuthServer(t, authConfig())
			revokedAt := testNow.Add(-time.Minute)
			store.put(tokenRecord{ID: "live", Subject: "vault:pdbmux:r", TokenHash: hashToken(live, testPepper),
				Operations: []string{opDeactivate}, Backends: []string{"new"}, CertnamePatterns: []string{"*.example"},
				ExpiresAt: testNow.Add(time.Minute)})
			store.put(tokenRecord{ID: "expired", TokenHash: hashToken(expired, testPepper), ExpiresAt: testNow})
			store.put(tokenRecord{ID: "revoked", TokenHash: hashToken(revoked, testPepper), ExpiresAt: testNow.Add(time.Hour), RevokedAt: &revokedAt})

			var got *principal
			var sawAuthorization bool
			h := srv.requireToken(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				got, _ = principalFrom(r.Context())
				sawAuthorization = r.Header.Get("Authorization") != ""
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
			if sawAuthorization {
				t.Fatal("Authorization header reached the handler")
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
	rec := do(t, srv.Handler(), http.MethodPost, apiV1Prefix+"anything", testToken('x'), "")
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
	for _, m := range []string{http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodGet, http.MethodPost} {
		for _, path := range []string{"/api/admin/tokens", "/api/admin/tokens/" + uuid.NewString(), "/api/admin/", "/api/admin", "/api/admin/other"} {
			if rec := do(t, h, m, path, testAdminToken, ""); rec.Code != http.StatusNotFound {
				t.Errorf("%s %s: status %d, want 404", m, path, rec.Code)
			}
		}
	}
}

func TestSelfMetrics(t *testing.T) {
	srv, _ := newAuthServer(t, authConfig())
	h := srv.Handler()
	do(t, h, http.MethodPost, apiV1Prefix+"x", "", "")
	do(t, h, http.MethodPost, apiV1Prefix+"x", "pdbm_nope", "")
	do(t, h, http.MethodGet, "/api/admin/tokens", "", "")
	do(t, h, http.MethodGet, "/api/admin/tokens", "wrong", "")
	do(t, h, http.MethodGet, "/api/admin/tokens", "wrong", "")
	do(t, h, http.MethodGet, "/api/admin/tokens", testAdminToken, "")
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
		"# TYPE pdbmux_admin_auth_total counter",
		`pdbmux_admin_auth_total{result="missing"} 1`,
		`pdbmux_admin_auth_total{result="invalid"} 2`,
		`pdbmux_admin_auth_total{result="ok"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics missing %q:\n%s", want, body)
		}
	}
}

func TestAdminMintResponseAndAudit(t *testing.T) {
	var logs strings.Builder
	srv, _ := newAuthServer(t, authConfig())
	srv.log = log.New(&logs, "", 0)
	rec := do(t, srv.Handler(), http.MethodPost, "/api/admin/tokens", testAdminToken, mintBody(t, nil))
	if rec.Code != http.StatusCreated {
		t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", cc)
	}
	var resp map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	out := logs.String()
	for _, want := range []string{"minted token", "id=" + resp["id"], "vault:pdbmux:decomm:alice", "[clean deactivate]", "[new]", "*.example.com", resp["expires_at"]} {
		if !strings.Contains(out, want) {
			t.Fatalf("mint log missing %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, resp["token"]) || strings.Contains(out, resp["token"][len(tokenPrefix):]) {
		t.Fatal("mint log leaks the plaintext token")
	}

	logs.Reset()
	if rec := do(t, srv.Handler(), http.MethodDelete, "/api/admin/tokens/"+resp["id"], testAdminToken, ""); rec.Code != http.StatusNoContent {
		t.Fatalf("revoke status %d", rec.Code)
	}
	if !strings.Contains(logs.String(), "revoked token id="+resp["id"]) {
		t.Fatalf("revoke not logged:\n%s", logs.String())
	}
}

func TestAdminListLastUsedFormat(t *testing.T) {
	srv, store := newAuthServer(t, authConfig())
	used := time.Date(2026, 6, 1, 22, 30, 0, 0, time.FixedZone("AEST", 10*3600))
	store.put(tokenRecord{ID: "used", Subject: "vault:pdbmux:a", CreatedAt: testNow, ExpiresAt: testNow.Add(time.Hour), LastUsedAt: &used})
	store.put(tokenRecord{ID: "fresh", Subject: "vault:pdbmux:b", CreatedAt: testNow, ExpiresAt: testNow.Add(time.Hour)})
	rec := do(t, srv.Handler(), http.MethodGet, "/api/admin/tokens", testAdminToken, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d", rec.Code)
	}
	var resp struct {
		Tokens []map[string]any `json:"tokens"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	got := map[string]any{}
	for _, tok := range resp.Tokens {
		got[tok["id"].(string)] = tok["last_used_at"]
	}
	if got["used"] != "2026-06-01T12:30:00Z" {
		t.Fatalf("last_used_at = %v, want UTC RFC3339", got["used"])
	}
	if v, ok := got["fresh"]; !ok || v != nil {
		t.Fatalf("unused last_used_at = %v (present %v), want null", v, ok)
	}
}

func TestAdminListActiveFilterAndLimit(t *testing.T) {
	srv, store := newAuthServer(t, authConfig())
	revokedAt := testNow.Add(-time.Minute)
	store.put(tokenRecord{ID: "live", Subject: "vault:pdbmux:a", CreatedAt: testNow, ExpiresAt: testNow.Add(time.Hour)})
	store.put(tokenRecord{ID: "expired", Subject: "vault:pdbmux:a", CreatedAt: testNow, ExpiresAt: testNow})
	store.put(tokenRecord{ID: "revoked", Subject: "vault:pdbmux:a", CreatedAt: testNow, ExpiresAt: testNow.Add(time.Hour), RevokedAt: &revokedAt})
	ids := func(target string) []string {
		t.Helper()
		rec := do(t, srv.Handler(), http.MethodGet, target, testAdminToken, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: status %d", target, rec.Code)
		}
		var resp struct {
			Tokens []map[string]any `json:"tokens"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, tok := range resp.Tokens {
			out = append(out, tok["id"].(string))
		}
		slices.Sort(out)
		return out
	}
	all := []string{"expired", "live", "revoked"}
	for target, want := range map[string][]string{
		"/api/admin/tokens":              all,
		"/api/admin/tokens?active=false": all,
		"/api/admin/tokens?active=true":  {"live"},
		"/api/admin/tokens?active=1":     {"live"},
	} {
		if got := ids(target); !slices.Equal(got, want) {
			t.Errorf("%s = %v, want %v", target, got, want)
		}
	}
	if rec := do(t, srv.Handler(), http.MethodGet, "/api/admin/tokens?active=maybe", testAdminToken, ""); rec.Code != http.StatusBadRequest {
		t.Fatalf("bad active: status %d", rec.Code)
	}
	if maxListTokens != 1000 {
		t.Fatalf("maxListTokens = %d", maxListTokens)
	}
}

func TestDenyForbiddenUniform(t *testing.T) {
	var logs strings.Builder
	srv, _ := newAuthServer(t, authConfig())
	srv.log = log.New(&logs, "", 0)
	wide := &principal{ID: "tok", Operations: []string{opDeactivate}, Backends: []string{"new"}, CertnamePatterns: []string{"web*.example", "ca.example"}}
	attempts := []struct{ op, backend, certname string }{
		{opDeactivate, "new", "ca.example"},
		{opDeactivate, "new", "puppet01.example"},
		{opDelete, "new", "web1.example"},
		{opDeactivate, "old", "web1.example"},
		{opDeactivate, "new", "WEB1.example"},
		{opDeactivate, "new", ""},
	}
	var bodies []string
	for _, a := range attempts {
		_, err := srv.authorize(wide, a.op, a.backend, a.certname)
		if err == nil {
			t.Fatalf("%+v allowed", a)
		}
		rec := httptest.NewRecorder()
		srv.denyForbidden(rec, wide, a.op, a.backend, a.certname, err)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("%+v: status %d", a, rec.Code)
		}
		bodies = append(bodies, rec.Body.String())
	}
	for _, b := range bodies {
		if b != bodies[0] || strings.TrimSpace(b) != forbiddenMessage {
			t.Fatalf("denial bodies differ: %q", bodies)
		}
	}
	out := logs.String()
	for _, want := range []string{errCertnameProtected.Error(), errCertnameDenied.Error(), errOperationDenied.Error(), errBackendDenied.Error(), "token tok"} {
		if !strings.Contains(out, want) {
			t.Errorf("denial log missing %q:\n%s", want, out)
		}
	}
}

func TestTouchTokenSkipsRecentlyTouched(t *testing.T) {
	srv, store := newAuthServer(t, authConfig())
	clock := testNow
	srv.now = func() time.Time { return clock }
	expectTouch := func(want bool) {
		t.Helper()
		srv.touchToken("id")
		srv.waitTouches()
		select {
		case <-store.touched:
			if !want {
				t.Fatal("touch ran within touchInterval")
			}
		default:
			if want {
				t.Fatal("touch did not run")
			}
		}
	}
	expectTouch(true)
	clock = clock.Add(30 * time.Second)
	expectTouch(false)
	if len(srv.touchSlots) != 0 {
		t.Fatal("skipped touch held a slot")
	}
	clock = testNow.Add(touchInterval)
	expectTouch(true)
}

func TestTouchTokenFailureRetries(t *testing.T) {
	srv, _ := newAuthServer(t, authConfig())
	failing := &failingTouchStore{fakeTokenStore: newFakeTokenStore()}
	srv.tokens = failing
	srv.touchToken("id")
	srv.waitTouches()
	srv.touchToken("id")
	srv.waitTouches()
	if failing.calls.Load() != 2 {
		t.Fatalf("touch calls = %d, want a retry after failure", failing.calls.Load())
	}
}

type failingTouchStore struct {
	*fakeTokenStore
	calls atomic.Int32
}

func (f *failingTouchStore) TouchToken(context.Context, string, time.Time) error {
	f.calls.Add(1)
	return errors.New("db down")
}

func TestTouchTokenTrackingSwept(t *testing.T) {
	srv, store := newAuthServer(t, authConfig())
	for i := range maxTrackedTouches {
		srv.lastTouch[strconv.Itoa(i)] = testNow.Add(-touchInterval)
	}
	srv.touchToken("new")
	srv.waitTouches()
	<-store.touched
	if len(srv.lastTouch) != 1 {
		t.Fatalf("lastTouch holds %d entries, want stale ones swept", len(srv.lastTouch))
	}
}

func TestTouchTokenBounded(t *testing.T) {
	srv, store := newAuthServer(t, authConfig())
	for range cap(srv.touchSlots) {
		srv.touchSlots <- struct{}{}
	}
	srv.touchToken("dropped")
	select {
	case id := <-store.touched:
		t.Fatalf("touch %q ran with every slot busy", id)
	case <-time.After(50 * time.Millisecond):
	}
	<-srv.touchSlots
	srv.touchToken("ran")
	select {
	case id := <-store.touched:
		if id != "ran" {
			t.Fatalf("touched %q", id)
		}
	case <-time.After(time.Second):
		t.Fatal("touch did not run with a free slot")
	}
}

func TestWellFormedToken(t *testing.T) {
	tok, err := generateToken()
	if err != nil {
		t.Fatal(err)
	}
	if len(tok) != tokenLength || !wellFormedToken(tok) {
		t.Fatalf("minted token %q (len %d) is not well formed (want len %d)", tok, len(tok), tokenLength)
	}
	for _, bad := range []string{"", tokenPrefix, tok[:len(tok)-1], tok + "A", "x" + tok[1:], tok[:10] + "!" + tok[11:]} {
		if wellFormedToken(bad) {
			t.Errorf("wellFormedToken(%q) = true", bad)
		}
	}
}
