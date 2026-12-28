package main

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"path"
	"regexp"
	"slices"
	"strings"
	"time"
)

const (
	tokenPrefix       = "pdbm_"
	tokenEntropyBytes = 32

	opDeactivate = "deactivate"
	opDelete     = "delete"
	opCAClean    = "ca-clean"
	opClean      = "clean"

	apiV1Prefix = "/pdbmux/v1/"
	adminPrefix = "/api/admin/"

	maxConcurrentTouches = 4
	touchInterval        = time.Minute
	// maxTrackedTouches is the lastTouch size past which stale entries are swept.
	maxTrackedTouches = 4096
)

// tokenLength is the exact length of every token generateToken mints.
var tokenLength = len(tokenPrefix) + base64.RawURLEncoding.EncodedLen(tokenEntropyBytes)

// certnameRE is the lowercase DNS-ish shape Puppet certnames take.
var certnameRE = regexp.MustCompile(`^[a-z0-9]([a-z0-9._-]*[a-z0-9])?$`)

var knownOperations = map[string]bool{opDeactivate: true, opDelete: true, opCAClean: true, opClean: true}

// cleanOperations remove the node's certificate, so a role holding one must be
// scoped to something narrower than every certname.
var cleanOperations = []string{opCAClean, opClean}

func generateToken() (string, error) {
	buf := make([]byte, tokenEntropyBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("generate token: %w", err)
	}
	return tokenPrefix + base64.RawURLEncoding.EncodeToString(buf), nil
}

func hashToken(plaintext, pepper string) string {
	mac := hmac.New(sha256.New, []byte(pepper))
	mac.Write([]byte(plaintext))
	return hex.EncodeToString(mac.Sum(nil))
}

type principal struct {
	ID               string
	Subject          string
	Operations       []string
	Backends         []string
	CertnamePatterns []string
	ExpiresAt        time.Time
}

var (
	errForbidden          = errors.New("forbidden")
	errOperationDenied    = fmt.Errorf("%w: operation not granted", errForbidden)
	errBackendDenied      = fmt.Errorf("%w: backend not granted", errForbidden)
	errCertnameDenied     = fmt.Errorf("%w: certname not granted", errForbidden)
	errCertnameProtected  = fmt.Errorf("%w: certname is protected", errForbidden)
	errCertnameUnreadable = fmt.Errorf("%w: certname required", errForbidden)
	errCertnameInvalid    = fmt.Errorf("%w: certname is not a valid certname", errForbidden)
	errBackendUnknown     = fmt.Errorf("%w: unknown backend", errForbidden)
	errOwnerDenied        = fmt.Errorf("%w: node owned by a backend not granted", errForbidden)
)

// validCertname reports whether name is already in canonical form; callers
// reject anything else rather than normalising it.
func validCertname(name string) bool {
	return certnameRE.MatchString(name) && !strings.Contains(name, "..")
}

// wellFormedToken is a cheap shape check so garbage never reaches the store.
func wellFormedToken(tok string) bool {
	if len(tok) != tokenLength || !strings.HasPrefix(tok, tokenPrefix) {
		return false
	}
	_, err := base64.RawURLEncoding.DecodeString(tok[len(tokenPrefix):])
	return err == nil
}

// matchAny reports whether name matches one of the path.Match globs; a
// malformed pattern never matches.
func matchAny(patterns []string, name string) bool {
	for _, p := range patterns {
		if ok, err := path.Match(p, name); err == nil && ok {
			return true
		}
	}
	return false
}

// authorize decides whether p may run op against certname on backend and
// returns the canonical certname to act on. A certname not already in
// canonical form is rejected, never rewritten. Every error wraps errForbidden;
// the protected check runs last so it only fires for a name the token's scope
// would otherwise reach, and denyForbidden gives every denial the same body.
func (s *Server) authorize(p *principal, op, backend, certname string) (string, error) {
	if p == nil {
		return "", errForbidden
	}
	if certname == "" {
		return "", errCertnameUnreadable
	}
	if !validCertname(certname) {
		return "", errCertnameInvalid
	}
	if !slices.Contains(p.Operations, op) {
		return "", errOperationDenied
	}
	if !slices.Contains(p.Backends, backend) {
		return "", errBackendDenied
	}
	if !matchAny(p.CertnamePatterns, certname) {
		return "", errCertnameDenied
	}
	if matchAny(s.cfg.ProtectedCertnames, certname) {
		return "", errCertnameProtected
	}
	return certname, nil
}

// forbiddenMessage is the only body a scope denial gets, so a caller cannot
// tell a protected certname from one outside its scope.
const forbiddenMessage = "forbidden"

// denyForbidden logs the specific authorize error and answers a uniform 403.
func (s *Server) denyForbidden(w http.ResponseWriter, p *principal, op, backend, certname string, err error) {
	id := ""
	if p != nil {
		id = p.ID
	}
	s.log.Printf("auth: token %s denied op=%s backend=%q certname=%q: %v", id, op, backend, certname, err)
	http.Error(w, forbiddenMessage, http.StatusForbidden)
}

type principalCtxKey struct{}

func principalFrom(ctx context.Context) (*principal, bool) {
	p, ok := ctx.Value(principalCtxKey{}).(*principal)
	return p, ok
}

func (s *Server) authEnabled() bool { return s.tokens != nil }

// requireToken resolves the bearer token to a principal for /pdbmux/v1/*.
func (s *Server) requireToken(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !s.authEnabled() {
			http.Error(w, "authenticated operations are not configured", http.StatusServiceUnavailable)
			return
		}
		stripForwardedHeaders(r)
		presented, ok := bearerToken(r)
		r.Header.Del("Authorization")
		if !ok {
			s.authDenied(w, authMissing)
			return
		}
		if !wellFormedToken(presented) {
			s.authDenied(w, authInvalid)
			return
		}
		rec, err := s.tokens.FindTokenByHash(r.Context(), hashToken(presented, s.cfg.TokenPepper))
		switch {
		case errors.Is(err, errTokenNotFound):
			s.authDenied(w, authInvalid)
			return
		case err != nil:
			s.log.Printf("auth: token lookup: %v", err)
			s.authCounts.inc(authError)
			http.Error(w, "token store unavailable", http.StatusServiceUnavailable)
			return
		case rec.RevokedAt != nil:
			s.authDenied(w, authRevoked)
			return
		case !rec.ExpiresAt.After(s.now()):
			s.authDenied(w, authExpired)
			return
		}
		s.authCounts.inc(authOK)
		s.touchToken(rec.ID)
		p := &principal{
			ID:               rec.ID,
			Subject:          rec.Subject,
			Operations:       rec.Operations,
			Backends:         rec.Backends,
			CertnamePatterns: rec.CertnamePatterns,
			ExpiresAt:        rec.ExpiresAt,
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), principalCtxKey{}, p)))
	})
}

// touchToken records last_used_at off the request path. A token touched
// within touchInterval is skipped before any goroutine starts; otherwise at
// most maxConcurrentTouches run at once and a touch arriving while all are
// busy is dropped.
func (s *Server) touchToken(id string) {
	at := s.now()
	if !s.claimTouch(id, at) {
		return
	}
	s.touchWG.Add(1)
	go func() {
		defer s.touchWG.Done()
		defer func() { <-s.touchSlots }()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.tokens.TouchToken(ctx, id, at); err != nil {
			s.log.Printf("auth: touch token %s: %v", id, err)
			s.forgetTouch(id, at)
		}
	}()
}

// claimTouch takes a touch slot and records at as id's last touch, or reports
// false when id was touched within touchInterval or every slot is busy.
func (s *Server) claimTouch(id string, at time.Time) bool {
	s.touchMu.Lock()
	defer s.touchMu.Unlock()
	if last, ok := s.lastTouch[id]; ok && at.Sub(last) < touchInterval {
		return false
	}
	select {
	case s.touchSlots <- struct{}{}:
	default:
		return false
	}
	if len(s.lastTouch) >= maxTrackedTouches {
		for k, v := range s.lastTouch {
			if at.Sub(v) >= touchInterval {
				delete(s.lastTouch, k)
			}
		}
	}
	s.lastTouch[id] = at
	return true
}

// forgetTouch clears a failed touch so the next request retries it.
func (s *Server) forgetTouch(id string, at time.Time) {
	s.touchMu.Lock()
	defer s.touchMu.Unlock()
	if last, ok := s.lastTouch[id]; ok && last.Equal(at) {
		delete(s.lastTouch, id)
	}
}

// waitTouches blocks until every in-flight touch has finished, so the store
// can be closed under none of them.
func (s *Server) waitTouches() { s.touchWG.Wait() }

func (s *Server) authDenied(w http.ResponseWriter, result string) {
	s.authCounts.inc(result)
	w.Header().Set("WWW-Authenticate", `Bearer realm="pdbmux"`)
	http.Error(w, "unauthorized", http.StatusUnauthorized)
}

// adminAuth gates /api/admin/*: 404 unless both the token store and an admin
// token are configured, then a constant-time comparison of SHA-256 digests so
// the presented token's length is not leaked either.
func (s *Server) adminAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !s.authEnabled() || s.cfg.AdminToken == "" {
			http.NotFound(w, r)
			return
		}
		stripForwardedHeaders(r)
		presented, ok := bearerToken(r)
		r.Header.Del("Authorization")
		if !ok {
			s.adminAuthCounts.inc(authMissing)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		got, want := sha256.Sum256([]byte(presented)), sha256.Sum256([]byte(s.cfg.AdminToken))
		if subtle.ConstantTimeCompare(got[:], want[:]) != 1 {
			s.adminAuthCounts.inc(authInvalid)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		s.adminAuthCounts.inc(authOK)
		next.ServeHTTP(w, r)
	})
}

func bearerToken(r *http.Request) (string, bool) {
	const scheme = "bearer "
	h := r.Header.Get("Authorization")
	if len(h) <= len(scheme) || !strings.EqualFold(h[:len(scheme)], scheme) {
		return "", false
	}
	tok := strings.TrimSpace(h[len(scheme):])
	return tok, tok != ""
}

func stripForwardedHeaders(r *http.Request) {
	for k := range r.Header {
		if strings.HasPrefix(k, "X-Forwarded-") || strings.HasPrefix(k, "X-Auth-Request-") {
			r.Header.Del(k)
		}
	}
}

// purgeExpiredTokens drops rows that expired more than a day ago until ctx ends.
func (s *Server) purgeExpiredTokens(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		n, err := s.tokens.PurgeExpiredTokens(ctx, s.now().Add(-24*time.Hour))
		if err != nil && ctx.Err() == nil {
			s.log.Printf("auth: purge expired tokens: %v", err)
		} else if n > 0 {
			s.log.Printf("auth: purged %d expired tokens", n)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
