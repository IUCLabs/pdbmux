package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
)

const (
	subjectPrefix    = "vault:pdbmux:"
	maxLabelLength   = 256
	maxSubjectLength = 256
)

type adminMintRequest struct {
	Subject          string   `json:"subject"`
	Operations       []string `json:"operations"`
	Backends         []string `json:"backends"`
	CertnamePatterns []string `json:"certname_patterns"`
	Label            string   `json:"label"`
	TTLSeconds       int64    `json:"ttl_seconds"`
}

// validateMint normalises a mint request into the scope to store, or returns
// the first problem as a client-facing error.
func (s *Server) validateMint(req adminMintRequest) (tokenRecord, time.Duration, error) {
	subject := strings.TrimSpace(req.Subject)
	if len(subject) > maxSubjectLength || !cleanText(subject) {
		return tokenRecord{}, 0, fmt.Errorf("subject must be at most %d bytes of valid UTF-8 with no control characters", maxSubjectLength)
	}
	if !strings.HasPrefix(subject, subjectPrefix) || strings.TrimSpace(strings.TrimPrefix(subject, subjectPrefix)) == "" {
		return tokenRecord{}, 0, fmt.Errorf("subject must start with %q", subjectPrefix)
	}
	ops, ok := normaliseSet(req.Operations, func(op string) bool { return knownOperations[op] })
	if !ok {
		return tokenRecord{}, 0, errors.New("operations must be a non-empty subset of deactivate, delete, ca-clean, clean")
	}
	backends, ok := normaliseSet(req.Backends, s.isBackend)
	if !ok {
		return tokenRecord{}, 0, errors.New("backends must be a non-empty subset of the configured backends")
	}
	patterns, ok := normaliseSet(lowerAll(req.CertnamePatterns), validCertnamePattern)
	if !ok {
		return tokenRecord{}, 0, errors.New("certname_patterns must be a non-empty list of valid globs")
	}
	if slices.ContainsFunc(ops, func(op string) bool { return slices.Contains(cleanOperations, op) }) &&
		slices.ContainsFunc(patterns, func(p string) bool { return !cleanSafePattern(p) }) {
		return tokenRecord{}, 0, errors.New("certname_patterns must each be a literal certname or end in a literal domain of at least two labels (e.g. *.example.com) when operations include ca-clean or clean")
	}
	maxSeconds := int64(s.cfg.MaxTokenTTL / time.Second)
	if req.TTLSeconds <= 0 || req.TTLSeconds > maxSeconds {
		return tokenRecord{}, 0, fmt.Errorf("ttl_seconds must be between 1 and %d", maxSeconds)
	}
	label := strings.TrimSpace(req.Label)
	if len(label) > maxLabelLength || !cleanText(label) {
		return tokenRecord{}, 0, fmt.Errorf("label must be at most %d bytes of valid UTF-8 with no control characters", maxLabelLength)
	}
	return tokenRecord{
		Subject:          subject,
		Label:            label,
		Operations:       ops,
		Backends:         backends,
		CertnamePatterns: patterns,
	}, time.Duration(req.TTLSeconds) * time.Second, nil
}

// normaliseSet trims, de-duplicates and sorts in; ok is false when the result
// is empty or any entry fails valid.
func normaliseSet(in []string, valid func(string) bool) ([]string, bool) {
	out := make([]string, 0, len(in))
	for _, v := range in {
		v = strings.TrimSpace(v)
		if v == "" || !valid(v) {
			return nil, false
		}
		if !slices.Contains(out, v) {
			out = append(out, v)
		}
	}
	slices.Sort(out)
	return out, len(out) > 0
}

func lowerAll(in []string) []string {
	out := make([]string, len(in))
	for i, v := range in {
		out[i] = strings.ToLower(v)
	}
	return out
}

// certnamePatternRE is the alphabet a certname glob may use: certname
// characters plus the path.Match metacharacters.
var certnamePatternRE = regexp.MustCompile(`^[a-z0-9._*?\[\]\\!^-]+$`)

func validCertnamePattern(p string) bool {
	if !certnamePatternRE.MatchString(p) {
		return false
	}
	_, err := path.Match(p, "")
	return err == nil
}

// cleanSafePattern reports whether p is narrow enough to carry ca-clean or
// clean: either a literal certname, or a glob whose text after the last
// metacharacter is a literal domain of at least two labels (".example.com").
// "*.<domain>" is accepted by design; how wide a scope a caller may request is
// the Vault role's responsibility.
func cleanSafePattern(p string) bool {
	last := strings.LastIndexAny(p, `*?[]\`)
	if last < 0 {
		return validCertname(p)
	}
	suffix, ok := strings.CutPrefix(p[last+1:], ".")
	if !ok {
		return false
	}
	labels := strings.Split(suffix, ".")
	if len(labels) < 2 {
		return false
	}
	for _, l := range labels {
		if !validCertname(l) {
			return false
		}
	}
	return true
}

// cleanText reports whether s is valid UTF-8 free of control characters.
func cleanText(s string) bool {
	return utf8.ValidString(s) && !strings.ContainsFunc(s, unicode.IsControl)
}

func (s *Server) isBackend(name string) bool {
	_, ok := s.hosts[name]
	return ok
}

func (s *Server) handleAdminMint(w http.ResponseWriter, r *http.Request) {
	var req adminMintRequest
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<16))
	if err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	// encoding/json would quietly turn invalid UTF-8 into U+FFFD.
	if !utf8.Valid(raw) {
		http.Error(w, "bad request: body is not valid UTF-8", http.StatusBadRequest)
		return
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		http.Error(w, "bad request: trailing data after the JSON object", http.StatusBadRequest)
		return
	}
	rec, ttl, err := s.validateMint(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	plaintext, err := generateToken()
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	now := s.now().UTC()
	rec.ID = uuid.NewString()
	rec.TokenHash = hashToken(plaintext, s.cfg.TokenPepper)
	rec.CreatedAt = now.Truncate(time.Second)
	rec.ExpiresAt = ceilSecond(now.Add(ttl))
	if err := s.tokens.CreateToken(r.Context(), rec); err != nil {
		s.log.Printf("admin: create token: %v", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	s.log.Printf("admin: minted token id=%s subject=%q operations=%v backends=%v certname_patterns=%q expires_at=%s",
		rec.ID, rec.Subject, rec.Operations, rec.Backends, rec.CertnamePatterns, rec.ExpiresAt.Format(time.RFC3339))
	writeAdminJSON(w, http.StatusCreated, map[string]any{
		"id":         rec.ID,
		"token":      plaintext,
		"expires_at": rec.ExpiresAt.Format(time.RFC3339),
	})
}

func (s *Server) handleAdminList(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	prefix := strings.TrimSpace(query.Get("subject"))
	if prefix == "" {
		prefix = subjectPrefix
	}
	var activeAt time.Time
	if v := query.Get("active"); v != "" {
		active, err := strconv.ParseBool(v)
		if err != nil {
			http.Error(w, "active must be a boolean", http.StatusBadRequest)
			return
		}
		if active {
			activeAt = s.now().UTC()
		}
	}
	recs, err := s.tokens.ListTokens(r.Context(), prefix, activeAt)
	if err != nil {
		s.log.Printf("admin: list tokens: %v", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	out := make([]map[string]any, 0, len(recs))
	for _, t := range recs {
		out = append(out, map[string]any{
			"id":                t.ID,
			"subject":           t.Subject,
			"label":             t.Label,
			"operations":        t.Operations,
			"backends":          t.Backends,
			"certname_patterns": t.CertnamePatterns,
			"created_at":        t.CreatedAt.UTC().Format(time.RFC3339),
			"expires_at":        t.ExpiresAt.UTC().Format(time.RFC3339),
			"revoked":           t.RevokedAt != nil,
			"last_used_at":      formatOptionalTime(t.LastUsedAt),
		})
	}
	writeAdminJSON(w, http.StatusOK, map[string]any{"tokens": out})
}

func (s *Server) handleAdminRevoke(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		http.Error(w, "id must be a uuid", http.StatusBadRequest)
		return
	}
	changed, err := s.tokens.RevokeToken(r.Context(), id.String(), s.now().UTC())
	if err != nil {
		s.log.Printf("admin: revoke token: %v", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	if changed {
		s.log.Printf("admin: revoked token id=%s", id)
	} else {
		s.log.Printf("admin: revoke no-op id=%s (unknown or already revoked)", id)
	}
	w.WriteHeader(http.StatusNoContent)
}

// ceilSecond rounds t up to a whole second, so the RFC3339 expires_at a client
// sees is never earlier than the stored expiry and a token lives at least its ttl.
func ceilSecond(t time.Time) time.Time {
	if f := t.Truncate(time.Second); !f.Equal(t) {
		return f.Add(time.Second)
	}
	return t
}

func formatOptionalTime(t *time.Time) any {
	if t == nil {
		return nil
	}
	return t.UTC().Format(time.RFC3339)
}

// writeAdminJSON marks every admin answer no-store: the mint response carries
// the only copy of a plaintext token.
func writeAdminJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
