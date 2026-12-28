package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
)

const (
	subjectPrefix  = "vault:pdbmux:"
	maxLabelLength = 256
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
		slices.ContainsFunc(patterns, isWildcardOnly) {
		return tokenRecord{}, 0, errors.New("certname_patterns must not be a bare * when operations include ca-clean or clean")
	}
	if req.TTLSeconds <= 0 {
		return tokenRecord{}, 0, errors.New("ttl_seconds must be positive")
	}
	label := strings.TrimSpace(req.Label)
	if len(label) > maxLabelLength {
		return tokenRecord{}, 0, errors.New("label is too long")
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

func validCertnamePattern(p string) bool {
	if strings.Contains(p, "/") {
		return false
	}
	_, err := path.Match(p, "")
	return err == nil
}

func isWildcardOnly(p string) bool { return strings.Trim(p, "*") == "" }

func (s *Server) isBackend(name string) bool {
	_, ok := s.hosts[name]
	return ok
}

func (s *Server) handleAdminMint(w http.ResponseWriter, r *http.Request) {
	var req adminMintRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&req); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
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
	now := s.now().UTC().Truncate(time.Second)
	rec.ID = uuid.NewString()
	rec.TokenHash = hashToken(plaintext, s.cfg.TokenPepper)
	rec.CreatedAt = now
	rec.ExpiresAt = now.Add(ttl)
	if err := s.tokens.CreateToken(r.Context(), rec); err != nil {
		s.log.Printf("admin: create token: %v", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	writeAdminJSON(w, http.StatusCreated, map[string]any{
		"id":         rec.ID,
		"token":      plaintext,
		"expires_at": rec.ExpiresAt.Format(time.RFC3339),
	})
}

func (s *Server) handleAdminList(w http.ResponseWriter, r *http.Request) {
	prefix := strings.TrimSpace(r.URL.Query().Get("subject"))
	if prefix == "" {
		prefix = subjectPrefix
	}
	recs, err := s.tokens.ListTokens(r.Context(), prefix)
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
			"last_used_at":      t.LastUsedAt,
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
	if err := s.tokens.RevokeToken(r.Context(), id.String(), s.now().UTC()); err != nil {
		s.log.Printf("admin: revoke token: %v", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func writeAdminJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
