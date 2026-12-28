//go:build e2e

package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// envTokenStoreDSN points TestPGTokenStore at an existing, empty Postgres (CI's
// service container) instead of starting one, and skips the PuppetDB harness.
const envTokenStoreDSN = "PDBMUX_E2E_TOKENSTORE_DSN"

// startTokenStorePostgres runs a dedicated Postgres for the token store tests,
// separate from the openvoxdb databases the shared harness owns.
func startTokenStorePostgres(ctx context.Context, t *testing.T) string {
	t.Helper()
	if dsn := os.Getenv(envTokenStoreDSN); dsn != "" {
		return dsn
	}
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        imageFor("PDBMUX_E2E_POSTGRES_IMAGE", "docker.io/library/postgres:17-alpine"),
			ExposedPorts: []string{"5432/tcp"},
			Env: map[string]string{
				"POSTGRES_USER":     "pdbmux",
				"POSTGRES_PASSWORD": "pdbmux",
				"POSTGRES_DB":       "pdbmux",
			},
			WaitingFor: wait.ForAll(
				wait.ForLog("database system is ready to accept connections").WithOccurrence(2),
				wait.ForListeningPort("5432/tcp"),
			).WithDeadline(2 * time.Minute),
		},
		Started: true,
	})
	if err != nil {
		t.Fatalf("starting token store postgres: %v", err)
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(c) })
	endpoint, err := c.PortEndpoint(ctx, "5432/tcp", "")
	if err != nil {
		t.Fatalf("token store postgres endpoint: %v", err)
	}
	return "postgres://pdbmux:pdbmux@" + endpoint + "/pdbmux?sslmode=disable"
}

func newTestPGStore(ctx context.Context, t *testing.T, dsn string) *pgTokenStore {
	t.Helper()
	store, err := newPGTokenStore(ctx, dsn, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("newPGTokenStore: %v", err)
	}
	t.Cleanup(store.Close)
	return store
}

func pgRecord(subject string, created, expires time.Time) tokenRecord {
	return tokenRecord{
		ID:               uuid.NewString(),
		Subject:          subject,
		Label:            "e2e",
		TokenHash:        uuid.NewString(),
		Operations:       []string{opClean, opDeactivate},
		Backends:         []string{"a"},
		CertnamePatterns: []string{"*.example.com"},
		CreatedAt:        created,
		ExpiresAt:        expires,
	}
}

func TestPGTokenStore(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	dsn := startTokenStorePostgres(ctx, t)
	store := newTestPGStore(ctx, t, dsn)

	t.Run("migrate twice", func(t *testing.T) {
		again := newTestPGStore(ctx, t, dsn)
		var n int
		if err := again.pool.QueryRow(ctx, `SELECT count(*) FROM pg_indexes WHERE tablename = 'tokens' AND indexname = 'tokens_subject_pattern_idx'`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 1 {
			t.Fatalf("subject pattern index count = %d", n)
		}
		if err := again.pool.QueryRow(ctx, `SELECT count(*) FROM pg_indexes WHERE tablename = 'tokens' AND indexname = 'tokens_subject_idx'`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 0 {
			t.Fatal("redundant tokens_subject_idx survived migration 0003")
		}
	})

	now := time.Now().UTC().Truncate(time.Second)

	t.Run("create and find", func(t *testing.T) {
		rec := pgRecord("vault:pdbmux:find", now, now.Add(time.Hour))
		if err := store.CreateToken(ctx, rec); err != nil {
			t.Fatal(err)
		}
		got, err := store.FindTokenByHash(ctx, rec.TokenHash)
		if err != nil {
			t.Fatal(err)
		}
		if got.ID != rec.ID || got.Subject != rec.Subject || got.Label != rec.Label ||
			!slices.Equal(got.Operations, rec.Operations) || !slices.Equal(got.Backends, rec.Backends) ||
			!slices.Equal(got.CertnamePatterns, rec.CertnamePatterns) ||
			!got.CreatedAt.Equal(rec.CreatedAt) || !got.ExpiresAt.Equal(rec.ExpiresAt) ||
			got.RevokedAt != nil || got.LastUsedAt != nil {
			t.Fatalf("round trip = %+v, want %+v", got, rec)
		}
		if _, err := store.FindTokenByHash(ctx, "missing"); !errors.Is(err, errTokenNotFound) {
			t.Fatalf("missing hash: %v", err)
		}
		dup := pgRecord("vault:pdbmux:dup", now, now.Add(time.Hour))
		dup.TokenHash = rec.TokenHash
		if err := store.CreateToken(ctx, dup); err == nil {
			t.Fatal("duplicate token hash accepted")
		}
	})

	t.Run("list prefix escapes wildcards", func(t *testing.T) {
		subjects := []string{"vault:pdbmux:pct%a", "vault:pdbmux:pctXa", "vault:pdbmux:und_b", "vault:pdbmux:undXb", `vault:pdbmux:bs\c`, "vault:pdbmux:bsXc"}
		for i, s := range subjects {
			if err := store.CreateToken(ctx, pgRecord(s, now.Add(time.Duration(i)*time.Second), now.Add(time.Hour))); err != nil {
				t.Fatal(err)
			}
		}
		for prefix, want := range map[string][]string{
			"vault:pdbmux:pct%": {"vault:pdbmux:pct%a"},
			"vault:pdbmux:und_": {"vault:pdbmux:und_b"},
			`vault:pdbmux:bs\`:  {`vault:pdbmux:bs\c`},
			"vault:pdbmux:pct":  {"vault:pdbmux:pctXa", "vault:pdbmux:pct%a"},
			"vault:other:":      nil,
		} {
			recs, err := store.ListTokens(ctx, prefix, time.Time{})
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, r := range recs {
				got = append(got, r.Subject)
			}
			if !slices.Equal(got, want) {
				t.Errorf("ListTokens(%q) = %q, want %q (newest first)", prefix, got, want)
			}
		}
	})

	t.Run("revoke is idempotent", func(t *testing.T) {
		rec := pgRecord("vault:pdbmux:revoke", now, now.Add(time.Hour))
		if err := store.CreateToken(ctx, rec); err != nil {
			t.Fatal(err)
		}
		first := now.Add(time.Minute)
		for i, want := range []bool{true, false} {
			changed, err := store.RevokeToken(ctx, rec.ID, first.Add(time.Duration(i)*time.Hour))
			if err != nil {
				t.Fatal(err)
			}
			if changed != want {
				t.Fatalf("revoke %d changed = %v, want %v", i, changed, want)
			}
		}
		if changed, err := store.RevokeToken(ctx, uuid.NewString(), first); err != nil || changed {
			t.Fatalf("unknown id: changed=%v err=%v", changed, err)
		}
		got, err := store.FindTokenByHash(ctx, rec.TokenHash)
		if err != nil {
			t.Fatal(err)
		}
		if got.RevokedAt == nil || !got.RevokedAt.Equal(first) {
			t.Fatalf("revoked_at = %v, want first revocation %v", got.RevokedAt, first)
		}
	})

	t.Run("list active filter and limit", func(t *testing.T) {
		live := pgRecord("vault:pdbmux:active-live", now, now.Add(time.Hour))
		expired := pgRecord("vault:pdbmux:active-expired", now.Add(-2*time.Hour), now.Add(-time.Hour))
		revoked := pgRecord("vault:pdbmux:active-revoked", now, now.Add(time.Hour))
		for _, r := range []tokenRecord{live, expired, revoked} {
			if err := store.CreateToken(ctx, r); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := store.RevokeToken(ctx, revoked.ID, now); err != nil {
			t.Fatal(err)
		}
		subjects := func(activeAt time.Time) []string {
			t.Helper()
			recs, err := store.ListTokens(ctx, "vault:pdbmux:active-", activeAt)
			if err != nil {
				t.Fatal(err)
			}
			var out []string
			for _, r := range recs {
				out = append(out, r.Subject)
			}
			slices.Sort(out)
			return out
		}
		if got := subjects(time.Time{}); !slices.Equal(got, []string{expired.Subject, live.Subject, revoked.Subject}) {
			t.Fatalf("all = %q", got)
		}
		if got := subjects(now); !slices.Equal(got, []string{live.Subject}) {
			t.Fatalf("active = %q", got)
		}

		batch := &pgx.Batch{}
		for range maxListTokens + 5 {
			r := pgRecord("vault:pdbmux:limit", now, now.Add(time.Hour))
			batch.Queue(`INSERT INTO tokens (id, subject, label, token_hash, operations, backends, certname_patterns, created_at, expires_at)
			             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`, r.ID, r.Subject, r.Label, r.TokenHash, r.Operations, r.Backends, r.CertnamePatterns, r.CreatedAt, r.ExpiresAt)
		}
		if err := store.pool.SendBatch(ctx, batch).Close(); err != nil {
			t.Fatal(err)
		}
		recs, err := store.ListTokens(ctx, "vault:pdbmux:limit", time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		if len(recs) != maxListTokens {
			t.Fatalf("list returned %d rows, want cap %d", len(recs), maxListTokens)
		}
	})

	t.Run("touch is throttled", func(t *testing.T) {
		rec := pgRecord("vault:pdbmux:touch", now, now.Add(time.Hour))
		if err := store.CreateToken(ctx, rec); err != nil {
			t.Fatal(err)
		}
		lastUsed := func() time.Time {
			t.Helper()
			got, err := store.FindTokenByHash(ctx, rec.TokenHash)
			if err != nil {
				t.Fatal(err)
			}
			if got.LastUsedAt == nil {
				t.Fatal("last_used_at not set")
			}
			return *got.LastUsedAt
		}
		steps := []struct {
			at, want time.Time
		}{
			{now, now},
			{now.Add(30 * time.Second), now},
			{now.Add(touchInterval), now},
			{now.Add(touchInterval + time.Second), now.Add(touchInterval + time.Second)},
		}
		for i, s := range steps {
			if err := store.TouchToken(ctx, rec.ID, s.at); err != nil {
				t.Fatal(err)
			}
			if got := lastUsed(); !got.Equal(s.want) {
				t.Fatalf("step %d: last_used_at = %v, want %v", i, got, s.want)
			}
		}
	})

	t.Run("purge drops only expired", func(t *testing.T) {
		old := pgRecord("vault:pdbmux:purge-old", now.Add(-72*time.Hour), now.Add(-48*time.Hour))
		live := pgRecord("vault:pdbmux:purge-live", now, now.Add(time.Hour))
		for _, r := range []tokenRecord{old, live} {
			if err := store.CreateToken(ctx, r); err != nil {
				t.Fatal(err)
			}
		}
		n, err := store.PurgeExpiredTokens(ctx, now.Add(-24*time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		if n != 1 {
			t.Fatalf("purged %d rows, want 1", n)
		}
		if _, err := store.FindTokenByHash(ctx, old.TokenHash); !errors.Is(err, errTokenNotFound) {
			t.Fatalf("expired token survived purge: %v", err)
		}
		if _, err := store.FindTokenByHash(ctx, live.TokenHash); err != nil {
			t.Fatalf("live token purged: %v", err)
		}
	})
}
