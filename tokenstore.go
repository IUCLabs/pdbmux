package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/IUCLabs/golib/pg"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"pdbmux/migrations"
)

const (
	migrationLockName = "pdbmux-migrations"
	// maxListTokens caps one admin list answer.
	maxListTokens = 1000
)

var errTokenNotFound = errors.New("token not found")

type tokenRecord struct {
	ID               string
	Subject          string
	Label            string
	TokenHash        string
	Operations       []string
	Backends         []string
	CertnamePatterns []string
	CreatedAt        time.Time
	ExpiresAt        time.Time
	RevokedAt        *time.Time
	LastUsedAt       *time.Time
}

// tokenStore is the persistence the auth layer needs; tests substitute a fake.
type tokenStore interface {
	CreateToken(ctx context.Context, t tokenRecord) error
	FindTokenByHash(ctx context.Context, hash string) (tokenRecord, error)
	// ListTokens returns at most maxListTokens records whose subject starts
	// with subjectPrefix, newest first. A non-zero activeAt keeps only tokens
	// neither revoked nor expired at that instant.
	ListTokens(ctx context.Context, subjectPrefix string, activeAt time.Time) ([]tokenRecord, error)
	// RevokeToken is idempotent: a missing or already revoked id is not an
	// error, and changed reports whether this call revoked it.
	RevokeToken(ctx context.Context, id string, at time.Time) (changed bool, err error)
	// TouchToken sets last_used_at to at unless it already lies within
	// touchInterval of at, so a busy token is not rewritten on every request.
	TouchToken(ctx context.Context, id string, at time.Time) error
	PurgeExpiredTokens(ctx context.Context, before time.Time) (int64, error)
}

type pgTokenStore struct {
	pool *pgxpool.Pool
}

// newPGTokenStore connects, pings and migrates before returning, so a failure
// is fatal rather than a half-migrated instance taking traffic.
func newPGTokenStore(ctx context.Context, dsn string, log *slog.Logger) (*pgTokenStore, error) {
	pool, err := pg.NewMigrated(ctx, dsn, migrations.FS, pg.MigrateOptions{LockName: migrationLockName, Logger: log})
	if err != nil {
		return nil, err
	}
	return &pgTokenStore{pool: pool}, nil
}

func (p *pgTokenStore) Close() { p.pool.Close() }

const tokenColumns = `id::text, subject, label, token_hash, operations, backends, certname_patterns, created_at, expires_at, revoked_at, last_used_at`

func (p *pgTokenStore) CreateToken(ctx context.Context, t tokenRecord) error {
	const q = `INSERT INTO tokens (id, subject, label, token_hash, operations, backends, certname_patterns, created_at, expires_at)
	           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`
	if _, err := p.pool.Exec(ctx, q, t.ID, t.Subject, t.Label, t.TokenHash, t.Operations, t.Backends, t.CertnamePatterns, t.CreatedAt, t.ExpiresAt); err != nil {
		return fmt.Errorf("create token: %w", err)
	}
	return nil
}

func (p *pgTokenStore) FindTokenByHash(ctx context.Context, hash string) (tokenRecord, error) {
	return scanToken(p.pool.QueryRow(ctx, `SELECT `+tokenColumns+` FROM tokens WHERE token_hash = $1`, hash))
}

func (p *pgTokenStore) ListTokens(ctx context.Context, subjectPrefix string, activeAt time.Time) ([]tokenRecord, error) {
	const q = `SELECT ` + tokenColumns + ` FROM tokens WHERE subject LIKE $1
	           AND ($2::timestamptz IS NULL OR (revoked_at IS NULL AND expires_at > $2))
	           ORDER BY created_at DESC LIMIT $3`
	var active *time.Time
	if !activeAt.IsZero() {
		active = &activeAt
	}
	rows, err := p.pool.Query(ctx, q, likeEscape(subjectPrefix)+"%", active, maxListTokens)
	if err != nil {
		return nil, fmt.Errorf("list tokens: %w", err)
	}
	defer rows.Close()
	var out []tokenRecord
	for rows.Next() {
		t, err := scanToken(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

func (p *pgTokenStore) RevokeToken(ctx context.Context, id string, at time.Time) (bool, error) {
	tag, err := p.pool.Exec(ctx, `UPDATE tokens SET revoked_at = $2 WHERE id = $1 AND revoked_at IS NULL`, id, at)
	if err != nil {
		return false, fmt.Errorf("revoke token: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

func (p *pgTokenStore) TouchToken(ctx context.Context, id string, at time.Time) error {
	const q = `UPDATE tokens SET last_used_at = $2
	           WHERE id = $1 AND (last_used_at IS NULL OR last_used_at < $3)`
	if _, err := p.pool.Exec(ctx, q, id, at, at.Add(-touchInterval)); err != nil {
		return fmt.Errorf("touch token: %w", err)
	}
	return nil
}

func (p *pgTokenStore) PurgeExpiredTokens(ctx context.Context, before time.Time) (int64, error) {
	tag, err := p.pool.Exec(ctx, `DELETE FROM tokens WHERE expires_at < $1`, before)
	if err != nil {
		return 0, fmt.Errorf("purge tokens: %w", err)
	}
	return tag.RowsAffected(), nil
}

func likeEscape(s string) string {
	return strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(s)
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanToken(r rowScanner) (tokenRecord, error) {
	var t tokenRecord
	err := r.Scan(&t.ID, &t.Subject, &t.Label, &t.TokenHash, &t.Operations, &t.Backends, &t.CertnamePatterns, &t.CreatedAt, &t.ExpiresAt, &t.RevokedAt, &t.LastUsedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return tokenRecord{}, errTokenNotFound
	}
	if err != nil {
		return tokenRecord{}, fmt.Errorf("scan token: %w", err)
	}
	return t, nil
}
