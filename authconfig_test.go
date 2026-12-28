package main

import (
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestApplyEnv_Auth(t *testing.T) {
	cfg := DefaultConfig()
	env := map[string]string{
		envPrefix + "DATABASE_URL":        "postgres://db/pdbmux",
		envPrefix + "ADMIN_TOKEN":         "adm",
		envPrefix + "TOKEN_PEPPER":        "pep",
		envPrefix + "PROTECTED_CERTNAMES": " puppet*.example, ,ca.example ",
		envPrefix + "MAX_TOKEN_TTL":       "2h",
	}
	applyEnv(&cfg, func(k string) string { return env[k] })
	if cfg.DatabaseURL != "postgres://db/pdbmux" || cfg.AdminToken != "adm" || cfg.TokenPepper != "pep" {
		t.Fatalf("auth env not applied: %+v", cfg)
	}
	if !slices.Equal(cfg.ProtectedCertnames, []string{"puppet*.example", "ca.example"}) {
		t.Fatalf("protected = %q", cfg.ProtectedCertnames)
	}
	if cfg.MaxTokenTTL != 2*time.Hour {
		t.Fatalf("max_token_ttl = %s", cfg.MaxTokenTTL)
	}
}

func TestMaxTokenTTLEnvFailsClosed(t *testing.T) {
	cfg := testConfigValid()
	applyEnv(&cfg, func(k string) string {
		if k == envPrefix+"MAX_TOKEN_TTL" {
			return "forever"
		}
		return ""
	})
	if cfg.MaxTokenTTL != defaultMaxTokenTTL {
		t.Fatalf("max_token_ttl changed to %s", cfg.MaxTokenTTL)
	}
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "MAX_TOKEN_TTL") {
		t.Fatalf("Validate = %v, want MAX_TOKEN_TTL error", err)
	}

	dir := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", dir)
	clearEnv(t)
	t.Setenv(envPrefix+"BACKENDS", "a=http://localhost:18080")
	t.Setenv(envPrefix+"MAX_TOKEN_TTL", "forever")
	if _, err := Load(""); err == nil || !strings.Contains(err.Error(), "MAX_TOKEN_TTL") {
		t.Fatalf("Load = %v, want MAX_TOKEN_TTL error", err)
	}
}

func TestDefaultMaxTokenTTL(t *testing.T) {
	if got := DefaultConfig().MaxTokenTTL; got != 24*time.Hour {
		t.Fatalf("default max_token_ttl = %s, want 24h", got)
	}
	cfg := authConfig()
	cfg.MaxTokenTTL = 0
	if srv := NewServer(cfg, log.New(io.Discard, "", 0)); srv.cfg.MaxTokenTTL != defaultMaxTokenTTL {
		t.Fatalf("NewServer left max_token_ttl at %s", srv.cfg.MaxTokenTTL)
	}
}

func TestMintHonoursConfiguredMaxTokenTTL(t *testing.T) {
	cfg := authConfig()
	cfg.MaxTokenTTL = time.Hour
	srv, _ := newAuthServer(t, cfg)
	for ttl, want := range map[int64]int{3600: http.StatusCreated, 3601: http.StatusBadRequest} {
		body := mintBody(t, func(b map[string]any) { b["ttl_seconds"] = ttl })
		if rec := do(t, srv.Handler(), http.MethodPost, "/api/admin/tokens", testAdminToken, body); rec.Code != want {
			t.Errorf("ttl %d: status %d, want %d", ttl, rec.Code, want)
		}
	}
}

func TestLoad_AuthFromFile(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", dir)
	clearEnv(t)
	path := filepath.Join(dir, "pdbmux.yaml")
	body := "backends:\n  - {name: a, url: http://localhost:18080}\n" +
		"database_url: postgres://file/pdbmux\ntoken_pepper: " + strings.Repeat("f", minSecretBytes) + "\n" +
		"protected_certnames: [Puppet.Example]\n"
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	envPep := strings.Repeat("e", minSecretBytes)
	t.Setenv(envPrefix+"TOKEN_PEPPER", envPep)
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DatabaseURL != "postgres://file/pdbmux" || cfg.TokenPepper != envPep {
		t.Fatalf("auth file/env precedence wrong: %+v", cfg)
	}
	if !slices.Equal(cfg.ProtectedCertnames, []string{"puppet.example"}) {
		t.Fatalf("protected = %q, want lowercased", cfg.ProtectedCertnames)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
}

const secret32 = "0123456789abcdef0123456789abcdef"

func TestValidate_Auth(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(*Config)
		wantErr string
	}{
		{"zero config", func(*Config) {}, ""},
		{"database with pepper", func(c *Config) { c.DatabaseURL, c.TokenPepper = "postgres://x", secret32 }, ""},
		{"database with admin", func(c *Config) { c.DatabaseURL, c.TokenPepper, c.AdminToken = "postgres://x", secret32, secret32 }, ""},
		{"database without pepper", func(c *Config) { c.DatabaseURL = "postgres://x" }, "token_pepper"},
		{"admin without database", func(c *Config) { c.AdminToken = secret32 }, "admin_token requires database_url"},
		{"short pepper", func(c *Config) { c.DatabaseURL, c.TokenPepper = "postgres://x", secret32[1:] }, "token_pepper must be at least 32 bytes"},
		{"short admin token", func(c *Config) { c.DatabaseURL, c.TokenPepper, c.AdminToken = "postgres://x", secret32, "a" }, "admin_token must be at least 32 bytes"},
		{"zero max ttl", func(c *Config) { c.DatabaseURL, c.TokenPepper, c.MaxTokenTTL = "postgres://x", secret32, 0 }, "max_token_ttl"},
		{"negative max ttl", func(c *Config) { c.DatabaseURL, c.TokenPepper, c.MaxTokenTTL = "postgres://x", secret32, -time.Hour }, "max_token_ttl"},
		{"sub-second max ttl", func(c *Config) {
			c.DatabaseURL, c.TokenPepper, c.MaxTokenTTL = "postgres://x", secret32, 999*time.Millisecond
		}, "max_token_ttl must be at least 1s"},
		{"sub-second max ttl without database", func(c *Config) { c.MaxTokenTTL = time.Millisecond }, "max_token_ttl must be at least 1s"},
		{"one second max ttl", func(c *Config) { c.DatabaseURL, c.TokenPepper, c.MaxTokenTTL = "postgres://x", secret32, time.Second }, ""},
		{"admin token leading space", func(c *Config) { c.DatabaseURL, c.TokenPepper, c.AdminToken = "postgres://x", secret32, " "+secret32 }, "admin_token must not have leading or trailing whitespace"},
		{"admin token trailing newline", func(c *Config) { c.DatabaseURL, c.TokenPepper, c.AdminToken = "postgres://x", secret32, secret32+"\n" }, "admin_token must not have leading or trailing whitespace"},
		{"pepper trailing space", func(c *Config) { c.DatabaseURL, c.TokenPepper = "postgres://x", secret32+" " }, "token_pepper must not have leading or trailing whitespace"},
		{"pepper leading tab", func(c *Config) { c.DatabaseURL, c.TokenPepper = "postgres://x", "\t"+secret32 }, "token_pepper must not have leading or trailing whitespace"},
		{"secrets with inner space", func(c *Config) {
			c.DatabaseURL, c.TokenPepper, c.AdminToken = "postgres://x", secret32[:16]+" "+secret32[16:], secret32[:16]+" "+secret32[16:]
		}, ""},
		{"uppercase protected glob", func(c *Config) { c.ProtectedCertnames = []string{"Puppet*.Example"} }, ""},
		{"bad protected glob", func(c *Config) { c.ProtectedCertnames = []string{"[x"} }, "protected_certnames"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testConfigValid()
			tc.mutate(&cfg)
			err := cfg.Validate()
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %v, want %q", err, tc.wantErr)
			}
		})
	}
}

func TestAuthString(t *testing.T) {
	cfg := testConfigValid()
	if got := authString(cfg); got != "disabled" {
		t.Fatalf("authString = %q", got)
	}
	cfg.DatabaseURL, cfg.TokenPepper, cfg.AdminToken = "postgres://user:secret@db/x", "pep", "adm"
	got := authString(cfg)
	if !strings.HasPrefix(got, "enabled") || strings.Contains(got, "secret") || strings.Contains(got, "pep") {
		t.Fatalf("authString = %q", got)
	}
}
