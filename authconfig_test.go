package main

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestApplyEnv_Auth(t *testing.T) {
	cfg := DefaultConfig()
	env := map[string]string{
		envPrefix + "DATABASE_URL":        "postgres://db/pdbmux",
		envPrefix + "ADMIN_TOKEN":         "adm",
		envPrefix + "TOKEN_PEPPER":        "pep",
		envPrefix + "PROTECTED_CERTNAMES": " puppet*.example, ,ca.example ",
	}
	applyEnv(&cfg, func(k string) string { return env[k] })
	if cfg.DatabaseURL != "postgres://db/pdbmux" || cfg.AdminToken != "adm" || cfg.TokenPepper != "pep" {
		t.Fatalf("auth env not applied: %+v", cfg)
	}
	if !slices.Equal(cfg.ProtectedCertnames, []string{"puppet*.example", "ca.example"}) {
		t.Fatalf("protected = %q", cfg.ProtectedCertnames)
	}
}

func TestLoad_AuthFromFile(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", dir)
	clearEnv(t)
	path := filepath.Join(dir, "pdbmux.yaml")
	body := "backends:\n  - {name: a, url: http://localhost:18080}\n" +
		"database_url: postgres://file/pdbmux\ntoken_pepper: filepep\n" +
		"protected_certnames: [Puppet.Example]\n"
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(envPrefix+"TOKEN_PEPPER", "envpep")
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DatabaseURL != "postgres://file/pdbmux" || cfg.TokenPepper != "envpep" {
		t.Fatalf("auth file/env precedence wrong: %+v", cfg)
	}
	if !slices.Equal(cfg.ProtectedCertnames, []string{"puppet.example"}) {
		t.Fatalf("protected = %q, want lowercased", cfg.ProtectedCertnames)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestValidate_Auth(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(*Config)
		wantErr string
	}{
		{"zero config", func(*Config) {}, ""},
		{"database with pepper", func(c *Config) { c.DatabaseURL, c.TokenPepper = "postgres://x", "p" }, ""},
		{"database with admin", func(c *Config) { c.DatabaseURL, c.TokenPepper, c.AdminToken = "postgres://x", "p", "a" }, ""},
		{"database without pepper", func(c *Config) { c.DatabaseURL = "postgres://x" }, "token_pepper"},
		{"admin without database", func(c *Config) { c.AdminToken = "a" }, "admin_token requires database_url"},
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
