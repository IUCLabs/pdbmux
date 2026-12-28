package main

import (
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestApplyEnv_BackendUpstream(t *testing.T) {
	cfg := testConfigValid()
	env := map[string]string{
		envPrefix + "BACKENDS":                      "pdb-a=https://a:8081,b=http://b:8080",
		envPrefix + "BACKEND_PDB_A_TLS_CERT_FILE":   "/certs/a.pem",
		envPrefix + "BACKEND_PDB_A_TLS_KEY_FILE":    "/certs/a.key",
		envPrefix + "BACKEND_PDB_A_TLS_CA_FILE":     "/certs/ca.pem",
		envPrefix + "BACKEND_PDB_A_PUPPETCA_URL":    "https://puppet:8140",
		envPrefix + "BACKEND_UNKNOWN_TLS_CERT_FILE": "/ignored",
	}
	applyEnv(&cfg, func(k string) string { return env[k] })
	want := Backend{Name: "pdb-a", URL: "https://a:8081", TLSCertFile: "/certs/a.pem", TLSKeyFile: "/certs/a.key",
		TLSCAFile: "/certs/ca.pem", PuppetCAURL: "https://puppet:8140"}
	if len(cfg.Backends) != 2 || cfg.Backends[0] != want {
		t.Fatalf("backends %+v", cfg.Backends)
	}
	if cfg.Backends[1] != (Backend{Name: "b", URL: "http://b:8080"}) {
		t.Fatalf("plain backend picked up settings: %+v", cfg.Backends[1])
	}
}

func TestBackendUpstreamYAML(t *testing.T) {
	var cfg Config
	doc := "backends:\n  - name: a\n    url: https://a:8081\n    tls_cert_file: /c\n    tls_key_file: /k\n    tls_ca_file: /ca\n    puppetca_url: https://p:8140\n"
	if err := yaml.Unmarshal([]byte(doc), &cfg); err != nil {
		t.Fatal(err)
	}
	b := cfg.Backends[0]
	if b.TLSCertFile != "/c" || b.TLSKeyFile != "/k" || b.TLSCAFile != "/ca" || b.PuppetCAURL != "https://p:8140" {
		t.Fatalf("backend %+v", b)
	}
	out, _ := yaml.Marshal(ExampleConfig())
	if strings.Contains(string(out), "tls_") || strings.Contains(string(out), "puppetca_url") {
		t.Fatalf("empty upstream settings written to the example config:\n%s", out)
	}
}

func TestValidateBackendUpstream(t *testing.T) {
	pki := newTestPKI(t)
	cases := []struct {
		name    string
		backend Backend
		wantErr string
	}{
		{"plain", Backend{Name: "a", URL: "http://a"}, ""},
		{"full mtls", Backend{Name: "a", URL: "https://a", TLSCertFile: pki.certFile, TLSKeyFile: pki.keyFile, TLSCAFile: pki.caFile, PuppetCAURL: "https://ca:8140"}, ""},
		{"ca only", Backend{Name: "a", URL: "https://a", TLSCAFile: pki.caFile}, ""},
		{"cert without key", Backend{Name: "a", URL: "https://a", TLSCertFile: pki.certFile}, "set together"},
		{"missing cert file", Backend{Name: "a", URL: "https://a", TLSCertFile: "/nonexistent", TLSKeyFile: pki.keyFile}, "tls_cert_file"},
		{"key does not match", Backend{Name: "a", URL: "https://a", TLSCertFile: pki.certFile, TLSKeyFile: newTestPKI(t).keyFile}, "load client certificate"},
		{"ca not pem", Backend{Name: "a", URL: "https://a", TLSCAFile: pki.keyFile}, "no PEM certificates"},
		{"bad puppetca url", Backend{Name: "a", URL: "http://a", PuppetCAURL: "puppet:8140"}, "puppetca_url"},
		{"puppetca url trailing slash", Backend{Name: "a", URL: "http://a", PuppetCAURL: "https://ca:8140/"}, ""},
		{"puppetca url with path", Backend{Name: "a", URL: "http://a", PuppetCAURL: "https://ca:8140/puppet-ca"}, "puppetca_url"},
		{"puppetca url with query", Backend{Name: "a", URL: "http://a", PuppetCAURL: "https://ca:8140?x=1"}, "puppetca_url"},
		{"puppetca url with empty query", Backend{Name: "a", URL: "http://a", PuppetCAURL: "https://ca:8140?"}, "puppetca_url"},
		{"puppetca url with fragment", Backend{Name: "a", URL: "http://a", PuppetCAURL: "https://ca:8140#f"}, "puppetca_url"},
		{"puppetca url with userinfo", Backend{Name: "a", URL: "http://a", PuppetCAURL: "https://u:secret@ca:8140"}, "puppetca_url"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testConfigValid()
			cfg.Backends = []Backend{tc.backend}
			err := cfg.Validate()
			if tc.wantErr == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err %v, want %q", err, tc.wantErr)
			}
			if strings.Contains(err.Error(), "secret") {
				t.Fatalf("error echoes credentials: %v", err)
			}
		})
	}
}

func TestRedactBackendsCoversPuppetCA(t *testing.T) {
	srv := newServerForRedact(Backend{Name: "a", URL: "https://pdb.internal:8081", PuppetCAURL: "https://ca.internal:8140"})
	got := string(srv.redactBackends([]byte("could not reach https://ca.internal:8140/puppet-ca or ca.internal")))
	if strings.Contains(got, "ca.internal") {
		t.Fatalf("puppetca host not redacted: %s", got)
	}
}

func newServerForRedact(b Backend) *Server {
	cfg := testConfigValid()
	cfg.Backends = []Backend{b}
	return &Server{cfg: cfg}
}
