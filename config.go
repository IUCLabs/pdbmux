package main

import (
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

const (
	appName        = "pdbmux"
	configFileName = "config.yaml"
	envPrefix      = "PDBMUX_"
	envConfigPath  = envPrefix + "CONFIG"

	// systemConfigDir is the last resort in the search order, and the path a
	// container mount (configmap, secret) is expected to land on.
	systemConfigDir = "/etc/" + appName

	defaultListen = ":8080"

	defaultTimeout      = 10 * time.Second
	defaultFreshnessTTL = 30 * time.Second

	defaultSourceFact = "pdbmux_source"

	// maxFactsTTL is a hard cap, not a default: a larger configured value is
	// clamped down to it rather than rejected, so a stray env var cannot make a
	// container crash-loop.
	maxFactsTTL      = 30 * time.Second
	defaultFactsTTL  = 30 * time.Second
	defaultCacheSize = int64(64 << 20)

	defaultMaxTokenTTL = 24 * time.Hour
	// minSecretBytes is the floor for admin_token and token_pepper.
	minSecretBytes = 32

	// PuppetDB serves its trapperkeeper status service here, unauthenticated.
	defaultHealthProbePath      = "/status/v1/services"
	defaultHealthProbeInterval  = 10 * time.Second
	defaultHealthProbeTimeout   = 5 * time.Second
	defaultHealthProbeFailures  = 3
	defaultHealthProbeSuccesses = 2
)

var exampleBackends = []Backend{
	{Name: "pdb-a", URL: "http://puppetdb1.example.com:8080"},
	{Name: "pdb-b", URL: "http://puppetdb2.example.com:8080"},
}

type Backend struct {
	Name string `yaml:"name"`
	URL  string `yaml:"url"` // base URL only; the query path is appended per request

	TLSCertFile string `yaml:"tls_cert_file,omitempty"`
	TLSKeyFile  string `yaml:"tls_key_file,omitempty"`
	TLSCAFile   string `yaml:"tls_ca_file,omitempty"`
	PuppetCAURL string `yaml:"puppetca_url,omitempty"`
}

func (b Backend) hasTLS() bool {
	return b.TLSCertFile != "" || b.TLSKeyFile != "" || b.TLSCAFile != ""
}

type Config struct {
	Listen       string        `yaml:"listen"`
	Backends     []Backend     `yaml:"backends"` // all equal; order is only a deterministic tie-break
	Merge        string        `yaml:"merge"`
	Timeout      time.Duration `yaml:"timeout"`
	FreshnessTTL time.Duration `yaml:"freshness_ttl"`
	FactsTTL     time.Duration `yaml:"facts_ttl"`         // 0 disables the merged /nodes cache
	CacheBytes   int64         `yaml:"facts_cache_bytes"` // byte budget for that cache

	SourceFact        string `yaml:"source_fact"`
	SourceFactEnabled bool   `yaml:"source_fact_enabled"`

	HealthProbe          bool          `yaml:"health_probe_enabled"`
	HealthProbePath      string        `yaml:"health_probe_path"`
	HealthProbeInterval  time.Duration `yaml:"health_probe_interval"`
	HealthProbeTimeout   time.Duration `yaml:"health_probe_timeout"`
	HealthProbeFailures  int           `yaml:"health_probe_failures"`
	HealthProbeSuccesses int           `yaml:"health_probe_successes"`

	DatabaseURL        string   `yaml:"database_url,omitempty"` // empty disables authenticated operations
	AdminToken         string   `yaml:"admin_token,omitempty"`  // empty disables the admin API
	TokenPepper        string   `yaml:"token_pepper,omitempty"`
	ProtectedCertnames []string `yaml:"protected_certnames,omitempty"`
	// MaxTokenTTL caps the ttl_seconds a mint request may ask for.
	MaxTokenTTL time.Duration `yaml:"max_token_ttl"`

	sourcePath      string        // file this config was read from, empty if none was found
	factsTTLClamped time.Duration // pre-clamp facts_ttl, zero when nothing was clamped
	// envErr is an env override that must fail closed rather than be ignored.
	envErr error
}

// SourcePath returns the config file Load read, or "" when none was loaded.
func (c Config) SourcePath() string { return c.sourcePath }

const (
	mergeFreshness = "freshness"
	mergeStatic    = "static"
)

func DefaultConfig() Config {
	return Config{
		Listen:            defaultListen,
		Merge:             mergeFreshness,
		Timeout:           defaultTimeout,
		FreshnessTTL:      defaultFreshnessTTL,
		FactsTTL:          defaultFactsTTL,
		CacheBytes:        defaultCacheSize,
		SourceFact:        defaultSourceFact,
		SourceFactEnabled: true,

		HealthProbe:          true,
		HealthProbePath:      defaultHealthProbePath,
		HealthProbeInterval:  defaultHealthProbeInterval,
		HealthProbeTimeout:   defaultHealthProbeTimeout,
		HealthProbeFailures:  defaultHealthProbeFailures,
		HealthProbeSuccesses: defaultHealthProbeSuccesses,

		MaxTokenTTL: defaultMaxTokenTTL,
	}
}

func ExampleConfig() Config {
	cfg := DefaultConfig()
	cfg.Backends = append([]Backend(nil), exampleBackends...)
	return cfg
}

func ConfigDir() string {
	base := os.Getenv("XDG_CONFIG_HOME")
	if base == "" {
		home, _ := os.UserHomeDir()
		if home == "" {
			return systemConfigDir
		}
		base = filepath.Join(home, ".config")
	}
	return filepath.Join(base, appName)
}

func ConfigPath() string {
	return filepath.Join(ConfigDir(), configFileName)
}

// configSearchPaths lists the default config locations, highest priority first.
func configSearchPaths() []string {
	paths := []string{ConfigPath()}
	if system := filepath.Join(systemConfigDir, configFileName); system != paths[0] {
		paths = append(paths, system)
	}
	return paths
}

// explicitConfigPath returns the config path named by --config or PDBMUX_CONFIG,
// or "" when neither is set.
func explicitConfigPath(flagPath string) string {
	if flagPath != "" {
		return flagPath
	}
	return os.Getenv(envConfigPath)
}

// resolveConfigPath picks the config file to read: --config, else PDBMUX_CONFIG,
// else the first existing default search path. explicit reports whether the path
// was named outright, in which case a missing file is an error.
func resolveConfigPath(flagPath string) (path string, explicit bool) {
	if p := explicitConfigPath(flagPath); p != "" {
		return p, true
	}
	paths := configSearchPaths()
	for _, p := range paths {
		if st, err := os.Stat(p); err == nil && !st.IsDir() {
			return p, false
		}
	}
	return paths[0], false
}

// Precedence: defaults < config file < env vars < flags, and flags are applied by the caller.
func Load(flagPath string) (Config, error) {
	cfg := DefaultConfig()

	path, explicit := resolveConfigPath(flagPath)
	data, err := os.ReadFile(path)
	switch {
	case err == nil:
		if err := yaml.Unmarshal(data, &cfg); err != nil {
			return cfg, fmt.Errorf("parsing config %s: %w", path, err)
		}
		cfg.sourcePath = path
	case os.IsNotExist(err) && !explicit:
		// No config file anywhere on the search path: defaults + env only.
	default:
		return cfg, fmt.Errorf("reading config %s: %w", path, err)
	}

	applyEnv(&cfg, os.Getenv)
	if cfg.envErr != nil {
		return cfg, cfg.envErr
	}
	cfg.clampFactsTTL()
	cfg.ProtectedCertnames = normaliseProtected(cfg.ProtectedCertnames)
	return cfg, nil
}

// clampFactsTTL pins facts_ttl to maxFactsTTL, remembering the configured value
// so `config show` can say the cap was applied.
func (c *Config) clampFactsTTL() {
	if c.FactsTTL > maxFactsTTL {
		c.factsTTLClamped = c.FactsTTL
		c.FactsTTL = maxFactsTTL
	}
}

func applyEnv(cfg *Config, getenv func(string) string) {
	if v := getenv(envPrefix + "LISTEN"); v != "" {
		cfg.Listen = v
	}
	if v := getenv(envPrefix + "MERGE"); v != "" {
		cfg.Merge = v
	}
	if v := getenv(envPrefix + "TIMEOUT"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.Timeout = d
		}
	}
	if v := getenv(envPrefix + "FRESHNESS_TTL"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.FreshnessTTL = d
		}
	}
	if v := getenv(envPrefix + "SOURCE_FACT"); v != "" {
		cfg.SourceFact = v
	}
	if v := getenv(envPrefix + "SOURCE_FACT_ENABLED"); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			cfg.SourceFactEnabled = b
		}
	}
	if v := getenv(envPrefix + "FACTS_TTL"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.FactsTTL = d
		}
	}
	if v := getenv(envPrefix + "FACTS_CACHE_BYTES"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			cfg.CacheBytes = n
		}
	}
	if v := getenv(envPrefix + "HEALTH_PROBE_ENABLED"); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			cfg.HealthProbe = b
		}
	}
	if v := getenv(envPrefix + "HEALTH_PROBE_PATH"); v != "" {
		cfg.HealthProbePath = v
	}
	if v := getenv(envPrefix + "HEALTH_PROBE_INTERVAL"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.HealthProbeInterval = d
		}
	}
	if v := getenv(envPrefix + "HEALTH_PROBE_TIMEOUT"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.HealthProbeTimeout = d
		}
	}
	if v := getenv(envPrefix + "HEALTH_PROBE_FAILURES"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			cfg.HealthProbeFailures = n
		}
	}
	if v := getenv(envPrefix + "HEALTH_PROBE_SUCCESSES"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			cfg.HealthProbeSuccesses = n
		}
	}
	if v := getenv(envPrefix + "DATABASE_URL"); v != "" {
		cfg.DatabaseURL = v
	}
	if v := getenv(envPrefix + "ADMIN_TOKEN"); v != "" {
		cfg.AdminToken = v
	}
	if v := getenv(envPrefix + "TOKEN_PEPPER"); v != "" {
		cfg.TokenPepper = v
	}
	if v := getenv(envPrefix + "MAX_TOKEN_TTL"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			cfg.envErr = fmt.Errorf("%sMAX_TOKEN_TTL: %w", envPrefix, err)
		} else {
			cfg.MaxTokenTTL = d
		}
	}
	if v := getenv(envPrefix + "PROTECTED_CERTNAMES"); v != "" {
		cfg.ProtectedCertnames = splitList(v)
	}
	if v := getenv(envPrefix + "BACKENDS"); v != "" {
		if bs := parseBackends(v); len(bs) > 0 {
			cfg.Backends = bs
		}
	}
	for i := range cfg.Backends {
		applyBackendEnv(&cfg.Backends[i], getenv)
	}
}

// applyBackendEnv reads PDBMUX_BACKEND_<NAME>_* for one backend, NAME being the
// backend name upper-cased with every other character turned into "_".
func applyBackendEnv(b *Backend, getenv func(string) string) {
	prefix := envPrefix + "BACKEND_" + envName(b.Name) + "_"
	for suffix, field := range map[string]*string{
		"TLS_CERT_FILE": &b.TLSCertFile,
		"TLS_KEY_FILE":  &b.TLSKeyFile,
		"TLS_CA_FILE":   &b.TLSCAFile,
		"PUPPETCA_URL":  &b.PuppetCAURL,
	} {
		if v := getenv(prefix + suffix); v != "" {
			*field = v
		}
	}
}

func envName(name string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z':
			return r - 'a' + 'A'
		case r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
			return r
		}
		return '_'
	}, name)
}

// Parses the PDBMUX_BACKENDS form "name=url,name=url"; entries without an "=" are skipped.
func parseBackends(s string) []Backend {
	var out []Backend
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		name, url, ok := strings.Cut(part, "=")
		name, url = strings.TrimSpace(name), strings.TrimSpace(url)
		if !ok || name == "" || url == "" {
			continue
		}
		out = append(out, Backend{Name: name, URL: url})
	}
	return out
}

func splitList(s string) []string {
	var out []string
	for _, part := range strings.Split(s, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}

// configHint names the file a user should edit: the one actually loaded, else
// the default write target.
func (c Config) configHint() string {
	if c.sourcePath != "" {
		return c.sourcePath
	}
	return ConfigPath()
}

// backendHost is the upstream's hostname, the value of the source fact.
func backendHost(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	return strings.ToLower(u.Hostname())
}

func (c Config) Validate() error {
	if len(c.Backends) == 0 {
		return fmt.Errorf("no backends configured: set %sBACKENDS to \"name=url,name=url\" or add a backends list to %s",
			envPrefix, c.configHint())
	}
	seen := map[string]bool{}
	hosts := map[string]string{}
	for _, b := range c.Backends {
		if b.Name == "" || b.URL == "" {
			return fmt.Errorf("backend requires both name and url: %+v", b)
		}
		if seen[b.Name] {
			return fmt.Errorf("duplicate backend name %q", b.Name)
		}
		seen[b.Name] = true
		if err := validateBackendUpstream(b); err != nil {
			return err
		}
		if !c.SourceFactEnabled {
			continue
		}
		host := backendHost(b.URL)
		if host == "" {
			return fmt.Errorf("backend %q url %q has no host", b.Name, b.URL)
		}
		if other, dup := hosts[host]; dup {
			return fmt.Errorf("backends %q and %q share host %q; %s values would collide", other, b.Name, host, c.SourceFact)
		}
		hosts[host] = b.Name
	}
	switch c.Merge {
	case mergeFreshness, mergeStatic:
	default:
		return fmt.Errorf("merge must be %q or %q, got %q", mergeFreshness, mergeStatic, c.Merge)
	}
	if c.Timeout <= 0 {
		return fmt.Errorf("timeout must be positive")
	}
	if c.SourceFactEnabled && c.SourceFact == "" {
		return fmt.Errorf("source_fact must be non-empty, or set source_fact_enabled to false")
	}
	if c.FactsTTL < 0 {
		return fmt.Errorf("facts_ttl must not be negative (0 disables the cache)")
	}
	if c.CacheBytes < 0 {
		return fmt.Errorf("facts_cache_bytes must not be negative")
	}
	if c.HealthProbe {
		if c.HealthProbePath == "" {
			return fmt.Errorf("health_probe_path must be non-empty, or set health_probe_enabled to false")
		}
		if !strings.HasPrefix(c.HealthProbePath, "/") {
			return fmt.Errorf("health_probe_path must start with /, got %q", c.HealthProbePath)
		}
		if c.HealthProbeInterval <= 0 {
			return fmt.Errorf("health_probe_interval must be positive")
		}
		if c.HealthProbeTimeout <= 0 {
			return fmt.Errorf("health_probe_timeout must be positive")
		}
		if c.HealthProbeFailures < 1 {
			return fmt.Errorf("health_probe_failures must be at least 1")
		}
		if c.HealthProbeSuccesses < 1 {
			return fmt.Errorf("health_probe_successes must be at least 1")
		}
	}
	return c.validateAuth()
}

// validateBackendUpstream checks the TLS files load and the CA URL parses, so a
// broken mount fails at start rather than on the first request.
func validateBackendUpstream(b Backend) error {
	if (b.TLSCertFile == "") != (b.TLSKeyFile == "") {
		return fmt.Errorf("backend %q: tls_cert_file and tls_key_file must be set together", b.Name)
	}
	if _, err := newBackendTLSConfig(b); err != nil {
		return fmt.Errorf("backend %q: %w", b.Name, err)
	}
	if b.PuppetCAURL != "" {
		u, err := url.Parse(b.PuppetCAURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" ||
			u.User != nil || (u.Path != "" && u.Path != "/") || u.Opaque != "" || strings.ContainsAny(b.PuppetCAURL, "?#") {
			return fmt.Errorf("backend %q: puppetca_url must be an http(s) scheme and host[:port] only", b.Name)
		}
	}
	return nil
}

func (c Config) validateAuth() error {
	if c.envErr != nil {
		return c.envErr
	}
	for _, p := range normaliseProtected(c.ProtectedCertnames) {
		if !validCertnamePattern(p) {
			return fmt.Errorf("protected_certnames: invalid glob %q", p)
		}
	}
	if strings.TrimSpace(c.AdminToken) != c.AdminToken {
		return fmt.Errorf("admin_token must not have leading or trailing whitespace")
	}
	if strings.TrimSpace(c.TokenPepper) != c.TokenPepper {
		return fmt.Errorf("token_pepper must not have leading or trailing whitespace")
	}
	if c.MaxTokenTTL < time.Second {
		return fmt.Errorf("max_token_ttl must be at least 1s")
	}
	if c.AdminToken != "" && len(c.AdminToken) < minSecretBytes {
		return fmt.Errorf("admin_token must be at least %d bytes", minSecretBytes)
	}
	if c.TokenPepper != "" && len(c.TokenPepper) < minSecretBytes {
		return fmt.Errorf("token_pepper must be at least %d bytes", minSecretBytes)
	}
	if c.DatabaseURL == "" {
		if c.AdminToken != "" {
			return fmt.Errorf("admin_token requires database_url")
		}
		return nil
	}
	if c.TokenPepper == "" {
		return fmt.Errorf("token_pepper must be set when database_url is set")
	}
	return nil
}

// normaliseProtected trims and lowercases the protected globs, dropping blanks,
// so they compare against the lowercase certnames authorize accepts.
func normaliseProtected(in []string) []string {
	out := make([]string, 0, len(in))
	for _, p := range in {
		if p = strings.ToLower(strings.TrimSpace(p)); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// authEnabled reports whether the token store, admin API and bearer routes are on.
func (c Config) authEnabled() bool { return c.DatabaseURL != "" }

// cacheEnabled reports whether the merged /nodes cache should be built: both a
// TTL and a byte budget are required.
func (c Config) cacheEnabled() bool { return c.FactsTTL > 0 && c.CacheBytes > 0 }

func writeDefaultConfig(path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("creating config dir: %w", err)
	}
	if _, err := os.Stat(path); err == nil {
		return fmt.Errorf("config already exists at %s", path)
	}
	data, _ := yaml.Marshal(ExampleConfig())
	header := []byte("# pdbmux configuration\n" +
		"# A merging proxy presenting one PuppetDB v4 query surface over several\n" +
		"# PuppetDB backends. The backend URLs below are placeholders — edit them.\n" +
		"# Env overrides: PDBMUX_LISTEN, PDBMUX_MERGE, PDBMUX_TIMEOUT,\n" +
		"#   PDBMUX_FRESHNESS_TTL, PDBMUX_FACTS_TTL, PDBMUX_FACTS_CACHE_BYTES,\n" +
		"#   PDBMUX_BACKENDS (name=url,name=url),\n" +
		"#   PDBMUX_SOURCE_FACT, PDBMUX_SOURCE_FACT_ENABLED,\n" +
		"#   PDBMUX_HEALTH_PROBE_ENABLED, PDBMUX_HEALTH_PROBE_PATH,\n" +
		"#   PDBMUX_HEALTH_PROBE_INTERVAL, PDBMUX_HEALTH_PROBE_TIMEOUT,\n" +
		"#   PDBMUX_HEALTH_PROBE_FAILURES, PDBMUX_HEALTH_PROBE_SUCCESSES,\n" +
		"#   PDBMUX_DATABASE_URL, PDBMUX_ADMIN_TOKEN, PDBMUX_TOKEN_PEPPER,\n" +
		"#   PDBMUX_PROTECTED_CERTNAMES (glob,glob), PDBMUX_MAX_TOKEN_TTL,\n" +
		"#   PDBMUX_BACKEND_<NAME>_{TLS_CERT_FILE,TLS_KEY_FILE,TLS_CA_FILE,PUPPETCA_URL}.\n" +
		"# facts_ttl caches merged /nodes in memory; it is capped at 30s (a larger\n" +
		"# value is clamped) and 0 disables the cache. Fact answers are never cached.\n" +
		"# health_probe_* polls each backend's status endpoint so queries skip a\n" +
		"# backend that is down; when every backend is down all are queried anyway.\n" +
		"# database_url enables authenticated operations (token store, admin API).\n\n")
	if err := os.WriteFile(path, append(header, data...), 0o644); err != nil {
		return fmt.Errorf("writing config: %w", err)
	}
	fmt.Println("Config written to", path)
	return nil
}

func durationString(d time.Duration) string {
	if d == 0 {
		return "0"
	}
	return strconv.FormatFloat(d.Seconds(), 'f', -1, 64) + "s"
}
