// Package config is the app's configuration: the environment, parsed once
// and validated before anything starts (BASE §10.4).
package config

import (
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strings"
	"time"

	"github.com/caarlos0/env/v11"
)

type Config struct {
	Env                 string        `env:"APP_ENV" envDefault:"local"` // local | staging | production
	ServiceName         string        `env:"SERVICE_NAME" envDefault:"shop"`
	Version             string        `env:"-"` // set by main from -ldflags
	Role                string        `env:"-"` // set by main: api | worker | migrate | seed
	InstanceID          string        `env:"INSTANCE_ID"`
	HTTPAddr            string        `env:"HTTP_ADDR" envDefault:":8080"`
	DatabaseURL         string        `env:"DATABASE_URL,required,notEmpty"` // app_rw
	MigratorDatabaseURL string        `env:"MIGRATOR_DATABASE_URL"`          // app_owner; cmd/migrate only
	DBMaxConns          int32         `env:"DB_MAX_CONNS" envDefault:"20"`
	DBMinConns          int32         `env:"DB_MIN_CONNS" envDefault:"2"`
	StrictDomains       []string      `env:"DB_STRICT_DOMAINS" envSeparator:","`
	OIDCIssuer          string        `env:"OIDC_ISSUER,required,notEmpty"`
	APIAudience         string        `env:"API_AUDIENCE,required,notEmpty"`
	CORSOrigins         []string      `env:"CORS_ORIGINS" envSeparator:","`
	TrustedProxyCIDRs   []string      `env:"TRUSTED_PROXY_CIDRS" envSeparator:","`
	QueueBackend        string        `env:"QUEUE_BACKEND" envDefault:"postgres"` // postgres | memory
	WorkerQueues        string        `env:"WORKER_QUEUES" envDefault:"default:10,events:8,external:4"`
	PubSubBackend       string        `env:"PUBSUB_BACKEND" envDefault:"postgres"` // postgres | memory
	CacheBackend        string        `env:"CACHE_BACKEND" envDefault:"memory"`    // memory | none
	RateLimitRPS        float64       `env:"RATE_LIMIT_RPS" envDefault:"50"`       // per tenant and client, all replicas together
	RateLimitBurst      int           `env:"RATE_LIMIT_BURST" envDefault:"100"`
	LogLevel            string        `env:"LOG_LEVEL" envDefault:"info"`
	LogFormat           string        `env:"LOG_FORMAT" envDefault:"json"`
	OTLPExport          bool          `env:"OTEL_EXPORT" envDefault:"false"`
	TraceSampleRatio    float64       `env:"TRACE_SAMPLE_RATIO" envDefault:"0.1"`
	BackfillInline      time.Duration `env:"BACKFILL_INLINE_BUDGET" envDefault:"60s"`
	ShutdownIntake      time.Duration `env:"SHUTDOWN_INTAKE" envDefault:"20s"`
	ShutdownProcessing  time.Duration `env:"SHUTDOWN_PROCESSING" envDefault:"30s"`
	ShutdownClose       time.Duration `env:"SHUTDOWN_CLOSE" envDefault:"5s"`
}

// Load parses the environment and validates it. The error names every bad
// variable at once.
func Load(role, version string) (Config, error) {
	cfg, err := env.ParseAs[Config]()
	if err != nil {
		return Config{}, err
	}
	cfg.Role, cfg.Version = role, version
	return cfg, cfg.Validate()
}

func (c Config) Validate() error {
	var errs []error
	bad := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	if !slices.Contains([]string{"local", "staging", "production"}, c.Env) {
		bad("APP_ENV %q: want local, staging or production", c.Env)
	}
	if !slices.Contains([]string{"postgres", "memory"}, c.QueueBackend) {
		bad("QUEUE_BACKEND %q: want postgres or memory", c.QueueBackend)
	}
	if !slices.Contains([]string{"postgres", "memory"}, c.PubSubBackend) {
		bad("PUBSUB_BACKEND %q: want postgres or memory", c.PubSubBackend)
	}
	if !slices.Contains([]string{"memory", "none"}, c.CacheBackend) {
		bad("CACHE_BACKEND %q: want memory or none", c.CacheBackend)
	}
	// R5: an in-process backend cannot work across replicas.
	if c.Env != "local" && (c.QueueBackend == "memory" || c.PubSubBackend == "memory") {
		bad("QUEUE_BACKEND and PUBSUB_BACKEND cannot be memory outside APP_ENV=local (several replicas run)")
	}
	if c.DBMaxConns <= 0 || c.DBMinConns < 0 || c.DBMinConns > c.DBMaxConns {
		bad("DB_MAX_CONNS (%d) and DB_MIN_CONNS (%d): want 0 <= min <= max, max > 0", c.DBMaxConns, c.DBMinConns)
	}
	if c.RateLimitRPS <= 0 || c.RateLimitBurst <= 0 {
		bad("RATE_LIMIT_RPS and RATE_LIMIT_BURST must be positive")
	}
	for _, cidr := range c.TrustedProxyCIDRs {
		if _, err := netip.ParsePrefix(strings.TrimSpace(cidr)); err != nil {
			bad("TRUSTED_PROXY_CIDRS: %q is not a CIDR", cidr)
		}
	}
	if slices.Contains(c.CORSOrigins, "*") {
		bad("CORS_ORIGINS: list exact origins; * cannot be used with credentials")
	}
	if c.Role == "migrate" && c.MigratorDatabaseURL == "" {
		bad("MIGRATOR_DATABASE_URL is required for migrate")
	}
	return errors.Join(errs...)
}

// TrustedProxies parses TRUSTED_PROXY_CIDRS (validated by Validate).
func (c Config) TrustedProxies() []netip.Prefix {
	var out []netip.Prefix
	for _, cidr := range c.TrustedProxyCIDRs {
		if p, err := netip.ParsePrefix(strings.TrimSpace(cidr)); err == nil {
			out = append(out, p)
		}
	}
	return out
}
