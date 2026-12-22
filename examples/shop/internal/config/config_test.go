package config_test

import (
	"strings"
	"testing"

	"github.com/omoleen/trellis/examples/shop/internal/config"
)

func set(t *testing.T, kv map[string]string) {
	t.Helper()
	base := map[string]string{"DATABASE_URL": "postgres://x", "OIDC_ISSUER": "http://idp", "API_AUDIENCE": "https://api"}
	for k, v := range kv {
		base[k] = v
	}
	for k, v := range base {
		t.Setenv(k, v)
	}
}

func TestDefaultsLoad(t *testing.T) {
	set(t, nil)
	cfg, err := config.Load("api", "test")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.HTTPAddr != ":8080" || cfg.QueueBackend != "postgres" || cfg.Role != "api" || cfg.WorkerQueues == "" {
		t.Fatalf("defaults: %+v", cfg)
	}
}

func TestMissingRequiredVariables(t *testing.T) {
	t.Setenv("DATABASE_URL", "")
	t.Setenv("OIDC_ISSUER", "")
	t.Setenv("API_AUDIENCE", "")
	if _, err := config.Load("api", "test"); err == nil || !strings.Contains(err.Error(), "DATABASE_URL") {
		t.Fatalf("got %v", err)
	}
}

func TestEveryBadValueIsReportedAtOnce(t *testing.T) {
	set(t, map[string]string{
		"APP_ENV": "production", "QUEUE_BACKEND": "memory", "PUBSUB_BACKEND": "kafka",
		"TRUSTED_PROXY_CIDRS": "10.0.0.0/8,nonsense", "CORS_ORIGINS": "*", "DB_MAX_CONNS": "0",
	})
	_, err := config.Load("migrate", "test")
	if err == nil {
		t.Fatal("bad configuration accepted")
	}
	for _, want := range []string{"PUBSUB_BACKEND", "cannot be memory outside", "nonsense", "CORS_ORIGINS", "DB_MAX_CONNS", "MIGRATOR_DATABASE_URL"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error does not mention %s:\n%v", want, err)
		}
	}
}
