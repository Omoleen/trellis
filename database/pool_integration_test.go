//go:build integration

package database_test

import (
	"context"
	"testing"
	"time"

	"github.com/omoleen/trellis/database"
)

func TestPoolSessionSettings(t *testing.T) {
	t.Parallel()
	db := pg.DB(t)
	ctx := context.Background()
	pool, err := database.NewPool(ctx, db.AppURL, "trellis-pool-test", 3, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if got := pool.Config().MaxConns; got != 3 {
		t.Fatalf("MaxConns = %d, want 3 (C1: never the library default)", got)
	}
	var app, searchPath, stmt, idle string
	if err := pool.QueryRow(ctx, `SELECT current_setting('application_name'), current_setting('search_path'),
		current_setting('statement_timeout'), current_setting('idle_in_transaction_session_timeout')`).
		Scan(&app, &searchPath, &stmt, &idle); err != nil {
		t.Fatal(err)
	}
	if app != "trellis-pool-test" {
		t.Errorf("application_name = %q", app)
	}
	if searchPath != `""` && searchPath != "" {
		t.Errorf("search_path = %q, want empty (D11)", searchPath)
	}
	if stmt != "30s" {
		t.Errorf("statement_timeout = %q, want 30s", stmt)
	}
	if idle != "1min" {
		t.Errorf("idle_in_transaction_session_timeout = %q, want 1min", idle)
	}
	// D11: an unqualified name does not resolve.
	if _, err := pool.Exec(ctx, `SELECT 1 FROM invoices`); err == nil {
		t.Error("unqualified table name resolved despite an empty search_path")
	}
}

func TestPoolLimitsAreSetExplicitly(t *testing.T) {
	t.Parallel()
	pool, err := database.NewPool(context.Background(), pg.DB(t).AppURL, "limits", 7, 2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	c := pool.Config()
	if c.MaxConns != 7 || c.MinConns != 2 || c.MaxConnLifetime != 30*time.Minute || c.MaxConnLifetimeJitter != 5*time.Minute ||
		c.MaxConnIdleTime != 5*time.Minute || c.HealthCheckPeriod != 30*time.Second {
		t.Fatalf("pool limits (C1) = max %d min %d lifetime %s jitter %s idle %s health %s",
			c.MaxConns, c.MinConns, c.MaxConnLifetime, c.MaxConnLifetimeJitter, c.MaxConnIdleTime, c.HealthCheckPeriod)
	}
}
