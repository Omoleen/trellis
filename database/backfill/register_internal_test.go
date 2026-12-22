package backfill

import (
	"context"
	"database/sql"
	"testing"
)

// White-box (T15): Register takes its name from the caller's file, which a
// test cannot choose, so the validation is tested through register.

func mustPanic(t *testing.T, fn func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatal("did not panic")
		}
	}()
	fn()
}

func TestRegisterNeedsExactlyOneOfStatementOrBatch(t *testing.T) {
	batch := func(context.Context, *sql.Tx, int) (int64, error) { return 0, nil }
	mustPanic(t, func() { register("/m/09001_data_neither.go", Spec{}) })
	mustPanic(t, func() { register("/m/09002_data_both.go", Spec{Statement: "UPDATE x", Batch: batch}) })
}

func TestRegisterRefusesDuplicates(t *testing.T) {
	register("/m/09003_data_once.go", Spec{Statement: "UPDATE x"})
	mustPanic(t, func() { register("/other/09003_data_once.go", Spec{Statement: "UPDATE x"}) })
}

func TestRegisterAppliesDefaults(t *testing.T) {
	register("/m/09004_data_defaults.go", Spec{Statement: "UPDATE x"})
	s, ok := lookup("09004_data_defaults")
	if !ok {
		t.Fatal("not registered under the file's base name without .go")
	}
	if s.BatchSize != 1000 || s.Pause.Milliseconds() != 50 || s.LockTimeout.Seconds() != 2 || s.StatementTimeout.Seconds() != 30 {
		t.Fatalf("defaults = %+v", s)
	}
}
