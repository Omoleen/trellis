package paging_test

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/omoleen/trellis/apperr"
	"github.com/omoleen/trellis/paging"
)

type row struct {
	at time.Time
	id uuid.UUID
}

func key(r row) paging.Cursor { return paging.Cursor{CreatedAt: r.at, ID: r.id} }

func rows(n int) []row {
	out := make([]row, n)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := range out {
		out[i] = row{at: base.Add(-time.Duration(i) * time.Minute), id: uuid.New()}
	}
	return out
}

func TestParseDefaultsAndLimits(t *testing.T) {
	t.Parallel()
	r, err := paging.Parse("", "")
	if err != nil || r.Limit != 50 || r.After != nil || r.Fetch() != 51 {
		t.Fatalf("defaults: %+v, %v", r, err)
	}
	if r, err := paging.Parse("200", ""); err != nil || r.Limit != 200 {
		t.Fatalf("max: %+v, %v", r, err)
	}
	for _, bad := range []string{"0", "201", "-1", "ten"} {
		if _, err := paging.Parse(bad, ""); !errors.Is(err, apperr.ErrInvalidInput) {
			t.Errorf("limit %q: %v, want invalid input", bad, err)
		}
	}
}

func TestPagesWalkTheWholeListOnce(t *testing.T) {
	t.Parallel()
	all := rows(7)
	var seen []uuid.UUID
	cursor := ""
	for pages := 0; ; pages++ {
		if pages > 5 {
			t.Fatal("pagination did not end")
		}
		req, err := paging.Parse("3", cursor)
		if err != nil {
			t.Fatal(err)
		}
		// What the keyset query returns: rows after the cursor, Fetch() of them.
		var fetched []row
		for _, r := range all {
			if req.After == nil || r.at.Before(req.After.CreatedAt) {
				fetched = append(fetched, r)
			}
			if len(fetched) == req.Fetch() {
				break
			}
		}
		page := paging.NewPage(req, fetched, key)
		for _, r := range page.Items {
			seen = append(seen, r.id)
		}
		if page.NextCursor == "" {
			break
		}
		cursor = page.NextCursor
	}
	if len(seen) != 7 {
		t.Fatalf("saw %d rows, want 7", len(seen))
	}
	for i, r := range all {
		if seen[i] != r.id {
			t.Fatalf("row %d out of order or repeated", i)
		}
	}
}

func TestLastPageHasNoCursorAndEmptyListIsAnArray(t *testing.T) {
	t.Parallel()
	req, _ := paging.Parse("5", "")
	if p := paging.NewPage(req, rows(5), key); p.NextCursor != "" || len(p.Items) != 5 {
		t.Fatalf("exactly a page: %+v", p)
	}
	if p := paging.NewPage(req, []row(nil), key); p.Items == nil || len(p.Items) != 0 {
		t.Fatal(`an empty page must encode as "items": []`)
	}
}

func TestInvalidCursorsAreInvalidInput(t *testing.T) {
	t.Parallel()
	for _, bad := range []string{"not base64!", "e30", "eyJ0IjoieCJ9"} { // garbage, {}, {"t":"x"}
		if _, err := paging.Parse("", bad); !errors.Is(err, apperr.ErrInvalidInput) {
			t.Errorf("cursor %q: %v, want invalid input", bad, err)
		}
	}
}
