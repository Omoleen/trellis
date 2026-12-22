// Package paging implements keyset pagination for list endpoints (§4.4):
// ?limit= (default 50, max 200) and an opaque ?cursor= that encodes the last
// row's sort key (created_at, id).
package paging

import (
	"encoding/base64"
	"encoding/json"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/omoleen/trellis/apperr"
)

const (
	DefaultLimit = 50
	MaxLimit     = 200
)

// Cursor is a row's position in (created_at DESC, id DESC) order.
type Cursor struct {
	CreatedAt time.Time `json:"t"`
	ID        uuid.UUID `json:"id"`
}

// Page is the response shape of every list endpoint.
type Page[T any] struct {
	Items      []T    `json:"items"`
	NextCursor string `json:"next_cursor,omitempty"`
}

// Request is a validated page request. After is nil on the first page.
type Request struct {
	Limit int
	After *Cursor
}

// Parse validates ?limit= and ?cursor=. Bad values are invalid input (400).
func Parse(limit, cursor string) (Request, error) {
	r := Request{Limit: DefaultLimit}
	if limit != "" {
		n, err := strconv.Atoi(limit)
		if err != nil || n < 1 || n > MaxLimit {
			return Request{}, apperr.Invalid("invalid limit",
				apperr.FieldViolation{Field: "limit", Description: "must be between 1 and " + strconv.Itoa(MaxLimit)})
		}
		r.Limit = n
	}
	if cursor != "" {
		c, err := decode(cursor)
		if err != nil {
			return Request{}, apperr.Invalid("invalid cursor",
				apperr.FieldViolation{Field: "cursor", Description: "use the next_cursor of a previous page"})
		}
		r.After = &c
	}
	return r, nil
}

// Fetch is how many rows the query selects: one more than the page, which
// tells whether a next page exists.
func (r Request) Fetch() int { return r.Limit + 1 }

// NewPage builds the page from up to Fetch() rows; key gives a row's cursor.
func NewPage[T any](r Request, rows []T, key func(T) Cursor) Page[T] {
	if rows == nil {
		rows = []T{}
	}
	if len(rows) <= r.Limit {
		return Page[T]{Items: rows}
	}
	items := rows[:r.Limit]
	return Page[T]{Items: items, NextCursor: encode(key(items[len(items)-1]))}
}

func encode(c Cursor) string {
	b, _ := json.Marshal(c) // a struct of a time and a UUID always marshals
	return base64.RawURLEncoding.EncodeToString(b)
}

func decode(s string) (Cursor, error) {
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return Cursor{}, err
	}
	var c Cursor
	if err := json.Unmarshal(b, &c); err != nil {
		return Cursor{}, err
	}
	if c.CreatedAt.IsZero() || c.ID == uuid.Nil {
		return Cursor{}, apperr.ErrInvalidInput
	}
	return c, nil
}
