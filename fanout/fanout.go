package fanout

import (
	"context"
	"errors"
	"fmt"

	"golang.org/x/sync/errgroup"

	"github.com/omoleen/trellis/database"
)

// Run calls fn(ctx, i) for every i in [0, n) with at most limit calls in
// flight. The first error cancels the rest. Panics become errors. It refuses
// to run inside a database transaction (D9).
func Run(ctx context.Context, limit, n int, fn func(ctx context.Context, i int) error) error {
	if database.InTx(ctx) {
		return errors.New("fanout: called inside a database transaction")
	}
	if limit <= 0 {
		return errors.New("fanout: limit must be positive")
	}
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(limit)
	for i := range n {
		g.Go(func() (err error) {
			defer func() {
				if r := recover(); r != nil {
					err = fmt.Errorf("fanout task %d panicked: %v", i, r)
				}
			}()
			return fn(gctx, i)
		})
	}
	return g.Wait()
}
