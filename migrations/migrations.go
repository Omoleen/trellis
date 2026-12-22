// Package migrations holds the core platform migrations: roles, the queue's
// schema and the platform tables. `trellis add-migrations` copies them into
// an app's migrations folder, where they are the first files in the one
// sequence (M1). FS is also used by the platform's own tests.
package migrations

import "embed"

//go:embed *.sql
var FS embed.FS
