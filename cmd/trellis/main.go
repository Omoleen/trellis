// Command trellis is the platform's tooling: checks that run in CI and
// helpers that set up an app.
package main

import (
	"fmt"
	"io"
	"os"

	"github.com/omoleen/trellis/internal/tools/addmigrations"
	"github.com/omoleen/trellis/internal/tools/migrationcheck"
	"github.com/omoleen/trellis/migrations"
)

const usage = `usage: trellis <command> [args]

  add-migrations <dir>     copy the core platform migrations into <dir>
  check-migrations <dir>   check the migrations folder (BASE §5.1)
`

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

// run returns the exit code: 0 ok, 1 findings, 2 usage or I/O errors.
func run(args []string, stdout, stderr io.Writer) int {
	if len(args) != 2 {
		fmt.Fprint(stderr, usage)
		return 2
	}
	cmd, dir := args[0], args[1]
	switch cmd {
	case "add-migrations":
		written, err := addmigrations.Copy(migrations.FS, dir)
		for _, w := range written {
			fmt.Fprintln(stdout, "added", w)
		}
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	case "check-migrations":
		findings, err := migrationcheck.Check(dir)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 2
		}
		for _, f := range findings {
			fmt.Fprintln(stdout, f)
		}
		if len(findings) > 0 {
			return 1
		}
		return 0
	}
	fmt.Fprint(stderr, usage)
	return 2
}
