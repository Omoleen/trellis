// Command trellis is the platform's tooling: checks that run in CI and
// helpers that set up an app.
package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/omoleen/trellis/internal/tools/addmigrations"
	"github.com/omoleen/trellis/internal/tools/migrationcheck"
	"github.com/omoleen/trellis/internal/tools/querycheck"
	"github.com/omoleen/trellis/migrations"
)

const usage = `usage: trellis <command> [flags] <dir>

  add-migrations <dir>                 copy the core platform migrations into <dir>
  check-migrations <dir>               check the migrations folder (BASE §5.1)
  check-queries [-strict a,b] <root>   check table ownership and cross-domain reads (L5-L8, D12, L11)
`

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

// run returns the exit code: 0 ok, 1 findings, 2 usage or I/O errors.
func run(args []string, stdout, stderr io.Writer) int {
	if len(args) < 1 {
		fmt.Fprint(stderr, usage)
		return 2
	}
	fs := flag.NewFlagSet(args[0], flag.ContinueOnError)
	fs.SetOutput(stderr)
	strict := fs.String("strict", os.Getenv("DB_STRICT_DOMAINS"), "domains that may not read other domains (check-queries)")
	if err := fs.Parse(args[1:]); err != nil || fs.NArg() != 1 {
		fmt.Fprint(stderr, usage)
		return 2
	}
	dir := fs.Arg(0)
	report := func(lines []string, err error) int {
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 2
		}
		for _, l := range lines {
			fmt.Fprintln(stdout, l)
		}
		if len(lines) > 0 {
			return 1
		}
		return 0
	}
	switch args[0] {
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
		return report(lines(findings), err)
	case "check-queries":
		var domains []string
		if *strict != "" {
			domains = strings.Split(*strict, ",")
		}
		r, err := querycheck.Check(dir, domains)
		if err == nil {
			for _, s := range r.Sagas {
				fmt.Fprintln(stdout, "saga candidate:", s) // listed for review, not a failure
			}
		}
		return report(lines(r.Findings), err)
	}
	fmt.Fprint(stderr, usage)
	return 2
}

func lines[T fmt.Stringer](items []T) []string {
	out := make([]string, len(items))
	for i, it := range items {
		out[i] = it.String()
	}
	return out
}
