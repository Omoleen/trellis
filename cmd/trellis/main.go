// Command trellis is the platform's tooling: checks that run in CI and
// helpers that set up an app.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/omoleen/trellis/internal/tools/addmigrations"
	"github.com/omoleen/trellis/internal/tools/gatecheck"
	"github.com/omoleen/trellis/internal/tools/migrationcheck"
	"github.com/omoleen/trellis/internal/tools/mutationfloor"
	"github.com/omoleen/trellis/internal/tools/querycheck"
	"github.com/omoleen/trellis/internal/tools/scaffold"
	"github.com/omoleen/trellis/internal/tools/tenancy"
	"github.com/omoleen/trellis/migrations"
)

const usage = `usage: trellis <command> [flags] <args>

  new app -module <path> [-name n] [-tenancy rls|none] [-trellis <checkout>] <dir>
                                       a new app with no domains yet; tenancy rls
                                       (the default): tenant_id and row-level security
                                       on every table; none: one organisation per
                                       deployment (recorded in trellis.yaml)
  new domain [-root .] <name>          a domain: root, ownership, transport, module, migration
  new feature [-root .] [-entity E] <domain> <name>
                                       a write feature: table, queries, service, routes, tests

  add-migrations <dir>                 copy the core platform migrations into <dir>
  check-migrations <dir>               check the migrations folder (BASE §5.1); the
                                       tenancy is read from trellis.yaml beside it
  check-queries [-strict a,b] <root>   check table ownership and cross-domain reads (L5-L8, D12, L11)
  check-gate [-root .] [-test-results go-test.json] [-changed files.txt] [-no-design reason] <designs>
                                       check the Service Design Gate's evidence (SERVICES §3)
  check-mutation-floor [-status mewt-status.json] [-update] <floor-file>
                                       check mutation kill rates against their floors (T16)
`

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

// run returns the exit code: 0 ok, 1 findings, 2 usage or I/O errors.
func run(args []string, stdout, stderr io.Writer) int {
	if len(args) < 1 {
		_, _ = fmt.Fprint(stderr, usage)
		return 2
	}
	if args[0] == "new" {
		return runNew(args[1:], stdout, stderr, scaffold.Exec)
	}
	fs := flag.NewFlagSet(args[0], flag.ContinueOnError)
	fs.SetOutput(stderr)
	strict := fs.String("strict", os.Getenv("DB_STRICT_DOMAINS"), "domains that may not read other domains (check-queries)")
	root := fs.String("root", ".", "the repository (check-gate)")
	testResults := fs.String("test-results", "", "go test -json output: traceability tests must have passed (check-gate)")
	changed := fs.String("changed", "", "a file listing the PR's changed paths, one per line (check-gate)")
	noDesign := fs.String("no-design", "", "the PR's reason for needing no design (check-gate)")
	status := fs.String("status", "mutation-status.json", "mewt status --format json output (check-mutation-floor)")
	update := fs.Bool("update", false, "raise floors to the new rates (check-mutation-floor)")
	if err := fs.Parse(args[1:]); err != nil || fs.NArg() != 1 {
		_, _ = fmt.Fprint(stderr, usage)
		return 2
	}
	dir := fs.Arg(0)
	report := func(lines []string, err error) int {
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 2
		}
		for _, l := range lines {
			_, _ = fmt.Fprintln(stdout, l)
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
			_, _ = fmt.Fprintln(stdout, "added", w)
		}
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	case "check-migrations":
		mode, err := tenancy.Read(filepath.Dir(filepath.Clean(dir)))
		if err != nil {
			return report(nil, err)
		}
		findings, err := migrationcheck.Check(dir, mode)
		return report(lines(findings), err)
	case "check-queries":
		var domains []string
		if *strict != "" {
			domains = strings.Split(*strict, ",")
		}
		r, err := querycheck.Check(dir, domains)
		if err == nil {
			for _, s := range r.Sagas {
				_, _ = fmt.Fprintln(stdout, "saga candidate:", s) // listed for review, not a failure
			}
		}
		return report(lines(r.Findings), err)
	case "check-gate":
		opts := gatecheck.Options{Root: *root, TestResults: *testResults, NoDesign: *noDesign}
		if *changed != "" {
			raw, err := os.ReadFile(*changed)
			if err != nil {
				_, _ = fmt.Fprintln(stderr, err)
				return 2
			}
			opts.Changed = strings.Fields(string(raw))
		}
		findings, err := gatecheck.Check(dir, opts)
		return report(lines(findings), err)
	case "check-mutation-floor":
		f, err := os.Open(*status)
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 2
		}
		defer func() { _ = f.Close() }() // read-only
		rates, err := mutationfloor.Rates(f)
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 2
		}
		floors, err := mutationfloor.ReadFloors(dir)
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 2
		}
		findings, next := mutationfloor.Check(rates, floors, 0.005, *update)
		if *update {
			if err := mutationfloor.WriteFloors(dir, next); err != nil {
				_, _ = fmt.Fprintln(stderr, err)
				return 2
			}
		}
		for _, r := range rates {
			_, _ = fmt.Fprintf(stdout, "%-30s %.3f (%d/%d)\n", r.Package, r.Value, r.Caught, r.Tested)
		}
		return report(findings, nil)
	}
	_, _ = fmt.Fprint(stderr, usage)
	return 2
}

func lines[T fmt.Stringer](items []T) []string {
	out := make([]string, len(items))
	for i, it := range items {
		out[i] = it.String()
	}
	return out
}

func runNew(args []string, stdout, stderr io.Writer, runner scaffold.Runner) int {
	if len(args) < 1 {
		_, _ = fmt.Fprint(stderr, usage)
		return 2
	}
	fs := flag.NewFlagSet("new "+args[0], flag.ContinueOnError)
	fs.SetOutput(stderr)
	module := fs.String("module", "", "the new app's module path (new app)")
	name := fs.String("name", "", "the app's name: database and compose project (new app; default: the directory's name)")
	trellisPath := fs.String("trellis", "", "a local platform checkout to replace the module with (new app)")
	tenancyMode := fs.String("tenancy", "rls", "rls: tenant_id and row-level security on every table; none: one organisation per deployment (new app)")
	root := fs.String("root", ".", "the app's root (new domain, new feature)")
	entity := fs.String("entity", "", "the feature's entity type (new feature; default: the name, singular, capitalised)")
	if err := fs.Parse(args[1:]); err != nil {
		return 2
	}
	ctx := context.Background()
	var written []string
	var err error
	switch {
	case args[0] == "app" && fs.NArg() == 1:
		written, err = scaffold.NewApp(ctx, scaffold.AppOptions{Dir: fs.Arg(0), Module: *module, Name: *name, TrellisPath: *trellisPath, Tenancy: *tenancyMode}, runner)
	case args[0] == "domain" && fs.NArg() == 1:
		written, err = scaffold.NewDomain(*root, fs.Arg(0))
	case args[0] == "feature" && fs.NArg() == 2:
		written, err = scaffold.NewFeature(ctx, *root, fs.Arg(0), fs.Arg(1), *entity, runner)
	default:
		_, _ = fmt.Fprint(stderr, usage)
		return 2
	}
	for _, w := range written {
		_, _ = fmt.Fprintln(stdout, "wrote", w)
	}
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}
