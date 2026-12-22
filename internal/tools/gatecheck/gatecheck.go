// Package gatecheck is `trellis check-gate` (SERVICES §3): the evidence in
// each design's gate.md that a machine can verify. Whether the evidence
// proves the check stays a reviewer's judgement.
package gatecheck

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

type Finding struct {
	File, Rule, Message string
}

func (f Finding) String() string { return fmt.Sprintf("%s: %s: %s", f.File, f.Rule, f.Message) }

// Required IDs per gate type (SERVICES §3).
var (
	light = []string{"GE1", "GD1", "GD5", "GD11", "GP1", "GP2", "GP3"}
	full  = []string{"GE1", "GE2", "GE3", "GD1", "GD2", "GD3", "GD4", "GD5", "GD6", "GD7", "GD8", "GD9", "GD10", "GD11",
		"GP1", "GP2", "GP3", "GP4", "GP5", "GP6", "GP7", "GP8", "GP9"}
)

type Options struct {
	Root        string   // the repository, for evidence paths and tests
	TestResults string   // optional `go test -json` output: traceability tests must have passed
	Changed     []string // optional: paths the PR changes
	NoDesign    string   // optional: the PR's reason for needing no design
}

var (
	gateHeader = regexp.MustCompile(`^# Gate: .*\((light|full)\)`)
	idCell     = regexp.MustCompile(`^G[EDP]\d+$`)
	pathToken  = regexp.MustCompile("[`]?([A-Za-z0-9_./-]+\\.(?:md|go|sql|yaml|yml|proto|json|ts|tsx))[`]?")
	testName   = regexp.MustCompile(`\bTest[A-Za-z0-9_]+\b`)
)

// Check verifies every gate.md under designs.
func Check(designs string, opts Options) ([]Finding, error) {
	var out []Finding
	tests, err := declaredTests(opts.Root)
	if err != nil {
		return nil, err
	}
	passed, err := passedTests(opts.TestResults)
	if err != nil {
		return nil, err
	}
	var gates []string
	err = filepath.WalkDir(designs, func(path string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && d.Name() == "gate.md" {
			gates = append(gates, path)
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	passedGates := map[string]bool{}
	for _, g := range gates {
		fs, ok, err := checkGate(g, opts.Root, tests, passed)
		if err != nil {
			return nil, err
		}
		out = append(out, fs...)
		if ok {
			if rel, err := filepath.Rel(opts.Root, filepath.Dir(g)); err == nil {
				passedGates[filepath.ToSlash(rel)] = true
			}
		}
	}
	out = append(out, checkPR(opts, passedGates)...)
	return out, nil
}

func checkGate(path, root string, tests map[string]bool, passed map[string]bool) ([]Finding, bool, error) {
	src, err := os.ReadFile(path)
	if err != nil {
		return nil, false, err
	}
	var out []Finding
	add := func(rule, format string, args ...any) {
		out = append(out, Finding{path, rule, fmt.Sprintf(format, args...)})
	}
	dir := filepath.Dir(path)
	var kind, result string
	rows := map[string][3]string{}
	sc := bufio.NewScanner(bytes.NewReader(src))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if m := gateHeader.FindStringSubmatch(line); m != nil {
			kind = m[1]
		}
		if r, ok := strings.CutPrefix(line, "Result:"); ok {
			result = strings.Fields(r + " ?")[0]
		}
		cells := strings.Split(strings.Trim(line, "|"), "|")
		if len(cells) < 4 || !idCell.MatchString(strings.TrimSpace(cells[0])) {
			continue
		}
		id := strings.TrimSpace(cells[0])
		rows[id] = [3]string{strings.TrimSpace(cells[1]), strings.TrimSpace(cells[2]), strings.TrimSpace(cells[3])}
	}
	required := full
	switch kind {
	case "light":
		required = light
	case "full":
	default:
		add("gate", `no "# Gate: <domain> / <name> (light|full)" header`)
	}
	failing := 0
	for _, id := range required {
		row, ok := rows[id]
		if !ok {
			add(id, "missing from the gate")
			continue
		}
		result, evidence, action := row[0], row[1], row[2]
		switch result {
		case "PASS":
			if !citesExisting(evidence, dir, root) {
				add(id, "PASS cites no repository path that exists: %q", evidence)
			}
		case "FAIL":
			failing++
		case "N/A":
			if blank(evidence) && blank(action) {
				add(id, "N/A needs a reason")
			}
		default:
			add(id, "result %q is not PASS, FAIL or N/A", result)
		}
	}
	for id, row := range rows { // optional checks recorded on a light gate count too
		if !slices.Contains(required, id) && row[0] == "FAIL" {
			failing++
		}
	}
	switch {
	case result == "PASSED" && failing > 0:
		add("result", "PASSED with %d failing checks", failing)
	case result == "BLOCKED" && failing == 0 && len(out) == 0:
		add("result", "BLOCKED with no failing check")
	case result != "PASSED" && result != "BLOCKED":
		add("result", `no "Result: PASSED | BLOCKED" line`)
	}
	out = append(out, traceability(filepath.Join(dir, "design.md"), tests, passed)...)
	return out, result == "PASSED" && len(out) == 0, nil
}

func blank(s string) bool { return s == "" || s == "—" || s == "-" }

// citesExisting: at least one cited path exists, relative to the design's
// directory (design.md § Inputs) or to the repository root.
func citesExisting(evidence, dir, root string) bool {
	for _, m := range pathToken.FindAllStringSubmatch(evidence, -1) {
		for _, base := range []string{dir, root} {
			if _, err := os.Stat(filepath.Join(base, m[1])); err == nil {
				return true
			}
		}
	}
	return false
}

// traceability: every row of design.md's GD11 table names a test that exists
// (and passed, when results are given).
func traceability(design string, tests, passed map[string]bool) []Finding {
	src, err := os.ReadFile(design)
	if err != nil {
		return []Finding{{design, "GD11", "the gate has no design.md beside it"}}
	}
	var out []Finding
	in := false
	for _, line := range strings.Split(string(src), "\n") {
		t := strings.TrimSpace(line)
		if strings.HasPrefix(t, "## ") {
			in = strings.HasPrefix(t, "## Traceability")
			continue
		}
		if !in || !strings.HasPrefix(t, "|") || strings.Contains(t, "---") || strings.Contains(t, "Test (tier)") {
			continue
		}
		names := testName.FindAllString(t, -1)
		if len(names) == 0 {
			out = append(out, Finding{design, "GD11", "traceability row names no test: " + t})
		}
		for _, n := range names {
			switch {
			case !tests[n]:
				out = append(out, Finding{design, "GD11", n + " does not exist in the repository"})
			case passed != nil && !passed[n]:
				out = append(out, Finding{design, "GD11", n + " did not pass in this run"})
			}
		}
	}
	return out
}

var testDecl = regexp.MustCompile(`(?m)^func (Test[A-Za-z0-9_]+)\(`)

func declaredTests(root string) (map[string]bool, error) {
	tests := map[string]bool{}
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && (d.Name() == "vendor" || d.Name() == "node_modules" || d.Name() == ".git") {
			return filepath.SkipDir
		}
		if d.IsDir() || !strings.HasSuffix(path, "_test.go") {
			return nil
		}
		src, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for _, m := range testDecl.FindAllStringSubmatch(string(src), -1) {
			tests[m[1]] = true
		}
		return nil
	})
	return tests, err
}

// passedTests reads `go test -json` output; nil when no file is given.
func passedTests(path string) (map[string]bool, error) {
	if path == "" {
		return nil, nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	passed := map[string]bool{}
	for _, line := range bytes.Split(raw, []byte("\n")) {
		var ev struct{ Action, Test string }
		if json.Unmarshal(line, &ev) != nil || ev.Test == "" {
			continue
		}
		top := strings.Split(ev.Test, "/")[0]
		switch ev.Action {
		case "pass":
			if top == ev.Test {
				passed[top] = true
			}
		case "fail":
			passed[top] = false
		}
	}
	return passed, nil
}

// A PR that changes these needs a passed design (SERVICES §3).
var needsDesign = []*regexp.Regexp{
	regexp.MustCompile(`^migrations/\d{5}_`),
	regexp.MustCompile(`/transport/[^/]+/register\.go$`),
	regexp.MustCompile(`^internal/domains/[^/]+/[^/]+\.go$`), // the domain root: shared types and event payloads
	regexp.MustCompile(`/clients/`),                          // ports
}

func checkPR(opts Options, passedGates map[string]bool) []Finding {
	if len(opts.Changed) == 0 || opts.NoDesign != "" {
		return nil
	}
	var needing []string
	designChanged := false
	for _, c := range opts.Changed {
		c = filepath.ToSlash(c)
		for dir := range passedGates {
			if strings.HasPrefix(c, dir+"/") {
				designChanged = true
			}
		}
		for _, re := range needsDesign {
			if re.MatchString(c) && !strings.HasSuffix(c, "_test.go") {
				needing = append(needing, c)
				break
			}
		}
	}
	if len(needing) == 0 || designChanged {
		return nil
	}
	return []Finding{{"PR", "gate", fmt.Sprintf("changes %v without a PASSED design in the PR; add one, or pass -no-design with the PR's reason", needing)}}
}
