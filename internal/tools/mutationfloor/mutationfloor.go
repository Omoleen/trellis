// Package mutationfloor is `trellis check-mutation-floor` (T16): each
// package's mutation kill rate must not fall below its recorded floor, and
// the floor only rises.
package mutationfloor

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path"
	"sort"
	"strconv"
	"strings"
)

// Rate is a package's kill rate: caught ÷ (caught + uncaught). Timeouts
// are inconclusive and skipped mutants untested, so neither counts.
type Rate struct {
	Package        string
	Caught, Tested int
	Value          float64
}

// Rates reads `mewt status --format json` and groups its files by package.
func Rates(status io.Reader) ([]Rate, error) {
	var s struct {
		Targets []struct {
			Path     string `json:"path"`
			Caught   int    `json:"caught"`
			Uncaught int    `json:"uncaught"`
		} `json:"targets"`
	}
	if err := json.NewDecoder(status).Decode(&s); err != nil {
		return nil, fmt.Errorf("mewt status: %w", err)
	}
	by := map[string]*Rate{}
	for _, t := range s.Targets {
		pkg := path.Dir(t.Path)
		r := by[pkg]
		if r == nil {
			r = &Rate{Package: pkg}
			by[pkg] = r
		}
		r.Caught += t.Caught
		r.Tested += t.Caught + t.Uncaught
	}
	out := make([]Rate, 0, len(by))
	for _, r := range by {
		if r.Tested > 0 {
			r.Value = float64(r.Caught) / float64(r.Tested)
		}
		out = append(out, *r)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Package < out[j].Package })
	return out, nil
}

// Floors are "package rate" lines, e.g. "database 0.912".
func ReadFloors(file string) (map[string]float64, error) {
	floors := map[string]float64{}
	f, err := os.Open(file)
	if os.IsNotExist(err) {
		return floors, nil
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }() // read-only
	sc := bufio.NewScanner(f)
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		v, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		if len(fields) != 2 || err != nil || v < 0 || v > 1 {
			return nil, fmt.Errorf("%s:%d: want \"<package> <rate 0..1>\"", file, n)
		}
		floors[fields[0]] = v
	}
	return floors, sc.Err()
}

// Check compares rates with floors. A drop of more than tolerance below a
// floor is a finding. When update is set, floors rise to the new rates
// (never fall) and packages without a floor get one.
func Check(rates []Rate, floors map[string]float64, tolerance float64, update bool) (findings []string, next map[string]float64) {
	next = map[string]float64{}
	for k, v := range floors {
		next[k] = v
	}
	for _, r := range rates {
		floor, ok := floors[r.Package]
		if ok && r.Value < floor-tolerance {
			findings = append(findings, fmt.Sprintf("%s: kill rate %.3f is below its floor %.3f (%d of %d mutants caught); fix or delete the weak tests (T16)",
				r.Package, r.Value, floor, r.Caught, r.Tested))
			continue
		}
		if update && (!ok || r.Value > floor) {
			next[r.Package] = math.Floor(r.Value*1000) / 1000
		}
	}
	return findings, next
}

// WriteFloors writes the floors file, one package per line.
func WriteFloors(file string, floors map[string]float64) error {
	pkgs := make([]string, 0, len(floors))
	for p := range floors {
		pkgs = append(pkgs, p)
	}
	sort.Strings(pkgs)
	var b strings.Builder
	b.WriteString("# Mutation kill-rate floors (T16), raised by `make test-mutation`. Never lower one by hand.\n")
	for _, p := range pkgs {
		fmt.Fprintf(&b, "%s %.3f\n", p, floors[p])
	}
	return os.WriteFile(file, []byte(b.String()), 0o644)
}
