// Package querycheck is `trellis check-queries` (L5-L8, D12, L11): who may
// write and read which tables, from each domain's ownership.yaml, its
// features' queries.sql and the migrations.
package querycheck

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	pg "github.com/pganalyze/pg_query_go/v6"
	"gopkg.in/yaml.v3"
)

type Finding struct {
	File, Rule, Message string
}

func (f Finding) String() string { return fmt.Sprintf("%s: %s: %s", f.File, f.Rule, f.Message) }

// Report is the checks' result: rule violations, and the saga candidates
// (L11), listed for review rather than refused.
type Report struct {
	Findings []Finding
	Sagas    []string // file:line: reason
}

var platformSchemas = []string{"platform", "river", "public", "pg_catalog", "information_schema"}

// Check runs on an app's root: internal/domains/* and migrations/. strict
// lists the domains that may not read other domains at all.
func Check(root string, strict []string) (Report, error) {
	var r Report
	created, grants, err := fromMigrations(filepath.Join(root, "migrations"))
	if err != nil {
		return r, err
	}
	domainsDir := filepath.Join(root, "internal", "domains")
	domains, err := os.ReadDir(domainsDir)
	if err != nil {
		return r, err
	}
	for _, d := range domains {
		if !d.IsDir() {
			continue
		}
		if err := checkDomain(&r, domainsDir, d.Name(), created, grants, slices.Contains(strict, d.Name())); err != nil {
			return r, err
		}
	}
	sagas, err := sagaCandidates(domainsDir)
	if err != nil {
		return r, err
	}
	r.Sagas = sagas
	sort.Slice(r.Findings, func(i, j int) bool { return r.Findings[i].String() < r.Findings[j].String() })
	return r, nil
}

func checkDomain(r *Report, domainsDir, domain string, created map[string][]string, grants map[string]bool, strict bool) error {
	dir := filepath.Join(domainsDir, domain)
	ownFile := filepath.Join(dir, "ownership.yaml")
	raw, err := os.ReadFile(ownFile)
	if err != nil {
		return fmt.Errorf("%s: %w (every domain has one, L8)", ownFile, err)
	}
	var owners map[string][]string
	if err := yaml.Unmarshal(raw, &owners); err != nil {
		return fmt.Errorf("%s: %w", ownFile, err)
	}
	add := func(file, rule, format string, args ...any) {
		r.Findings = append(r.Findings, Finding{file, rule, fmt.Sprintf(format, args...)})
	}
	owner := map[string]string{} // table -> feature; the first listed (in name order) when a table is listed twice
	features := make([]string, 0, len(owners))
	for f := range owners {
		features = append(features, f)
	}
	sort.Strings(features)
	for _, feature := range features {
		tables := owners[feature]
		if _, err := os.Stat(filepath.Join(dir, "features", feature)); err != nil {
			add(ownFile, "L8", "feature %s has no directory features/%s", feature, feature)
		}
		for _, t := range tables {
			switch {
			case !strings.HasPrefix(t, domain+"."):
				add(ownFile, "L8", "%s lists %s, which is not in schema %s", feature, t, domain)
			case owner[t] != "":
				add(ownFile, "L8", "%s is owned by both %s and %s", t, owner[t], feature)
				continue
			case !slices.Contains(created[domain], t):
				add(ownFile, "L8", "%s lists %s, which no migration creates", feature, t)
			}
			owner[t] = feature
		}
	}
	for _, t := range created[domain] {
		if owner[t] == "" {
			add(ownFile, "L8", "%s is created by a migration but owned by no feature", t)
		}
	}
	dirs, err := os.ReadDir(filepath.Join(dir, "features"))
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	for _, f := range dirs {
		if !f.IsDir() {
			continue
		}
		if _, listed := owners[f.Name()]; !listed {
			add(ownFile, "L8", "feature %s is missing (a read feature is listed with [])", f.Name())
		}
		file := filepath.Join(dir, "features", f.Name(), "queries.sql")
		src, err := os.ReadFile(file)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return err
		}
		if err := checkQueries(add, file, string(src), domain, f.Name(), owner, owners[f.Name()], grants, strict); err != nil {
			return err
		}
	}
	return nil
}

func checkQueries(add func(file, rule, format string, args ...any), file, src, domain, feature string,
	owner map[string]string, owns []string, grants map[string]bool, strict bool) error {
	tree, err := pg.Parse(src)
	if err != nil {
		return fmt.Errorf("%s: %w", file, err)
	}
	for _, s := range tree.Stmts {
		// A statement's text starts after the previous semicolon, so it
		// begins with the comments that belong to it (-- name:, -- cross-domain:).
		text := src[s.StmtLocation : s.StmtLocation+s.StmtLen]
		if s.StmtLen == 0 {
			text = src[s.StmtLocation:]
		}
		header := leadingComments(text)
		name := queryName(header)
		js, err := pg.ParseToJSON(text)
		if err != nil {
			return fmt.Errorf("%s: %s: %w", file, name, err)
		}
		reads, writes := tablesOf(js)
		for _, t := range writes {
			if owner[t] != feature {
				add(file, "L5", "%s writes %s, owned by %s; call its service instead", name, t, ownerOf(owner, t))
			}
		}
		annotated := strings.Contains(header, "-- cross-domain:")
		for _, t := range reads {
			schema := strings.Split(t, ".")[0]
			switch {
			case slices.Contains(platformSchemas, schema):
			case schema != domain && strict:
				add(file, "D12", "%s reads %s, but %s is a strict domain: no cross-domain reads", name, t, domain)
			case schema != domain && !annotated:
				add(file, "D12", "%s reads %s from another domain without a -- cross-domain: <reason> annotation", name, t)
			case schema != domain && !grants[t+" "+domain+"_rw"]:
				add(file, "D12", "%s reads %s, but no migration grants SELECT on it to %s_rw", name, t, domain)
			case schema == domain && len(owns) > 0 && owner[t] != feature:
				add(file, "L7", "%s in write feature %s reads %s (owned by %s); cross-feature reads live in a read feature", name, feature, t, ownerOf(owner, t))
			}
		}
	}
	return nil
}

func ownerOf(owner map[string]string, t string) string {
	if o := owner[t]; o != "" {
		return o
	}
	return "no feature of this domain"
}

func leadingComments(text string) string {
	var b strings.Builder
	for _, l := range strings.Split(text, "\n") {
		trimmed := strings.TrimSpace(l)
		if trimmed == "" || strings.HasPrefix(trimmed, "--") {
			b.WriteString(trimmed + "\n")
			continue
		}
		break
	}
	return b.String()
}

func queryName(header string) string {
	for _, l := range strings.Split(header, "\n") {
		if rest, ok := strings.CutPrefix(strings.TrimSpace(l), "-- name: "); ok {
			return strings.Fields(rest)[0]
		}
	}
	return "query"
}

// tablesOf walks a parse tree: every schema-qualified table it names
// (reads), and the targets of INSERT, UPDATE, DELETE and MERGE (writes).
// Unqualified names are CTEs or aliases (D11 requires qualified tables).
func tablesOf(js string) (reads, writes []string) {
	var tree any
	_ = json.Unmarshal([]byte(js), &tree) // ParseToJSON output always decodes
	var walk func(v any, write bool)
	walk = func(v any, write bool) {
		switch n := v.(type) {
		case map[string]any:
			// A statement's own target (relation) is the table itself; tables
			// elsewhere are wrapped in a RangeVar node.
			if rel, ok := n["relname"].(string); ok && write {
				if schema, _ := n["schemaname"].(string); schema != "" {
					writes = append(writes, schema+"."+rel)
				}
				return
			}
			for k, child := range n {
				switch k {
				case "RangeVar":
					rv, _ := child.(map[string]any)
					schema, _ := rv["schemaname"].(string)
					rel, _ := rv["relname"].(string)
					if schema != "" {
						t := schema + "." + rel
						if write {
							writes = append(writes, t)
						} else {
							reads = append(reads, t)
						}
					}
				case "InsertStmt", "UpdateStmt", "DeleteStmt", "MergeStmt":
					stmt, _ := child.(map[string]any)
					for field, sub := range stmt {
						walk(sub, field == "relation")
					}
				default:
					walk(child, false)
				}
			}
		case []any:
			for _, c := range n {
				walk(c, write)
			}
		}
	}
	walk(tree, false)
	return dedup(reads), dedup(writes)
}

func dedup(s []string) []string {
	slices.Sort(s)
	return slices.Compact(s)
}

// fromMigrations returns the tables created per schema and the SELECT grants
// ("schema.table role").
func fromMigrations(dir string) (created map[string][]string, grants map[string]bool, err error) {
	created, grants = map[string][]string{}, map[string]bool{}
	files, err := filepath.Glob(filepath.Join(dir, "*.sql"))
	if err != nil {
		return nil, nil, err
	}
	for _, f := range files {
		src, err := os.ReadFile(f)
		if err != nil {
			return nil, nil, err
		}
		up := string(src)
		if i := strings.Index(up, "-- +goose Down"); i >= 0 {
			up = up[:i]
		}
		tree, err := pg.Parse(up)
		if err != nil {
			return nil, nil, fmt.Errorf("%s: %w", f, err)
		}
		for _, s := range tree.Stmts {
			if c := s.Stmt.GetCreateStmt(); c != nil && c.Relation.Schemaname != "" {
				schema := c.Relation.Schemaname
				created[schema] = append(created[schema], schema+"."+c.Relation.Relname)
			}
			if g := s.Stmt.GetGrantStmt(); g != nil && g.IsGrant {
				for _, obj := range g.Objects {
					rv := obj.GetRangeVar()
					if rv == nil {
						continue
					}
					for _, who := range g.Grantees {
						grants[rv.Schemaname+"."+rv.Relname+" "+who.GetRoleSpec().GetRolename()] = true
					}
				}
			}
		}
	}
	return created, grants, nil
}

// sagaCandidates lists every // saga-candidate: marker in the domains (L11).
func sagaCandidates(domainsDir string) ([]string, error) {
	var out []string
	err := filepath.WalkDir(domainsDir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return err
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer func() { _ = f.Close() }() // read-only
		sc := bufio.NewScanner(f)
		for line := 1; sc.Scan(); line++ {
			if _, reason, ok := strings.Cut(sc.Text(), "// saga-candidate:"); ok {
				out = append(out, fmt.Sprintf("%s:%d:%s", path, line, reason))
			}
		}
		return sc.Err()
	})
	return out, err
}
