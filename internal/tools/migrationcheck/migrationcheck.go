// Package migrationcheck is `trellis check-migrations` (BASE §5.1): the
// migrations folder's naming and sequence, and what each schema file may
// contain, checked with Postgres's own parser.
package migrationcheck

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	pg "github.com/pganalyze/pg_query_go/v6"

	"github.com/omoleen/trellis/internal/tools/tenancy"
)

// Finding is one broken rule.
type Finding struct {
	File, Rule, Message string
}

func (f Finding) String() string { return fmt.Sprintf("%s: %s: %s", f.File, f.Rule, f.Message) }

var (
	migrationName = regexp.MustCompile(`^\d{5}_(schema_[a-z0-9_]+\.sql|data_[a-z0-9_]+\.go)$`)
	numbered      = regexp.MustCompile(`^\d`)
)

// platformSchemas hold platform tables: no tenant rules apply there.
var platformSchemas = []string{"platform", "river", "public", "pg_catalog"}

// Check reads every migration in dir, in order. The tenant rules (D4, D5)
// apply to an RLS app only: an app without tenants has no tenant_id.
func Check(dir string, mode tenancy.Mode) ([]Finding, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var out []Finding
	numbers := map[string]string{}
	var dataSoFar []string
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || (!numbered.MatchString(name) && !strings.HasSuffix(name, ".sql")) {
			continue // the package's own Go files (migrations.go, tests)
		}
		if !migrationName.MatchString(name) {
			out = append(out, Finding{name, "M1/M2/M3", "name must be NNNNN_schema_<name>.sql or NNNNN_data_<name>.go"})
			continue
		}
		num := name[:5]
		if prev, dup := numbers[num]; dup {
			out = append(out, Finding{name, "M1", "number " + num + " is also used by " + prev + "; renumber the later one"})
		}
		numbers[num] = name
		if strings.HasSuffix(name, ".go") {
			dataSoFar = append(dataSoFar, strings.TrimSuffix(name, ".go"))
			continue
		}
		src, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return nil, err
		}
		fs, err := checkSchema(name, string(src), dataSoFar, mode == tenancy.RLS)
		if err != nil {
			return nil, err
		}
		out = append(out, fs...)
	}
	return out, nil
}

type file struct {
	name      string
	tenants   bool // D4 and D5 apply: the app is RLS
	notx      bool // -- +goose NO TRANSACTION
	allowDML  bool // -- +allow-dml <reason>: generated files only
	platform  bool // -- +platform-table <reason>
	requires  []string
	lockTimed bool // a SET lock_timeout of at most 5s precedes later statements
	created   map[string]*table
	out       []Finding
}

type table struct {
	tenantCol, enabled, forced, policy bool
}

func (f *file) add(rule, msg string) { f.out = append(f.out, Finding{f.name, rule, msg}) }

func checkSchema(name, src string, dataSoFar []string, tenants bool) ([]Finding, error) {
	f := &file{name: name, tenants: tenants, created: map[string]*table{}}
	for _, line := range strings.Split(src, "\n") {
		l := strings.TrimSpace(line)
		switch {
		case l == "-- +goose NO TRANSACTION":
			f.notx = true
		case strings.HasPrefix(l, "-- +allow-dml "):
			f.allowDML = true
		case strings.HasPrefix(l, "-- +platform-table "):
			f.platform = true
		case strings.HasPrefix(l, "-- +require-backfill "):
			f.requires = append(f.requires, strings.TrimSpace(strings.TrimPrefix(l, "-- +require-backfill ")))
		}
	}
	for _, r := range f.requires {
		if !slices.Contains(dataSoFar, r) {
			f.add("M5", "requires backfill "+r+", which is not an earlier data_ migration")
		}
	}
	up := upSection(src)
	tree, err := pg.Parse(up)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	var schemas []string
	for _, raw := range tree.Stmts {
		f.statement(raw.Stmt, &schemas)
	}
	for key, t := range f.created {
		if !f.tenants || f.platform || slices.Contains(platformSchemas, strings.Split(key, ".")[0]) {
			continue
		}
		switch {
		case !t.tenantCol:
			f.add("D4", key+" has no tenant_id column (mark a deliberate exception with -- +platform-table <reason>)")
		case !t.enabled || !t.forced:
			f.add("D4", key+" must ENABLE and FORCE ROW LEVEL SECURITY")
		case !t.policy:
			f.add("D4", key+" has no tenant_isolation policy")
		}
	}
	for _, s := range schemas {
		if !guardedRole(up, s+"_rw") {
			f.add("D10", "schema "+s+" needs its role "+s+"_rw, created in this file inside an IF NOT EXISTS guard")
		}
	}
	return f.out, nil
}

// upSection is the -- +goose Up part (sqlc and the checks read only that).
func upSection(src string) string {
	if i := strings.Index(src, "-- +goose Down"); i >= 0 {
		src = src[:i]
	}
	return src
}

func key(rv *pg.RangeVar) string {
	if rv == nil {
		return ""
	}
	if rv.Schemaname == "" {
		return "public." + rv.Relname
	}
	return rv.Schemaname + "." + rv.Relname
}

func (f *file) domainTable(k string) bool {
	return !slices.Contains(platformSchemas, strings.Split(k, ".")[0])
}

func (f *file) statement(n *pg.Node, schemas *[]string) {
	switch {
	case n.GetInsertStmt() != nil || n.GetUpdateStmt() != nil || n.GetDeleteStmt() != nil:
		if !f.allowDML {
			f.add("M2", "schema files change structure only; data changes are NNNNN_data_*.go backfills")
		}
	case n.GetVariableSetStmt() != nil:
		v := n.GetVariableSetStmt()
		if v.Name == "lock_timeout" && len(v.Args) == 1 {
			f.lockTimed = lockTimeoutOK(v.Args[0])
		}
	case n.GetCreateSchemaStmt() != nil:
		if s := n.GetCreateSchemaStmt().Schemaname; !slices.Contains(platformSchemas, s) {
			*schemas = append(*schemas, s)
		}
	case n.GetCreateStmt() != nil:
		c := n.GetCreateStmt()
		k := key(c.Relation)
		t := &table{}
		f.created[k] = t
		for _, el := range c.TableElts {
			if col := el.GetColumnDef(); col != nil {
				if col.Colname == "tenant_id" {
					t.tenantCol = true
				}
				for _, con := range col.Constraints {
					f.foreignKey(k, con.GetConstraint(), []string{col.Colname})
				}
			}
			if con := el.GetConstraint(); con != nil {
				f.foreignKey(k, con, nil)
			}
		}
	case n.GetAlterTableStmt() != nil:
		a := n.GetAlterTableStmt()
		k := key(a.Relation)
		t, createdHere := f.created[k]
		if !createdHere && !f.lockTimed {
			f.add("M8", "ALTER TABLE "+k+" on an existing table needs SET lock_timeout (at most 5s) first")
		}
		for _, c := range a.Cmds {
			cmd := c.GetAlterTableCmd()
			if cmd == nil {
				continue
			}
			switch cmd.Subtype {
			case pg.AlterTableType_AT_EnableRowSecurity:
				if t != nil {
					t.enabled = true
				}
			case pg.AlterTableType_AT_ForceRowSecurity:
				if t != nil {
					t.forced = true
				}
			case pg.AlterTableType_AT_AddConstraint:
				f.foreignKey(k, cmd.GetDef().GetConstraint(), nil)
			default: // other ALTER TABLE commands carry no rule beyond lock_timeout
			}
		}
	case n.GetCreatePolicyStmt() != nil:
		p := n.GetCreatePolicyStmt()
		if t, ok := f.created[key(p.Table)]; ok && p.PolicyName == "tenant_isolation" {
			t.policy = true
		}
	case n.GetIndexStmt() != nil:
		ix := n.GetIndexStmt()
		k := key(ix.Relation)
		if _, createdHere := f.created[k]; createdHere {
			return
		}
		if !ix.Concurrent || !f.notx {
			f.add("M8", "an index on existing table "+k+" must be CREATE INDEX CONCURRENTLY in a -- +goose NO TRANSACTION file")
		}
		if !f.lockTimed {
			f.add("M8", "CREATE INDEX on existing table "+k+" needs SET lock_timeout (at most 5s) first")
		}
	}
}

// foreignKey checks D5: a foreign key between two domain tables includes
// tenant_id on both sides.
func (f *file) foreignKey(from string, con *pg.Constraint, columnCols []string) {
	if !f.tenants || con == nil || con.Contype != pg.ConstrType_CONSTR_FOREIGN {
		return
	}
	to := key(con.Pktable)
	if !f.domainTable(from) || !f.domainTable(to) {
		return
	}
	cols := columnCols
	if len(con.FkAttrs) > 0 {
		cols = names(con.FkAttrs)
	}
	if !slices.Contains(cols, "tenant_id") || !slices.Contains(names(con.PkAttrs), "tenant_id") {
		f.add("D5", fmt.Sprintf("foreign key %s -> %s must be composite: (tenant_id, ...) REFERENCES %s (tenant_id, ...)", from, to, to))
	}
}

func names(nodes []*pg.Node) []string {
	var out []string
	for _, n := range nodes {
		out = append(out, n.GetString_().GetSval())
	}
	return out
}

// lockTimeoutOK accepts '5s', '2000ms', 5000 and the like, up to 5 seconds.
func lockTimeoutOK(n *pg.Node) bool {
	c := n.GetAConst()
	if c == nil {
		return false
	}
	if i := c.GetIval(); i != nil {
		return i.Ival > 0 && i.Ival <= 5000
	}
	s := c.GetSval().GetSval()
	if ms, err := strconv.Atoi(s); err == nil {
		return ms > 0 && ms <= 5000
	}
	d, err := time.ParseDuration(s)
	return err == nil && d > 0 && d <= 5*time.Second
}

// guardedRole: the file creates role inside a DO block guarded by IF NOT EXISTS.
func guardedRole(src, role string) bool {
	tree, err := pg.Parse(src)
	if err != nil {
		return false
	}
	for _, raw := range tree.Stmts {
		do := raw.Stmt.GetDoStmt()
		if do == nil {
			continue
		}
		for _, arg := range do.Args {
			body := strings.ToLower(arg.GetDefElem().GetArg().GetString_().GetSval())
			if strings.Contains(body, "if not exists") && strings.Contains(body, "create role "+role) {
				return true
			}
		}
	}
	return false
}
