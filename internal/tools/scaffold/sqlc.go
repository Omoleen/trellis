package scaffold

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"gopkg.in/yaml.v3"
)

// sqlcAdd records a new schema migration in every sqlc entry and, for a new
// feature, adds its entry. sqlc reads the app's own schema migrations only:
// the platform's tables are never queried by features.
func sqlcAdd(root, migration string, feature *[2]string) error {
	file := filepath.Join(root, "sqlc.yaml")
	raw, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return fmt.Errorf("sqlc.yaml: %w", err)
	}
	top := doc.Content[0]
	sqlList := mapValue(top, "sql")
	if sqlList == nil {
		return fmt.Errorf("sqlc.yaml has no sql: list")
	}
	sqlList.Style = 0 // block style once it has entries
	for _, entry := range sqlList.Content {
		if s := mapValue(entry, "schema"); s != nil && migration != "" {
			s.Content = append(s.Content, scalar(migration))
		}
	}
	if feature != nil {
		domain, name := feature[0], feature[1]
		schemas, err := appSchemas(root)
		if err != nil {
			return err
		}
		dir := "internal/domains/" + domain + "/features/" + name
		entry := fmt.Sprintf(`engine: postgresql
schema: [%s]
queries: %s/queries.sql
gen:
  go:
    package: %sdb
    out: %s/db
    sql_package: pgx/v5
    omit_unused_structs: true
`, strings.Join(schemas, ", "), dir, name, dir)
		var n yaml.Node
		if err := yaml.Unmarshal([]byte(entry), &n); err != nil {
			return err
		}
		mapValue(n.Content[0], "schema").Style = 0
		sqlList.Content = append(sqlList.Content, n.Content[0])
	}
	var out bytes.Buffer
	enc := yaml.NewEncoder(&out)
	enc.SetIndent(2)
	if err := enc.Encode(&doc); err != nil {
		return err
	}
	return os.WriteFile(file, out.Bytes(), 0o644)
}

// appSchemas lists the app's schema migrations: everything after the
// platform's core files (which `trellis add-migrations` numbers first).
func appSchemas(root string) ([]string, error) {
	entries, err := os.ReadDir(filepath.Join(root, "migrations"))
	if err != nil {
		return nil, err
	}
	var out []string
	for _, e := range entries {
		n := e.Name()
		if strings.HasSuffix(n, ".sql") && strings.Contains(n, "_schema_") && !isCore(n) {
			out = append(out, "migrations/"+n)
		}
	}
	sort.Strings(out)
	return out, nil
}

func mapValue(m *yaml.Node, key string) *yaml.Node {
	if m == nil || m.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			return m.Content[i+1]
		}
	}
	return nil
}

func scalar(v string) *yaml.Node { return &yaml.Node{Kind: yaml.ScalarNode, Value: v} }
