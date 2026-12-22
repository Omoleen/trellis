package scaffold

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"

	"gopkg.in/yaml.v3"
)

// openapiAdd merges a feature's paths and schema into its domain's
// document, api/openapi/<domain>.yaml.
func openapiAdd(root, domain string, d data) error {
	file := filepath.Join(root, "api", "openapi", domain+".yaml")
	raw, err := os.ReadFile(file)
	if err != nil {
		return fmt.Errorf("no OpenAPI document for %s: %w", domain, err)
	}
	tmpl, err := templates.ReadFile("templates/feature/openapi_paths.yaml.tmpl")
	if err != nil {
		return err
	}
	part, err := execute("openapi_paths.yaml.tmpl", string(tmpl), d)
	if err != nil {
		return err
	}
	var doc, add yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return fmt.Errorf("%s: %w", file, err)
	}
	if err := yaml.Unmarshal(part, &add); err != nil {
		return err
	}
	top := doc.Content[0]
	for _, target := range []struct {
		into *yaml.Node
		from string
	}{
		{mapValue(top, "paths"), "paths"},
		{mapValue(mapValue(top, "components"), "schemas"), "schemas"},
	} {
		if target.into == nil || target.into.Kind != yaml.MappingNode {
			return fmt.Errorf("%s has no %s mapping", file, target.from)
		}
		src := mapValue(add.Content[0], target.from)
		for i := 0; i+1 < len(src.Content); i += 2 {
			if mapValue(target.into, src.Content[i].Value) != nil {
				return fmt.Errorf("%s already has %s %s", file, target.from, src.Content[i].Value)
			}
		}
		target.into.Style = 0 // block style once it has entries ("paths: {}" in a new document)
		target.into.Content = append(target.into.Content, src.Content...)
	}
	var out bytes.Buffer
	enc := yaml.NewEncoder(&out)
	enc.SetIndent(2)
	if err := enc.Encode(&doc); err != nil {
		return err
	}
	return os.WriteFile(file, out.Bytes(), 0o644)
}
