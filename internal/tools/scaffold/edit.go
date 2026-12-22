package scaffold

import (
	"bytes"
	"fmt"
	"go/format"
	"os"
	"strconv"
	"strings"
)

// goEdit inserts each snippet on the line before its marker comment
// ("// trellis:<name>"), at the marker's indentation, adds the imports
// (path or "alias path") to the matching import group, and gofmts the file.
func goEdit(file string, inserts map[string]string, imports ...string) error {
	raw, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	src := string(raw)
	for marker, snippet := range inserts {
		tag := "// trellis:" + marker
		i := strings.Index(src, tag)
		if i < 0 {
			return fmt.Errorf("%s: no %q marker; add the code by hand", file, tag)
		}
		lineStart := strings.LastIndex(src[:i], "\n") + 1
		indent := src[lineStart:i]
		var b strings.Builder
		for _, l := range strings.Split(strings.TrimRight(snippet, "\n"), "\n") {
			b.WriteString(indent + l + "\n")
		}
		src = src[:lineStart] + b.String() + src[lineStart:]
	}
	for _, imp := range imports {
		if src, err = addImport(src, imp); err != nil {
			return fmt.Errorf("%s: %w", file, err)
		}
	}
	out, err := format.Source([]byte(src))
	if err != nil {
		return fmt.Errorf("%s after editing: %w", file, err)
	}
	return os.WriteFile(file, out, 0o644)
}

// addImport adds imp ("path" or "alias path") to the file's import block
// unless it is there, into the last group of its kind (standard library,
// platform, other), or a new group when the file has none of that kind.
func addImport(src, imp string) (string, error) {
	alias, p, ok := strings.Cut(imp, " ")
	if !ok {
		alias, p = "", imp
	}
	line := strconv.Quote(p)
	if alias != "" {
		line = alias + " " + line
	}
	if strings.Contains(src, strconv.Quote(p)+"\n") {
		return src, nil
	}
	start := strings.Index(src, "\nimport (\n")
	if start < 0 {
		return "", fmt.Errorf("no import block to add %s to", p)
	}
	start += len("\nimport (\n")
	end := start + strings.Index(src[start:], "\n)")
	lines := strings.Split(src[start:end], "\n")
	var groups [][2]int // [first, last] line index of each group
	for i, l := range lines {
		switch {
		case strings.TrimSpace(l) == "":
		case len(groups) == 0 || (i > 0 && strings.TrimSpace(lines[i-1]) == ""):
			groups = append(groups, [2]int{i, i})
		default:
			groups[len(groups)-1][1] = i
		}
	}
	kind := importKind(p)
	pick := -1
	for g := range groups {
		if importKind(unquote(lines[groups[g][0]])) == kind {
			pick = g // the last group of the same kind
		}
	}
	if pick < 0 {
		// A new group: the standard library first, anything else last.
		if kind == stdImport {
			lines = append([]string{"\t" + line, ""}, lines...)
		} else {
			lines = append(lines, "", "\t"+line)
		}
	} else {
		at := groups[pick][1] + 1
		lines = append(lines[:at], append([]string{"\t" + line}, lines[at:]...)...)
	}
	return src[:start] + strings.Join(lines, "\n") + src[end:], nil
}

const (
	stdImport = iota
	platformImport
	otherImport
)

func importKind(p string) int {
	switch {
	case !strings.Contains(strings.Split(p, "/")[0], "."):
		return stdImport
	case strings.HasPrefix(p, "github.com/omoleen/trellis/"):
		return platformImport
	default:
		return otherImport // libraries and the app's own packages
	}
}

func unquote(importLine string) string {
	f := strings.Fields(importLine)
	if len(f) == 0 {
		return ""
	}
	s, err := strconv.Unquote(f[len(f)-1])
	if err != nil {
		return ""
	}
	return s
}

// appendText appends a line to a text file.
func appendText(file, line string) error {
	raw, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	if len(raw) > 0 && !bytes.HasSuffix(raw, []byte("\n")) {
		raw = append(raw, '\n')
	}
	return os.WriteFile(file, append(raw, []byte(line+"\n")...), 0o644)
}
