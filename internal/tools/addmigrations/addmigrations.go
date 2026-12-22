// Package addmigrations is `trellis add-migrations`: it copies the core
// platform migrations into an app's migrations folder.
package addmigrations

import (
	"bytes"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// Copy writes every file of core into dir. A file already there unchanged is
// skipped; one that differs is an error, because an applied migration must
// never change: a platform change ships as a new migration instead.
func Copy(core fs.FS, dir string) (written []string, err error) {
	entries, err := fs.ReadDir(core, ".")
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	for _, e := range entries {
		want, err := fs.ReadFile(core, e.Name())
		if err != nil {
			return nil, err
		}
		dst := filepath.Join(dir, e.Name())
		have, err := os.ReadFile(dst)
		switch {
		case err == nil && bytes.Equal(have, want):
			continue
		case err == nil:
			return written, fmt.Errorf("%s differs from the platform's copy; applied migrations never change (the platform ships changes as new files)", dst)
		case !os.IsNotExist(err):
			return written, err
		}
		if err := os.WriteFile(dst, want, 0o644); err != nil {
			return written, err
		}
		written = append(written, e.Name())
	}
	return written, nil
}
