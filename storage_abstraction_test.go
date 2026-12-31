package t3ha_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func TestNoVendorSpecificStorageHardcoding(t *testing.T) {
	// Patterns are split so this invariant test itself stays free of literals.
	forbidden := []*regexp.Regexp{
		regexp.MustCompile(`(?i)` + "hoard" + "db"),
		regexp.MustCompile(`(?i)` + "lins" + "tor"),
		regexp.MustCompile(`(?i)` + "pira" + "eus"),
		regexp.MustCompile(`(?i)\b` + "dr" + "bd" + `\b`),
	}

	skipFiles := map[string]bool{
		"storage_abstraction_test.go":          true,
		"scripts/check-storage-abstraction.sh": true,
	}

	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			switch d.Name() {
			case ".git", "bin", "target":
				return filepath.SkipDir
			}
			return nil
		}
		slashPath := filepath.ToSlash(path)
		if skipFiles[slashPath] {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		content := string(data)
		for _, re := range forbidden {
			if loc := re.FindStringIndex(content); loc != nil {
				line := strings.Count(content[:loc[0]], "\n") + 1
				t.Errorf("%s:%d contains forbidden vendor-specific storage identifier %q", slashPath, line, content[loc[0]:loc[1]])
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk repo: %v", err)
	}
}
