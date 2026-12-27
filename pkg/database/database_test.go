package database

import (
	"os"
	"path/filepath"
	"testing"
)

func TestReadPasswordFile(t *testing.T) {
	directory := t.TempDir()
	for content, want := range map[string]string{"secret": "secret", "secret\n": "secret", "secret\r\n": "secret", " secret \n\n": " secret "} {
		path := filepath.Join(directory, "password")
		if err := os.WriteFile(path, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
		if got, err := readPasswordFile(path); err != nil || got != want {
			t.Errorf("%q: %q, %v", content, got, err)
		}
	}
	if _, err := readPasswordFile(filepath.Join(directory, "missing")); err == nil || err.Error() != "password file not found" {
		t.Errorf("missing file: %v", err)
	}
}
