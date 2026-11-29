package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestReadMemoryMax(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		content string
		want    int64
		ok      bool
	}{
		{"a limit", "268435456\n", 268435456, true},
		{"no limit", "max\n", 0, false},
		{"not a number", "lots\n", 0, false},
		{"zero", "0\n", 0, false},
		{"an empty file", "", 0, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), "memory.max")
			if err := os.WriteFile(path, []byte(test.content), 0o600); err != nil {
				t.Fatalf("write the file: %v", err)
			}
			got, ok := readMemoryMax(path)
			if got != test.want || ok != test.ok {
				t.Errorf("readMemoryMax = %d, %v, want %d, %v", got, ok, test.want, test.ok)
			}
		})
	}
}

func TestReadMemoryMaxWithoutTheFile(t *testing.T) {
	t.Parallel()
	if got, ok := readMemoryMax(filepath.Join(t.TempDir(), "memory.max")); ok {
		t.Errorf("readMemoryMax = %d, true, want false for a file that does not exist", got)
	}
}

func TestSoftMemoryLimit(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "memory.max")
	if err := os.WriteFile(path, []byte("268435456\n"), 0o600); err != nil {
		t.Fatalf("write the file: %v", err)
	}
	noEnvironment := func(string) string { return "" }
	if got, ok := softMemoryLimit(path, noEnvironment); !ok || got != 241591905 {
		t.Errorf("softMemoryLimit = %d, %v, want 241591905, true", got, ok)
	}
	withGoMemLimit := func(name string) string {
		if name == "GOMEMLIMIT" {
			return "200MiB"
		}
		return ""
	}
	if got, ok := softMemoryLimit(path, withGoMemLimit); ok {
		t.Errorf("softMemoryLimit = %d, true with GOMEMLIMIT set, want false", got)
	}
}
