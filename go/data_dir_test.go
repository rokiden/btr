package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// openDataDirForTest opens path as cleanDataDir receives it: an open directory descriptor.
func openDataDirForTest(t *testing.T, path string) *os.File {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	t.Cleanup(func() { _ = f.Close() })
	return f
}

// requireUnsafeCleanRefused asserts cleanDataDir refused path with errUnsafeDataDir and that every sentinel
// file still exists. Refusal happens before any removal, so a sentinel vanishing means the guard failed.
func requireUnsafeCleanRefused(t *testing.T, path string, sentinels ...string) {
	t.Helper()
	err := cleanDataDir(openDataDirForTest(t, path))
	if !errors.Is(err, errUnsafeDataDir) {
		t.Fatalf("cleanDataDir(%s) = %v, want errUnsafeDataDir", path, err)
	}
	for _, s := range sentinels {
		if _, err := os.Stat(s); err != nil {
			t.Fatalf("refused cleanup of %s still removed %s: %v", path, s, err)
		}
	}
}

// writeSentinels creates one uniquely named file in each dir and returns their paths.
func writeSentinels(t *testing.T, dirs ...string) []string {
	t.Helper()
	var paths []string
	for i, dir := range dirs {
		p := filepath.Join(dir, fmt.Sprintf("sentinel-%d", i))
		if err := os.WriteFile(p, []byte("keep"), 0o600); err != nil {
			t.Fatal(err)
		}
		paths = append(paths, p)
	}
	return paths
}

func TestCleanDataDirRefusesFilesystemRoot(t *testing.T) {
	// The test runs in a temporary working directory so the root is refused on its own merits, not as an
	// ancestor of the package directory.
	base := t.TempDir()
	work := filepath.Join(base, "work")
	if err := os.Mkdir(work, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Chdir(work)
	sentinels := writeSentinels(t, work, base)

	requireUnsafeCleanRefused(t, string(filepath.Separator), sentinels...)
}

func TestCleanDataDirRefusesWorkingDirectoryAndAncestors(t *testing.T) {
	base := t.TempDir()
	work := filepath.Join(base, "nested", "work")
	if err := os.MkdirAll(work, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Chdir(work)
	sentinels := writeSentinels(t, work, filepath.Dir(work), base)

	for _, dir := range []string{work, filepath.Dir(work), base} {
		requireUnsafeCleanRefused(t, dir, sentinels...)
	}
}

func TestCleanDataDirRefusesSymlinkAliasesOfProtectedDirectories(t *testing.T) {
	base := t.TempDir()
	work := filepath.Join(base, "work")
	if err := os.Mkdir(work, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Chdir(work)
	sentinels := writeSentinels(t, work, base)

	// Ordered so that alias-chain, a symlink to a symlink, is created after its target exists.
	aliases := []struct{ name, target string }{
		{"alias-cwd", work},
		{"alias-base", base},
		{"alias-root", string(filepath.Separator)},
		{"alias-chain", filepath.Join(base, "alias-cwd")},
	}
	for _, a := range aliases {
		link := filepath.Join(base, a.name)
		if err := os.Symlink(a.target, link); err != nil {
			t.Skipf("symlinks unavailable: %v", err)
		}
		requireUnsafeCleanRefused(t, link, sentinels...)
	}
}
