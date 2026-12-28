//go:build linux

package main

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func writeTestFile(t *testing.T, path string) {
	t.Helper()
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
}

func requireNoEntry(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !os.IsNotExist(err) {
		t.Fatalf("%s still exists or cannot be inspected: %v", path, err)
	}
}

func requireEmptyDirForCleanTest(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("%s has %d entries after cleanup, want 0", dir, len(entries))
	}
}

func TestCleanDataDirRemovesNestedContentsAndKeepsDirectory(t *testing.T) {
	base := t.TempDir()
	data := filepath.Join(base, "data")
	if err := os.MkdirAll(filepath.Join(data, "nested", "deep"), 0o700); err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, filepath.Join(data, "top.bin"))
	writeTestFile(t, filepath.Join(data, ".hidden"))
	writeTestFile(t, filepath.Join(data, "nested", "deep", "old.bin"))
	if err := os.Mkdir(filepath.Join(data, "empty"), 0o700); err != nil {
		t.Fatal(err)
	}

	lock, err := lockDataDir(data)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if err := cleanDataDir(lock); err != nil {
		t.Fatalf("cleanDataDir: %v", err)
	}
	requireEmptyDirForCleanTest(t, data)
	if info, err := os.Stat(data); err != nil || !info.IsDir() {
		t.Fatalf("data directory itself not retained: info=%v err=%v", info, err)
	}
}

func TestCleanDataDirRemovesSymlinksWithoutFollowingThem(t *testing.T) {
	base := t.TempDir()
	outside := filepath.Join(base, "outside")
	if err := os.Mkdir(outside, 0o700); err != nil {
		t.Fatal(err)
	}
	outsideFile := filepath.Join(outside, "keep.txt")
	writeTestFile(t, outsideFile)

	data := filepath.Join(base, "data")
	if err := os.MkdirAll(filepath.Join(data, "sub"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(data, "dirlink")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideFile, filepath.Join(data, "sub", "filelink")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(data, "sub", "dirlink2")); err != nil {
		t.Fatal(err)
	}

	lock, err := lockDataDir(data)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if err := cleanDataDir(lock); err != nil {
		t.Fatalf("cleanDataDir: %v", err)
	}
	requireEmptyDirForCleanTest(t, data)
	if data, err := os.ReadFile(outsideFile); err != nil || string(data) != "x" {
		t.Fatalf("cleanup followed a symlink into outside directory: data=%q err=%v", data, err)
	}
}

func TestCleanDataDirAllowsDedicatedDirectoryInsideWorkingDirectory(t *testing.T) {
	base := t.TempDir()
	work := filepath.Join(base, "work")
	data := filepath.Join(work, "data")
	if err := os.MkdirAll(data, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Chdir(work)
	workFile := filepath.Join(work, "work-keep")
	writeTestFile(t, workFile)
	writeTestFile(t, filepath.Join(data, "stale"))

	lock, err := lockDataDir(data)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if err := cleanDataDir(lock); err != nil {
		t.Fatalf("cleanDataDir of dedicated directory inside cwd: %v", err)
	}
	requireEmptyDirForCleanTest(t, data)
	if _, err := os.Stat(workFile); err != nil {
		t.Fatalf("cleanup of dedicated directory removed working directory entry: %v", err)
	}
}

func TestCleanDataDirOperatesOnLockedInodeAfterPathReplacement(t *testing.T) {
	t.Run("directory replaced", func(t *testing.T) {
		base := t.TempDir()
		path := filepath.Join(base, "data")
		if err := os.MkdirAll(filepath.Join(path, "nested"), 0o700); err != nil {
			t.Fatal(err)
		}
		writeTestFile(t, filepath.Join(path, "stale.txt"))
		writeTestFile(t, filepath.Join(path, "nested", "old.bin"))

		lock, err := lockDataDir(path)
		if err != nil {
			t.Fatal(err)
		}
		defer lock.Close()

		// After locking, move the locked directory aside and put a new directory at the path.
		moved := filepath.Join(base, "moved")
		if err := os.Rename(path, moved); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(path, 0o700); err != nil {
			t.Fatal(err)
		}
		replacement := filepath.Join(path, "replacement.txt")
		writeTestFile(t, replacement)

		lockInfo, err := lock.Stat()
		if err != nil {
			t.Fatal(err)
		}
		movedInfo, err := os.Stat(moved)
		if err != nil {
			t.Fatal(err)
		}
		pathInfo, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if !os.SameFile(lockInfo, movedInfo) || os.SameFile(lockInfo, pathInfo) {
			t.Fatal("test setup: lock descriptor must refer to the moved inode, not the replacement")
		}

		if err := cleanDataDir(lock); err != nil {
			t.Fatalf("cleanDataDir: %v", err)
		}
		requireEmptyDirForCleanTest(t, moved)
		if _, err := os.Stat(replacement); err != nil {
			t.Fatalf("cleanup of locked inode removed the replacement directory's entry: %v", err)
		}
		requireNoEntry(t, filepath.Join(moved, "stale.txt"))
	})

	t.Run("path replaced by symlink", func(t *testing.T) {
		base := t.TempDir()
		path := filepath.Join(base, "data")
		if err := os.Mkdir(path, 0o700); err != nil {
			t.Fatal(err)
		}
		writeTestFile(t, filepath.Join(path, "stale.txt"))

		lock, err := lockDataDir(path)
		if err != nil {
			t.Fatal(err)
		}
		defer lock.Close()

		outside := filepath.Join(base, "outside")
		if err := os.Mkdir(outside, 0o700); err != nil {
			t.Fatal(err)
		}
		outsideFile := filepath.Join(outside, "keep.txt")
		writeTestFile(t, outsideFile)
		moved := filepath.Join(base, "moved")
		if err := os.Rename(path, moved); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outside, path); err != nil {
			t.Fatal(err)
		}

		if err := cleanDataDir(lock); err != nil {
			t.Fatalf("cleanDataDir: %v", err)
		}
		requireEmptyDirForCleanTest(t, moved)
		if _, err := os.Stat(outsideFile); err != nil {
			t.Fatalf("cleanup followed replacement symlink into outside directory: %v", err)
		}
	})
}

func TestStartAppRefusesUnsafeDataDirWithoutCleaning(t *testing.T) {
	base := t.TempDir()
	work := filepath.Join(base, "work")
	if err := os.Mkdir(work, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Chdir(work)
	sentinels := writeSentinels(t, work, base)

	workAlias := filepath.Join(base, "work-alias")
	baseAlias := filepath.Join(base, "base-alias")
	if err := os.Symlink(work, workAlias); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(base, baseAlias); err != nil {
		t.Fatal(err)
	}

	// The filesystem root is covered by the unit test; it is not passed to startApp so a regression cannot wipe it.
	for _, dir := range []string{work, workAlias, base, baseAlias} {
		cfg := testConfig(t)
		cfg.DataDir = dir
		a, err := startApp(cfg, "")
		if err == nil || !errors.Is(err, errUnsafeDataDir) {
			if a != nil {
				_ = a.Close()
			}
			t.Fatalf("startApp(%s) error = %v, want errUnsafeDataDir", dir, err)
		}
		for _, s := range sentinels {
			if _, err := os.Stat(s); err != nil {
				t.Fatalf("startApp(%s) cleaned unsafe directory: %s: %v", dir, s, err)
			}
		}
	}
}

func TestStartAppCleansDataDirReachedThroughSymlink(t *testing.T) {
	cfg := testConfig(t)
	base := t.TempDir()
	data := filepath.Join(base, "data")
	if err := os.Mkdir(data, 0o700); err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, filepath.Join(data, "stale.txt"))
	link := filepath.Join(base, "link")
	if err := os.Symlink(data, link); err != nil {
		t.Fatal(err)
	}
	canonical, err := filepath.EvalSymlinks(data)
	if err != nil {
		t.Fatal(err)
	}
	cfg.DataDir = link

	a, err := startApp(cfg, "")
	if err != nil {
		t.Fatalf("startApp through symlink: %v", err)
	}
	if got := a.dataDir; got != canonical {
		t.Fatalf("app dataDir = %s, want canonical %s", got, canonical)
	}
	requireNoEntry(t, filepath.Join(data, "stale.txt"))
	requireCacheBin(t, data, cfg.MaxBufferBytes)
	if errs := a.Close(); len(errs) != 0 {
		t.Fatalf("Close() = %v, want no errors", errs)
	}
}

func TestCleanDataDirPreflightRefusesDifferentMountIDWithoutRemovingEntries(t *testing.T) {
	data := filepath.Join(t.TempDir(), "data")
	if err := os.MkdirAll(filepath.Join(data, "foreign", "deep"), 0o700); err != nil {
		t.Fatal(err)
	}
	keep := filepath.Join(data, "keep.txt")
	foreignKeep := filepath.Join(data, "foreign", "deep", "keep.txt")
	writeTestFile(t, keep)
	writeTestFile(t, foreignKeep)

	const rootMountID, foreignMountID = 41, 42
	lookup := mountIDLookup{
		at: func(_ int, name string) (uint64, error) {
			if name == "foreign" {
				return foreignMountID, nil
			}
			return rootMountID, nil
		},
		fd: func(int) (uint64, error) { return rootMountID, nil },
	}
	err := removeDirContentsWithMountLookup(openDataDirForTest(t, data), lookup)
	if !errors.Is(err, errUnsafeDataDir) {
		t.Fatalf("removeDirContentsWithMountLookup = %v, want errUnsafeDataDir", err)
	}
	for _, path := range []string{keep, foreignKeep} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("preflight mount refusal still removed %s: %v", path, err)
		}
	}
}

func TestCleanDataDirPreflightRefusesDescriptorOnDifferentMountID(t *testing.T) {
	data := filepath.Join(t.TempDir(), "data")
	foreign := filepath.Join(data, "foreign-open")
	if err := os.MkdirAll(foreign, 0o700); err != nil {
		t.Fatal(err)
	}
	keep := filepath.Join(foreign, "keep.txt")
	writeTestFile(t, keep)

	var foreignInfo unix.Stat_t
	if err := unix.Stat(foreign, &foreignInfo); err != nil {
		t.Fatal(err)
	}
	const rootMountID, foreignMountID = 51, 52
	lookup := mountIDLookup{
		at: func(int, string) (uint64, error) { return rootMountID, nil },
		fd: func(fd int) (uint64, error) {
			var st unix.Stat_t
			if err := unix.Fstat(fd, &st); err != nil {
				return 0, err
			}
			if st.Dev == foreignInfo.Dev && st.Ino == foreignInfo.Ino {
				return foreignMountID, nil
			}
			return rootMountID, nil
		},
	}
	err := removeDirContentsWithMountLookup(openDataDirForTest(t, data), lookup)
	if !errors.Is(err, errUnsafeDataDir) {
		t.Fatalf("removeDirContentsWithMountLookup = %v, want errUnsafeDataDir", err)
	}
	if _, err := os.Stat(keep); err != nil {
		t.Fatalf("descriptor mount refusal still removed %s: %v", keep, err)
	}
}

func TestCleanDataDirDeletionRechecksMountID(t *testing.T) {
	data := filepath.Join(t.TempDir(), "data")
	if err := os.MkdirAll(filepath.Join(data, "raced"), 0o700); err != nil {
		t.Fatal(err)
	}
	keep := filepath.Join(data, "raced", "keep.txt")
	writeTestFile(t, keep)

	const rootMountID, foreignMountID = 61, 62
	racedCalls := 0
	lookup := mountIDLookup{
		at: func(_ int, name string) (uint64, error) {
			if name == "raced" {
				racedCalls++
				if racedCalls > 1 {
					return foreignMountID, nil
				}
			}
			return rootMountID, nil
		},
		fd: func(int) (uint64, error) { return rootMountID, nil },
	}
	err := removeDirContentsWithMountLookup(openDataDirForTest(t, data), lookup)
	if !errors.Is(err, errUnsafeDataDir) {
		t.Fatalf("removeDirContentsWithMountLookup = %v, want errUnsafeDataDir", err)
	}
	if _, err := os.Stat(keep); err != nil {
		t.Fatalf("deletion mount recheck still removed %s: %v", keep, err)
	}
}

func TestCleanDataDirFailsClosedWithoutMountID(t *testing.T) {
	data := filepath.Join(t.TempDir(), "data")
	if err := os.MkdirAll(data, 0o700); err != nil {
		t.Fatal(err)
	}
	keep := filepath.Join(data, "keep.txt")
	writeTestFile(t, keep)

	t.Run("descriptor lookup failure", func(t *testing.T) {
		lookup := mountIDLookup{
			at: func(int, string) (uint64, error) { return 1, nil },
			fd: func(int) (uint64, error) { return 0, errors.New("statx unavailable") },
		}
		err := removeDirContentsWithMountLookup(openDataDirForTest(t, data), lookup)
		if err == nil {
			t.Fatal("removeDirContentsWithMountLookup succeeded without a mount ID")
		}
		if _, err := os.Stat(keep); err != nil {
			t.Fatalf("cleanup removed %s without a mount ID: %v", keep, err)
		}
	})
	t.Run("zero root mount ID", func(t *testing.T) {
		lookup := mountIDLookup{
			at: func(int, string) (uint64, error) { return 1, nil },
			fd: func(int) (uint64, error) { return 0, nil },
		}
		err := removeDirContentsWithMountLookup(openDataDirForTest(t, data), lookup)
		if err == nil {
			t.Fatal("removeDirContentsWithMountLookup succeeded with zero mount ID")
		}
		if _, err := os.Stat(keep); err != nil {
			t.Fatalf("cleanup removed %s with zero mount ID: %v", keep, err)
		}
	})
	t.Run("entry lookup failure", func(t *testing.T) {
		lookup := mountIDLookup{
			at: func(_ int, name string) (uint64, error) {
				if name == "keep.txt" {
					return 0, errors.New("statx unavailable")
				}
				return 1, nil
			},
			fd: func(int) (uint64, error) { return 1, nil },
		}
		err := removeDirContentsWithMountLookup(openDataDirForTest(t, data), lookup)
		if err == nil {
			t.Fatal("removeDirContentsWithMountLookup succeeded without an entry mount ID")
		}
		if _, err := os.Stat(keep); err != nil {
			t.Fatalf("cleanup removed %s without an entry mount ID: %v", keep, err)
		}
	})
}

func TestCleanDataDirAllowsRootMountID(t *testing.T) {
	data := filepath.Join(t.TempDir(), "data")
	if err := os.MkdirAll(filepath.Join(data, "nested"), 0o700); err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, filepath.Join(data, "nested", "stale.txt"))

	const rootMountID = 71
	lookup := mountIDLookup{
		at: func(int, string) (uint64, error) { return rootMountID, nil },
		fd: func(int) (uint64, error) { return rootMountID, nil },
	}
	if err := removeDirContentsWithMountLookup(openDataDirForTest(t, data), lookup); err != nil {
		t.Fatalf("removeDirContentsWithMountLookup on root mount = %v", err)
	}
	requireEmptyDirForCleanTest(t, data)
}
