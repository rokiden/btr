package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// errUnsafeDataDir reports a data directory that destructive cleanup refuses to touch.
var errUnsafeDataDir = errors.New("unsafe data directory")

// cleanDataDir removes every entry inside dir recursively while leaving dir itself in place. dir must be
// the open descriptor that holds the exclusive directory lock. Cleanup acts only on that inode and never
// re-resolves a path, so renaming or replacing the path after locking cannot redirect it. Symbolic links
// are removed, never followed.
//
// The data directory must be a dedicated directory. Cleanup refuses, before removing anything, a directory
// that is the filesystem root, the current working directory, or an ancestor of the working directory. The
// comparison is by device and inode, so symlink or bind-mount aliases of those directories cannot bypass it.
func cleanDataDir(dir *os.File) error {
	if err := refuseUnsafeDataDir(dir); err != nil {
		return err
	}
	return removeDirContents(dir)
}

// refuseUnsafeDataDir returns an errUnsafeDataDir error when dir refers to the filesystem root, the
// current working directory, or any ancestor of the working directory.
func refuseUnsafeDataDir(dir *os.File) error {
	target, err := dir.Stat()
	if err != nil {
		return fmt.Errorf("clean data directory %s: stat: %w", dir.Name(), err)
	}
	cwd, err := os.Getwd()
	if err != nil {
		return fmt.Errorf("clean data directory %s: resolve working directory: %w", dir.Name(), err)
	}
	if resolved, err := filepath.EvalSymlinks(cwd); err == nil {
		cwd = resolved
	}

	type protected struct{ path, reason string }
	guarded := []protected{{string(filepath.Separator), "filesystem root"}, {cwd, "working directory"}}
	for p := filepath.Dir(cwd); ; p = filepath.Dir(p) {
		guarded = append(guarded, protected{p, "ancestor of working directory"})
		if filepath.Dir(p) == p {
			break
		}
	}

	for _, g := range guarded {
		info, err := os.Stat(g.path)
		if err != nil {
			return fmt.Errorf("clean data directory %s: stat %s: %w", dir.Name(), g.path, err)
		}
		if os.SameFile(info, target) {
			return fmt.Errorf("%w: refusing to clean %s, which is the %s (%s)",
				errUnsafeDataDir, dir.Name(), g.reason, g.path)
		}
	}
	return nil
}
