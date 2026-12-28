//go:build !linux

package main

import (
	"fmt"
	"os"
)

// removeDirContents fails on platforms without Linux descriptor-relative cleanup. It never removes
// anything. Startup cannot reach it on these platforms because lockDataDir already fails there.
func removeDirContents(dir *os.File) error {
	return fmt.Errorf("clean data directory %s: %w: requires Linux openat/unlinkat cleanup", dir.Name(), errDataDirUnsupported)
}
