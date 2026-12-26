//go:build !linux

package main

import (
	"errors"
	"fmt"
	"os"
)

// errDataDirUnsupported reports that the platform cannot provide the Linux directory lock and
// descriptor-relative cleanup that the data directory requires.
var errDataDirUnsupported = errors.New("data directory locking and cleanup are not supported")

// lockDataDir fails startup on platforms without Linux flock directory locking. Startup must not
// clean a shared data directory without holding the exclusive directory lock.
func lockDataDir(dir string) (*os.File, error) {
	return nil, fmt.Errorf("%w: %s requires Linux flock directory locking", errDataDirUnsupported, dir)
}
