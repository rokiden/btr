//go:build linux

package main

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

// lockDataDir acquires a nonblocking exclusive flock on the data directory itself and returns the
// open directory descriptor that holds it. Closing the descriptor releases the lock. No lock file
// or subdirectory is created.
func lockDataDir(dir string) (*os.File, error) {
	fd, err := syscall.Open(dir, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open data directory %s for locking: %w", dir, err)
	}
	if err := syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = syscall.Close(fd)
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, fmt.Errorf("lock data directory %s: another instance holds the directory lock: %w", dir, err)
		}
		return nil, fmt.Errorf("lock data directory %s: %w", dir, err)
	}
	return os.NewFile(uintptr(fd), dir), nil
}
