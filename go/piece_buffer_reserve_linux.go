//go:build linux

package main

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

type fallocateFunc func(fd int, mode uint32, off int64, length int64) error

// reservePieceBufferFile allocates the full backing-file capacity up front with Linux fallocate. Any
// failure, including an unsupported filesystem or kernel, fails startup clearly; there is no sparse
// truncation or zero-write fallback that a filesystem could optimize away.
func reservePieceBufferFile(f *os.File, size int64) error {
	return reservePieceBufferFileWith(f, size, syscall.Fallocate)
}

func reservePieceBufferFileWith(f *os.File, size int64, allocate fallocateFunc) error {
	if err := allocate(int(f.Fd()), 0, 0, size); err != nil {
		if errors.Is(err, syscall.ENOSYS) || errors.Is(err, syscall.EOPNOTSUPP) || errors.Is(err, syscall.EINVAL) {
			return fmt.Errorf("%w: fallocate is unavailable on this filesystem or kernel (%v); guaranteed reservation is required", errPieceBufferPreallocateUnsupported, err)
		}
		return fmt.Errorf("fallocate %d bytes: %w", size, err)
	}
	return nil
}
