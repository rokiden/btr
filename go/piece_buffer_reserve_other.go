//go:build !linux

package main

import (
	"fmt"
	"os"
)

// reservePieceBufferFile refuses startup on platforms without the Linux fallocate guarantee. The
// relay does not fall back to sparse truncation or zero-fill writes, which filesystems may optimize
// or sparsify.
func reservePieceBufferFile(_ *os.File, _ int64) error {
	return fmt.Errorf("%w: guaranteed piece-buffer preallocation requires Linux fallocate", errPieceBufferPreallocateUnsupported)
}
