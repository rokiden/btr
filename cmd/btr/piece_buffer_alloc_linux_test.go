//go:build linux

package main

import (
	"errors"
	"os"
	"syscall"
	"testing"
)

func TestPieceBufferBackingFileReservesRealBlocks(t *testing.T) {
	const blocks = 4
	dir := t.TempDir()
	b, err := newPieceBuffer(blocks*pieceBlockSize, dir)
	if err != nil {
		t.Fatalf("newPieceBuffer: %v", err)
	}
	defer func() {
		if err := b.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	info, err := os.Stat(b.path)
	if err != nil {
		t.Fatalf("stat backing file: %v", err)
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("stat type = %T, want *syscall.Stat_t", info.Sys())
	}
	allocated := int64(st.Blocks) * 512
	if allocated < info.Size() {
		t.Fatalf("backing file allocated %d bytes for size %d; capacity was not fully reserved", allocated, info.Size())
	}
}

func TestReservePieceBufferFileReportsUnsupportedAndAllocationFailure(t *testing.T) {
	dir := t.TempDir()
	f, err := os.CreateTemp(dir, "reserve-test-*")
	if err != nil {
		t.Fatalf("CreateTemp: %v", err)
	}
	defer f.Close()

	for _, tc := range []struct {
		name        string
		err         error
		unsupported bool
	}{
		{"ENOSYS", syscall.ENOSYS, true},
		{"EOPNOTSUPP", syscall.EOPNOTSUPP, true},
		{"EINVAL", syscall.EINVAL, true},
		{"ENOSPC", syscall.ENOSPC, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			err := reservePieceBufferFileWith(f, testBlock, func(int, uint32, int64, int64) error {
				calls++
				return tc.err
			})
			if calls != 1 {
				t.Fatalf("fallocate calls = %d, want 1", calls)
			}
			if err == nil {
				t.Fatal("reservePieceBufferFileWith succeeded, want error")
			}
			if got := errors.Is(err, errPieceBufferPreallocateUnsupported); got != tc.unsupported {
				t.Fatalf("errors.Is(unsupported) = %t, want %t (err %v)", got, tc.unsupported, err)
			}
		})
	}
}
