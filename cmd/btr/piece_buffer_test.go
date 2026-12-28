package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/storage"
)

const testBlock = pieceBlockSize

func newTestPieceBuffer(t *testing.T, blocks int) *pieceBuffer {
	t.Helper()
	b, err := newPieceBuffer(int64(blocks)*pieceBlockSize, t.TempDir())
	if err != nil {
		t.Fatalf("newPieceBuffer(%d blocks): %v", blocks, err)
	}
	t.Cleanup(func() {
		if err := b.Close(); err != nil {
			t.Errorf("piece buffer Close: %v", err)
		}
	})
	return b
}

// testPiece returns a piece of the given length from handle h, bypassing metainfo so tests can use
// arbitrary piece sizes.
func testPiece(h *bufferTorrent, index int, length int64) *bufferPiece {
	return &bufferPiece{t: h, index: index, length: length}
}

// openTestTorrent opens a handle or fails the test.
func openTestTorrent(t *testing.T, b *pieceBuffer) *bufferTorrent {
	t.Helper()
	h, err := b.openTorrent()
	if err != nil {
		t.Fatalf("openTorrent: %v", err)
	}
	return h
}

func pattern(n int, seed byte) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = seed + byte(i%251)
	}
	return b
}

// requireBufferInvariants checks that every block is owned exactly once, by one piece or by the free
// list, and that every free block is zeroed.
func requireBufferInvariants(t *testing.T, b *pieceBuffer) {
	t.Helper()
	b.mu.RLock()
	defer b.mu.RUnlock()
	count := make([]int, b.blocks)
	for _, piece := range b.pieces {
		for _, blk := range piece.blocks {
			count[blk]++
		}
	}
	for _, blk := range b.free {
		count[blk]++
	}
	for blk, c := range count {
		if c != 1 {
			t.Fatalf("block %d owned %d times, want exactly once", blk, c)
		}
	}
	buf := make([]byte, pieceBlockSize)
	for _, blk := range b.free {
		if _, err := b.file.ReadAt(buf, int64(blk)*pieceBlockSize); err != nil {
			t.Fatalf("read free block %d: %v", blk, err)
		}
		if !bytes.Equal(buf, make([]byte, pieceBlockSize)) {
			t.Fatalf("free block %d holds stale data", blk)
		}
	}
}

func requireStats(t *testing.T, b *pieceBuffer, want BufferStats) {
	t.Helper()
	if got := b.Stats(); got != want {
		t.Fatalf("Stats() = %+v, want %+v", got, want)
	}
}

func TestPieceBufferConstructorBounds(t *testing.T) {
	for _, bad := range []int64{-1, 0, testBlock - 1} {
		dir := t.TempDir()
		if _, err := newPieceBuffer(bad, dir); err == nil {
			t.Errorf("newPieceBuffer(%d) succeeded, want error", bad)
		}
		if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
			t.Fatalf("newPieceBuffer(%d) left files in %s: %v (err %v)", bad, dir, entries, err)
		}
	}
	if _, err := newPieceBuffer(testBlock, ""); err == nil {
		t.Fatal("newPieceBuffer with an empty directory succeeded, want error")
	}

	dir := t.TempDir()
	b, err := newPieceBuffer(3*testBlock+5, dir)
	if err != nil {
		t.Fatalf("newPieceBuffer: %v", err)
	}
	defer func() {
		if err := b.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()
	if got, want := b.Stats().CapacityBytes, int64(3*testBlock); got != want {
		t.Fatalf("CapacityBytes = %d, want %d (rounded down, never up)", got, want)
	}
	requireBufferInvariants(t, b)
}

func TestPieceBufferBackingFileIsFixedNameAndRetainedOnClose(t *testing.T) {
	dir := t.TempDir()
	b, err := newPieceBuffer(4*testBlock, dir)
	if err != nil {
		t.Fatalf("newPieceBuffer: %v", err)
	}
	if got, want := b.path, filepath.Join(dir, "cache.bin"); got != want {
		t.Fatalf("backing file path = %s, want exact %s", got, want)
	}
	if got := filepath.Base(b.path); got != "cache.bin" {
		t.Fatalf("backing file name = %q, want cache.bin", got)
	}
	info, err := os.Stat(b.path)
	if err != nil {
		t.Fatalf("stat backing file: %v", err)
	}
	if got, want := info.Size(), int64(4*testBlock); got != want {
		t.Fatalf("backing file size = %d, want %d", got, want)
	}
	if got, want := info.Mode().Perm(), os.FileMode(0o600); got != want {
		t.Fatalf("backing file mode = %o, want %o", got, want)
	}
	requireSingleEntry(t, dir)

	h := openTestTorrent(t, b)
	if _, err := testPiece(h, 0, testBlock).WriteAt(pattern(testBlock, 9), 0); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := h.ReleasePiece(0); err != nil {
		t.Fatalf("ReleasePiece: %v", err)
	}
	requireSingleEntry(t, dir)
	info, err = os.Stat(b.path)
	if err != nil {
		t.Fatalf("stat backing file after release: %v", err)
	}
	if got, want := info.Size(), int64(4*testBlock); got != want {
		t.Fatalf("backing file size after release = %d, want fixed %d", got, want)
	}

	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	requireSingleEntry(t, dir)
	info, err = os.Stat(b.path)
	if err != nil {
		t.Fatalf("backing file was not retained after Close: %v", err)
	}
	if got, want := info.Size(), int64(4*testBlock); got != want {
		t.Fatalf("retained backing file size = %d, want %d", got, want)
	}
	if !b.fileClosed {
		t.Fatal("Close did not close backing file descriptor")
	}
	if err := b.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestPieceBufferCloseRetainsBackingFileUntilPinnedReaderCloses(t *testing.T) {
	dir := t.TempDir()
	b, err := newPieceBuffer(2*testBlock, dir)
	if err != nil {
		t.Fatalf("newPieceBuffer: %v", err)
	}
	h := openTestTorrent(t, b)
	p := testPiece(h, 0, 2*testBlock)
	want := pattern(2*testBlock, 0x61)
	if _, err := p.WriteAt(want, 0); err != nil {
		t.Fatalf("write: %v", err)
	}
	r, err := p.NewReader()
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}

	if err := b.Close(); err != nil {
		t.Fatalf("Close with pinned piece: %v", err)
	}
	// Closing the descriptor is deferred while a pinned reader exists, and the path is retained.
	requireSingleEntry(t, dir)
	if _, err := os.Stat(b.path); err != nil {
		t.Fatalf("backing path missing before the pinned reader closed: %v", err)
	}
	if b.fileClosed {
		t.Fatal("Close with pinned piece closed the backing file descriptor")
	}
	got := make([]byte, len(want))
	if n, err := r.ReadAt(got, 0); n != len(got) || err != nil || !bytes.Equal(got, want) {
		t.Fatalf("pinned reader after buffer Close = %d, %v, data intact = %t", n, err, bytes.Equal(got, want))
	}
	if err := r.Close(); err != nil {
		t.Fatalf("reader Close: %v", err)
	}
	if !b.fileClosed {
		t.Fatal("final reader Close did not close the backing file descriptor")
	}
	requireSingleEntry(t, dir)
	if _, err := os.Stat(filepath.Join(dir, "cache.bin")); err != nil {
		t.Fatalf("backing cache.bin was removed after final reader Close: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestPieceBufferCloseZeroesReleasedDataAndRetainsBackingFile(t *testing.T) {
	dir := t.TempDir()
	b, err := newPieceBuffer(2*testBlock, dir)
	if err != nil {
		t.Fatalf("newPieceBuffer: %v", err)
	}
	h := openTestTorrent(t, b)
	want := pattern(2*testBlock, 0x6B)
	if _, err := testPiece(h, 0, 2*testBlock).WriteAt(want, 0); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	requireSingleEntry(t, dir)
	got, err := os.ReadFile(filepath.Join(dir, "cache.bin"))
	if err != nil {
		t.Fatalf("read retained cache.bin: %v", err)
	}
	if len(got) != 2*testBlock {
		t.Fatalf("retained cache.bin length = %d, want %d", len(got), 2*testBlock)
	}
	if !allZero(got) {
		t.Fatal("Close retained non-zero released piece data in cache.bin")
	}
}

func TestPieceBufferReservationFailureCleansUpBackingFile(t *testing.T) {
	for _, tc := range []struct {
		name        string
		reserve     error
		unsupported bool
	}{
		{
			name:        "unsupported preallocation",
			reserve:     fmt.Errorf("%w: fake filesystem", errPieceBufferPreallocateUnsupported),
			unsupported: true,
		},
		{
			name:    "insufficient space",
			reserve: errors.New("fake fallocate failure: no space left on device"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			_, err := newPieceBufferWithReserve(4*testBlock, dir, func(*os.File, int64) error {
				return tc.reserve
			})
			if err == nil {
				t.Fatal("newPieceBufferWithReserve succeeded, want error")
			}
			if tc.unsupported && !errors.Is(err, errPieceBufferPreallocateUnsupported) {
				t.Fatalf("error = %v, want unsupported preallocation error", err)
			}
			if !strings.Contains(err.Error(), "reserve") {
				t.Fatalf("error = %v, want reservation context", err)
			}
			if !strings.Contains(err.Error(), "cache.bin") {
				t.Fatalf("error = %v, want cache.bin path context", err)
			}
			if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
				t.Fatalf("failed reservation left files: %v (err %v)", entries, err)
			}
		})
	}
}

func TestPieceBufferIOErrorsPropagateAndReleaseFailureKeepsReservation(t *testing.T) {
	dir := t.TempDir()
	b, err := newPieceBuffer(testBlock, dir)
	if err != nil {
		t.Fatalf("newPieceBuffer: %v", err)
	}
	h := openTestTorrent(t, b)
	p := testPiece(h, 0, testBlock)
	if _, err := p.WriteAt(pattern(testBlock, 3), 0); err != nil {
		t.Fatalf("write: %v", err)
	}

	// Force backing-file I/O failures by closing the descriptor underneath the buffer.
	b.mu.Lock()
	if err := b.file.Close(); err != nil {
		b.mu.Unlock()
		t.Fatalf("close backing fd: %v", err)
	}
	b.fileClosed = true
	b.mu.Unlock()

	if _, err := p.ReadAt(make([]byte, 4), 0); err == nil {
		t.Fatal("ReadAt after backing-file failure succeeded, want error")
	}
	if _, err := p.WriteAt([]byte{1}, 0); err == nil {
		t.Fatal("WriteAt after backing-file failure succeeded, want error")
	}
	if err := h.ReleasePiece(0); err == nil {
		t.Fatal("ReleasePiece after backing-file failure succeeded, want error")
	}
	requireStats(t, b, BufferStats{
		CapacityBytes: testBlock,
		UsedBytes:     testBlock,
		ReservedBytes: testBlock,
		Pieces:        1,
		OpenTorrents:  1,
	})
	if err := b.Close(); err == nil {
		t.Fatal("Close after release failure succeeded, want error")
	}
	requireSingleEntry(t, dir)
	if _, err := os.Stat(filepath.Join(dir, "cache.bin")); err != nil {
		t.Fatalf("failed Close did not retain cache.bin: %v", err)
	}
	if got := b.Stats(); got.Pieces != 0 || got.UsedBytes != 0 {
		t.Fatalf("Close did not drop unreachable unpinned piece: %+v", got)
	}
}

func TestPieceBufferPartialZeroFailureQuarantinesCompletePiece(t *testing.T) {
	dir := t.TempDir()
	b, err := newPieceBuffer(2*testBlock, dir)
	if err != nil {
		t.Fatalf("newPieceBuffer: %v", err)
	}
	t.Cleanup(func() {
		b.mu.Lock()
		b.writeAt = nil
		b.mu.Unlock()
		if err := b.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	h := openTestTorrent(t, b)
	p := testPiece(h, 0, 2*testBlock)
	want := pattern(2*testBlock, 0x5A)
	if _, err := p.WriteAt(want, 0); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := p.MarkComplete(); err != nil {
		t.Fatalf("MarkComplete: %v", err)
	}
	if got := p.Completion(); !got.Ok || !got.Complete {
		t.Fatalf("Completion before failure = %+v, want complete", got)
	}

	injected := errors.New("injected partial zero failure")
	b.mu.Lock()
	b.writeAt = func(data []byte, off int64) (int, error) {
		// Zero only the first block, then fail: the complete piece is now partially overwritten.
		n, err := b.file.WriteAt(data[:min(len(data), pieceBlockSize)], off)
		if err != nil {
			return n, err
		}
		return n, injected
	}
	b.mu.Unlock()

	existed, err := h.RetirePiece(0)
	if !existed || err == nil || !errors.Is(err, injected) {
		t.Fatalf("RetirePiece = existed %t, err %v; want existed and injected I/O error", existed, err)
	}

	// Prove the backing file really was partially zeroed before the failure.
	raw := make([]byte, 2*testBlock)
	if _, err := b.file.ReadAt(raw, 0); err != nil {
		t.Fatalf("read raw backing file: %v", err)
	}
	if !allZero(raw[:pieceBlockSize]) {
		t.Fatal("first block was not partially zeroed before the injected failure")
	}
	if !bytes.Equal(raw[pieceBlockSize:], want[pieceBlockSize:]) {
		t.Fatal("second block changed despite the injected failure in the first block")
	}

	b.mu.Lock()
	b.writeAt = nil
	b.mu.Unlock()

	st := h.pieceStatus(0)
	if !st.Buffered || st.Complete || !st.Invalid || st.Pinned {
		t.Fatalf("piece status after partial zero failure = %+v, want buffered, incomplete, invalid, unpinned", st)
	}
	if got := p.Completion(); !got.Ok || got.Complete {
		t.Fatalf("Completion after partial zero failure = %+v, want known incomplete", got)
	}
	if _, err := p.ReadAt(make([]byte, 4), 0); !errors.Is(err, errPieceInvalid) {
		t.Fatalf("ReadAt after partial zero failure error = %v, want errPieceInvalid", err)
	}
	if _, err := p.NewReader(); !errors.Is(err, errPieceInvalid) {
		t.Fatalf("NewReader after partial zero failure error = %v, want errPieceInvalid", err)
	}
	if err := p.MarkComplete(); !errors.Is(err, errPieceInvalid) {
		t.Fatalf("MarkComplete after partial zero failure error = %v, want errPieceInvalid", err)
	}
	if _, err := p.WriteAt([]byte{1}, 0); err == nil {
		t.Fatal("WriteAt after partial zero failure succeeded, want rejection")
	}
}

func TestPieceBufferFailedReleaseAndRetireDoNotNotify(t *testing.T) {
	dir := t.TempDir()
	b, err := newPieceBuffer(testBlock, dir)
	if err != nil {
		t.Fatalf("newPieceBuffer: %v", err)
	}
	h := openTestTorrent(t, b)
	p := testPiece(h, 0, testBlock)
	if _, err := p.WriteAt(pattern(testBlock, 5), 0); err != nil {
		t.Fatalf("write: %v", err)
	}

	notifications := 0
	b.setOnChange(func() { notifications++ })
	notifications = 0

	// Close the backing descriptor to force persistent I/O failures in release and zeroing.
	b.mu.Lock()
	if err := b.file.Close(); err != nil {
		b.mu.Unlock()
		t.Fatalf("close backing fd: %v", err)
	}
	b.fileClosed = true
	b.mu.Unlock()

	if err := h.ReleasePiece(0); err == nil {
		t.Fatal("ReleasePiece with backing-file I/O failure succeeded, want error")
	}
	if notifications != 0 {
		t.Fatalf("failed ReleasePiece notifications = %d, want 0", notifications)
	}

	existed, err := h.RetirePiece(0)
	if err == nil {
		t.Fatal("RetirePiece with backing-file I/O failure succeeded, want error")
	}
	if !existed {
		t.Fatal("RetirePiece reported no existing reservation, want true")
	}
	if notifications != 0 {
		t.Fatalf("failed RetirePiece notifications = %d, want 0", notifications)
	}

	requireStats(t, b, BufferStats{
		CapacityBytes: testBlock,
		UsedBytes:     testBlock,
		ReservedBytes: testBlock,
		Pieces:        1,
		OpenTorrents:  1,
	})
	if err := b.Close(); err == nil {
		t.Fatal("Close after failed releases succeeded, want error")
	}
	requireSingleEntry(t, dir)
	if _, err := os.Stat(filepath.Join(dir, "cache.bin")); err != nil {
		t.Fatalf("failed Close did not retain cache.bin: %v", err)
	}
}

func requireSingleEntry(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "cache.bin" {
		t.Fatalf("%s entries = %v, want only cache.bin", dir, entries)
	}
}

func TestPieceBufferDefaultConfigCapacityIsExact(t *testing.T) {
	want := DefaultConfig().MaxBufferBytes
	b, err := newPieceBuffer(want, t.TempDir())
	if err != nil {
		t.Fatalf("newPieceBuffer(%d): %v", want, err)
	}
	defer func() {
		if err := b.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()
	requireStats(t, b, BufferStats{CapacityBytes: want, FreeBytes: want})
}

func TestPieceBufferExactCapacityWithVariableSizes(t *testing.T) {
	b := newTestPieceBuffer(t, 16)
	h := openTestTorrent(t, b)
	// Charged blocks: 1 + 3 + 5 + 7 = 16, which fills the pool exactly. The second piece is not a
	// block multiple, so it is charged its rounded-up size.
	lengths := []int64{testBlock, 3*testBlock - 100, 5 * testBlock, 7 * testBlock}
	for i, length := range lengths {
		if _, err := testPiece(h, i, length).WriteAt([]byte{1}, 0); err != nil {
			t.Fatalf("admit piece %d (len %d): %v", i, length, err)
		}
	}
	requireStats(t, b, BufferStats{
		CapacityBytes: 16 * testBlock,
		UsedBytes:     16 * testBlock,
		ReservedBytes: 16 * testBlock,
		Pieces:        4,
		OpenTorrents:  1,
	})
	requireBufferInvariants(t, b)

	if _, err := testPiece(h, 4, 1).WriteAt([]byte{1}, 0); !errors.Is(err, errBufferFull) {
		t.Fatalf("admit beyond exact capacity: err = %v, want errBufferFull", err)
	}

	// Freeing the 3-block piece leaves exactly 3 blocks, which fits 3 blocks but not one more byte.
	if err := h.ReleasePiece(1); err != nil {
		t.Fatalf("ReleasePiece: %v", err)
	}
	if _, err := testPiece(h, 5, 3*testBlock+1).WriteAt([]byte{1}, 0); !errors.Is(err, errBufferFull) {
		t.Fatalf("3 blocks + 1 byte in 3 free blocks: err = %v, want errBufferFull", err)
	}
	if _, err := testPiece(h, 5, 3*testBlock).WriteAt([]byte{1}, 0); err != nil {
		t.Fatalf("3 blocks in 3 free blocks: %v", err)
	}
	requireBufferInvariants(t, b)
}

func TestPieceBufferOverCapBackpressureLeavesNoPartialState(t *testing.T) {
	b := newTestPieceBuffer(t, 4)
	h := openTestTorrent(t, b)
	if _, err := testPiece(h, 0, 3*testBlock).WriteAt([]byte{1}, 0); err != nil {
		t.Fatalf("admit: %v", err)
	}
	before := b.Stats()

	pending := testPiece(h, 1, 2*testBlock)
	if _, err := pending.WriteAt(pattern(10, 9), 0); !errors.Is(err, errBufferFull) {
		t.Fatalf("over-cap write: err = %v, want errBufferFull", err)
	}
	requireStats(t, b, before)
	if got := pending.Completion(); got.Complete {
		t.Fatalf("rejected piece reports complete: %+v", got)
	}
	if _, err := pending.ReadAt(make([]byte, 1), 0); !errors.Is(err, errPieceNotBuffered) {
		t.Fatalf("read of rejected piece: err = %v, want errPieceNotBuffered", err)
	}

	oversize := testPiece(h, 2, 5*testBlock)
	if _, err := oversize.WriteAt([]byte{1}, 0); !errors.Is(err, errBufferFull) {
		t.Fatalf("piece larger than pool: err = %v, want errBufferFull", err)
	}
	requireStats(t, b, before)

	// Backpressure is recoverable once capacity is released.
	if err := h.ReleasePiece(0); err != nil {
		t.Fatalf("ReleasePiece: %v", err)
	}
	if _, err := pending.WriteAt(pattern(2*testBlock, 9), 0); err != nil {
		t.Fatalf("write after release: %v", err)
	}
	requireStats(t, b, BufferStats{
		CapacityBytes: 4 * testBlock,
		UsedBytes:     2 * testBlock,
		ReservedBytes: 2 * testBlock,
		FreeBytes:     2 * testBlock,
		Pieces:        1,
		OpenTorrents:  1,
	})
	requireBufferInvariants(t, b)
}

func TestPieceBufferRejectsOutOfRangeWriteWithoutAdmission(t *testing.T) {
	b := newTestPieceBuffer(t, 2)
	h := openTestTorrent(t, b)
	p := testPiece(h, 0, testBlock+10)

	for _, tc := range []struct {
		name string
		off  int64
		size int
	}{
		{"negative offset", -1, 1},
		{"past end", testBlock + 10, 1},
		{"spans end", testBlock + 5, 6},
	} {
		if _, err := p.WriteAt(make([]byte, tc.size), tc.off); !errors.Is(err, errPieceRange) {
			t.Fatalf("%s: err = %v, want errPieceRange", tc.name, err)
		}
	}
	requireStats(t, b, BufferStats{CapacityBytes: 2 * testBlock, FreeBytes: 2 * testBlock, OpenTorrents: 1})
}

func TestPieceBufferPartialWriteCleanupZeroesAndFrees(t *testing.T) {
	b := newTestPieceBuffer(t, 4)
	h := openTestTorrent(t, b)
	p := testPiece(h, 0, 3*testBlock)

	// A partial write across blocks 1 and 2 admits the whole piece, which is charged 3 blocks.
	if _, err := p.WriteAt(pattern(testBlock+10, 0x5A), testBlock); err != nil {
		t.Fatalf("partial write: %v", err)
	}
	requireStats(t, b, BufferStats{
		CapacityBytes: 4 * testBlock,
		UsedBytes:     3 * testBlock,
		ReservedBytes: 3 * testBlock,
		FreeBytes:     testBlock,
		Pieces:        1,
		OpenTorrents:  1,
	})

	if err := h.ReleasePiece(0); err != nil {
		t.Fatalf("ReleasePiece of partial piece: %v", err)
	}
	requireStats(t, b, BufferStats{CapacityBytes: 4 * testBlock, FreeBytes: 4 * testBlock, OpenTorrents: 1})
	requireBufferInvariants(t, b) // free blocks must be zero, so the partial bytes are gone

	// Re-admitting the same index must not reveal the discarded partial data.
	again := testPiece(h, 0, 3*testBlock)
	if _, err := again.WriteAt([]byte{0xEE}, 0); err != nil {
		t.Fatalf("re-admit: %v", err)
	}
	got := make([]byte, 3*testBlock)
	if _, err := again.ReadAt(got, 0); err != nil {
		t.Fatalf("ReadAt: %v", err)
	}
	if got[0] != 0xEE || !allZero(got[1:]) {
		t.Fatal("re-admitted partial piece exposes data from its previous write")
	}
}

func TestPieceBufferReusedSlotsDoNotExposeStaleData(t *testing.T) {
	b := newTestPieceBuffer(t, 1)
	h := openTestTorrent(t, b)
	old := testPiece(h, 0, testBlock)
	if _, err := old.WriteAt(pattern(testBlock, 0x77), 0); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := h.ReleasePiece(0); err != nil {
		t.Fatalf("ReleasePiece: %v", err)
	}

	// Only one block exists, so the new piece must reuse the old block.
	fresh := testPiece(h, 1, testBlock/2)
	if _, err := fresh.WriteAt(pattern(testBlock/4, 0x01), 0); err != nil {
		t.Fatalf("admit reused slot: %v", err)
	}
	got := make([]byte, testBlock/2)
	if n, err := fresh.ReadAt(got, 0); n != len(got) || err != nil {
		t.Fatalf("ReadAt = %d, %v; want full read", n, err)
	}
	if !bytes.Equal(got[:testBlock/4], pattern(testBlock/4, 0x01)) {
		t.Fatal("written bytes of reused slot are wrong")
	}
	if !allZero(got[testBlock/4:]) {
		t.Fatal("unwritten bytes of reused slot expose the previous piece's data")
	}
	requireBufferInvariants(t, b)
}

func TestPieceBufferPinnedPieceCannotBeReleasedOverwrittenOrReused(t *testing.T) {
	b := newTestPieceBuffer(t, 2)
	h := openTestTorrent(t, b)
	a := testPiece(h, 0, 2*testBlock)
	want := pattern(2*testBlock, 0x11)
	if _, err := a.WriteAt(want, 0); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := a.MarkComplete(); err != nil {
		t.Fatalf("MarkComplete: %v", err)
	}
	if _, err := a.WriteAt([]byte{0xFF}, 0); !errors.Is(err, errPieceComplete) {
		t.Fatalf("write to complete piece: err = %v, want errPieceComplete", err)
	}

	r, err := a.NewReader()
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	if err := h.ReleasePiece(0); !errors.Is(err, errPieceInUse) {
		t.Fatalf("ReleasePiece while pinned: err = %v, want errPieceInUse", err)
	}
	if err := a.MarkNotComplete(); err != nil {
		t.Fatalf("MarkNotComplete: %v", err)
	}
	if _, err := a.WriteAt([]byte{0xFF}, 0); !errors.Is(err, errPieceInUse) {
		t.Fatalf("overwrite while pinned: err = %v, want errPieceInUse", err)
	}
	if _, err := testPiece(h, 1, testBlock).WriteAt([]byte{1}, 0); !errors.Is(err, errBufferFull) {
		t.Fatalf("new piece while pinned blocks held: err = %v, want errBufferFull", err)
	}
	if got := b.Stats().PinnedBytes; got != 2*testBlock {
		t.Fatalf("PinnedBytes = %d, want %d", got, 2*testBlock)
	}

	got := make([]byte, len(want))
	if n, err := r.ReadAt(got, 0); n != len(got) || err != nil || !bytes.Equal(got, want) {
		t.Fatalf("pinned ReadAt = %d, %v; data intact = %v", n, err, bytes.Equal(got, want))
	}

	if err := r.Close(); err != nil {
		t.Fatalf("reader Close: %v", err)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("second reader Close: %v", err)
	}
	if _, err := r.ReadAt(got, 0); !errors.Is(err, errReaderClosed) {
		t.Fatalf("ReadAt after Close: err = %v, want errReaderClosed", err)
	}
	if err := h.ReleasePiece(0); err != nil {
		t.Fatalf("ReleasePiece after unpin: %v", err)
	}
	requireStats(t, b, BufferStats{CapacityBytes: 2 * testBlock, FreeBytes: 2 * testBlock, OpenTorrents: 1})
	requireBufferInvariants(t, b)
}

func TestPieceBufferMarkCompleteAccounting(t *testing.T) {
	b := newTestPieceBuffer(t, 2)
	h := openTestTorrent(t, b)
	p := testPiece(h, 0, testBlock+1)
	if _, err := p.WriteAt(pattern(testBlock+1, 3), 0); err != nil {
		t.Fatalf("write: %v", err)
	}
	requireStats(t, b, BufferStats{
		CapacityBytes: 2 * testBlock,
		UsedBytes:     2 * testBlock,
		ReservedBytes: 2 * testBlock,
		Pieces:        1,
		OpenTorrents:  1,
	})
	if err := p.MarkComplete(); err != nil {
		t.Fatalf("MarkComplete: %v", err)
	}
	requireStats(t, b, BufferStats{
		CapacityBytes: 2 * testBlock,
		UsedBytes:     2 * testBlock,
		FreeBytes:     0,
		Pieces:        1,
		OpenTorrents:  1,
	})
	if got := p.Completion(); got != (storage.Completion{Ok: true, Complete: true}) {
		t.Fatalf("Completion() = %+v, want complete", got)
	}
	if err := p.MarkNotComplete(); err != nil {
		t.Fatalf("MarkNotComplete: %v", err)
	}
	if got := p.Completion(); got != (storage.Completion{Ok: true}) {
		t.Fatalf("Completion() after MarkNotComplete = %+v, want incomplete", got)
	}
	if _, err := p.WriteAt([]byte{1}, 0); err != nil {
		t.Fatalf("write after MarkNotComplete: %v", err)
	}
	if err := testPiece(h, 1, testBlock).MarkComplete(); !errors.Is(err, errPieceNotBuffered) {
		t.Fatalf("MarkComplete of absent piece: err = %v, want errPieceNotBuffered", err)
	}
}

func TestPieceBufferTorrentsAreIsolatedAndReopenedHandlesSeeNoStaleData(t *testing.T) {
	b := newTestPieceBuffer(t, 4)
	h1 := openTestTorrent(t, b)
	h2 := openTestTorrent(t, b)
	want1 := pattern(testBlock, 1)
	want2 := pattern(testBlock, 2)
	if _, err := testPiece(h1, 0, testBlock).WriteAt(want1, 0); err != nil {
		t.Fatalf("h1 write: %v", err)
	}
	if _, err := testPiece(h2, 0, testBlock).WriteAt(want2, 0); err != nil {
		t.Fatalf("h2 write: %v", err)
	}
	for _, tc := range []struct {
		h    *bufferTorrent
		want []byte
	}{{h1, want1}, {h2, want2}} {
		got := make([]byte, testBlock)
		if _, err := testPiece(tc.h, 0, testBlock).ReadAt(got, 0); err != nil || !bytes.Equal(got, tc.want) {
			t.Fatalf("handle %d read wrong data (err %v)", tc.h.id, err)
		}
	}

	impl1, impl2 := h1.Impl(), h2.Impl()
	if impl1.Capacity == nil || impl1.Capacity != impl2.Capacity {
		t.Fatal("handles of one pool must share the same storage.TorrentCapacity pointer")
	}
	if capBytes, capped := (*impl1.Capacity)(); capBytes != 4*testBlock || !capped {
		t.Fatalf("Capacity() = %d, %v; want %d, true", capBytes, capped, 4*testBlock)
	}

	if err := h1.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// A new open of the same info hash gets a new identity and must not see h1's piece.
	h3 := openTestTorrent(t, b)
	if _, err := testPiece(h3, 0, testBlock).ReadAt(make([]byte, 1), 0); !errors.Is(err, errPieceNotBuffered) {
		t.Fatalf("reopened handle read: err = %v, want errPieceNotBuffered", err)
	}
	if _, err := testPiece(h1, 1, testBlock).WriteAt([]byte{1}, 0); !errors.Is(err, errTorrentClosed) {
		t.Fatalf("write through closed handle: err = %v, want errTorrentClosed", err)
	}
	if err := h1.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	requireStats(t, b, BufferStats{
		CapacityBytes: 4 * testBlock,
		UsedBytes:     testBlock,
		ReservedBytes: testBlock,
		FreeBytes:     3 * testBlock,
		Pieces:        1,
		OpenTorrents:  2,
	})
	requireBufferInvariants(t, b)
}

func TestPieceBufferClosedTorrentDefersPinnedRelease(t *testing.T) {
	b := newTestPieceBuffer(t, 4)
	h := openTestTorrent(t, b)
	if _, err := testPiece(h, 0, testBlock).WriteAt([]byte{1}, 0); err != nil {
		t.Fatalf("admit unpinned: %v", err)
	}
	pinned := testPiece(h, 1, testBlock)
	want := pattern(testBlock, 7)
	if _, err := pinned.WriteAt(want, 0); err != nil {
		t.Fatalf("admit pinned: %v", err)
	}
	r, err := pinned.NewReader()
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}

	if err := h.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	requireStats(t, b, BufferStats{
		CapacityBytes: 4 * testBlock,
		UsedBytes:     testBlock,
		ReservedBytes: testBlock,
		PinnedBytes:   testBlock,
		FreeBytes:     3 * testBlock,
		Pieces:        1,
	})
	if _, err := testPiece(h, 2, testBlock).NewReader(); !errors.Is(err, errTorrentClosed) {
		t.Fatalf("NewReader on closed handle: err = %v, want errTorrentClosed", err)
	}

	got := make([]byte, testBlock)
	if n, err := r.ReadAt(got, 0); n != len(got) || err != nil || !bytes.Equal(got, want) {
		t.Fatalf("in-flight ReadAt after handle Close = %d, %v", n, err)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("reader Close: %v", err)
	}
	requireStats(t, b, BufferStats{CapacityBytes: 4 * testBlock, FreeBytes: 4 * testBlock})
	requireBufferInvariants(t, b)
}

func TestPieceBufferReadAtBoundsAndEOF(t *testing.T) {
	b := newTestPieceBuffer(t, 1)
	h := openTestTorrent(t, b)
	p := testPiece(h, 0, 10)
	if _, err := p.WriteAt([]byte("0123456789"), 0); err != nil {
		t.Fatalf("write: %v", err)
	}
	got := make([]byte, 6)
	n, err := p.ReadAt(got, 6)
	if n != 4 || err != io.EOF || string(got[:n]) != "6789" {
		t.Fatalf("ReadAt(off 6) = %d, %v, %q; want 4, EOF, \"6789\"", n, err, got[:n])
	}
	if n, err := p.ReadAt(got, 10); n != 0 || err != io.EOF {
		t.Fatalf("ReadAt(off 10) = %d, %v; want 0, EOF", n, err)
	}
	if _, err := p.ReadAt(got, -1); !errors.Is(err, errPieceRange) {
		t.Fatalf("ReadAt(off -1): err = %v, want errPieceRange", err)
	}
}

func TestPieceBufferConcurrentReadersAndRelease(t *testing.T) {
	b := newTestPieceBuffer(t, 4)
	h := openTestTorrent(t, b)
	p := testPiece(h, 0, 2*testBlock)
	want := pattern(2*testBlock, 0x3C)
	if _, err := p.WriteAt(want, 0); err != nil {
		t.Fatalf("write: %v", err)
	}

	const readers, rounds = 8, 200
	errs := make(chan error, readers+1)
	var wg sync.WaitGroup
	for range readers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got := make([]byte, len(want))
			for range rounds {
				r, err := p.NewReader()
				if errors.Is(err, errPieceNotBuffered) {
					return // the releaser has won
				}
				if err != nil {
					errs <- fmt.Errorf("NewReader: %w", err)
					return
				}
				n, err := r.ReadAt(got, 0)
				if n != len(got) || err != nil || !bytes.Equal(got, want) {
					_ = r.Close()
					errs <- fmt.Errorf("reader saw n=%d err=%v or corrupted data", n, err)
					return
				}
				if err := r.Close(); err != nil {
					errs <- fmt.Errorf("reader Close: %w", err)
					return
				}
			}
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			err := h.ReleasePiece(0)
			if err == nil {
				break
			}
			if !errors.Is(err, errPieceInUse) {
				errs <- fmt.Errorf("ReleasePiece: %w", err)
				return
			}
			runtime.Gosched()
		}
		// The released blocks are reused while late readers are still running. This must not
		// corrupt anything they hold, because no reader can hold a released piece.
		reuse := testPiece(h, 1, 2*testBlock)
		if _, err := reuse.WriteAt(pattern(2*testBlock, 0xF0), 0); err != nil {
			errs <- fmt.Errorf("reuse write: %w", err)
		}
	}()

	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	if t.Failed() {
		return
	}
	requireBufferInvariants(t, b)
}

func TestPieceBufferConcurrentAdmissionNeverExceedsCapacity(t *testing.T) {
	const capacityBlocks, goroutines = 8, 32
	b := newTestPieceBuffer(t, capacityBlocks)
	h := openTestTorrent(t, b)

	var admitted atomic.Int64
	errs := make(chan error, goroutines)
	var wg sync.WaitGroup
	for i := range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := testPiece(h, i, testBlock).WriteAt([]byte{byte(i)}, 0)
			switch {
			case err == nil:
				admitted.Add(1)
			case !errors.Is(err, errBufferFull):
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("unexpected admission error: %v", err)
	}
	if got := admitted.Load(); got != capacityBlocks {
		t.Fatalf("admitted %d pieces, want exactly %d", got, capacityBlocks)
	}
	requireStats(t, b, BufferStats{
		CapacityBytes: capacityBlocks * testBlock,
		UsedBytes:     capacityBlocks * testBlock,
		ReservedBytes: capacityBlocks * testBlock,
		Pieces:        capacityBlocks,
		OpenTorrents:  1,
	})
	requireBufferInvariants(t, b)
}

func TestPieceBufferLibraryStorageRoundTrip(t *testing.T) {
	const pieceLength = 2 * testBlock
	info := &metainfo.Info{
		Name:        "round-trip",
		PieceLength: pieceLength,
		Length:      pieceLength + 100,
		Pieces:      make([]byte, 2*metainfo.HashSize),
	}
	b := newTestPieceBuffer(t, 4)

	client := storage.NewClient(b)
	tor, err := client.OpenTorrent(context.Background(), info, metainfo.Hash{})
	if err != nil {
		t.Fatalf("OpenTorrent: %v", err)
	}
	piece := tor.Piece(info.Piece(0))
	want := pattern(pieceLength, 0x42)
	if _, err := piece.WriteAt(want[:testBlock], 0); err != nil {
		t.Fatalf("library WriteAt: %v", err)
	}
	if _, err := piece.WriteAt(want[testBlock:], testBlock); err != nil {
		t.Fatalf("library WriteAt second chunk: %v", err)
	}
	if err := piece.MarkComplete(); err != nil {
		t.Fatalf("MarkComplete: %v", err)
	}

	// Upload path: storage.Piece.WriteTo pins the piece through PieceReaderer.
	var upload bytes.Buffer
	if _, err := piece.WriteTo(&upload); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	if !bytes.Equal(upload.Bytes(), want) {
		t.Fatal("upload bytes differ from written piece")
	}
	if got := b.Stats().PinnedBytes; got != 0 {
		t.Fatalf("PinnedBytes after upload = %d, want 0", got)
	}

	// Closing the torrent through the library frees its storage.
	if err := tor.Close(); err != nil {
		t.Fatalf("library Close: %v", err)
	}
	requireStats(t, b, BufferStats{CapacityBytes: 4 * testBlock, FreeBytes: 4 * testBlock})
	requireBufferInvariants(t, b)
}

func allZero(p []byte) bool {
	for _, c := range p {
		if c != 0 {
			return false
		}
	}
	return true
}
