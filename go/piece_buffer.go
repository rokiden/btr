package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"sync"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/storage"
)

// pieceBlockSize is the allocation unit of the piece buffer. A piece of length L is charged
// ceil(L/pieceBlockSize) blocks, so pieces of different sizes share one pool without fragmentation.
// It equals the BitTorrent request chunk size.
const pieceBlockSize = 16 << 10

// maxPieceBufferBlocks keeps the byte size of the backing file representable as an int.
const maxPieceBufferBlocks = math.MaxInt / pieceBlockSize

// pieceBufferFilePattern names the single ephemeral backing file created under the run's temporary
// data directory. The file is always created fresh and removed when the buffer closes and all pinned
// readers have released their pieces.
const pieceBufferFilePattern = "piece-buffer-*.bin"

var (
	errBufferFull       = errors.New("piece buffer capacity exhausted")
	errPieceInUse       = errors.New("piece has an active reader")
	errPieceBlocked     = errors.New("piece writes are blocked")
	errPieceNotBuffered = errors.New("piece has no buffer reservation")
	errPieceComplete    = errors.New("piece is complete; call MarkNotComplete before writing")
	errPieceInvalid     = errors.New("piece data is invalid")
	errPieceRange       = errors.New("piece access outside piece bounds")
	errTorrentClosed    = errors.New("buffer torrent is closed")
	errReaderClosed     = errors.New("piece reader is closed")
	errBufferClosed     = errors.New("piece buffer is closed")
)

// pieceZeroChunk is written over freed blocks before they return to the free list.
var pieceZeroChunk = make([]byte, 256<<10)

// pieceBuffer is a strictly bounded ephemeral-disk piece store shared by every torrent that uses it.
//
// One fixed-size backing file is created under the run's temporary data directory, sized to the
// requested capacity rounded down to whole blocks, and fully reserved up front. There is no overflow
// storage and nothing persists across restarts. A piece reserves all of its blocks atomically on its
// first write, so partially written pieces are charged their full length. Block IDs map to fixed file
// offsets; freed blocks are zeroed before they return to the free list, so a reserved block never
// exposes data from an earlier piece.
//
// A piece with an active reader is pinned: it cannot be released, cannot be written, and its blocks
// cannot be reused until the last reader closes. Buffer Close defers unlinking the backing-file path
// and closing its descriptor while any pinned piece remains, so in-flight readers remain valid.
//
// pieceBuffer implements storage.ClientImpl. Every OpenTorrent call creates a new handle identity, so
// pieces admitted through a closed handle are never visible to a later open of the same info hash.
type pieceBuffer struct {
	mu   sync.RWMutex
	file *os.File
	path string
	// blocks is the fixed capacity in 16 KiB blocks. Block N lives at file offset N*pieceBlockSize.
	blocks   int
	free     []int // stack of free block indices; every free block is zeroed on disk
	pieces   map[pieceKey]*bufferedPiece
	torrents map[uint64]struct{} // open handles
	lastID   uint64
	closed   bool // guarded by mu; no new handles after Close

	fileClosed  bool // guarded by mu; backing file descriptor is closed
	pathRemoved bool // guarded by mu; backing file path is unlinked

	// writeAt is nil in production. Tests use it to inject deterministic partial I/O failures.
	writeAt func([]byte, int64) (int, error)

	capacityBytes   int64
	capacityFunc    func() (int64, bool)
	torrentCapacity storage.TorrentCapacity

	// obsMu guards onChange. State changes call it after releasing mu, so observers can take their
	// own locks without a lock-order cycle with the buffer.
	obsMu    sync.RWMutex
	onChange func()
}

var _ storage.ClientImpl = (*pieceBuffer)(nil)

// pieceKey identifies a piece by its torrent handle, not by info hash.
type pieceKey struct {
	torrent uint64
	index   int
}

type bufferedPiece struct {
	blocks   []int // backing-file block indices owned by this piece, in piece order
	length   int64
	complete bool
	invalid  bool // quarantined after any release started; never serve or reuse
	pins     int  // active readers
}

// BufferStats is a point-in-time view of the pool. Byte fields are multiples of pieceBlockSize and
// count charged blocks, which may exceed the bytes actually written.
type BufferStats struct {
	CapacityBytes int64 // fixed pool size
	UsedBytes     int64 // charged to all admitted pieces, partial and complete
	ReservedBytes int64 // charged to admitted pieces not yet marked complete
	PinnedBytes   int64 // charged to admitted pieces with at least one active reader
	FreeBytes     int64 // CapacityBytes - UsedBytes
	Pieces        int   // admitted pieces
	OpenTorrents  int   // open torrent handles
}

// newPieceBuffer creates the fixed-size backing file in dir for maxBytes, rounded down to whole
// blocks, and reserves its full capacity up front. It fails if the rounded capacity is zero, so a
// configured limit is never exceeded by rounding up. On failure no backing file is left behind.
func newPieceBuffer(maxBytes int64, dir string) (*pieceBuffer, error) {
	return newPieceBufferWithReserve(maxBytes, dir, reservePieceBufferFile)
}

// newPieceBufferWithReserve is newPieceBuffer with an injectable reservation step for tests.
func newPieceBufferWithReserve(maxBytes int64, dir string, reserve func(*os.File, int64) error) (*pieceBuffer, error) {
	blocks := maxBytes / pieceBlockSize
	if blocks < 1 {
		return nil, fmt.Errorf("piece buffer capacity %d bytes is below one %d-byte block", maxBytes, pieceBlockSize)
	}
	if blocks > maxPieceBufferBlocks {
		return nil, fmt.Errorf("piece buffer capacity %d bytes is too large", maxBytes)
	}
	if dir == "" {
		return nil, errors.New("piece buffer directory is required")
	}
	n := int(blocks)
	capacity := int64(n) * pieceBlockSize

	file, err := os.CreateTemp(dir, pieceBufferFilePattern)
	if err != nil {
		return nil, fmt.Errorf("create piece buffer backing file in %s: %w", dir, err)
	}
	path := file.Name()
	fail := func(err error) (*pieceBuffer, error) {
		closeErr := file.Close()
		removeErr := os.Remove(path)
		errs := []error{err}
		if closeErr != nil {
			errs = append(errs, fmt.Errorf("close piece buffer backing file %s: %w", path, closeErr))
		}
		if removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
			errs = append(errs, fmt.Errorf("remove piece buffer backing file %s: %w", path, removeErr))
		}
		return nil, errors.Join(errs...)
	}

	if err := reserve(file, capacity); err != nil {
		return fail(fmt.Errorf("reserve %d bytes for piece buffer backing file %s: %w", capacity, path, err))
	}
	info, err := file.Stat()
	if err != nil {
		return fail(fmt.Errorf("stat piece buffer backing file %s: %w", path, err))
	}
	if info.Size() != capacity {
		return fail(fmt.Errorf("piece buffer backing file %s has size %d, want %d", path, info.Size(), capacity))
	}

	b := &pieceBuffer{
		file:          file,
		path:          path,
		blocks:        n,
		free:          make([]int, n),
		pieces:        make(map[pieceKey]*bufferedPiece),
		torrents:      make(map[uint64]struct{}),
		capacityBytes: capacity,
	}
	// Pop order is ascending block index.
	for i := range b.free {
		b.free[i] = n - 1 - i
	}
	b.capacityFunc = func() (int64, bool) { return b.capacityBytes, true }
	b.torrentCapacity = &b.capacityFunc
	return b, nil
}

// setOnChange installs a notification callback for piece-state, reservation, and pin changes. The
// callback is invoked without the buffer mutex held and must not block.
func (b *pieceBuffer) setOnChange(f func()) {
	b.obsMu.Lock()
	b.onChange = f
	b.obsMu.Unlock()
}

// notifyChanged invokes the installed observer without any buffer lock held.
func (b *pieceBuffer) notifyChanged() {
	b.obsMu.RLock()
	f := b.onChange
	b.obsMu.RUnlock()
	if f != nil {
		f()
	}
}

// Stats returns a consistent snapshot of the pool.
func (b *pieceBuffer) Stats() BufferStats {
	b.mu.RLock()
	defer b.mu.RUnlock()
	s := BufferStats{
		CapacityBytes: b.capacityBytes,
		Pieces:        len(b.pieces),
		OpenTorrents:  len(b.torrents),
	}
	for _, piece := range b.pieces {
		charged := int64(len(piece.blocks)) * pieceBlockSize
		s.UsedBytes += charged
		if !piece.complete {
			s.ReservedBytes += charged
		}
		if piece.pins > 0 {
			s.PinnedBytes += charged
		}
	}
	s.FreeBytes = s.CapacityBytes - s.UsedBytes
	return s
}

// OpenTorrent implements storage.ClientImpl. Piece geometry arrives with each Piece call, so info and
// infoHash are not needed.
func (b *pieceBuffer) OpenTorrent(_ context.Context, _ *metainfo.Info, _ metainfo.Hash) (storage.TorrentImpl, error) {
	t, err := b.openTorrent()
	if err != nil {
		return storage.TorrentImpl{}, err
	}
	return t.Impl(), nil
}

// Close closes every open handle, releasing its unpinned pieces, and rejects later opens. Pinned pieces
// keep their blocks, the backing-file path, and its descriptor until their readers close, so Close
// never frees data a reader can still reach. The path is unlinked and the descriptor closed once no
// pieces remain. It is idempotent.
func (b *pieceBuffer) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil
	}
	b.closed = true
	b.torrents = make(map[uint64]struct{})
	var errs []error
	for k, piece := range b.pieces {
		if piece.pins != 0 {
			continue
		}
		if err := b.releaseLocked(k, piece); err != nil {
			errs = append(errs, fmt.Errorf("release piece %d: %w", k.index, err))
			// The buffer is closing and this piece is unreachable: no handle is open and no reader
			// pins it. Drop it even though zeroing failed; the backing path will be cleaned up and
			// these blocks are never reused.
			delete(b.pieces, k)
		}
	}
	if len(b.pieces) == 0 {
		if err := b.cleanupBackingFileLocked(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// cleanupBackingFileLocked unlinks the backing-file path and closes the descriptor once no pieces
// remain. It is deferred while pinned pieces remain, so platforms that forbid unlinking an open file
// still remove the file after the final pinned reader closes. The caller holds b.mu.
func (b *pieceBuffer) cleanupBackingFileLocked() error {
	if len(b.pieces) != 0 {
		return nil
	}
	var errs []error
	if !b.pathRemoved {
		if err := os.Remove(b.path); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, fmt.Errorf("remove piece buffer backing file %s: %w", b.path, err))
		} else {
			b.pathRemoved = true
		}
	}
	if err := b.closeFileLocked(); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// closeFileLocked closes the backing-file descriptor exactly once. The caller holds b.mu.
func (b *pieceBuffer) closeFileLocked() error {
	if b.fileClosed {
		return nil
	}
	b.fileClosed = true
	if err := b.file.Close(); err != nil {
		return fmt.Errorf("close piece buffer backing file %s: %w", b.path, err)
	}
	return nil
}

// bufferTorrent is one open torrent handle. Its pieces are released by Close, or by ReleasePiece when
// the caller owns the piece lifecycle. A blocked piece rejects future writes (and first-write
// admission) until unblocked; this lets the scheduler cancel in-flight late chunks without racing a
// released slot.
type bufferTorrent struct {
	buf     *pieceBuffer
	id      uint64
	blocked map[int]struct{} // guarded by buf.mu
}

// pieceBufferStatus is a point-in-time status of one piece index on a handle.
type pieceBufferStatus struct {
	Buffered bool
	Complete bool
	Invalid  bool
	Pinned   bool
}

// pieceStatus reports whether index is buffered, complete, or pinned. It does not create the piece.
func (t *bufferTorrent) pieceStatus(index int) pieceBufferStatus {
	b := t.buf
	b.mu.RLock()
	defer b.mu.RUnlock()
	piece, ok := b.pieces[pieceKey{torrent: t.id, index: index}]
	if !ok {
		return pieceBufferStatus{}
	}
	return pieceBufferStatus{Buffered: true, Complete: piece.complete && !piece.invalid, Invalid: piece.invalid, Pinned: piece.pins > 0}
}

// openTorrent creates a handle. It fails after Close.
func (b *pieceBuffer) openTorrent() (*bufferTorrent, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, errBufferClosed
	}
	b.lastID++
	t := &bufferTorrent{buf: b, id: b.lastID}
	b.torrents[t.id] = struct{}{}
	return t, nil
}

// Impl returns the storage.TorrentImpl that the torrent library uses for this handle. Capacity is the
// pool's shared pointer, so all handles of one pool report the same capped storage domain.
func (t *bufferTorrent) Impl() storage.TorrentImpl {
	return storage.TorrentImpl{
		Piece: func(p metainfo.Piece) storage.PieceImpl { return t.piece(p) },
		Close: t.Close,
		// The cap is the total pool size, not free bytes. Admitted partial pieces must stay inside the
		// library's request window, or a full pool could stop the pieces that would free it.
		Capacity: t.buf.torrentCapacity,
	}
}

func (t *bufferTorrent) piece(p metainfo.Piece) *bufferPiece {
	return &bufferPiece{t: t, index: p.Index(), length: p.Length()}
}

// ReleasePiece frees the piece's blocks after zeroing them. It is idempotent for absent pieces and
// returns errPieceInUse while any reader holds the piece.
func (t *bufferTorrent) ReleasePiece(index int) error {
	b := t.buf
	b.mu.Lock()
	k := pieceKey{torrent: t.id, index: index}
	piece, ok := b.pieces[k]
	if ok && piece.pins > 0 {
		b.mu.Unlock()
		return errPieceInUse
	}
	var err error
	if ok {
		err = b.releaseLocked(k, piece)
	}
	b.mu.Unlock()
	if ok && err == nil {
		b.notifyChanged()
	}
	return err
}

// RetirePiece releases the piece if present and blocks future writes and admission for index until
// UnblockPieceWrites is called. It returns whether a piece reservation existed. If a reader holds
// the piece, nothing is released or blocked and errPieceInUse is returned so the caller can retry
// when the reader closes.
func (t *bufferTorrent) RetirePiece(index int) (existed bool, err error) {
	b := t.buf
	b.mu.Lock()
	k := pieceKey{torrent: t.id, index: index}
	piece, ok := b.pieces[k]
	if ok && piece.pins > 0 {
		b.mu.Unlock()
		return true, errPieceInUse
	}
	if t.blocked == nil {
		t.blocked = make(map[int]struct{})
	}
	t.blocked[index] = struct{}{}
	if ok {
		err = b.releaseLocked(k, piece)
		existed = true
	}
	b.mu.Unlock()
	if existed && err == nil {
		b.notifyChanged()
	}
	return existed, err
}

// BlockPieceWrites rejects future writes and first-write admission for index while keeping any
// existing reservation and data intact. It is idempotent.
func (t *bufferTorrent) BlockPieceWrites(index int) {
	b := t.buf
	b.mu.Lock()
	if t.blocked == nil {
		t.blocked = make(map[int]struct{})
	}
	t.blocked[index] = struct{}{}
	b.mu.Unlock()
}

// UnblockPieceWrites removes the write block from BlockPieceWrites or RetirePiece.
func (t *bufferTorrent) UnblockPieceWrites(index int) {
	b := t.buf
	b.mu.Lock()
	delete(t.blocked, index)
	b.mu.Unlock()
}

// pieceWritesBlocked reports whether writes are blocked for index. The caller holds b.mu.
func (t *bufferTorrent) pieceWritesBlockedLocked(index int) bool {
	_, ok := t.blocked[index]
	return ok
}

// Close stops new admissions and pins on this handle and releases its unpinned pieces. Pinned pieces
// are released by their last reader, so in-flight uploads never see their blocks reused.
func (t *bufferTorrent) Close() error {
	b := t.buf
	b.mu.Lock()
	if _, open := b.torrents[t.id]; !open {
		b.mu.Unlock()
		return nil
	}
	delete(b.torrents, t.id)
	released := 0
	var errs []error
	for k, piece := range b.pieces {
		if k.torrent != t.id || piece.pins != 0 {
			continue
		}
		if err := b.releaseLocked(k, piece); err != nil {
			errs = append(errs, fmt.Errorf("release piece %d: %w", k.index, err))
			continue
		}
		released++
	}
	b.mu.Unlock()
	if released > 0 {
		b.notifyChanged()
	}
	return errors.Join(errs...)
}

// bufferPiece implements storage.PieceImpl and storage.PieceReaderer for one piece of one handle.
type bufferPiece struct {
	t      *bufferTorrent
	index  int
	length int64
}

var (
	_ storage.PieceImpl     = (*bufferPiece)(nil)
	_ storage.PieceReaderer = (*bufferPiece)(nil)
)

func (p *bufferPiece) key() pieceKey {
	return pieceKey{torrent: p.t.id, index: p.index}
}

// ReadAt reads admitted data. Unwritten bytes of an admitted piece read as zero, never as stale data.
func (p *bufferPiece) ReadAt(data []byte, off int64) (int, error) {
	b := p.t.buf
	b.mu.RLock()
	defer b.mu.RUnlock()
	piece, ok := b.pieces[p.key()]
	if !ok {
		return 0, errPieceNotBuffered
	}
	if piece.invalid {
		return 0, errPieceInvalid
	}
	return b.readLocked(piece, data, off)
}

// WriteAt admits the piece on its first write, charging its full length. Admission fails with
// errBufferFull, and the write is not applied. Writes are rejected while the piece is pinned or
// complete.
func (p *bufferPiece) WriteAt(data []byte, off int64) (int, error) {
	if off < 0 || off > p.length || int64(len(data)) > p.length-off {
		return 0, errPieceRange
	}
	if len(data) == 0 {
		return 0, nil
	}
	b := p.t.buf
	b.mu.Lock()
	if _, open := b.torrents[p.t.id]; !open {
		b.mu.Unlock()
		return 0, errTorrentClosed
	}
	if p.t.pieceWritesBlockedLocked(p.index) {
		b.mu.Unlock()
		return 0, errPieceBlocked
	}
	piece, ok := b.pieces[p.key()]
	admitted := false
	if !ok {
		var err error
		if piece, err = b.admitLocked(p.key(), p.length); err != nil {
			b.mu.Unlock()
			return 0, err
		}
		admitted = true
	}
	if piece.invalid {
		b.mu.Unlock()
		return 0, errPieceInvalid
	}
	if piece.pins > 0 {
		b.mu.Unlock()
		return 0, errPieceInUse
	}
	if piece.complete {
		b.mu.Unlock()
		return 0, errPieceComplete
	}
	n, err := b.transferLocked(piece, data, off, true)
	b.mu.Unlock()
	if admitted {
		b.notifyChanged()
	}
	return n, err
}

// MarkComplete records that the piece passed verification. It does not change the charged bytes.
func (p *bufferPiece) MarkComplete() error {
	b := p.t.buf
	b.mu.Lock()
	piece, ok := b.pieces[p.key()]
	if !ok {
		b.mu.Unlock()
		return errPieceNotBuffered
	}
	if piece.invalid {
		b.mu.Unlock()
		return errPieceInvalid
	}
	piece.complete = true
	b.mu.Unlock()
	b.notifyChanged()
	return nil
}

// MarkNotComplete clears the complete state, which allows writes again. Absent pieces are already not
// complete.
func (p *bufferPiece) MarkNotComplete() error {
	b := p.t.buf
	b.mu.Lock()
	piece, ok := b.pieces[p.key()]
	if ok {
		piece.complete = false
	}
	b.mu.Unlock()
	if ok {
		b.notifyChanged()
	}
	return nil
}

// Completion reports Ok for every piece because the buffer knows the state of every piece exactly.
func (p *bufferPiece) Completion() storage.Completion {
	b := p.t.buf
	b.mu.RLock()
	defer b.mu.RUnlock()
	piece, ok := b.pieces[p.key()]
	return storage.Completion{Ok: true, Complete: ok && piece.complete && !piece.invalid}
}

// NewReader pins the piece for an in-flight upload until the returned reader is closed. The library
// calls it through storage.Piece.WriteTo, which is the upload path.
func (p *bufferPiece) NewReader() (storage.PieceReader, error) {
	b := p.t.buf
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, open := b.torrents[p.t.id]; !open {
		return nil, errTorrentClosed
	}
	k := p.key()
	piece, ok := b.pieces[k]
	if !ok {
		return nil, errPieceNotBuffered
	}
	if piece.invalid {
		return nil, errPieceInvalid
	}
	piece.pins++
	return &pieceReader{buf: b, key: k, piece: piece}, nil
}

// pieceReader holds one pin on a piece. It stays valid until Close, even after its torrent handle closes.
type pieceReader struct {
	buf    *pieceBuffer
	key    pieceKey
	piece  *bufferedPiece
	closed bool // guarded by buf.mu
}

var _ storage.PieceReader = (*pieceReader)(nil)

func (r *pieceReader) ReadAt(data []byte, off int64) (int, error) {
	r.buf.mu.RLock()
	defer r.buf.mu.RUnlock()
	if r.closed {
		return 0, errReaderClosed
	}
	if r.piece.invalid {
		return 0, errPieceInvalid
	}
	return r.buf.readLocked(r.piece, data, off)
}

// Close releases the pin. It is idempotent. If the handle is closed and this was the last pin, the
// piece is freed here.
func (r *pieceReader) Close() error {
	b := r.buf
	b.mu.Lock()
	if r.closed {
		b.mu.Unlock()
		return nil
	}
	r.closed = true
	r.piece.pins--
	unpinned := r.piece.pins == 0
	var err error
	if _, open := b.torrents[r.key.torrent]; !open && unpinned {
		err = b.releaseLocked(r.key, r.piece)
		if err != nil && b.closed {
			// The buffer is already closed. This reader was the last reference to the piece, so
			// drop the unreachable reservation even if zeroing failed and clean up the path and
			// descriptor once no other pinned pieces remain.
			delete(b.pieces, r.key)
			if len(b.pieces) == 0 {
				if cleanupErr := b.cleanupBackingFileLocked(); cleanupErr != nil {
					err = errors.Join(err, cleanupErr)
				}
			}
		}
	}
	b.mu.Unlock()
	if unpinned {
		b.notifyChanged()
	}
	return err
}

// admitLocked reserves every block for a piece of the given length, or none. The caller holds the
// write lock.
func (b *pieceBuffer) admitLocked(k pieceKey, length int64) (*bufferedPiece, error) {
	need := (length-1)/pieceBlockSize + 1 // length >= 1 is guaranteed by WriteAt
	if need > int64(len(b.free)) {
		return nil, errBufferFull
	}
	blocks := make([]int, need)
	for i := range blocks {
		last := len(b.free) - 1
		blocks[i] = b.free[last]
		b.free = b.free[:last]
	}
	piece := &bufferedPiece{blocks: blocks, length: length}
	b.pieces[k] = piece
	return piece, nil
}

// releaseLocked zeroes the piece's blocks on disk, returns them to the free list, and removes the
// piece. Before zeroing starts the piece is invalidated and marked incomplete: zeroing may partially
// overwrite the blocks before an I/O error, so failed releases stay quarantined and cannot be served
// or reused. The caller holds the write lock and has checked that the piece is not pinned.
func (b *pieceBuffer) releaseLocked(k pieceKey, piece *bufferedPiece) error {
	piece.invalid = true
	piece.complete = false
	if err := b.zeroBlocksLocked(piece.blocks); err != nil {
		return err
	}
	for _, block := range piece.blocks {
		b.free = append(b.free, block)
	}
	delete(b.pieces, k)
	if b.closed && len(b.pieces) == 0 {
		return b.cleanupBackingFileLocked()
	}
	return nil
}

// zeroBlocksLocked overwrites the piece's blocks with zeros on disk, coalescing adjacent block IDs
// into contiguous writes. On error, no block has been returned to the free list. The caller holds
// the write lock.
func (b *pieceBuffer) zeroBlocksLocked(blocks []int) error {
	for i := 0; i < len(blocks); {
		start := blocks[i]
		count := 1
		j := i + 1
		for j < len(blocks) {
			prev, cur := blocks[j-1], blocks[j]
			if cur != prev+1 && cur != prev-1 {
				break
			}
			if cur < start {
				start = cur
			}
			count++
			j++
		}
		off := int64(start) * pieceBlockSize
		length := int64(count) * pieceBlockSize
		if err := b.zeroDiskRangeLocked(off, length); err != nil {
			return err
		}
		i = j
	}
	return nil
}

// writeFileAtLocked writes data through the test-injectable hook when present. The caller holds the
// write lock.
func (b *pieceBuffer) writeFileAtLocked(data []byte, off int64) (int, error) {
	if b.writeAt != nil {
		return b.writeAt(data, off)
	}
	return b.file.WriteAt(data, off)
}

// zeroDiskRangeLocked writes zeros over [off, off+length) in chunks. The caller holds the write lock.
func (b *pieceBuffer) zeroDiskRangeLocked(off, length int64) error {
	for done := int64(0); done < length; {
		chunk := min(int64(len(pieceZeroChunk)), length-done)
		n, err := b.writeFileAtLocked(pieceZeroChunk[:chunk], off+done)
		if err != nil {
			return fmt.Errorf("zero piece buffer range at offset %d: %w", off+done, err)
		}
		if n != int(chunk) {
			return fmt.Errorf("zero piece buffer range at offset %d: %w", off+done, io.ErrShortWrite)
		}
		done += int64(n)
	}
	return nil
}

// readLocked copies piece bytes at off into data. The caller holds the read or write lock.
func (b *pieceBuffer) readLocked(piece *bufferedPiece, data []byte, off int64) (int, error) {
	if off < 0 {
		return 0, errPieceRange
	}
	if off >= piece.length {
		if len(data) == 0 {
			return 0, nil
		}
		return 0, io.EOF
	}
	n := min(int64(len(data)), piece.length-off)
	written, err := b.transferLocked(piece, data[:n], off, false)
	if err != nil {
		return written, err
	}
	if n < int64(len(data)) {
		return int(n), io.EOF
	}
	return int(n), nil
}

// transferLocked copies between data and the piece's blocks in the backing file, starting at piece
// offset off. The caller has already checked that the range lies inside the piece. Writes require the
// write lock. It returns the number of bytes transferred and any I/O error.
func (b *pieceBuffer) transferLocked(piece *bufferedPiece, data []byte, off int64, write bool) (int, error) {
	done := 0
	for done < len(data) {
		pos := off + int64(done)
		block := piece.blocks[pos/pieceBlockSize]
		start := block*pieceBlockSize + int(pos%pieceBlockSize)
		fileOff := int64(start)
		chunk := min(len(data)-done, pieceBlockSize-int(pos%pieceBlockSize))
		if write {
			n, err := b.writeFileAtLocked(data[done:done+chunk], fileOff)
			done += n
			if err != nil {
				return done, fmt.Errorf("write piece buffer at offset %d: %w", fileOff, err)
			}
			if n != chunk {
				return done, fmt.Errorf("write piece buffer at offset %d: %w", fileOff, io.ErrShortWrite)
			}
		} else {
			n, err := b.file.ReadAt(data[done:done+chunk], fileOff)
			done += n
			if err != nil {
				return done, fmt.Errorf("read piece buffer at offset %d: %w", fileOff, err)
			}
			if n != chunk {
				return done, fmt.Errorf("read piece buffer at offset %d: %w", fileOff, io.ErrUnexpectedEOF)
			}
		}
	}
	return done, nil
}
