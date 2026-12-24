package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/storage"
)

// pieceBlockSize is the allocation unit of the piece buffer. A piece of length L is charged
// ceil(L/pieceBlockSize) blocks, so pieces of different sizes share one pool without fragmentation.
// It equals the BitTorrent request chunk size.
const pieceBlockSize = 16 << 10

// maxPieceBufferBlocks keeps the byte size of the slab representable as an int.
const maxPieceBufferBlocks = math.MaxInt / pieceBlockSize

var (
	errBufferFull       = errors.New("piece buffer capacity exhausted")
	errPieceInUse       = errors.New("piece has an active reader")
	errPieceNotBuffered = errors.New("piece has no buffer reservation")
	errPieceComplete    = errors.New("piece is complete; call MarkNotComplete before writing")
	errPieceRange       = errors.New("piece access outside piece bounds")
	errTorrentClosed    = errors.New("buffer torrent is closed")
	errReaderClosed     = errors.New("piece reader is closed")
	errBufferClosed     = errors.New("piece buffer is closed")
)

// pieceBuffer is a strictly bounded in-memory piece store shared by every torrent that uses it.
//
// The slab is allocated once, sized to the requested capacity rounded down to whole blocks. There is
// no overflow storage. A piece reserves all of its blocks atomically on its first write, so partially
// written pieces are charged their full length. Freed blocks are zeroed before they return to the
// free list, so a reserved block never exposes data from an earlier piece.
//
// A piece with an active reader is pinned: it cannot be released, cannot be written, and its blocks
// cannot be reused until the last reader closes.
//
// pieceBuffer implements storage.ClientImpl. Every OpenTorrent call creates a new handle identity, so
// pieces admitted through a closed handle are never visible to a later open of the same info hash.
type pieceBuffer struct {
	mu       sync.RWMutex
	slab     []byte
	blocks   int
	free     []int // stack of free block indices; every free block is zeroed
	pieces   map[pieceKey]*bufferedPiece
	torrents map[uint64]struct{} // open handles
	lastID   uint64
	closed   bool // guarded by mu; no new handles after Close

	capacityBytes   int64
	capacityFunc    func() (int64, bool)
	torrentCapacity storage.TorrentCapacity
}

var _ storage.ClientImpl = (*pieceBuffer)(nil)

// pieceKey identifies a piece by its torrent handle, not by info hash.
type pieceKey struct {
	torrent uint64
	index   int
}

type bufferedPiece struct {
	blocks   []int // slab block indices owned by this piece, in piece order
	length   int64
	complete bool
	pins     int // active readers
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

// newPieceBuffer allocates the fixed slab for maxBytes, rounded down to whole blocks. It fails if the
// rounded capacity is zero, so a configured limit is never exceeded by rounding up.
func newPieceBuffer(maxBytes int64) (*pieceBuffer, error) {
	blocks := maxBytes / pieceBlockSize
	if blocks < 1 {
		return nil, fmt.Errorf("piece buffer capacity %d bytes is below one %d-byte block", maxBytes, pieceBlockSize)
	}
	if blocks > maxPieceBufferBlocks {
		return nil, fmt.Errorf("piece buffer capacity %d bytes is too large", maxBytes)
	}
	n := int(blocks)
	b := &pieceBuffer{
		slab:          make([]byte, n*pieceBlockSize),
		blocks:        n,
		free:          make([]int, n),
		pieces:        make(map[pieceKey]*bufferedPiece),
		torrents:      make(map[uint64]struct{}),
		capacityBytes: int64(n) * pieceBlockSize,
	}
	// Pop order is ascending block index.
	for i := range b.free {
		b.free[i] = n - 1 - i
	}
	b.capacityFunc = func() (int64, bool) { return b.capacityBytes, true }
	b.torrentCapacity = &b.capacityFunc
	return b, nil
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
// keep their blocks until their readers close, so Close never frees memory a reader can still reach.
// It is idempotent.
func (b *pieceBuffer) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	b.torrents = make(map[uint64]struct{})
	for k, piece := range b.pieces {
		if piece.pins == 0 {
			b.releaseLocked(k, piece)
		}
	}
	return nil
}

// bufferTorrent is one open torrent handle. Its pieces are released by Close, or by ReleasePiece when
// the caller owns the piece lifecycle.
type bufferTorrent struct {
	buf *pieceBuffer
	id  uint64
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
	defer b.mu.Unlock()
	k := pieceKey{torrent: t.id, index: index}
	piece, ok := b.pieces[k]
	if !ok {
		return nil
	}
	if piece.pins > 0 {
		return errPieceInUse
	}
	b.releaseLocked(k, piece)
	return nil
}

// Close stops new admissions and pins on this handle and releases its unpinned pieces. Pinned pieces
// are released by their last reader, so in-flight uploads never see their blocks reused.
func (t *bufferTorrent) Close() error {
	b := t.buf
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, open := b.torrents[t.id]; !open {
		return nil
	}
	delete(b.torrents, t.id)
	for k, piece := range b.pieces {
		if k.torrent == t.id && piece.pins == 0 {
			b.releaseLocked(k, piece)
		}
	}
	return nil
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
	defer b.mu.Unlock()
	if _, open := b.torrents[p.t.id]; !open {
		return 0, errTorrentClosed
	}
	piece, ok := b.pieces[p.key()]
	if !ok {
		var err error
		if piece, err = b.admitLocked(p.key(), p.length); err != nil {
			return 0, err
		}
	}
	if piece.pins > 0 {
		return 0, errPieceInUse
	}
	if piece.complete {
		return 0, errPieceComplete
	}
	b.transferLocked(piece, data, off, true)
	return len(data), nil
}

// MarkComplete records that the piece passed verification. It does not change the charged bytes.
func (p *bufferPiece) MarkComplete() error {
	b := p.t.buf
	b.mu.Lock()
	defer b.mu.Unlock()
	piece, ok := b.pieces[p.key()]
	if !ok {
		return errPieceNotBuffered
	}
	piece.complete = true
	return nil
}

// MarkNotComplete clears the complete state, which allows writes again. Absent pieces are already not
// complete.
func (p *bufferPiece) MarkNotComplete() error {
	b := p.t.buf
	b.mu.Lock()
	defer b.mu.Unlock()
	if piece, ok := b.pieces[p.key()]; ok {
		piece.complete = false
	}
	return nil
}

// Completion reports Ok for every piece because the buffer knows the state of every piece exactly.
func (p *bufferPiece) Completion() storage.Completion {
	b := p.t.buf
	b.mu.RLock()
	defer b.mu.RUnlock()
	piece, ok := b.pieces[p.key()]
	return storage.Completion{Ok: true, Complete: ok && piece.complete}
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
	return r.buf.readLocked(r.piece, data, off)
}

// Close releases the pin. It is idempotent. If the handle is closed and this was the last pin, the
// piece is freed here.
func (r *pieceReader) Close() error {
	b := r.buf
	b.mu.Lock()
	defer b.mu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true
	r.piece.pins--
	if _, open := b.torrents[r.key.torrent]; !open && r.piece.pins == 0 {
		b.releaseLocked(r.key, r.piece)
	}
	return nil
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

// releaseLocked zeroes the piece's blocks, returns them to the free list, and removes the piece. The
// caller holds the write lock and has checked that the piece is not pinned.
func (b *pieceBuffer) releaseLocked(k pieceKey, piece *bufferedPiece) {
	for _, block := range piece.blocks {
		start := block * pieceBlockSize
		clear(b.slab[start : start+pieceBlockSize])
		b.free = append(b.free, block)
	}
	delete(b.pieces, k)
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
	b.transferLocked(piece, data[:n], off, false)
	if n < int64(len(data)) {
		return int(n), io.EOF
	}
	return int(n), nil
}

// transferLocked copies between data and the piece's blocks, starting at piece offset off. The caller
// has already checked that the range lies inside the piece. Writes require the write lock.
func (b *pieceBuffer) transferLocked(piece *bufferedPiece, data []byte, off int64, write bool) {
	for done := 0; done < len(data); {
		pos := off + int64(done)
		block := piece.blocks[pos/pieceBlockSize]
		start := block*pieceBlockSize + int(pos%pieceBlockSize)
		end := block*pieceBlockSize + pieceBlockSize
		if write {
			done += copy(b.slab[start:end], data[done:])
		} else {
			done += copy(data[done:], b.slab[start:end])
		}
	}
}
