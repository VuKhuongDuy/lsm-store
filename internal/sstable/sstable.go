// A table file is a sequence of blocks followed by a fixed-size footer:
//
//	data block | data block | ... | filter block | index block | footer
//
// The data blocks and the index block share one format, described in block.go
// (prefix-compressed entries and a restart list). The index has one entry per
// data block: its key and seq are those of the LAST entry in that block, and
// its value is the block's handle (offset uvarint | size uvarint, where size
// includes the block's checksum).
//
// The filter block is a bloom filter over the user keys, followed only by a
// checksum; see bloom.go.
//
// The footer is 52 bytes, little-endian:
//
//	index offset  (8) | index size  (8)
//	filter offset (8) | filter size (8)   both zero if there is no filter
//	max seq       (8) | magic       (8)
//	crc32         (4)                     over the 48 bytes before it

package sstable

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sort"

	"lsmstore/internal/ikey"
)

// TargetBlockSize is the content size at which a data block is closed. A block
// can be larger, because an entry is never split across blocks.
const TargetBlockSize = 4096

const (
	footerSize = 52
	// The last byte is the format version. It was 1 before keys were stored with
	// prefix compression; a version 1 file is rejected instead of misread.
	magic uint64 = 0x4C534D5353540002
)

var (
	// ErrOutOfOrder is returned by Add when an entry does not sort strictly
	// after the previous one.
	ErrOutOfOrder = errors.New("sstable: entries added out of order")
	// ErrNoEntries is returned by Finish when nothing was added.
	ErrNoEntries = errors.New("sstable: table has no entries")

	errWriterDone = errors.New("sstable: writer already finished or aborted")
)

// handle locates a block inside the file.
type handle struct {
	offset uint64
	size   uint64 // including the checksum
}

// fitsIn reports whether the block can hold a checksum and lies entirely
// within the first limit bytes of the file.
func (h handle) fitsIn(limit uint64) bool {
	// Subtract rather than add: offset+size could overflow and wrap around.
	return h.size >= checksumSize && h.offset <= limit && h.size <= limit-h.offset
}

func (h handle) encode() []byte {
	b := binary.AppendUvarint(nil, h.offset)
	return binary.AppendUvarint(b, h.size)
}

func decodeHandle(p []byte) (handle, error) {
	offset, n := binary.Uvarint(p)
	if n <= 0 {
		return handle{}, ErrCorrupt
	}
	p = p[n:]
	size, n := binary.Uvarint(p)
	if n <= 0 || n != len(p) {
		return handle{}, ErrCorrupt
	}
	return handle{offset: offset, size: size}, nil
}

// Writer builds a new table. Entries must be added in ikey.Compare order.
// It is not safe for concurrent use.
type Writer struct {
	path string
	f    *os.File
	bw   *bufio.Writer

	data   blockBuilder // the data block being filled
	index  blockBuilder
	offset uint64   // bytes written so far
	hashes []uint64 // one per distinct user key, for the bloom filter

	lastKey []byte // a private copy: the caller may reuse its buffer
	lastSeq uint64
	count   int
	maxSeq  uint64

	done bool  // finished or aborted
	err  error // sticky: after a failed write the file is unusable
}

// NewWriter creates the file at path, replacing any existing one.
func NewWriter(path string) (*Writer, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	return &Writer{path: path, f: f, bw: bufio.NewWriter(f)}, nil
}

// Add appends one entry. A rejected out-of-order entry changes nothing.
func (w *Writer) Add(key []byte, seq uint64, kind ikey.Kind, value []byte) error {
	if w.done {
		return errWriterDone
	}
	if w.err != nil {
		return w.err
	}
	if w.count > 0 && ikey.Compare(w.lastKey, w.lastSeq, key, seq) >= 0 {
		return ErrOutOfOrder
	}

	// Versions of one key are adjacent, so comparing with the previous key is
	// enough to count each key once. This must happen before lastKey changes.
	if w.count == 0 || !bytes.Equal(w.lastKey, key) {
		w.hashes = append(w.hashes, keyHash(key))
	}
	w.data.add(key, seq, kind, value)
	w.lastKey = append(w.lastKey[:0], key...)
	w.lastSeq = seq
	w.count++
	if seq > w.maxSeq {
		w.maxSeq = seq
	}

	if w.data.size() >= TargetBlockSize {
		return w.flushDataBlock()
	}
	return nil
}

// flushDataBlock writes the current data block and records it in the index.
func (w *Writer) flushDataBlock() error {
	if w.data.empty() {
		return nil
	}
	h, err := w.writeBlock(&w.data)
	if err != nil {
		return err
	}
	w.index.add(w.lastKey, w.lastSeq, ikey.KindPut, h.encode())
	return nil
}

// writeBlock finishes b, writes it out, and resets it.
func (w *Writer) writeBlock(b *blockBuilder) (handle, error) {
	h, err := w.writeSealed(b.finish())
	if err != nil {
		return handle{}, err
	}
	b.reset() // only after the bytes are written: the block aliases the builder
	return h, nil
}

// writeSealed writes a block that already has its checksum.
func (w *Writer) writeSealed(raw []byte) (handle, error) {
	h := handle{offset: w.offset, size: uint64(len(raw))}
	if err := w.write(raw); err != nil {
		return handle{}, err
	}
	return h, nil
}

func (w *Writer) write(p []byte) error {
	if _, err := w.bw.Write(p); err != nil {
		w.err = err
		return err
	}
	w.offset += uint64(len(p))
	return nil
}

// Size returns the approximate size of the table so far.
func (w *Writer) Size() uint64 { return w.offset + uint64(w.data.size()) }

// Finish writes the remaining data, the filter, the index and the footer, then
// syncs and closes the file. If it fails, call Abort to remove the partial file.
func (w *Writer) Finish() error {
	if w.done {
		return errWriterDone
	}
	if w.err != nil {
		return w.err
	}
	if w.count == 0 {
		return ErrNoEntries
	}

	if err := w.flushDataBlock(); err != nil {
		return err
	}
	filterBlock := blockBuilder{buf: buildFilter(w.hashes)}
	filter, err := w.writeSealed(filterBlock.finishRaw())
	if err != nil {
		return err
	}
	index, err := w.writeBlock(&w.index)
	if err != nil {
		return err
	}
	if err := w.write(encodeFooter(index, filter, w.maxSeq)); err != nil {
		return err
	}

	// bufio -> OS page cache -> disk.
	if err := w.bw.Flush(); err != nil {
		w.err = err
		return err
	}
	if err := w.f.Sync(); err != nil {
		w.err = err
		return err
	}
	if err := w.f.Close(); err != nil {
		w.err = err
		return err
	}
	w.done = true
	return nil
}

// Abort discards the table and removes the file. It does nothing after a
// successful Finish, so it is safe to defer.
func (w *Writer) Abort() {
	if w.done {
		return
	}
	w.done = true
	// Best effort: the file is being thrown away.
	_ = w.f.Close()
	_ = os.Remove(w.path)
}

func encodeFooter(index, filter handle, maxSeq uint64) []byte {
	f := make([]byte, 0, footerSize)
	for _, v := range []uint64{index.offset, index.size, filter.offset, filter.size, maxSeq, magic} {
		f = binary.LittleEndian.AppendUint64(f, v)
	}
	return binary.LittleEndian.AppendUint32(f, crc32.Checksum(f, crcTable))
}

func decodeFooter(f []byte) (index, filter handle, maxSeq uint64, err error) {
	body := f[:footerSize-checksumSize]
	if crc32.Checksum(body, crcTable) != binary.LittleEndian.Uint32(f[len(body):]) {
		return handle{}, handle{}, 0, ErrCorrupt
	}
	field := func(i int) uint64 { return binary.LittleEndian.Uint64(body[8*i:]) }
	if field(5) != magic {
		return handle{}, handle{}, 0, ErrCorrupt
	}
	index = handle{offset: field(0), size: field(1)}
	filter = handle{offset: field(2), size: field(3)}
	return index, filter, field(4), nil
}

// indexEntry describes one data block.
type indexEntry struct {
	lastKey []byte
	lastSeq uint64
	block   handle
}

// Reader reads a finished table. It is safe for concurrent use.
type Reader struct {
	f      *os.File
	index  []indexEntry // kept in memory for the lifetime of the Reader
	filter bloomFilter  // likewise; nil if the table has none
	maxSeq uint64
	size   int64 // of the file
}

// Open reads the footer, index and filter of the table at path. Data blocks are read
// and verified later, when Get needs them.
func Open(path string) (*Reader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	r := &Reader{f: f}
	if err := r.load(); err != nil {
		f.Close()
		return nil, fmt.Errorf("sstable: open %s: %w", path, err)
	}
	return r, nil
}

func (r *Reader) load() error {
	fi, err := r.f.Stat()
	if err != nil {
		return err
	}
	if fi.Size() < footerSize {
		return ErrCorrupt
	}
	r.size = fi.Size()
	footerStart := uint64(fi.Size()) - footerSize

	footer := make([]byte, footerSize)
	if err := r.readAt(footer, footerStart); err != nil {
		return err
	}
	indexHandle, filterHandle, maxSeq, err := decodeFooter(footer)
	if err != nil {
		return err
	}
	// Validate before readBlock allocates a buffer of the declared size.
	if !indexHandle.fitsIn(footerStart) {
		return ErrCorrupt
	}
	indexBlock, err := r.readBlock(indexHandle)
	if err != nil {
		return err
	}

	l, err := indexBlock.layout()
	if err != nil {
		return err
	}
	// The reader keeps every key it returns: the index lives as long as r does.
	d := entryReader{rest: l.entries, keep: true}
	for len(d.rest) > 0 {
		e, err := d.next()
		if err != nil {
			return err
		}
		h, err := decodeHandle(e.value)
		if err != nil {
			return err
		}
		// Data blocks always come before the index block.
		if !h.fitsIn(indexHandle.offset) {
			return ErrCorrupt
		}
		r.index = append(r.index, indexEntry{lastKey: e.key, lastSeq: e.seq, block: h})
	}
	r.maxSeq = maxSeq
	return r.loadFilter(filterHandle, indexHandle.offset)
}

// loadFilter reads the filter block, which must lie before the index.
func (r *Reader) loadFilter(h handle, indexOffset uint64) error {
	if h.size == 0 {
		return nil // written before tables had filters
	}
	// Validate before readBlock allocates a buffer of the declared size.
	if !h.fitsIn(indexOffset) {
		return ErrCorrupt
	}
	blk, err := r.readBlock(h)
	if err != nil {
		return err
	}
	r.filter, err = parseFilter(blk.data)
	return err
}

// readAt fills p from the given offset. It uses pread, so concurrent calls do
// not disturb each other.
func (r *Reader) readAt(p []byte, offset uint64) error {
	_, err := r.f.ReadAt(p, int64(offset))
	if errors.Is(err, io.EOF) {
		return ErrCorrupt // the file is shorter than its own metadata says
	}
	return err
}

// readBlock reads and verifies a block. h must already be validated.
func (r *Reader) readBlock(h handle) (block, error) {
	raw := make([]byte, h.size)
	if err := r.readAt(raw, h.offset); err != nil {
		return block{}, err
	}
	return parseBlock(raw)
}

// Get returns the newest entry for key whose seq is <= snapshotSeq. ok is
// false if the table has no such entry. If kind is ikey.KindDelete the key was
// deleted, and older tables must not be consulted. value is the caller's own
// copy.
func (r *Reader) Get(key []byte, snapshotSeq uint64) (value []byte, kind ikey.Kind, ok bool, err error) {
	if !r.filter.mayContain(key) {
		return nil, 0, false, nil // certainly absent: no need to touch the disk
	}

	// The first block whose last entry is not less than the target is the only
	// one that can contain the first entry not less than the target.
	i := sort.Search(len(r.index), func(i int) bool {
		return ikey.Compare(r.index[i].lastKey, r.index[i].lastSeq, key, snapshotSeq) >= 0
	})
	if i == len(r.index) {
		return nil, 0, false, nil // sorts after everything in the table
	}

	blk, err := r.readBlock(r.index[i].block)
	if err != nil {
		return nil, 0, false, err
	}
	e, found, err := blk.seek(key, snapshotSeq)
	if err != nil {
		return nil, 0, false, err
	}
	if !found {
		// The index promised an entry at or after the target in this block.
		return nil, 0, false, ErrCorrupt
	}
	if !bytes.Equal(e.key, key) {
		return nil, 0, false, nil
	}
	return bytes.Clone(e.value), e.kind, true, nil
}

// FileSize returns the size of the table file in bytes.
func (r *Reader) FileSize() int64 { return r.size }

// Largest returns the largest user key in the table. It comes from the index,
// so nothing is read. The slice must not be modified.
func (r *Reader) Largest() []byte {
	if len(r.index) == 0 {
		return nil
	}
	return r.index[len(r.index)-1].lastKey
}

// Smallest returns the smallest user key in the table. It reads the first data
// block. The slice must not be modified.
func (r *Reader) Smallest() ([]byte, error) {
	it := r.NewIterator()
	it.Seek(nil, ^uint64(0))
	if !it.Valid() {
		if err := it.Err(); err != nil {
			return nil, err
		}
		return nil, ErrCorrupt // a table always has at least one entry
	}
	return it.Key(), nil
}

// MaxSeq returns the largest sequence number stored in the table.
func (r *Reader) MaxSeq() uint64 { return r.maxSeq }

// Close closes the underlying file. The Reader must not be used afterwards.
func (r *Reader) Close() error { return r.f.Close() }
