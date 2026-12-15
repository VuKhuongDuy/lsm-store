// Package sstable implements immutable, sorted on-disk tables.
//
// A block is the unit that is read and checksummed. A block of entries is:
//
//	entry | entry | ... | restart offsets (uint32 each) | restart count (uint32) |
//	crc32 (4 bytes, Castagnoli, over everything before it)
//
// all integers little-endian. Keys are stored with prefix compression: an entry
// keeps only the part of its key that differs from the key before it. Every
// restartInterval entries, an entry stores its key whole; the restart offsets
// list where those entries start, so a lookup can binary search them instead
// of decoding the block from the start. Each entry is:
//
//	kind (1 byte) | seq (uvarint) | shared (uvarint) | unshared (uvarint) |
//	key bytes after the shared prefix | value length (uvarint) | value
//
// shared is how many leading bytes the key has in common with the previous
// key, and unshared is the length of the rest. A restart entry has shared 0.
//
// The filter block is not a list of entries and carries only the checksum.
package sstable

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"sort"

	"lsmstore/internal/ikey"
)

const checksumSize = 4

// restartInterval is how many entries are stored before the next one that
// carries its whole key. A reader accepts any interval, because it only uses
// the restart list; a smaller one makes blocks larger, a larger one makes the
// scan after the binary search longer.
const restartInterval = 16

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// ErrCorrupt is returned when table data fails its checksum or is malformed.
var ErrCorrupt = errors.New("sstable: corrupt file")

// entry is one key version stored in a block.
type entry struct {
	key   []byte
	seq   uint64
	kind  ikey.Kind
	value []byte
}

// blockBuilder encodes entries into a block. The zero value is ready to use.
// Callers must add entries in ikey.Compare order; the builder does not check.
type blockBuilder struct {
	buf      []byte
	restarts []uint32 // offsets in buf of the entries that store their key whole
	lastKey  []byte   // a private copy of the key added last
	counter  int      // entries added since the last restart
}

// add appends one entry. key and value are copied into the block.
func (b *blockBuilder) add(key []byte, seq uint64, kind ikey.Kind, value []byte) {
	shared := 0
	if len(b.restarts) == 0 || b.counter >= restartInterval {
		b.restarts = append(b.restarts, uint32(len(b.buf)))
		b.counter = 0
	} else {
		shared = commonPrefix(b.lastKey, key)
	}

	b.buf = append(b.buf, byte(kind))
	b.buf = binary.AppendUvarint(b.buf, seq)
	b.buf = binary.AppendUvarint(b.buf, uint64(shared))
	b.buf = binary.AppendUvarint(b.buf, uint64(len(key)-shared))
	b.buf = append(b.buf, key[shared:]...)
	b.buf = binary.AppendUvarint(b.buf, uint64(len(value)))
	b.buf = append(b.buf, value...)

	b.lastKey = append(b.lastKey[:0], key...)
	b.counter++
}

// commonPrefix returns the length of the longest common prefix of a and b.
func commonPrefix(a, b []byte) int {
	n := min(len(a), len(b))
	i := 0
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

// size returns the number of bytes the entries take so far, before finish adds
// the restart list and the checksum.
func (b *blockBuilder) size() int { return len(b.buf) }

// empty reports whether no entry has been added since the last reset.
func (b *blockBuilder) empty() bool { return len(b.buf) == 0 }

// finish appends the restart list and the checksum and returns the complete
// block. The returned slice is only valid until reset, which must be called
// before adding again.
func (b *blockBuilder) finish() []byte {
	for _, r := range b.restarts {
		b.buf = binary.LittleEndian.AppendUint32(b.buf, r)
	}
	b.buf = binary.LittleEndian.AppendUint32(b.buf, uint32(len(b.restarts)))
	return b.finishRaw()
}

// finishRaw appends only the checksum, for blocks that are not lists of entries.
func (b *blockBuilder) finishRaw() []byte {
	b.buf = binary.LittleEndian.AppendUint32(b.buf, crc32.Checksum(b.buf, crcTable))
	return b.buf
}

// reset empties the builder, keeping its buffers for reuse.
func (b *blockBuilder) reset() {
	b.buf = b.buf[:0]
	b.restarts = b.restarts[:0]
	b.lastKey = b.lastKey[:0]
	b.counter = 0
}

// block is the checksum-verified contents of a block.
type block struct {
	data []byte // everything but the checksum
}

// parseBlock verifies the checksum of a complete block. The result aliases raw.
func parseBlock(raw []byte) (block, error) {
	if len(raw) < checksumSize {
		return block{}, ErrCorrupt
	}
	n := len(raw) - checksumSize
	if crc32.Checksum(raw[:n], crcTable) != binary.LittleEndian.Uint32(raw[n:]) {
		return block{}, ErrCorrupt
	}
	return block{data: raw[:n]}, nil
}

// layout is a block of entries split into its entries and its restart list.
type layout struct {
	entries  []byte
	restarts []byte // four bytes per restart
}

// layout splits the block. A correct checksum does not prove the restart list
// is well formed, so it is checked here: it must be empty exactly when there
// are no entries, start at offset 0, and increase strictly inside the entries.
func (b block) layout() (layout, error) {
	d := b.data
	if len(d) < 4 {
		return layout{}, ErrCorrupt
	}
	count := uint64(binary.LittleEndian.Uint32(d[len(d)-4:]))
	body := d[:len(d)-4]
	// Compare as uint64: a huge count converted to int could turn negative.
	if count*4 > uint64(len(body)) {
		return layout{}, ErrCorrupt
	}
	split := len(body) - int(count)*4
	l := layout{entries: body[:split], restarts: body[split:]}

	if len(l.entries) == 0 {
		if count != 0 {
			return layout{}, ErrCorrupt
		}
		return l, nil
	}
	if count == 0 {
		return layout{}, ErrCorrupt
	}
	var previous uint32
	for i := 0; i < int(count); i++ {
		r := l.restart(i)
		if i == 0 && r != 0 || i > 0 && r <= previous || uint64(r) >= uint64(len(l.entries)) {
			return layout{}, ErrCorrupt
		}
		previous = r
	}
	return l, nil
}

func (l layout) count() int { return len(l.restarts) / 4 }

func (l layout) restart(i int) uint32 { return binary.LittleEndian.Uint32(l.restarts[4*i:]) }

// seekOffset returns the offset in l.entries where a scan for the first entry
// not less than (key, seq) has to start: the last restart whose entry sorts
// before the target, or the first entry if there is none. It decodes only
// restart entries, which carry their whole key.
func (l layout) seekOffset(key []byte, seq uint64) (int, error) {
	var failure error
	// The first restart whose entry is not less than the target.
	i := sort.Search(l.count(), func(i int) bool {
		r := entryReader{rest: l.entries[l.restart(i):]}
		e, err := r.next()
		if err != nil {
			failure = err
			return true // stop searching; the error is reported below
		}
		return ikey.Compare(e.key, e.seq, key, seq) >= 0
	})
	if failure != nil {
		return 0, failure
	}
	if i == 0 {
		return 0, nil
	}
	// Everything before restart i-1 sorts before the target, and so does the
	// entry at i-1 itself, but the answer may follow it.
	return int(l.restart(i - 1)), nil
}

// seek returns the first entry that is not less than (key, seq) under
// ikey.Compare. ok is false if every entry is less. The entry found may belong
// to a different key, so callers looking up one key must check it.
// The entry's value aliases the block; its key is only valid until the next
// call.
func (b block) seek(key []byte, seq uint64) (e entry, ok bool, err error) {
	l, err := b.layout()
	if err != nil {
		return entry{}, false, err
	}
	if len(l.entries) == 0 {
		return entry{}, false, nil
	}
	off, err := l.seekOffset(key, seq)
	if err != nil {
		return entry{}, false, err
	}
	r := entryReader{rest: l.entries[off:]}
	for len(r.rest) > 0 {
		e, err = r.next()
		if err != nil {
			return entry{}, false, err
		}
		if ikey.Compare(e.key, e.seq, key, seq) >= 0 {
			return e, true, nil
		}
	}
	return entry{}, false, nil
}

// entryReader decodes consecutive entries, rebuilding each key from the one
// before it.
type entryReader struct {
	rest []byte // the entries not decoded yet
	prev []byte // the previous key; nil at the start of a restart run
	buf  []byte // where keys that share a prefix are assembled

	// keep says how long a returned key lives. If false, it is only valid
	// until the next call, and buf is reused. If true, a key is never
	// overwritten, so callers may hold on to it: keys that need assembling go
	// to the end of buf, and when buf is full a new array takes over while the
	// old one stays alive for the slices that point into it. Set buf to nil
	// at the start of every block so one block's keys share one allocation.
	keep bool
}

// next decodes the entry at the start of r.rest. A correct checksum does not
// prove the contents are well formed, so every length is checked before it is
// used.
func (r *entryReader) next() (entry, error) {
	var e entry
	p := r.rest
	if len(p) < 1 {
		return entry{}, ErrCorrupt
	}
	e.kind = ikey.Kind(p[0])
	if e.kind != ikey.KindPut && e.kind != ikey.KindDelete {
		return entry{}, ErrCorrupt
	}
	p = p[1:]

	seq, n := binary.Uvarint(p)
	if n <= 0 {
		return entry{}, ErrCorrupt
	}
	e.seq = seq
	p = p[n:]

	shared, n := binary.Uvarint(p)
	if n <= 0 || shared > uint64(len(r.prev)) {
		return entry{}, ErrCorrupt
	}
	p = p[n:]

	delta, p, err := decodeBytes(p)
	if err != nil {
		return entry{}, err
	}
	if e.value, p, err = decodeBytes(p); err != nil {
		return entry{}, err
	}

	switch {
	case shared == 0:
		e.key = delta // stored whole: it can point straight into the block
	case r.keep:
		start := len(r.buf)
		r.buf = append(append(r.buf, r.prev[:shared]...), delta...)
		e.key = r.buf[start:len(r.buf):len(r.buf)]
	default:
		// r.prev may be r.buf itself; its first shared bytes are already in place.
		r.buf = append(append(r.buf[:0], r.prev[:shared]...), delta...)
		e.key = r.buf
	}
	r.prev, r.rest = e.key, p
	return e, nil
}

// decodeBytes parses a uvarint length followed by that many bytes.
func decodeBytes(p []byte) (b, rest []byte, err error) {
	length, n := binary.Uvarint(p)
	if n <= 0 {
		return nil, nil, ErrCorrupt
	}
	p = p[n:]
	// Compare as uint64: converting a huge length to int first could turn it
	// negative and slip past the check.
	if length > uint64(len(p)) {
		return nil, nil, ErrCorrupt
	}
	// The full slice expression stops an append on b from overwriting rest.
	return p[:length:length], p[length:], nil
}
