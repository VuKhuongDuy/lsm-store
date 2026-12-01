// Package sstable implements immutable, sorted on-disk tables.
//
// A block is the unit that is read and checksummed:
//
//	entry | entry | ... | crc32 (4 bytes, little-endian, Castagnoli, over all entries)
//
// and each entry is:
//
//	kind (1 byte) | seq (uvarint) | key length (uvarint) | key |
//	value length (uvarint) | value
package sstable

import (
	"encoding/binary"
	"errors"
	"hash/crc32"

	"lsmstore/internal/ikey"
)

const checksumSize = 4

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
	buf []byte
}

// add appends one entry. key and value are copied into the block.
func (b *blockBuilder) add(key []byte, seq uint64, kind ikey.Kind, value []byte) {
	b.buf = append(b.buf, byte(kind))
	b.buf = binary.AppendUvarint(b.buf, seq)
	b.buf = binary.AppendUvarint(b.buf, uint64(len(key)))
	b.buf = append(b.buf, key...)
	b.buf = binary.AppendUvarint(b.buf, uint64(len(value)))
	b.buf = append(b.buf, value...)
}

// size returns the number of content bytes, not counting the checksum.
func (b *blockBuilder) size() int { return len(b.buf) }

// empty reports whether no entry has been added since the last reset.
func (b *blockBuilder) empty() bool { return len(b.buf) == 0 }

// finish appends the checksum and returns the complete block. The returned
// slice is only valid until reset, which must be called before adding again.
func (b *blockBuilder) finish() []byte {
	b.buf = binary.LittleEndian.AppendUint32(b.buf, crc32.Checksum(b.buf, crcTable))
	return b.buf
}

// reset empties the builder, keeping its buffer for reuse.
func (b *blockBuilder) reset() { b.buf = b.buf[:0] }

// block is the checksum-verified contents of a block.
type block struct {
	data []byte // entries only, without the checksum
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

// seek returns the first entry that is not less than (key, seq) under
// ikey.Compare. ok is false if every entry is less. The entry found may belong
// to a different key, so callers looking up one key must check it.
// The entry's slices alias the block.
//
// The scan is linear, which is fine for blocks of a few kilobytes.
func (b block) seek(key []byte, seq uint64) (e entry, ok bool, err error) {
	rest := b.data
	for len(rest) > 0 {
		e, rest, err = decodeEntry(rest)
		if err != nil {
			return entry{}, false, err
		}
		if ikey.Compare(e.key, e.seq, key, seq) >= 0 {
			return e, true, nil
		}
	}
	return entry{}, false, nil
}

// decodeEntry parses the entry at the start of p and returns what follows it.
// A correct checksum does not prove the contents are well formed, so every
// length is checked before it is used.
func decodeEntry(p []byte) (e entry, rest []byte, err error) {
	if len(p) < 1 {
		return entry{}, nil, ErrCorrupt
	}
	e.kind = ikey.Kind(p[0])
	if e.kind != ikey.KindPut && e.kind != ikey.KindDelete {
		return entry{}, nil, ErrCorrupt
	}
	p = p[1:]

	seq, n := binary.Uvarint(p)
	if n <= 0 {
		return entry{}, nil, ErrCorrupt
	}
	e.seq = seq
	p = p[n:]

	if e.key, p, err = decodeBytes(p); err != nil {
		return entry{}, nil, err
	}
	if e.value, p, err = decodeBytes(p); err != nil {
		return entry{}, nil, err
	}
	return e, p, nil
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
