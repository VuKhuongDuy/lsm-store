// Package manifest records which table files are part of a database.
//
// The MANIFEST is an append-only file of records, each holding one Edit to the
// list of tables. Replaying the records in order gives the current State. A
// record is:
//
//	length (4) | crc32c of length (4) | crc32c of payload (4) | payload
//
// all little-endian. The payload is a sequence of fields, each a uvarint tag
// followed by its uvarint values:
//
//	1 num level    add a table
//	2 num          remove a table
//	3 logNum       logs numbered below this are flushed
//	4 lastSeq      the highest sequence number stored in a table
//
// The length has a checksum of its own so that a damaged length in the middle
// of the file cannot pass for an unfinished last record. That would silently
// drop every later record, and with them the tables they list.
package manifest

import (
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"slices"
)

// FileName is the name of the manifest inside the database directory.
const FileName = "MANIFEST"

const (
	tmpName    = FileName + ".tmp"
	headerSize = 12
)

const (
	tagAdd     = 1
	tagRemove  = 2
	tagLogNum  = 3
	tagLastSeq = 4
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// ErrCorrupt is returned when the manifest is damaged, or an edit does not fit
// the state it is applied to.
var ErrCorrupt = errors.New("manifest: corrupt file")

var errClosed = errors.New("manifest: writer is closed")

// Table identifies one table file.
type Table struct {
	Num   uint64
	Level uint8
}

// Edit is one atomic change. A zero LogNum or LastSeq leaves that value as it is.
type Edit struct {
	Add     []Table
	Remove  []uint64
	LogNum  uint64
	LastSeq uint64
}

// State is the result of applying every edit.
type State struct {
	Tables  []Table // ascending by Num
	LogNum  uint64
	LastSeq uint64
}

func findTable(tables []Table, num uint64) (int, bool) {
	return slices.BinarySearchFunc(tables, num, func(t Table, num uint64) int {
		return cmp.Compare(t.Num, num)
	})
}

// Apply changes the state by e. Removals happen before additions, so one edit
// can move a table to another level. Removing a table that is not there, or
// adding one that is, returns ErrCorrupt and changes nothing.
func (s *State) Apply(e Edit) error {
	tables := slices.Clone(s.Tables) // s stays untouched until the whole edit fits
	for _, num := range e.Remove {
		i, found := findTable(tables, num)
		if !found {
			return fmt.Errorf("%w: removes table %d, which is not listed", ErrCorrupt, num)
		}
		tables = slices.Delete(tables, i, i+1)
	}
	for _, t := range e.Add {
		i, found := findTable(tables, t.Num)
		if found {
			return fmt.Errorf("%w: adds table %d, which is already listed", ErrCorrupt, t.Num)
		}
		tables = slices.Insert(tables, i, t)
	}
	s.Tables = tables
	// The counters only move forward.
	s.LogNum = max(s.LogNum, e.LogNum)
	s.LastSeq = max(s.LastSeq, e.LastSeq)
	return nil
}

// record encodes e as a complete record, header included.
func record(e Edit) []byte {
	var p []byte
	field := func(values ...uint64) {
		for _, v := range values {
			p = binary.AppendUvarint(p, v)
		}
	}
	for _, num := range e.Remove {
		field(tagRemove, num)
	}
	for _, t := range e.Add {
		field(tagAdd, t.Num, uint64(t.Level))
	}
	if e.LogNum != 0 {
		field(tagLogNum, e.LogNum)
	}
	if e.LastSeq != 0 {
		field(tagLastSeq, e.LastSeq)
	}

	rec := binary.LittleEndian.AppendUint32(nil, uint32(len(p)))
	rec = binary.LittleEndian.AppendUint32(rec, crc32.Checksum(rec, crcTable))
	rec = binary.LittleEndian.AppendUint32(rec, crc32.Checksum(p, crcTable))
	return append(rec, p...)
}

// decode parses the payload of a record.
func decode(p []byte) (Edit, error) {
	var e Edit
	bad := false
	next := func() uint64 {
		v, n := binary.Uvarint(p)
		if n <= 0 {
			bad, p = true, nil
			return 0
		}
		p = p[n:]
		return v
	}
	for len(p) > 0 && !bad {
		switch tag := next(); tag {
		case tagAdd:
			num, level := next(), next()
			if level > math.MaxUint8 {
				return Edit{}, ErrCorrupt
			}
			e.Add = append(e.Add, Table{Num: num, Level: uint8(level)})
		case tagRemove:
			e.Remove = append(e.Remove, next())
		case tagLogNum:
			e.LogNum = next()
		case tagLastSeq:
			e.LastSeq = next()
		default:
			return Edit{}, ErrCorrupt
		}
	}
	if bad {
		return Edit{}, ErrCorrupt
	}
	return e, nil
}

// Load reads the manifest in dir. exists is false, without an error, if there
// is none.
//
// Every record is synced before the next one is written, so a crash can leave
// only the last one unfinished; that one is ignored. Any other damage returns
// ErrCorrupt.
func Load(dir string) (st State, exists bool, err error) {
	path := filepath.Join(dir, FileName)
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return State{}, false, nil
	}
	if err != nil {
		return State{}, false, err
	}
	st, err = replay(data)
	if err != nil {
		return State{}, true, fmt.Errorf("manifest: load %s: %w", path, err)
	}
	return st, true, nil
}

func replay(data []byte) (State, error) {
	var st State
	records := 0
	for rest := data; len(rest) > 0; records++ {
		// Too short for a header, or zeros where an append never finished.
		if len(rest) < headerSize || allZero(rest) {
			break
		}
		if crc32.Checksum(rest[:4], crcTable) != binary.LittleEndian.Uint32(rest[4:8]) {
			return State{}, ErrCorrupt
		}
		// Compared as uint64, and before anything is sized by it.
		length := uint64(binary.LittleEndian.Uint32(rest[:4]))
		if length > uint64(len(rest)-headerSize) {
			break // the payload was not completely written
		}
		end := headerSize + int(length)
		payload := rest[headerSize:end]
		if crc32.Checksum(payload, crcTable) != binary.LittleEndian.Uint32(rest[8:12]) {
			if allZero(rest[end:]) {
				break // the last record: unfinished
			}
			return State{}, ErrCorrupt
		}
		e, err := decode(payload)
		if err != nil {
			return State{}, err
		}
		if err := st.Apply(e); err != nil {
			return State{}, err
		}
		rest = rest[end:]
	}
	// Create puts the first record in place with a rename, so a manifest
	// without one is damaged. Calling it "no tables" would lose all of them.
	if records == 0 {
		return State{}, ErrCorrupt
	}
	return st, nil
}

func allZero(p []byte) bool {
	for _, b := range p {
		if b != 0 {
			return false
		}
	}
	return true
}

// Writer appends edits to a manifest. It is not safe for concurrent use.
type Writer struct {
	f     *os.File
	state State // what the file describes, used to check edits before writing
	err   error // sticky: after a failed write the end of the file is unknown
}

// Create replaces the manifest in dir with a single record describing st, and
// returns a Writer that appends to it. The old manifest stays in place until
// the new one is complete and synced.
func Create(dir string, st State) (*Writer, error) {
	snapshot := Edit{Add: st.Tables, LogNum: st.LogNum, LastSeq: st.LastSeq}
	var state State
	if err := state.Apply(snapshot); err != nil {
		return nil, err
	}

	tmp := filepath.Join(dir, tmpName)
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	// The open file stays valid after the rename, and is used for appending.
	w := &Writer{f: f, state: state}
	err = w.write(record(snapshot))
	if err == nil {
		err = os.Rename(tmp, filepath.Join(dir, FileName))
	}
	if err != nil {
		f.Close()
		os.Remove(tmp)
		return nil, err
	}
	if err := syncDir(dir); err != nil {
		f.Close()
		return nil, err
	}
	return w, nil
}

// write appends rec and syncs it to disk.
func (w *Writer) write(rec []byte) error {
	if _, err := w.f.Write(rec); err != nil {
		return err
	}
	return w.f.Sync()
}

// Append records e. It is on disk when Append returns. An edit that does not
// fit the current state is rejected without writing anything.
func (w *Writer) Append(e Edit) error {
	if w.err != nil {
		return w.err
	}
	next := w.state
	if err := next.Apply(e); err != nil {
		return err
	}
	if err := w.write(record(e)); err != nil {
		w.err = err
		return err
	}
	w.state = next
	return nil
}

// Close closes the file. Calling it again returns nil.
func (w *Writer) Close() error {
	if w.f == nil {
		return nil
	}
	err := w.f.Close()
	w.f, w.err = nil, errClosed
	return err
}

// syncDir makes a rename in dir durable.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	if err := d.Sync(); err != nil {
		d.Close()
		return err
	}
	return d.Close()
}
