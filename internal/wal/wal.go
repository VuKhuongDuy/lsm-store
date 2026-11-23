// Package wal implements an append-only write-ahead log with checksummed
// records and a replay that tolerates a damaged tail.
//
// Record layout on disk:
//
//	crc32   (4 bytes, little-endian, Castagnoli, over length + payload)
//	length  (4 bytes, little-endian, payload size)
//	payload kind (1 byte) | seq (uvarint) | key length (uvarint) | key | value
package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"io/fs"
	"math"
	"os"
	"sync"
	"time"

	"lsmstore/internal/ikey"
)

const headerSize = 8 // crc32 (4) + payload length (4)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

var (
	// ErrClosed is returned when a Writer is used after Close.
	ErrClosed = errors.New("wal: writer is closed")

	errRecordTooLarge = errors.New("wal: record too large")
)

// Entry is one logged write operation.
type Entry struct {
	Seq   uint64
	Kind  ikey.Kind
	Key   []byte
	Value []byte
}

// Options controls when the log is fsynced.
// SyncAlways fsyncs on every Append. Otherwise, if SyncInterval > 0, a
// background goroutine fsyncs on that period. With neither set, the log is
// only synced on Close.
type Options struct {
	SyncAlways   bool
	SyncInterval time.Duration
}

// Writer appends records to a log file. It is safe for concurrent use.
type Writer struct {
	mu     sync.Mutex
	f      *os.File
	opts   Options
	closed bool
	err    error // sticky: once a write or fsync fails, the log is not trusted again

	stop chan struct{} // closed by Close to stop the background syncer (nil if none)
	done chan struct{} // closed by the background syncer when it exits (nil if none)
}

// Open opens the log at path for appending, creating it if needed.
func Open(path string, opts Options) (*Writer, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	w := &Writer{f: f, opts: opts}
	if !opts.SyncAlways && opts.SyncInterval > 0 {
		w.stop = make(chan struct{})
		w.done = make(chan struct{})
		go w.syncLoop(opts.SyncInterval)
	}
	return w, nil
}

// encode builds the complete on-disk record for e.
func encode(e Entry) ([]byte, error) {
	buf := make([]byte, headerSize, headerSize+1+2*binary.MaxVarintLen64+len(e.Key)+len(e.Value))
	buf = append(buf, byte(e.Kind))
	buf = binary.AppendUvarint(buf, e.Seq)
	buf = binary.AppendUvarint(buf, uint64(len(e.Key)))
	buf = append(buf, e.Key...)
	buf = append(buf, e.Value...)

	payloadLen := len(buf) - headerSize
	if uint64(payloadLen) > math.MaxUint32 {
		return nil, errRecordTooLarge
	}
	binary.LittleEndian.PutUint32(buf[4:8], uint32(payloadLen))
	binary.LittleEndian.PutUint32(buf[0:4], crc32.Checksum(buf[4:], crcTable))
	return buf, nil
}

// decode parses a payload. ok is false if the payload is malformed.
// The returned Key and Value alias p.
func decode(p []byte) (e Entry, ok bool) {
	if len(p) < 1 {
		return Entry{}, false
	}
	kind := ikey.Kind(p[0])
	if kind != ikey.KindPut && kind != ikey.KindDelete {
		return Entry{}, false
	}
	p = p[1:]

	seq, n := binary.Uvarint(p)
	if n <= 0 {
		return Entry{}, false
	}
	p = p[n:]

	keyLen, n := binary.Uvarint(p)
	if n <= 0 {
		return Entry{}, false
	}
	p = p[n:]
	if keyLen > uint64(len(p)) {
		return Entry{}, false
	}

	// Full slice expressions stop an append on Key from overwriting Value.
	return Entry{
		Seq:   seq,
		Kind:  kind,
		Key:   p[:keyLen:keyLen],
		Value: p[keyLen:len(p):len(p)],
	}, true
}

// Append writes one record. The whole record goes out in a single Write call.
func (w *Writer) Append(e Entry) error {
	buf, err := encode(e)
	if err != nil {
		return err
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	if w.err != nil {
		return w.err
	}
	if _, err := w.f.Write(buf); err != nil {
		// A failed write may leave a partial record behind, so refuse any
		// further appends instead of writing after the damage.
		w.err = err
		return err
	}
	if w.opts.SyncAlways {
		return w.syncLocked()
	}
	return nil
}

// Sync flushes the log file to stable storage.
func (w *Writer) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	return w.syncLocked()
}

// syncLocked fsyncs the file; w.mu must be held. A failed fsync is sticky:
// the kernel may have dropped the dirty pages, so retrying proves nothing.
func (w *Writer) syncLocked() error {
	if err := w.f.Sync(); err != nil {
		if w.err == nil {
			w.err = err
		}
		return err
	}
	return nil
}

// syncLoop fsyncs periodically until stop is closed.
func (w *Writer) syncLoop(interval time.Duration) {
	defer close(w.done)
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-w.stop:
			return
		case <-t.C:
			// Any failure is recorded in w.err and surfaces on the next Append.
			_ = w.Sync()
		}
	}
}

// Close stops the background syncer, syncs and closes the file.
// Calling Close more than once is not an error.
func (w *Writer) Close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	w.mu.Unlock()

	// The lock is released before waiting: the syncer needs it to finish its tick.
	if w.stop != nil {
		close(w.stop)
		<-w.done
	}

	syncErr := w.f.Sync()
	closeErr := w.f.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

// Replay reads the log at path from the start and calls fn for each valid
// record, in order. It stops without error at the first record that is
// truncated, fails its checksum, is malformed, or declares a length larger
// than the bytes left in the file. validBytes is the offset just after the
// last valid record; anything beyond it is garbage the caller should truncate.
//
// A missing file returns 0, nil. An error is returned only for I/O failures
// or if fn returns one. The Key and Value passed to fn are only valid until
// fn returns; copy them to keep them.
func Replay(path string, fn func(Entry) error) (validBytes int64, err error) {
	f, err := os.Open(path)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer f.Close()

	fi, err := f.Stat()
	if err != nil {
		return 0, err
	}
	size := fi.Size()

	r := bufio.NewReader(f)
	var header [headerSize]byte
	var buf []byte

	for {
		if size-validBytes < headerSize {
			return validBytes, nil // clean end of file or a truncated header
		}
		if _, err := io.ReadFull(r, header[:]); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return validBytes, nil // the file shrank underneath us
			}
			return validBytes, err
		}
		storedCRC := binary.LittleEndian.Uint32(header[0:4])
		length := binary.LittleEndian.Uint32(header[4:8])

		// Check the declared length against what is really left in the file
		// before allocating, so a corrupt length cannot trigger a huge allocation.
		if int64(length) > size-validBytes-headerSize {
			return validBytes, nil
		}
		if cap(buf) < int(length) {
			buf = make([]byte, length)
		}
		payload := buf[:length]
		if _, err := io.ReadFull(r, payload); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return validBytes, nil
			}
			return validBytes, err
		}

		crc := crc32.Update(0, crcTable, header[4:8])
		crc = crc32.Update(crc, crcTable, payload)
		if crc != storedCRC {
			return validBytes, nil
		}
		e, ok := decode(payload)
		if !ok {
			return validBytes, nil
		}
		if err := fn(e); err != nil {
			return validBytes, err
		}
		validBytes += headerSize + int64(length)
	}
}
