// Package lsmstore is an embedded key-value storage engine built on an
// LSM-tree design.
//
// In this phase, every write goes to a write-ahead log (WAL) first and then to
// an in-memory table (memtable). Opening a directory again replays the WAL to
// rebuild the memtable.
package lsmstore

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"time"

	"lsmstore/internal/ikey"
	"lsmstore/internal/memtable"
	"lsmstore/internal/wal"
)

const (
	walFileName         = "wal.log"
	defaultSyncInterval = 100 * time.Millisecond
)

var (
	// ErrNotFound is returned by Get when the key does not exist or was deleted.
	ErrNotFound = errors.New("lsmstore: key not found")
	// ErrEmptyKey is returned when a key is nil or empty.
	ErrEmptyKey = errors.New("lsmstore: empty key")
	// ErrClosed is returned when the DB is used after Close.
	ErrClosed = errors.New("lsmstore: database is closed")
)

// SyncPolicy controls when written data is fsynced to disk.
type SyncPolicy int

const (
	// SyncAlways fsyncs the WAL on every write. Nothing acknowledged is lost
	// on power failure, at the cost of speed.
	SyncAlways SyncPolicy = iota
	// SyncInterval fsyncs the WAL periodically. Faster, but a power failure
	// can lose the writes from the last interval. A process crash loses
	// nothing, because the data is already in the OS page cache.
	SyncInterval
)

// Options configures a DB. A nil *Options means the defaults.
type Options struct {
	// SyncPolicy defaults to SyncAlways.
	SyncPolicy SyncPolicy
	// SyncInterval is the fsync period for the SyncInterval policy.
	// Zero means 100ms.
	SyncInterval time.Duration
}

// DB is an embedded key-value store. It is safe for concurrent use.
type DB struct {
	mu      sync.RWMutex
	mem     *memtable.Memtable
	wal     *wal.Writer
	lastSeq uint64 // sequence number of the most recent write
	closed  bool
}

// Open opens the database stored in dir, creating the directory if needed.
// The WAL is replayed to rebuild the memtable; a damaged tail left by a crash
// is cut off so that new writes are not hidden behind it.
func Open(dir string, opts *Options) (*DB, error) {
	var o Options
	if opts != nil {
		o = *opts
	}
	walOpts, err := o.walOptions()
	if err != nil {
		return nil, err
	}

	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	walPath := filepath.Join(dir, walFileName)

	// Rebuild the memtable from the WAL and find the highest sequence number.
	mem := memtable.New()
	var lastSeq uint64
	validBytes, err := wal.Replay(walPath, func(e wal.Entry) error {
		mem.Put(e.Seq, e.Kind, e.Key, e.Value) // Put copies, so the replay buffer is safe to reuse
		if e.Seq > lastSeq {
			lastSeq = e.Seq
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("lsmstore: replay WAL: %w", err)
	}

	// Cut off any garbage after the last valid record BEFORE opening the
	// writer. Otherwise new records would be appended behind the garbage, and
	// the next replay would stop at the garbage and never reach them.
	fi, err := os.Stat(walPath)
	switch {
	case err == nil:
		if fi.Size() > validBytes {
			if err := os.Truncate(walPath, validBytes); err != nil {
				return nil, fmt.Errorf("lsmstore: truncate WAL: %w", err)
			}
		}
	case !errors.Is(err, fs.ErrNotExist):
		return nil, err
	}

	w, err := wal.Open(walPath, walOpts)
	if err != nil {
		return nil, err
	}
	return &DB{mem: mem, wal: w, lastSeq: lastSeq}, nil
}

// walOptions maps the public Options to the WAL's options.
func (o Options) walOptions() (wal.Options, error) {
	switch o.SyncPolicy {
	case SyncAlways:
		return wal.Options{SyncAlways: true}, nil
	case SyncInterval:
		interval := o.SyncInterval
		if interval == 0 {
			interval = defaultSyncInterval
		}
		return wal.Options{SyncInterval: interval}, nil
	default:
		return wal.Options{}, fmt.Errorf("lsmstore: unknown sync policy %d", o.SyncPolicy)
	}
}

// Put stores value under key, replacing any previous value.
// key must not be empty; value may be empty. Both slices are copied.
func (db *DB) Put(key, value []byte) error {
	return db.write(ikey.KindPut, key, value)
}

// Delete removes key. Deleting a key that does not exist is not an error.
func (db *DB) Delete(key []byte) error {
	return db.write(ikey.KindDelete, key, nil)
}

// write logs one operation to the WAL and then applies it to the memtable.
func (db *DB) write(kind ikey.Kind, key, value []byte) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return ErrClosed
	}
	if len(key) == 0 {
		return ErrEmptyKey
	}

	seq := db.lastSeq + 1

	// WAL first: if it fails, the memtable and lastSeq are left untouched, so
	// memory never holds a write that the log does not.
	if err := db.wal.Append(wal.Entry{Seq: seq, Kind: kind, Key: key, Value: value}); err != nil {
		return err
	}
	db.lastSeq = seq
	db.mem.Put(seq, kind, key, value)
	return nil
}

// Get returns a copy of the value stored under key, or ErrNotFound if the key
// does not exist or has been deleted. An empty value is returned as a non-nil
// empty slice.
func (db *DB) Get(key []byte) ([]byte, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return nil, ErrClosed
	}
	if len(key) == 0 {
		return nil, ErrEmptyKey
	}

	value, kind, ok := db.mem.Get(key, db.lastSeq)
	if !ok || kind == ikey.KindDelete {
		return nil, ErrNotFound
	}
	// The memtable owns this slice; hand the caller their own copy.
	return bytes.Clone(value), nil
}

// Close flushes and closes the database. Calling it again returns nil.
func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil
	}
	db.closed = true
	return db.wal.Close()
}
