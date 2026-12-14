// Package lsmstore is an embedded key-value storage engine built on an
// LSM-tree design.
//
// Every write goes to a write-ahead log (WAL) first and then to an in-memory
// table (memtable). When the memtable is full it is frozen, a new memtable and
// WAL take over, and a background goroutine writes the frozen one to an
// immutable on-disk table (SSTable). Opening a directory again turns whatever
// is left in the WAL into a table the same way. Reads check the memtable, the
// frozen memtable, then the tables from newest to oldest.
//
// The MANIFEST records which tables are part of the database. A file is only
// deleted after the MANIFEST no longer needs it.
package lsmstore

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"lsmstore/internal/ikey"
	"lsmstore/internal/manifest"
	"lsmstore/internal/memtable"
	"lsmstore/internal/sstable"
	"lsmstore/internal/wal"
)

const (
	defaultSyncInterval = 100 * time.Millisecond
	defaultMemtableSize = 4 << 20
)

var (
	// ErrNotFound is returned by Get when the key does not exist or was deleted.
	ErrNotFound = errors.New("lsmstore: key not found")
	// ErrEmptyKey is returned when a key is nil or empty.
	ErrEmptyKey = errors.New("lsmstore: empty key")
	// ErrClosed is returned when the DB is used after Close.
	ErrClosed = errors.New("lsmstore: database is closed")
	// ErrLocked is returned by Open when the directory is already open, by this
	// process or another one.
	ErrLocked = errors.New("lsmstore: directory is in use")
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
	// MemtableSize is the approximate size at which the memtable is flushed to
	// a table. Zero means 4MB.
	MemtableSize int
}

// DB is an embedded key-value store. It is safe for concurrent use.
//
// Everything below is protected by mu. The flush goroutine releases mu while it
// writes a table, so the slow disk work never blocks readers or writers.
type DB struct {
	mu   sync.RWMutex
	cond *sync.Cond // on mu: signals "imm changed" and "closed"
	dir  string

	lock     *os.File         // holds the directory lock until Close
	manifest *manifest.Writer // used only by the flush goroutine once Open returns
	walOpts  wal.Options
	memLimit int

	mem    *memtable.Memtable
	wal    *wal.Writer
	logNum uint64 // number of the WAL that mem is logged in

	// imm is a full memtable waiting to be flushed. It is no longer written to.
	// Its log is kept until its table is complete.
	imm       *memtable.Memtable
	immLogNum uint64

	nextNum uint64            // the highest file number handed out so far
	tables  []*sstable.Reader // newest first
	lastSeq uint64            // sequence number of the most recent write

	closed    bool
	err       error // sticky: a background failure that stops all writes
	flushDone sync.WaitGroup
}

// Open opens the database stored in dir, creating the directory if needed. It
// returns ErrLocked if the directory is already open.
//
// Whatever the previous run left in the WAL is written to a new table, so the
// memtable starts out empty and new writes go to a fresh WAL. This also means
// a damaged WAL tail needs no truncating: the log is replayed up to the damage,
// flushed, and deleted, and nothing is ever appended behind the garbage.
//
// Recovery is ordered so that a failure or a crash at any point loses nothing:
// first everything is read and checked, then the result is recorded in a new
// MANIFEST, and only then are files deleted.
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
	// Lock before looking at any file: recovery deletes files, which must never
	// happen to a directory that someone else is using.
	lock, err := lockDir(dir)
	if err != nil {
		return nil, err
	}
	var (
		opened bool
		tables []*sstable.Reader // newest first
		mw     *manifest.Writer
	)
	defer func() {
		if !opened {
			closeReaders(tables)
			if mw != nil {
				mw.Close()
			}
			lock.Close()
		}
	}()

	state, exists, err := manifest.Load(dir)
	if err != nil {
		return nil, err
	}
	st, err := scanDir(dir)
	if err != nil {
		return nil, err
	}
	live, pending := planRecovery(state, exists, st)

	// Open every live table before changing anything. A missing or damaged one
	// is data loss that must be reported, with all files left for inspection.
	// The sequence number must continue after everything on disk, including
	// data that is no longer in any WAL.
	lastSeq := state.LastSeq
	for i := len(live) - 1; i >= 0; i-- {
		r, err := sstable.Open(filepath.Join(dir, tableName(live[i].Num)))
		if err != nil {
			return nil, err
		}
		tables = append(tables, r)
		lastSeq = max(lastSeq, r.MaxSeq())
	}

	// Replay the remaining logs, oldest first, into one memtable.
	mem, walSeq, count, err := replayLogs(dir, pending)
	if err != nil {
		return nil, err
	}
	lastSeq = max(lastSeq, walSeq)
	if count > 0 {
		// The new table takes the number of the newest log it came from.
		num := pending[len(pending)-1]
		if err := writeSSTable(dir, num, mem); err != nil {
			return nil, fmt.Errorf("lsmstore: flush recovered WAL: %w", err)
		}
		r, err := sstable.Open(filepath.Join(dir, tableName(num)))
		if err != nil {
			return nil, err
		}
		// Keep live ascending and tables descending by number.
		i, _ := slices.BinarySearchFunc(live, num, func(t manifest.Table, num uint64) int {
			return cmp.Compare(t.Num, num)
		})
		tables = slices.Insert(tables, len(live)-i, r)
		live = slices.Insert(live, i, manifest.Table{Num: num})
	}

	// The new log is numbered after every existing file, and never below LogNum:
	// that would mark it as already flushed.
	logNum := max(st.maxNum+1, state.LogNum)

	// Record the result. From here on the old logs are not needed.
	mw, err = manifest.Create(dir, manifest.State{Tables: live, LogNum: logNum, LastSeq: lastSeq})
	if err != nil {
		return nil, fmt.Errorf("lsmstore: write manifest: %w", err)
	}

	// Only now delete: unfinished tables, every old log (flushed earlier or just
	// now), and tables that the manifest does not list.
	obsolete := slices.Clone(st.tmps)
	for _, num := range st.logs {
		obsolete = append(obsolete, logName(num))
	}
	for _, num := range st.tables {
		if !slices.ContainsFunc(live, func(t manifest.Table) bool { return t.Num == num }) {
			obsolete = append(obsolete, tableName(num))
		}
	}
	if err := removeFiles(dir, obsolete...); err != nil {
		return nil, err
	}

	// New writes go to a new log.
	w, err := wal.Open(filepath.Join(dir, logName(logNum)), walOpts)
	if err != nil {
		return nil, err
	}
	db := &DB{
		dir:      dir,
		lock:     lock,
		manifest: mw,
		walOpts:  walOpts,
		memLimit: o.MemtableSize,
		mem:      memtable.New(),
		wal:      w,
		logNum:   logNum,
		nextNum:  logNum,
		tables:   tables,
		lastSeq:  lastSeq,
	}
	if db.memLimit <= 0 {
		db.memLimit = defaultMemtableSize
	}
	db.cond = sync.NewCond(&db.mu)
	db.flushDone.Add(1)
	go db.flushLoop()
	opened = true // the DB owns the files and the lock now
	return db, nil
}

// planRecovery decides which tables are part of the database and which logs
// still have to be replayed. Both results are in ascending order.
func planRecovery(state manifest.State, hasManifest bool, st dirState) (live []manifest.Table, pending []uint64) {
	if hasManifest {
		for _, num := range st.logs {
			if num >= state.LogNum {
				pending = append(pending, num)
			}
		}
		return slices.Clone(state.Tables), pending
	}
	// A new directory, or one written before there was a manifest: every table
	// belongs, and a log with a table of the same number was flushed.
	for _, num := range st.tables {
		live = append(live, manifest.Table{Num: num}) // level 0
	}
	for _, num := range st.logs {
		if _, flushed := slices.BinarySearch(st.tables, num); !flushed {
			pending = append(pending, num)
		}
	}
	return live, pending
}

// replayLogs replays the numbered logs in order into a new memtable. It returns
// the highest sequence number seen and how many entries were replayed. A damaged
// tail ends the replay of that log silently: it is an unfinished record.
func replayLogs(dir string, nums []uint64) (mem *memtable.Memtable, lastSeq uint64, count int, err error) {
	mem = memtable.New()
	for _, num := range nums {
		_, err := wal.Replay(filepath.Join(dir, logName(num)), func(e wal.Entry) error {
			mem.Put(e.Seq, e.Kind, e.Key, e.Value) // Put copies, so the replay buffer is safe to reuse
			lastSeq = max(lastSeq, e.Seq)
			count++
			return nil
		})
		if err != nil {
			return nil, 0, 0, fmt.Errorf("lsmstore: replay %s: %w", logName(num), err)
		}
	}
	return mem, lastSeq, count, nil
}

// removeFiles deletes the named files in dir. A file that is already gone is fine.
func removeFiles(dir string, names ...string) error {
	for _, name := range names {
		if err := os.Remove(filepath.Join(dir, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

func closeReaders(rs []*sstable.Reader) {
	for _, r := range rs {
		r.Close()
	}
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
	if db.err != nil {
		return db.err
	}
	if len(key) == 0 {
		return ErrEmptyKey
	}

	// Rotate before the write rather than after it, so a single value bigger
	// than the limit still goes into an (empty) memtable and the next write
	// moves it out.
	if db.mem.ApproximateSize() >= db.memLimit {
		if err := db.rotate(); err != nil {
			return err
		}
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

// rotate freezes the full memtable and starts a new memtable and WAL. The
// caller holds db.mu.
func (db *DB) rotate() error {
	// Only one memtable may wait for its flush. If the disk is slower than the
	// writers, they wait here instead of filling memory. Wait releases db.mu, so
	// the flush goroutine can finish.
	for db.imm != nil && !db.closed && db.err == nil {
		db.cond.Wait()
	}
	if db.closed {
		return ErrClosed
	}
	if db.err != nil {
		return db.err
	}

	// Open the new log first: if that fails, nothing has changed.
	newNum := db.nextNum + 1
	w, err := wal.Open(filepath.Join(db.dir, logName(newNum)), db.walOpts)
	if err != nil {
		return err
	}
	// Closing syncs the old log. If that fails we cannot tell what reached the
	// disk, so stop accepting writes.
	if err := db.wal.Close(); err != nil {
		w.Close()
		db.err = fmt.Errorf("lsmstore: close WAL: %w", err)
		return db.err
	}

	db.imm, db.immLogNum = db.mem, db.logNum
	db.mem = memtable.New()
	db.wal, db.logNum, db.nextNum = w, newNum, newNum
	db.cond.Broadcast() // wake the flush goroutine
	return nil
}

// flushLoop writes frozen memtables to tables until the DB is closed. It runs
// as one goroutine and holds db.mu whenever it is not doing disk I/O.
func (db *DB) flushLoop() {
	defer db.flushDone.Done()
	db.mu.Lock()
	defer db.mu.Unlock()

	for {
		for db.imm == nil && !db.closed {
			db.cond.Wait()
		}
		if db.imm == nil {
			return // closed, and nothing is left to flush
		}
		imm, num := db.imm, db.immLogNum
		// Once imm is flushed, the current log is the oldest one still needed.
		// It cannot change before then: the next rotation waits for imm.
		logNum := db.logNum

		// The slow part runs without the lock. imm is frozen, so reading it is safe.
		db.mu.Unlock()
		err := writeSSTable(db.dir, num, imm)
		var r *sstable.Reader
		if err == nil {
			r, err = sstable.Open(filepath.Join(db.dir, tableName(num)))
		}
		if err == nil {
			// The table must be recorded before its log is deleted: Open removes
			// tables that the manifest does not list.
			err = db.manifest.Append(manifest.Edit{
				Add:     []manifest.Table{{Num: num}},
				LogNum:  logNum,
				LastSeq: r.MaxSeq(),
			})
			if err != nil {
				r.Close()
			}
		}
		db.mu.Lock()

		if err != nil {
			// Keep imm so reads still see its data, and keep its log so a restart
			// can recover it. Writes now fail instead of piling up in memory.
			db.err = fmt.Errorf("lsmstore: flush: %w", err)
			db.cond.Broadcast()
			return
		}

		// One critical section: a reader sees the data in imm or in the table,
		// never in neither.
		db.tables = append([]*sstable.Reader{r}, db.tables...)
		db.imm = nil
		// The table is synced and recorded, so the log is no longer needed. If
		// the delete fails the log is harmless: its number is below LogNum.
		_ = removeFiles(db.dir, logName(num))
		db.cond.Broadcast() // a writer may be waiting for imm to become free
	}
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

	// Search from newest to oldest: the memtable, the frozen memtable, then the
	// tables. The first entry found for the key decides the answer, even when it
	// is a tombstone: older data may hold a value that the tombstone deleted.
	for _, m := range []*memtable.Memtable{db.mem, db.imm} {
		if m == nil {
			continue
		}
		if value, kind, ok := m.Get(key, db.lastSeq); ok {
			if kind == ikey.KindDelete {
				return nil, ErrNotFound
			}
			// The memtable owns this slice; hand the caller their own copy.
			return bytes.Clone(value), nil
		}
	}
	for _, t := range db.tables {
		value, kind, ok, err := t.Get(key, db.lastSeq)
		if err != nil {
			// Do not turn damaged data into "not found".
			return nil, fmt.Errorf("lsmstore: read table: %w", err)
		}
		if !ok {
			continue
		}
		if kind == ikey.KindDelete {
			return nil, ErrNotFound
		}
		return value, nil // the table already returned a private copy
	}
	return nil, ErrNotFound
}

// Close finishes any flush in progress, then closes the database. Writes that
// are waiting for a flush fail with ErrClosed. Calling Close again returns nil.
func (db *DB) Close() error {
	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		return nil
	}
	db.closed = true
	db.cond.Broadcast() // wake the flush goroutine and any waiting writer
	db.mu.Unlock()

	// Wait without holding the lock: the flush goroutine needs it to finish.
	db.flushDone.Wait()

	db.mu.Lock()
	defer db.mu.Unlock()
	err := db.wal.Close()
	for _, t := range db.tables {
		if cerr := t.Close(); err == nil {
			err = cerr
		}
	}
	if cerr := db.manifest.Close(); err == nil {
		err = cerr
	}
	// Last, so that nobody else can open the directory while files are in use.
	if cerr := db.lock.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = db.err // report a background failure that was never seen
	}
	return err
}
