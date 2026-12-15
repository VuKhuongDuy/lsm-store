// Compaction merges tables into the level below, keeping only the newest
// version of each key, so that disk usage and the number of tables a read has
// to look at stay bounded.
//
// It runs in one goroutine. The only other thing that changes the set of tables
// is a flush, which only adds to L0, so the levels below are stable while a
// compaction is running.

package lsmstore

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"lsmstore/internal/ikey"
	"lsmstore/internal/iterator"
	"lsmstore/internal/manifest"
	"lsmstore/internal/sstable"
)

const (
	l0Trigger = 4  // tables in L0 that start a compaction
	l0Stop    = 12 // tables in L0 at which writers wait

	defaultLevelBaseSize = 10 << 20 // size limit of L1
	levelMultiplier      = 10       // each further level is this much larger
	defaultTableFileSize = 2 << 20  // target size of a table written by compaction
)

// errAborted stops a compaction because the DB is closing. It is not a failure.
var errAborted = errors.New("lsmstore: compaction aborted")

// compaction describes one unit of work: the inputs of a level and of the level
// below it, and what else is needed to merge them.
type compaction struct {
	level int      // the inputs go to level+1
	upper []*table // from level, newest data
	lower []*table // the tables of level+1 that overlap upper
	v     levels   // the tables as they were when the work was picked
}

// compactionLevel returns the level that needs compacting most, or -1 if none
// does. The caller holds db.mu.
func (db *DB) compactionLevel() int {
	if db.noCompaction || db.paused {
		return -1
	}
	best, bestScore := -1, 0.0
	if n := len(db.levels[0]); n >= l0Trigger {
		best, bestScore = 0, float64(n)/l0Trigger
	}
	limit := db.levelBaseSize
	// The last level has nowhere to go.
	for level := 1; level < numLevels-1; level++ {
		var size int64
		for _, t := range db.levels[level] {
			size += t.FileSize()
		}
		if score := float64(size) / float64(limit); size > limit && score > bestScore {
			best, bestScore = level, score
		}
		limit *= levelMultiplier
	}
	return best
}

// compactLoop compacts until the DB is closed or something fails.
func (db *DB) compactLoop() {
	defer db.background.Done()
	db.mu.Lock()
	defer db.mu.Unlock()

	for {
		for !db.closed && db.err == nil && db.compactionLevel() < 0 {
			db.cond.Wait()
		}
		if db.closed || db.err != nil {
			return
		}
		level, v := db.compactionLevel(), db.levels.clone()
		db.compacting = true

		db.mu.Unlock()
		err := db.compact(level, v)
		db.mu.Lock()

		db.compacting = false
		if err != nil && !errors.Is(err, errAborted) && db.err == nil {
			// Carrying on with writes would pile tables up without limit.
			db.err = fmt.Errorf("lsmstore: compaction: %w", err)
		}
		db.cond.Broadcast() // writers may be waiting for room in L0
	}
}

// compact runs one compaction of the given level. It is called without db.mu.
func (db *DB) compact(level int, v levels) error {
	c, err := db.pick(level, v)
	if err != nil {
		return err
	}
	outputs, err := db.writeOutputs(c)
	if err != nil {
		return err
	}
	return db.install(c, outputs)
}

// pick chooses the input tables.
func (db *DB) pick(level int, v levels) (*compaction, error) {
	c := &compaction{level: level, v: v}
	if level == 0 {
		// L0 tables overlap, and newer data must never end up below older data,
		// so all of them are taken.
		c.upper = v[0]
	} else {
		// One table at a time, going round the key space.
		next := v[level][0]
		for _, t := range v[level] {
			smallest, err := t.smallestKey()
			if err != nil {
				return nil, err
			}
			if bytes.Compare(smallest, db.compactPtr[level]) > 0 {
				next = t
				break
			}
		}
		c.upper = []*table{next}
	}

	var first, last []byte
	for _, t := range c.upper {
		smallest, err := t.smallestKey()
		if err != nil {
			return nil, err
		}
		if first == nil || bytes.Compare(smallest, first) < 0 {
			first = smallest
		}
		if last == nil || bytes.Compare(t.Largest(), last) > 0 {
			last = t.Largest()
		}
	}
	for _, t := range v[level+1] {
		smallest, err := t.smallestKey()
		if err != nil {
			return nil, err
		}
		if bytes.Compare(t.Largest(), first) >= 0 && bytes.Compare(smallest, last) <= 0 {
			c.lower = append(c.lower, t)
		}
	}
	return c, nil
}

// heldBelow reports whether a level deeper than the output may hold key. If
// none does, a tombstone for it has nothing left to hide.
func (c *compaction) heldBelow(key []byte) (bool, error) {
	for level := c.level + 2; level < numLevels; level++ {
		t := c.v.find(level, key)
		if t == nil {
			continue
		}
		smallest, err := t.smallestKey()
		if err != nil {
			return false, err
		}
		if bytes.Compare(smallest, key) <= 0 {
			return true, nil
		}
	}
	return false, nil
}

// outputs writes the tables a compaction produces.
type outputs struct {
	db     *DB
	writer *sstable.Writer // the table being written, or nil
	num    uint64          // its number
	tables []*table        // the finished ones
}

func (o *outputs) tmpPath() string {
	return filepath.Join(o.db.dir, fmt.Sprintf("%06d%s", o.num, tmpSuffix))
}

func (o *outputs) add(key []byte, seq uint64, kind ikey.Kind, value []byte) error {
	if o.writer == nil {
		o.db.mu.Lock()
		o.db.nextNum++
		o.num = o.db.nextNum
		o.db.mu.Unlock()

		w, err := sstable.NewWriter(o.tmpPath())
		if err != nil {
			return err
		}
		o.writer = w
	}
	if err := o.writer.Add(key, seq, kind, value); err != nil {
		return err
	}
	if o.writer.Size() >= uint64(o.db.tableFileSize) {
		return o.finish()
	}
	return nil
}

// finish completes the table being written, if any.
func (o *outputs) finish() error {
	if o.writer == nil {
		return nil
	}
	if err := o.writer.Finish(); err != nil {
		return err
	}
	o.writer = nil
	path := filepath.Join(o.db.dir, tableName(o.num))
	if err := os.Rename(o.tmpPath(), path); err != nil {
		os.Remove(o.tmpPath())
		return err
	}
	t, err := openTable(o.db.dir, o.num)
	if err != nil {
		os.Remove(path)
		return err
	}
	o.tables = append(o.tables, t)
	return nil
}

// discard removes everything written so far. It is only safe before the
// manifest has been asked to list the tables.
func (o *outputs) discard() {
	if o.writer != nil {
		o.writer.Abort()
	}
	for _, t := range o.tables {
		t.release()
		// A leftover is removed by the next Open, as it is not in the manifest.
		_ = removeFiles(o.db.dir, tableName(t.num))
	}
}

// writeOutputs merges the inputs into new tables.
func (db *DB) writeOutputs(c *compaction) (tables []*table, err error) {
	out := &outputs{db: db}
	defer func() {
		if err != nil {
			out.discard()
		}
	}()

	var sources []iterator.Iterator
	for _, t := range c.upper {
		sources = append(sources, t.NewIterator())
	}
	for _, t := range c.lower {
		sources = append(sources, t.NewIterator())
	}
	merged := iterator.NewMerging(sources...)

	var last []byte
	for merged.Seek(nil, ^uint64(0)); merged.Valid(); merged.Next() {
		if db.closing.Load() {
			return nil, errAborted
		}
		key := merged.Key()
		if len(last) > 0 && bytes.Equal(key, last) {
			// An older version. Nobody needs it: open iterators keep reading
			// the input tables.
			continue
		}
		last = append(last[:0], key...)
		if merged.Kind() == ikey.KindDelete {
			held, err := c.heldBelow(key)
			if err != nil {
				return nil, err
			}
			if !held {
				continue
			}
		}
		if err := out.add(key, merged.Seq(), merged.Kind(), merged.Value()); err != nil {
			return nil, err
		}
	}
	// A source that failed must not be taken for one that ended: installing
	// the outputs would delete the data that was not read.
	if err := merged.Err(); err != nil {
		return nil, err
	}
	if err := out.finish(); err != nil {
		return nil, err
	}
	if err := syncDir(db.dir); err != nil {
		return nil, err
	}
	return out.tables, nil
}

// install records the new tables in place of the inputs, switches the DB over
// to them, and deletes the inputs.
func (db *DB) install(c *compaction, added []*table) error {
	inputs := append(append([]*table(nil), c.upper...), c.lower...)
	var edit manifest.Edit
	for _, t := range inputs {
		edit.Remove = append(edit.Remove, t.num)
	}
	for _, t := range added {
		edit.Add = append(edit.Add, manifest.Table{Num: t.num, Level: uint8(c.level + 1)})
	}
	if err := db.record(edit); err != nil {
		// The record may or may not be on disk. Keep every file: the next Open
		// reads the manifest and removes whichever set it does not list.
		for _, t := range added {
			t.release()
		}
		return err
	}

	// One critical section: a reader sees either the inputs or the outputs.
	db.mu.Lock()
	db.levels.remove(inputs)
	for _, t := range added {
		db.levels.add(c.level+1, t)
	}
	if c.level > 0 {
		db.compactPtr[c.level] = c.upper[0].Largest()
	}
	db.mu.Unlock()

	for _, t := range inputs {
		// If a delete fails the file is removed by the next Open.
		_ = removeFiles(db.dir, tableName(t.num))
		_ = t.release() // open iterators keep their own reference
	}
	return nil
}

// record appends one edit to the manifest, which the flush and compaction
// goroutines share.
func (db *DB) record(edit manifest.Edit) error {
	db.manifestMu.Lock()
	defer db.manifestMu.Unlock()
	return db.manifest.Append(edit)
}
