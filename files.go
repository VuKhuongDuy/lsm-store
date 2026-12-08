package lsmstore

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"lsmstore/internal/memtable"
	"lsmstore/internal/sstable"
)

const (
	logSuffix   = ".log"
	tableSuffix = ".sst"
	tmpSuffix   = ".sst.tmp"
)

// logName returns the file name of the WAL with the given number.
func logName(num uint64) string { return fmt.Sprintf("%06d%s", num, logSuffix) }

// tableName returns the file name of the SSTable with the given number.
func tableName(num uint64) string { return fmt.Sprintf("%06d%s", num, tableSuffix) }

// dirState describes the files of a database directory.
type dirState struct {
	logs   []uint64 // WAL numbers, ascending
	tables []uint64 // SSTable numbers, ascending
	tmps   []string // names of unfinished table files
	maxNum uint64   // the largest number among logs and tables, 0 if none
}

// parseNum extracts N from a name of the form "<N><suffix>", where N is a
// non-empty run of digits.
func parseNum(name, suffix string) (uint64, bool) {
	digits, ok := strings.CutSuffix(name, suffix)
	if !ok || digits == "" {
		return 0, false
	}
	// ParseUint alone would also accept a sign or underscores.
	for _, c := range digits {
		if c < '0' || c > '9' {
			return 0, false
		}
	}
	num, err := strconv.ParseUint(digits, 10, 64)
	return num, err == nil
}

// scanDir lists the files that belong to the database. Anything else in the
// directory is ignored: it is not ours to touch.
func scanDir(dir string) (dirState, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return dirState{}, err
	}

	var st dirState
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if _, ok := parseNum(name, tmpSuffix); ok {
			st.tmps = append(st.tmps, name)
		} else if num, ok := parseNum(name, logSuffix); ok {
			st.logs = append(st.logs, num)
			st.maxNum = max(st.maxNum, num)
		} else if num, ok := parseNum(name, tableSuffix); ok {
			st.tables = append(st.tables, num)
			st.maxNum = max(st.maxNum, num)
		}
	}
	// Sort by number: as strings, "1000000" would come before "000002".
	slices.Sort(st.logs)
	slices.Sort(st.tables)
	return st, nil
}

// writeSSTable writes every entry of mem, all versions and tombstones
// included, to the table file with the given number.
//
// The data goes to a temporary file first and is renamed into place only when
// it is complete and synced. A crash therefore leaves either the whole table
// or a .tmp file, never a table that is only partly written.
func writeSSTable(dir string, num uint64, mem *memtable.Memtable) error {
	path := filepath.Join(dir, tableName(num))
	tmpPath := filepath.Join(dir, fmt.Sprintf("%06d%s", num, tmpSuffix))

	w, err := sstable.NewWriter(tmpPath)
	if err != nil {
		return err
	}
	defer w.Abort() // removes the temporary file unless Finish succeeded

	// The memtable iterates in ikey order, which is the order Add requires.
	it := mem.NewIterator()
	for it.SeekToFirst(); it.Valid(); it.Next() {
		if err := w.Add(it.Key(), it.Seq(), it.Kind(), it.Value()); err != nil {
			return err
		}
	}
	if err := w.Finish(); err != nil {
		return err
	}

	// Finish succeeded, so Abort will no longer clean up: do it here.
	if err := os.Rename(tmpPath, path); err != nil {
		os.Remove(tmpPath)
		return err
	}
	// The rename lives in the directory, which has to be synced as well.
	return syncDir(dir)
}

// syncDir fsyncs a directory so that renames and deletions in it are durable.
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
