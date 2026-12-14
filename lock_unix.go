//go:build unix

package lsmstore

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

const lockName = "LOCK"

// lockDir takes an exclusive lock on the database directory, failing at once
// with ErrLocked if someone else holds it. Closing the returned file releases
// the lock, and so does the death of the process.
//
// The lock belongs to the open file, not to the file's existence, so a LOCK file
// left behind by a crash blocks nothing. It is never deleted: a process that
// still had the old file open and one that created a new file could then both
// hold "the" lock.
func lockDir(dir string) (*os.File, error) {
	f, err := os.OpenFile(filepath.Join(dir, lockName), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, ErrLocked
		}
		return nil, fmt.Errorf("lsmstore: lock %s: %w", dir, err)
	}
	return f, nil
}
