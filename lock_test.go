package lsmstore

import (
	"bufio"
	"context"
	"errors"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// snapshotDir returns the name and content of every file in dir, including the
// ones listFiles hides.
func snapshotDir(t *testing.T, dir string) map[string]string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	files := map[string]string{}
	for _, e := range entries {
		data, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		files[e.Name()] = string(data)
	}
	return files
}

func TestSecondOpenIsRejected(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir, nil)
	mustPut(t, db, "k", "v")
	before := snapshotDir(t, dir)

	second, err := Open(dir, nil)
	if err == nil {
		second.Close()
		t.Fatal("a second Open of the same directory succeeded")
	}
	if !errors.Is(err, ErrLocked) {
		t.Fatalf("Open error = %v, want ErrLocked", err)
	}

	// The rejected Open must not have touched anything. In particular it must
	// not have recovered, and then deleted, the WAL the first DB is writing to.
	if after := snapshotDir(t, dir); !maps.Equal(before, after) {
		t.Fatalf("the rejected Open changed the directory:\nbefore %q\nafter  %q", before, after)
	}
	mustPut(t, db, "k2", "v2")
	mustGet(t, db, "k", "v")
	mustGet(t, db, "k2", "v2")
}

func TestCloseReleasesLock(t *testing.T) {
	dir := t.TempDir()
	mustClose(t, mustOpen(t, dir, nil))

	// The lock is on the open file, not the file's existence. The file stays:
	// deleting it would let two processes lock two different files.
	if _, err := os.Stat(filepath.Join(dir, "LOCK")); err != nil {
		t.Fatalf("LOCK file after Close: %v", err)
	}
	db := mustOpen(t, dir, nil)
	mustPut(t, db, "k", "v")
}

func TestFailedOpenReleasesLock(t *testing.T) {
	dir := t.TempDir()
	broken := filepath.Join(dir, tableName(1))
	writeFile(t, broken, []byte("this is not a table, but it is long enough to hold a footer"))

	// Twice: if the first failure kept the lock, the second attempt would
	// report ErrLocked and hide the real problem.
	for attempt := 1; attempt <= 2; attempt++ {
		db, err := Open(dir, nil)
		if err == nil {
			db.Close()
			t.Fatal("Open succeeded with a corrupt table")
		}
		if errors.Is(err, ErrLocked) {
			t.Fatalf("attempt %d: Open error = %v; the lock was not released", attempt, err)
		}
	}

	if err := os.Remove(broken); err != nil {
		t.Fatal(err)
	}
	mustOpen(t, dir, nil)
}

// The test binary runs itself as a second process that holds the lock, then
// kills it: the kernel must release the lock of a process that dies without
// calling Close.
func TestLockAcrossProcesses(t *testing.T) {
	const env = "LSM_LOCK_DIR"
	if dir := os.Getenv(env); dir != "" {
		// Child process.
		if _, err := Open(dir, nil); err != nil {
			t.Fatalf("child: Open: %v", err)
		}
		os.Stdout.WriteString("ready\n")
		io.Copy(io.Discard, os.Stdin) // wait to be killed
		return
	}

	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestLockAcrossProcesses$")
	child.Env = append(os.Environ(), env+"="+dir)
	stdin, err := child.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer stdin.Close()
	stdout, err := child.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { child.Process.Kill(); child.Wait() }()

	lines := bufio.NewScanner(stdout)
	for lines.Scan() && lines.Text() != "ready" {
	}
	if lines.Text() != "ready" {
		t.Fatal("the child process never got the lock")
	}

	db, err := Open(dir, nil)
	if err == nil {
		db.Close()
		t.Fatal("Open succeeded while another process holds the directory")
	}
	if !errors.Is(err, ErrLocked) {
		t.Fatalf("Open error = %v, want ErrLocked", err)
	}

	if err := child.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	child.Wait() // reports the kill; the error is expected
	mustOpen(t, dir, nil)
}
