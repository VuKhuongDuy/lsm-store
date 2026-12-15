//go:build unix

package lsmstore

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

const (
	killEnvDir   = "LSM_KILL_DIR"
	killEnvStart = "LSM_KILL_START"
	killSeed     = 20261215
	killKeys     = 300
)

// killOpts makes the child flush and compact all the time: a 2KB memtable
// fills after about 20 writes, and the 8KB base size keeps pushing tables
// down. SyncInterval is enough, because killing a process loses nothing that
// reached the OS page cache; power failure is a different test.
func killOpts() *Options {
	return &Options{SyncPolicy: SyncInterval, MemtableSize: 2 << 10, levelBaseSize: 8 << 10, tableFileSize: 2 << 10}
}

// killOp is operation i of the workload. It depends only on i, so the child
// that runs it and the parent that checks it agree without talking.
func killOp(i int) (key, value string, del bool) {
	rng := rand.New(rand.NewPCG(killSeed, uint64(i)))
	key = fmt.Sprintf("key%03d", rng.IntN(killKeys))
	if rng.IntN(5) == 0 {
		return key, "", true
	}
	return key, fmt.Sprintf("v%d-", i) + strings.Repeat("x", 20+rng.IntN(180)), false
}

// runKillChild is the body of the child process. It applies operations
// start, start+1, ... forever and reports each one on stdout after it has
// returned, so every number the parent reads is a write the DB acknowledged.
func runKillChild(dir string, start int) {
	fail := func(format string, args ...any) {
		fmt.Fprintf(os.Stderr, "child: "+format+"\n", args...)
		os.Exit(2)
	}
	db, err := Open(dir, killOpts())
	if err != nil {
		fail("Open: %v", err)
	}
	go func() {
		io.Copy(io.Discard, os.Stdin) // the parent died: do not outlive it
		os.Exit(3)
	}()
	for i := start; ; i++ {
		key, value, del := killOp(i)
		if del {
			err = db.Delete([]byte(key))
		} else {
			err = db.Put([]byte(key), []byte(value))
		}
		if err != nil {
			fail("op %d: %v", i, err)
		}
		os.Stdout.WriteString(strconv.Itoa(i) + "\n")
	}
}

// killRound is what one child left behind.
type killRound struct {
	acked  int  // the last operation the child reported
	tmp    bool // a table was half written when the child died
	logs   int  // WAL files on disk: more than one means a flush was pending
	tables int
}

// runAndKill starts a child at operation start, lets it run for delay, then
// kills it with SIGKILL. The kill gives it no chance to flush, sync or close.
func runAndKill(t *testing.T, dir string, start int, delay time.Duration) killRound {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestKillProcess$")
	child.Env = append(os.Environ(), killEnvDir+"="+dir, killEnvStart+"="+strconv.Itoa(start))
	var stderr bytes.Buffer
	child.Stderr = &stderr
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

	acked := start - 1
	read := make(chan error, 1)
	go func() {
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			n, err := strconv.Atoi(sc.Text())
			if err != nil {
				read <- fmt.Errorf("bad line %q", sc.Text())
				return
			}
			acked = n
		}
		read <- sc.Err()
	}()

	time.Sleep(delay)
	if err := child.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	// Drain what the child managed to write before it died; Wait must not run
	// before the reads are done.
	if err := <-read; err != nil {
		t.Fatalf("reading the child: %v", err)
	}
	err = child.Wait()
	ws, ok := child.ProcessState.Sys().(syscall.WaitStatus)
	if err == nil || !ok || !ws.Signaled() || ws.Signal() != syscall.SIGKILL {
		t.Fatalf("the child ended on its own (%v) before the kill:\n%s", err, stderr.String())
	}

	// Look at the directory before anything recovers it.
	r := killRound{acked: acked}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		switch {
		case strings.HasSuffix(e.Name(), tmpSuffix):
			r.tmp = true
		case strings.HasSuffix(e.Name(), logSuffix):
			r.logs++
		case strings.HasSuffix(e.Name(), ".sst"):
			r.tables++
		}
	}
	return r
}

// verifyAfterKill checks the reopened DB against the model, which holds every
// operation the child acknowledged. The one operation after the last
// acknowledged one may or may not have happened: the child can die after
// Put returned and before it reported. Nothing else may differ.
func verifyAfterKill(t *testing.T, db *DB, model map[string]string, inflight int, ctx string) {
	t.Helper()
	pendKey, pendVal, pendDel := killOp(inflight)

	got := map[string]string{}
	var keys []string
	for i := 0; i < killKeys; i++ {
		k := fmt.Sprintf("key%03d", i)
		v, err := db.Get([]byte(k))
		if err == ErrNotFound {
			continue
		}
		if err != nil {
			t.Fatalf("%s: Get(%q): %v", ctx, k, err)
		}
		got[k] = string(v)
		keys = append(keys, k)
	}

	for i := 0; i < killKeys; i++ {
		k := fmt.Sprintf("key%03d", i)
		want, wantOK := model[k]
		have, haveOK := got[k]
		if want == have && wantOK == haveOK {
			continue
		}
		if k == pendKey && ((pendDel && !haveOK) || (!pendDel && haveOK && have == pendVal)) {
			continue // the unreported operation did happen
		}
		t.Fatalf("%s: %q = %q (present %v), want %q (present %v); operation %d was not acknowledged",
			ctx, k, have, haveOK, want, wantOK, inflight)
	}

	// A scan must tell the same story as Get.
	it, err := db.NewIterator(nil, nil)
	if err != nil {
		t.Fatalf("%s: NewIterator: %v", ctx, err)
	}
	defer it.Close()
	var scanned []string
	for it.Next() {
		k := string(it.Key())
		if v, ok := got[k]; !ok || v != string(it.Value()) {
			t.Fatalf("%s: scan returned %q = %q, Get disagrees (%q, %v)", ctx, k, it.Value(), v, ok)
		}
		scanned = append(scanned, k)
	}
	if err := it.Err(); err != nil {
		t.Fatalf("%s: scan: %v", ctx, err)
	}
	if !slices.Equal(scanned, keys) {
		t.Fatalf("%s: scan returned %d keys, Get found %d", ctx, len(scanned), len(keys))
	}
}

// The test binary runs itself as a child that writes as fast as it can, kills
// it with SIGKILL at a random moment, and reopens the same directory. This
// repeats on one directory, so each round starts from whatever the last kill
// left: a half-written table, a pending flush, a compaction without its
// manifest record. Everything the child acknowledged must still be there.
func TestKillProcess(t *testing.T) {
	if dir := os.Getenv(killEnvDir); dir != "" {
		start, err := strconv.Atoi(os.Getenv(killEnvStart))
		if err != nil {
			fmt.Fprintln(os.Stderr, "child: bad start:", err)
			os.Exit(2)
		}
		runKillChild(dir, start) // never returns
	}

	rounds := 40
	if testing.Short() {
		rounds = 6
	}
	t.Logf("seed = %d, %d rounds", killSeed, rounds)
	rng := rand.New(rand.NewPCG(killSeed, 1))
	dir := filepath.Join(t.TempDir(), "db")
	model := map[string]string{}
	next := 0 // the first operation no one has acknowledged yet

	var total, withTmp, withPendingFlush, beforeFirstAck int
	for round := 0; round < rounds; round++ {
		delay := time.Duration(10+rng.IntN(250)) * time.Millisecond
		r := runAndKill(t, dir, next, delay)
		ctx := fmt.Sprintf("round %d (acked up to %d, %d tables, %d logs, tmp %v)", round, r.acked, r.tables, r.logs, r.tmp)

		if r.acked < next {
			beforeFirstAck++
		}
		for ; next <= r.acked; next++ {
			key, value, del := killOp(next)
			if del {
				delete(model, key)
			} else {
				model[key] = value
			}
		}

		db, err := Open(dir, killOpts())
		if err != nil {
			t.Fatalf("%s: Open after the kill: %v", ctx, err)
		}
		t.Cleanup(func() { db.Close() }) // a failed check must not leave the DB writing
		verifyAfterKill(t, db, model, next, ctx)
		checkLevels(t, db, dir, ctx)
		if err := db.Close(); err != nil {
			t.Fatalf("%s: Close: %v", ctx, err)
		}

		total = next
		if r.tmp {
			withTmp++
		}
		if r.logs > 1 {
			withPendingFlush++
		}
	}
	t.Logf("%d operations acknowledged; kills that left a half-written table: %d, a pending flush: %d, before any write: %d",
		total, withTmp, withPendingFlush, beforeFirstAck)
}
