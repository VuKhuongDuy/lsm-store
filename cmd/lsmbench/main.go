// Command lsmbench measures LSMStore with a few simple workloads.
//
//	go run ./cmd/lsmbench -n 1000000
//
// Every scenario checks what it reads, so a run is also a smoke test: a wrong
// value or a missing key is counted and makes the command exit with status 1.
package main

import (
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"lsmstore"
)

const (
	keyLen = 16
	// The files of a directory must hold still this long before the benchmark
	// calls compaction finished, and it gives up waiting after settleLimit.
	settleQuiet = time.Second
	settleLimit = 2 * time.Minute
)

type config struct {
	n         int // keys per scenario
	valueSize int
	threads   int // goroutines for the read scenarios
	syncN     int // writes for fillsync, which is slow on purpose
	seed      uint64
	pad       []byte // the part of every value that does not depend on the key
}

// result is what one scenario measured.
type result struct {
	name    string
	ops     int
	elapsed time.Duration
	lat     []time.Duration // per operation; empty for scan
	bytes   int64           // user data moved, for MB/s
	wrong   int             // reads that returned something unexpected
	note    string
}

func main() {
	var (
		cfg       config
		scenarios string
		dir       string
	)
	flag.IntVar(&cfg.n, "n", 1_000_000, "keys written or read per scenario")
	flag.IntVar(&cfg.valueSize, "value", 100, "value size in bytes (at least 8)")
	flag.IntVar(&cfg.threads, "threads", 1, "goroutines for readrandom and readmiss")
	flag.IntVar(&cfg.syncN, "syncn", 2000, "writes for fillsync")
	flag.Uint64Var(&cfg.seed, "seed", 1, "random seed")
	flag.StringVar(&scenarios, "scenarios", "fillseq,fillrandom,readrandom,readmiss,scan,fillsync",
		"comma separated: fillseq, fillrandom, readrandom, readmiss, scan, fillsync")
	flag.StringVar(&dir, "dir", "", "directory to work in (default: a new temporary one)")
	flag.Parse()
	if cfg.n < 1 || cfg.valueSize < 8 || cfg.threads < 1 || cfg.syncN < 1 {
		fmt.Fprintln(os.Stderr, "lsmbench: -n, -threads and -syncn must be positive and -value at least 8")
		os.Exit(2)
	}
	rng := rand.New(rand.NewPCG(cfg.seed, 1))
	cfg.pad = make([]byte, cfg.valueSize)
	for i := range cfg.pad {
		cfg.pad[i] = byte(rng.Uint32())
	}

	names := strings.Split(scenarios, ",")
	for _, name := range names {
		switch name {
		case "fillseq", "fillrandom", "readrandom", "readmiss", "scan", "fillsync":
		default:
			fmt.Fprintf(os.Stderr, "lsmbench: unknown scenario %q\n", name)
			os.Exit(2)
		}
	}

	if dir == "" {
		d, err := os.MkdirTemp("", "lsmbench")
		if err != nil {
			fatal(err)
		}
		defer os.RemoveAll(d)
		dir = d
	} else if err := os.MkdirAll(dir, 0o755); err != nil {
		fatal(err)
	}

	b := &bench{cfg: cfg, dir: dir}
	wrong := b.run(names)
	if wrong > 0 {
		fmt.Printf("\n%d operations returned a wrong result\n", wrong)
		os.Exit(1)
	}
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "lsmbench:", err)
	os.Exit(1)
}

type bench struct {
	cfg config
	dir string

	db    *lsmstore.DB // the database the read scenarios use
	dbDir string
	count int // sub-directories handed out so far
}

// run executes the scenarios in order and returns how many reads were wrong.
func (b *bench) run(names []string) (wrong int) {
	fmt.Printf("lsmbench: n=%d value=%dB threads=%d\n\n", b.cfg.n, b.cfg.valueSize, b.cfg.threads)
	fmt.Printf("%-11s %9s %8s %13s %9s %9s %9s %10s\n",
		"scenario", "ops", "time", "ops/s", "p50", "p99", "max", "MB/s")
	for _, name := range names {
		var r result
		switch name {
		case "fillseq":
			r = b.fill("fillseq", sequence(b.cfg.n))
		case "fillrandom":
			r = b.fill("fillrandom", permutation(b.cfg.n, b.cfg.seed))
		case "readrandom":
			b.needData()
			r = b.read("readrandom", false)
		case "readmiss":
			b.needData()
			r = b.read("readmiss", true)
		case "scan":
			b.needData()
			r = b.scan()
		case "fillsync":
			r = b.fillSync()
		}
		printResult(r)
		wrong += r.wrong
	}
	b.closeDB()
	return wrong
}

// open creates a fresh database in its own sub-directory.
func (b *bench) open(opts *lsmstore.Options) (*lsmstore.DB, string) {
	b.count++
	dir := filepath.Join(b.dir, fmt.Sprintf("db%d", b.count))
	db, err := lsmstore.Open(dir, opts)
	if err != nil {
		fatal(err)
	}
	return db, dir
}

// closeDB closes the shared database and deletes its files.
func (b *bench) closeDB() {
	if b.db == nil {
		return
	}
	if err := b.db.Close(); err != nil {
		fatal(err)
	}
	os.RemoveAll(b.dbDir)
	b.db = nil
}

// needData makes sure the shared database holds keys 0..n-1, loading it
// without a report if no fill scenario ran yet.
func (b *bench) needData() {
	if b.db != nil {
		return
	}
	fmt.Printf("%-11s (loading %d keys for the scenarios below)\n", "", b.cfg.n)
	b.fillQuiet(permutation(b.cfg.n, b.cfg.seed))
}

func (b *bench) fillQuiet(order []int) {
	b.closeDB()
	db, dir := b.open(&lsmstore.Options{SyncPolicy: lsmstore.SyncInterval})
	b.db, b.dbDir = db, dir
	buf := newBuffers(b.cfg)
	for _, i := range order {
		if err := db.Put(buf.key(i), buf.value(i)); err != nil {
			fatal(err)
		}
	}
	settle(dir)
}

// fill writes keys in the given order on a fresh database, then lets
// compaction catch up so the read scenarios see a settled tree.
func (b *bench) fill(name string, order []int) result {
	b.closeDB()
	db, dir := b.open(&lsmstore.Options{SyncPolicy: lsmstore.SyncInterval})
	b.db, b.dbDir = db, dir

	r := result{name: name, ops: len(order), lat: make([]time.Duration, 0, len(order))}
	buf := newBuffers(b.cfg)
	start := time.Now()
	for _, i := range order {
		k, v := buf.key(i), buf.value(i)
		t0 := time.Now()
		if err := db.Put(k, v); err != nil {
			fatal(err)
		}
		r.lat = append(r.lat, time.Since(t0))
		r.bytes += int64(len(k) + len(v))
	}
	r.elapsed = time.Since(start)

	waited := settle(dir)
	r.note = fmt.Sprintf("compaction settled %.1fs later; %s", waited.Seconds(), describeDir(dir, r.bytes))
	return r
}

// fillSync measures durable writes: every Put waits for an fsync.
func (b *bench) fillSync() result {
	db, dir := b.open(&lsmstore.Options{SyncPolicy: lsmstore.SyncAlways})
	defer func() {
		if err := db.Close(); err != nil {
			fatal(err)
		}
		os.RemoveAll(dir)
	}()
	order := permutation(b.cfg.syncN, b.cfg.seed)
	r := result{name: "fillsync", ops: len(order), lat: make([]time.Duration, 0, len(order))}
	buf := newBuffers(b.cfg)
	start := time.Now()
	for _, i := range order {
		k, v := buf.key(i), buf.value(i)
		t0 := time.Now()
		if err := db.Put(k, v); err != nil {
			fatal(err)
		}
		r.lat = append(r.lat, time.Since(t0))
		r.bytes += int64(len(k) + len(v))
	}
	r.elapsed = time.Since(start)
	return r
}

// read does n random Gets spread over the configured goroutines. With miss
// set every key is absent, but sorts inside the stored range, so only the
// bloom filters can spare a table read.
func (b *bench) read(name string, miss bool) result {
	r := result{name: name, ops: b.cfg.n}
	per := b.cfg.n / b.cfg.threads
	r.ops = per * b.cfg.threads

	lats := make([][]time.Duration, b.cfg.threads)
	wrongs := make([]int, b.cfg.threads)
	bytes := make([]int64, b.cfg.threads)
	var wg sync.WaitGroup
	start := time.Now()
	for w := 0; w < b.cfg.threads; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(b.cfg.seed, uint64(100+w)))
			buf := newBuffers(b.cfg)
			lat := make([]time.Duration, 0, per)
			for op := 0; op < per; op++ {
				i := rng.IntN(b.cfg.n)
				var k []byte
				if miss {
					k = append(buf.key(i), 'm')
				} else {
					k = buf.key(i)
				}
				t0 := time.Now()
				v, err := b.db.Get(k)
				lat = append(lat, time.Since(t0))
				switch {
				case miss && !errors.Is(err, lsmstore.ErrNotFound):
					wrongs[w]++
				case !miss && (err != nil || !buf.matches(v, i)):
					wrongs[w]++
				}
				bytes[w] += int64(len(v))
			}
			lats[w] = lat
		}()
	}
	wg.Wait()
	r.elapsed = time.Since(start)
	for w := range lats {
		r.lat = append(r.lat, lats[w]...)
		r.wrong += wrongs[w]
		r.bytes += bytes[w]
	}
	return r
}

// scan reads the whole database in key order with one iterator.
func (b *bench) scan() result {
	r := result{name: "scan"}
	start := time.Now()
	it, err := b.db.NewIterator(nil, nil)
	if err != nil {
		fatal(err)
	}
	var previous []byte
	for it.Next() {
		k := it.Key()
		if previous != nil && string(previous) >= string(k) {
			r.wrong++
		}
		previous = k
		r.ops++
		r.bytes += int64(len(k) + len(it.Value()))
	}
	if err := it.Close(); err != nil {
		fatal(err)
	}
	r.elapsed = time.Since(start)
	if r.ops != b.cfg.n {
		r.wrong += abs(r.ops - b.cfg.n)
	}
	return r
}

func abs(n int) int {
	if n < 0 {
		return -n
	}
	return n
}

// buffers builds keys and values without allocating for every operation.
type buffers struct {
	cfg  config
	kbuf []byte
	vbuf []byte
}

func newBuffers(cfg config) *buffers {
	return &buffers{cfg: cfg, kbuf: make([]byte, keyLen, keyLen+1), vbuf: make([]byte, cfg.valueSize)}
}

// key is the zero padded decimal number i. The slice is reused by the next call.
func (b *buffers) key(i int) []byte {
	b.kbuf = b.kbuf[:keyLen]
	for p := keyLen - 1; p >= 0; p-- {
		b.kbuf[p] = byte('0' + i%10)
		i /= 10
	}
	return b.kbuf
}

// value starts with i, so a read can tell it got the value of the right key.
func (b *buffers) value(i int) []byte {
	copy(b.vbuf, b.cfg.pad)
	binary.LittleEndian.PutUint64(b.vbuf, uint64(i))
	return b.vbuf
}

func (b *buffers) matches(v []byte, i int) bool {
	return len(v) == b.cfg.valueSize && binary.LittleEndian.Uint64(v) == uint64(i)
}

func sequence(n int) []int {
	s := make([]int, n)
	for i := range s {
		s[i] = i
	}
	return s
}

// permutation holds every number below n once, in random order, so a random
// fill writes exactly the keys the read scenarios expect.
func permutation(n int, seed uint64) []int {
	s := sequence(n)
	rng := rand.New(rand.NewPCG(seed, 2))
	rng.Shuffle(n, func(i, j int) { s[i], s[j] = s[j], s[i] })
	return s
}

// settle waits until the set of files in dir has stopped changing, which is
// how a run from outside sees that flushing and compaction caught up. It is a
// heuristic: the library has no call that waits for compaction.
func settle(dir string) time.Duration {
	start := time.Now()
	last := listing(dir)
	changed := time.Now()
	for time.Since(start) < settleLimit {
		time.Sleep(100 * time.Millisecond)
		if now := listing(dir); !slices.Equal(now, last) {
			last, changed = now, time.Now()
		} else if time.Since(changed) >= settleQuiet {
			break
		}
	}
	return changed.Sub(start)
}

func listing(dir string) []string {
	entries, err := os.ReadDir(dir)
	if err != nil {
		fatal(err)
	}
	names := make([]string, len(entries))
	for i, e := range entries {
		names[i] = e.Name()
	}
	return names
}

// describeDir summarises what the database left on disk.
func describeDir(dir string, userBytes int64) string {
	var size int64
	var tables int
	for _, name := range listing(dir) {
		info, err := os.Stat(filepath.Join(dir, name))
		if err != nil {
			continue
		}
		size += info.Size()
		if strings.HasSuffix(name, ".sst") {
			tables++
		}
	}
	return fmt.Sprintf("%d tables, %.0f MB on disk for %.0f MB of data (%.2fx)",
		tables, mb(size), mb(userBytes), float64(size)/float64(userBytes))
}

func mb(n int64) float64 { return float64(n) / (1 << 20) }

func printResult(r result) {
	rate := float64(r.ops) / r.elapsed.Seconds()
	p50, p99, max := "-", "-", "-"
	if len(r.lat) > 0 {
		slices.Sort(r.lat)
		p50 = r.lat[len(r.lat)/2].Round(100 * time.Nanosecond).String()
		p99 = r.lat[len(r.lat)*99/100].Round(100 * time.Nanosecond).String()
		max = r.lat[len(r.lat)-1].Round(time.Microsecond).String()
	}
	fmt.Printf("%-11s %9d %7.2fs %13s %9s %9s %9s %10.1f\n",
		r.name, r.ops, r.elapsed.Seconds(), commas(int64(rate)), p50, p99, max,
		mb(r.bytes)/r.elapsed.Seconds())
	if r.note != "" {
		fmt.Printf("%-11s %s\n", "", r.note)
	}
	if r.wrong > 0 {
		fmt.Printf("%-11s %d WRONG RESULTS\n", "", r.wrong)
	}
}

func commas(n int64) string {
	s := fmt.Sprint(n)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}
