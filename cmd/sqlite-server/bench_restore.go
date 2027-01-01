package main

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"flag"
	"fmt"
	"io"
	"math"
	mathrand "math/rand/v2"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/backup"
	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/engine/capi"
)

const (
	benchRowBytes   = 200
	benchRowsPerSQL = 100
	benchStmtsPerTx = 500
)

// benchRestoreCmd runs benchRestore with interrupt handling.
func benchRestoreCmd(args []string) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return benchRestore(ctx, args, os.Stdout)
}

// benchRestore measures cold-start restore times against a backup bucket.
// For each size it builds a database, backs it up under a temporary bench/
// prefix, restores it --runs times and prints the timings. The prefix is
// deleted on every exit path.
func benchRestore(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("bench-restore", flag.ContinueOnError)
	url := fs.String("backup-url", "", "backup bucket URL (required)")
	sizes := fs.String("sizes", "64MiB,256MiB,1GiB", "comma-separated database sizes (KiB, MiB, GiB suffixes)")
	runs := fs.Int("runs", 5, "restores per size")
	conc := fs.Int("concurrency", 8, "range requests in flight (the --restore-download-concurrency value to test)")
	engineName := fs.String("engine", "sqlite", `engine profile: "sqlite" or "turso"`)
	engineLib := fs.String("engine-lib", "", "path of the engine library (default lib/<os>_<arch>/ for the engine)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("bench-restore: unexpected argument %q", fs.Arg(0))
	}
	if *url == "" {
		return fmt.Errorf("bench-restore: --backup-url is required")
	}
	if *runs < 1 {
		return fmt.Errorf("bench-restore: --runs must be at least 1, got %d", *runs)
	}
	if *conc < 1 {
		return fmt.Errorf("bench-restore: --concurrency must be at least 1, got %d", *conc)
	}
	var specs []benchSize
	for _, tok := range strings.Split(*sizes, ",") {
		tok = strings.TrimSpace(tok)
		n, err := parseSize(tok)
		if err != nil {
			return fmt.Errorf("bench-restore: --sizes: %w", err)
		}
		specs = append(specs, benchSize{label: tok, bytes: n})
	}
	var profile capi.Profile
	switch *engineName {
	case "sqlite":
		profile = capi.ProfileSQLite
	case "turso":
		profile = capi.ProfileTurso
	default:
		return fmt.Errorf("bench-restore: --engine must be sqlite or turso, got %q", *engineName)
	}
	if *engineLib == "" {
		*engineLib = capi.DefaultLibPath(profile)
	}
	lib, err := capi.Load(*engineLib, profile)
	if err != nil {
		return fmt.Errorf("bench-restore: load engine library %w", err)
	}
	st, err := backup.OpenStore(ctx, *url, 0)
	if err != nil {
		return fmt.Errorf("bench-restore: %w", err)
	}
	defer st.Close()
	return runBench(ctx, st, capi.New(lib), specs, *runs, *conc, out)
}

type benchSize struct {
	label string
	bytes int64
}

// parseSize parses a positive byte count with an optional KiB, MiB or GiB
// suffix.
func parseSize(s string) (int64, error) {
	mult := int64(1)
	for suffix, m := range map[string]int64{"KiB": 1 << 10, "MiB": 1 << 20, "GiB": 1 << 30} {
		if strings.HasSuffix(s, suffix) {
			s, mult = strings.TrimSuffix(s, suffix), m
			break
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n <= 0 || n > math.MaxInt64/mult {
		return 0, fmt.Errorf("invalid size %q (want a positive integer with an optional KiB, MiB or GiB suffix)", s)
	}
	return n * mult, nil
}

// runBench does the work of benchRestore on an open store and engine.
func runBench(ctx context.Context, root backup.Store, eng engine.Engine, specs []benchSize, runs, conc int, out io.Writer) error {
	var rnd [8]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		return err
	}
	prefix := fmt.Sprintf("bench/%x/", rnd)
	// The context may be cancelled; the cleanup must still run.
	defer func() {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Minute)
		defer cancel()
		if err := root.DeletePrefix(cctx, prefix); err != nil {
			fmt.Fprintf(os.Stderr, "bench-restore: delete %s: %v\n", prefix, err)
		}
	}()
	st := prefixStore{Store: root, prefix: prefix}

	work, err := os.MkdirTemp("", "sqlite-server-bench-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(work)

	fmt.Fprintf(out, "%-8s %-9s %-9s %-9s %-9s %-9s %-9s %s\n", "size", "p50", "p99", "max", "download", "verify", "swap", "first-query")
	for i, sp := range specs {
		id := fmt.Sprintf("size%d", i)
		if err := benchOne(ctx, st, eng, work, id, sp, runs, conc, out); err != nil {
			return fmt.Errorf("bench-restore: %s: %w", sp.label, err)
		}
	}
	return nil
}

func benchOne(ctx context.Context, st backup.Store, eng engine.Engine, work, id string, sp benchSize, runs, conc int, out io.Writer) error {
	src := filepath.Join(work, id+".db")
	if err := buildBenchDB(ctx, eng, src, sp.bytes); err != nil {
		return fmt.Errorf("build database: %w", err)
	}
	err := backup.PutSnapshotFile(ctx, st, id, src)
	os.Remove(src)
	if err != nil {
		return err
	}
	var total []time.Duration
	phases := map[string][]time.Duration{}
	for r := 0; r < runs; r++ {
		dataDir := filepath.Join(work, fmt.Sprintf("restore-%s-%d", id, r))
		d, err := benchRestoreOnce(ctx, st, eng, dataDir, id, conc, phases)
		os.RemoveAll(dataDir)
		if err != nil {
			return err
		}
		total = append(total, d)
	}
	fmt.Fprintf(out, "%-8s %-9s %-9s %-9s %-9s %-9s %-9s %s\n", sp.label,
		fmtDur(percentile(total, 0.5)), fmtDur(percentile(total, 0.99)), fmtDur(percentile(total, 1)),
		fmtDur(percentile(phases["download"], 0.5)), fmtDur(percentile(phases["verify"], 0.5)),
		fmtDur(percentile(phases["swap"], 0.5)), fmtDur(percentile(phases["query"], 0.5)))
	return nil
}

// benchRestoreOnce times one cold start: the restore, opening the database
// and a first query. Phase durations are appended to phases.
func benchRestoreOnce(ctx context.Context, st backup.Store, eng engine.Engine, dataDir, id string, conc int, phases map[string][]time.Duration) (time.Duration, error) {
	start := time.Now()
	_, err := backup.RestoreDBWith(ctx, st, eng, dataDir, id, nil, backup.RestoreOptions{
		SkipIntegrityCheck: true,
		Concurrency:        conc,
		OnPhase:            func(p string, d time.Duration) { phases[p] = append(phases[p], d) },
	})
	if err != nil {
		return 0, fmt.Errorf("restore: %w", err)
	}
	qstart := time.Now()
	db, err := eng.Open(filepath.Join(dataDir, "dbs", id, "data.db"), engine.OpenOptions{})
	if err != nil {
		return 0, fmt.Errorf("open restored database: %w", err)
	}
	defer db.Close()
	c, err := db.Connect()
	if err != nil {
		return 0, err
	}
	defer c.Close()
	var sink countSink
	if _, err := c.Execute(ctx, engine.Stmt{SQL: "SELECT count(*) FROM t", WantRows: true}, &sink); err != nil {
		return 0, fmt.Errorf("first query: %w", err)
	}
	if !sink.got || sink.n == 0 {
		return 0, fmt.Errorf("first query: restored table is empty")
	}
	end := time.Now()
	phases["query"] = append(phases["query"], end.Sub(qstart))
	return end.Sub(start), nil
}

type countSink struct {
	n   int64
	got bool
}

func (s *countSink) Begin([]engine.Col) error { return nil }
func (s *countSink) Row(r []engine.Value) error {
	s.n, s.got = r[0].Int, true
	return nil
}

// buildBenchDB writes a database of at least size bytes at path: a table of
// random 200-byte rows with an index on a random column. The random source
// is seeded, so runs build the same data; random bytes do not compress.
func buildBenchDB(ctx context.Context, eng engine.Engine, path string, size int64) error {
	db, err := eng.Open(path, engine.OpenOptions{ManualCheckpoint: true})
	if err != nil {
		return err
	}
	defer db.Close()
	c, err := db.Connect()
	if err != nil {
		return err
	}
	defer c.Close()
	run := func(sql string, args ...engine.Value) error {
		_, err := c.Execute(ctx, engine.Stmt{SQL: sql, Args: args}, nil)
		return err
	}
	for _, s := range []string{
		"CREATE TABLE t (id INTEGER PRIMARY KEY, k INTEGER NOT NULL, v BLOB NOT NULL)",
		"CREATE INDEX t_k ON t (k)",
	} {
		if err := run(s); err != nil {
			return err
		}
	}
	rng := mathrand.New(mathrand.NewPCG(1, 2))
	ins := "INSERT INTO t (k, v) VALUES " + strings.TrimSuffix(strings.Repeat("(?, ?),", benchRowsPerSQL), ",")
	args := make([]engine.Value, 0, 2*benchRowsPerSQL)
	for {
		if err := run("BEGIN"); err != nil {
			return err
		}
		for i := 0; i < benchStmtsPerTx; i++ {
			args = args[:0]
			for j := 0; j < benchRowsPerSQL; j++ {
				blob := make([]byte, benchRowBytes)
				for o := 0; o < benchRowBytes; o += 8 {
					binary.LittleEndian.PutUint64(blob[o:], rng.Uint64())
				}
				args = append(args, engine.Value{Kind: engine.KindInt, Int: rng.Int64()}, engine.Value{Kind: engine.KindBlob, Blob: blob})
			}
			if err := run(ins, args...); err != nil {
				return err
			}
		}
		if err := run("COMMIT"); err != nil {
			return err
		}
		if err := run("PRAGMA wal_checkpoint(TRUNCATE)"); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		fi, err := os.Stat(path)
		if err != nil {
			return err
		}
		if fi.Size() >= size {
			return nil
		}
	}
}

// percentile returns the nearest-rank percentile q (0..1) of ds.
func percentile(ds []time.Duration, q float64) time.Duration {
	if len(ds) == 0 {
		return 0
	}
	s := append([]time.Duration(nil), ds...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	rank := int(math.Ceil(q*float64(len(s)))) - 1
	return s[max(rank, 0)]
}

func fmtDur(d time.Duration) string { return fmt.Sprintf("%.3fs", d.Seconds()) }

// prefixStore stores every key under prefix, so the restore code, which
// reads dbs/<id>/..., reads the benchmark's objects.
type prefixStore struct {
	backup.Store
	prefix string
}

func (p prefixStore) Put(ctx context.Context, key string, r io.Reader) error {
	return p.Store.Put(ctx, p.prefix+key, r)
}

func (p prefixStore) PutIfNotExist(ctx context.Context, key string, r io.Reader) error {
	return p.Store.PutIfNotExist(ctx, p.prefix+key, r)
}

func (p prefixStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	return p.Store.Get(ctx, p.prefix+key)
}

func (p prefixStore) GetVersioned(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return p.Store.GetVersioned(ctx, p.prefix+key)
}

func (p prefixStore) PutIfVersion(ctx context.Context, key string, r io.Reader, version string) error {
	return p.Store.PutIfVersion(ctx, p.prefix+key, r, version)
}

func (p prefixStore) GetRange(ctx context.Context, key string, off, n int64) (io.ReadCloser, error) {
	return p.Store.GetRange(ctx, p.prefix+key, off, n)
}

func (p prefixStore) List(ctx context.Context, prefix string) ([]backup.ObjectInfo, error) {
	objs, err := p.Store.List(ctx, p.prefix+prefix)
	for i := range objs {
		objs[i].Key = strings.TrimPrefix(objs[i].Key, p.prefix)
	}
	return objs, err
}

func (p prefixStore) ListDirs(ctx context.Context, prefix string) ([]string, error) {
	return p.Store.ListDirs(ctx, p.prefix+prefix)
}

func (p prefixStore) Delete(ctx context.Context, key string) error {
	return p.Store.Delete(ctx, p.prefix+key)
}

func (p prefixStore) DeletePrefix(ctx context.Context, prefix string) error {
	return p.Store.DeletePrefix(ctx, p.prefix+prefix)
}

// Close leaves the underlying store open; its owner closes it.
func (p prefixStore) Close() error { return nil }
