package backup

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

// downloadCountStore counts versioned reads and the ones whose body was read.
type downloadCountStore struct {
	Store
	gets      atomic.Int32
	downloads atomic.Int32
}

func (s *downloadCountStore) GetVersioned(ctx context.Context, key string) (io.ReadCloser, string, error) {
	s.gets.Add(1)
	rc, v, err := s.Store.GetVersioned(ctx, key)
	if err != nil {
		return nil, "", err
	}
	return &countingBody{ReadCloser: rc, s: s}, v, nil
}

type countingBody struct {
	io.ReadCloser
	s       *downloadCountStore
	counted bool
}

func (b *countingBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if n > 0 && !b.counted {
		b.counted = true
		b.s.downloads.Add(1)
	}
	return n, err
}

type nodeUsageFix struct {
	t     *testing.T
	st    *downloadCountStore
	src   *meta.Store
	month string
}

func newNodeUsageFix(t *testing.T) *nodeUsageFix {
	t.Helper()
	st, err := OpenStore(context.Background(), "file://"+t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	src, err := meta.Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { src.Close() })
	for _, id := range []string{"x", "y"} {
		if err := src.CreateDatabase(context.Background(), meta.Database{ID: id, TenantID: "t", CreatedAt: time.UnixMilli(1000)}); err != nil {
			t.Fatal(err)
		}
	}
	return &nodeUsageFix{t: t, st: &downloadCountStore{Store: st}, src: src, month: "2026-12"}
}

// add counts rows read for id and uploads the meta database as node's backup.
func (f *nodeUsageFix) add(node, id string, rowsRead uint64) {
	f.t.Helper()
	ctx := context.Background()
	if err := f.src.ApplyUsage(ctx, []meta.UsageDelta{{DatabaseID: id, TenantID: "t", Month: f.month, RowsRead: rowsRead}}, time.UnixMilli(5000)); err != nil {
		f.t.Fatal(err)
	}
	snap := filepath.Join(f.t.TempDir(), "snap.db")
	if err := f.src.SnapshotTo(ctx, snap); err != nil {
		f.t.Fatal(err)
	}
	r, err := os.Open(snap)
	if err != nil {
		f.t.Fatal(err)
	}
	defer r.Close()
	if err := f.st.Store.Put(ctx, MetaKey(node), r); err != nil {
		f.t.Fatal(err)
	}
}

func wantRowsRead(t *testing.T, rows []meta.Usage, err error, want uint64) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].RowsRead != want || rows[0].Month != "2026-12" {
		t.Fatalf("rows %+v, want one with rows_read %d", rows, want)
	}
}

func TestNodeUsageCacheDownloadsOncePerVersion(t *testing.T) {
	f := newNodeUsageFix(t)
	ctx := context.Background()
	f.add("node-a", "x", 3)
	f.add("node-a", "y", 4)
	c := NewNodeUsageCache(f.st, t.TempDir())
	defer c.Close()

	rows, err := c.Usage(ctx, "node-a", "x")
	wantRowsRead(t, rows, err, 3)
	rows, err = c.Usage(ctx, "node-a", "y")
	wantRowsRead(t, rows, err, 4)
	if n := f.st.downloads.Load(); n != 1 {
		t.Fatalf("downloads %d for two databases of one node, want 1", n)
	}
	if n := f.st.gets.Load(); n != 2 {
		t.Fatalf("version checks %d, want one per call", n)
	}

	f.add("node-a", "x", 10)
	rows, err = c.Usage(ctx, "node-a", "x")
	wantRowsRead(t, rows, err, 13)
	if n := f.st.downloads.Load(); n != 2 {
		t.Fatalf("downloads %d after the backup changed, want 2", n)
	}
	if rows, err := c.Usage(ctx, "node-a", "none"); err != nil || len(rows) != 0 {
		t.Fatalf("unknown database: %+v, %v", rows, err)
	}
}

func TestNodeUsageCacheMissingBackup(t *testing.T) {
	f := newNodeUsageFix(t)
	c := NewNodeUsageCache(f.st, t.TempDir())
	defer c.Close()
	rows, err := c.Usage(context.Background(), "node-z", "x")
	if err != nil || len(rows) != 0 {
		t.Fatalf("missing backup: %+v, %v; want no rows, no error", rows, err)
	}
	// A backup uploaded later is found.
	f.add("node-z", "x", 2)
	rows, err = c.Usage(context.Background(), "node-z", "x")
	wantRowsRead(t, rows, err, 2)
}

func TestNodeUsageCacheSharesConcurrentDownload(t *testing.T) {
	f := newNodeUsageFix(t)
	f.add("node-a", "x", 3)
	c := NewNodeUsageCache(f.st, t.TempDir())
	defer c.Close()
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rows, err := c.Usage(context.Background(), "node-a", "x")
			if err != nil || len(rows) != 1 || rows[0].RowsRead != 3 {
				t.Errorf("rows %+v, %v", rows, err)
			}
		}()
	}
	wg.Wait()
	if n := f.st.downloads.Load(); n != 1 {
		t.Fatalf("downloads %d for concurrent calls, want 1", n)
	}
}

func TestNodeUsageCacheKeepsOneFilePerNode(t *testing.T) {
	f := newNodeUsageFix(t)
	ctx := context.Background()
	f.add("node-a", "x", 3)
	f.add("node-b", "x", 3)
	tmp := t.TempDir()
	c := NewNodeUsageCache(f.st, tmp)
	defer c.Close()
	for _, n := range []string{"node-a", "node-b", "node-a"} {
		if _, err := c.Usage(ctx, n, "x"); err != nil {
			t.Fatal(err)
		}
	}
	f.add("node-a", "x", 1)
	if _, err := c.Usage(ctx, "node-a", "x"); err != nil {
		t.Fatal(err)
	}
	if got := cacheFiles(t, tmp); len(got) != 2 {
		t.Fatalf("files %v, want one per node", got)
	}
}

// cacheFiles returns the files under the cache's directory in tmp.
func cacheFiles(t *testing.T, tmp string) []string {
	t.Helper()
	var out []string
	err := filepath.WalkDir(tmp, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			out = append(out, p)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestNodeUsageCacheEvictsIdleNodes(t *testing.T) {
	setVar(t, &nodeUsageIdle, 50*time.Millisecond)
	setVar(t, &nodeUsageSweepInterval, 10*time.Millisecond)
	f := newNodeUsageFix(t)
	ctx := context.Background()
	f.add("node-a", "x", 3)
	tmp := t.TempDir()
	c := NewNodeUsageCache(f.st, tmp)
	defer c.Close()
	if _, err := c.Usage(ctx, "node-a", "x"); err != nil {
		t.Fatal(err)
	}
	if got := cacheFiles(t, tmp); len(got) != 1 {
		t.Fatalf("files %v after first use", got)
	}
	waitFor(t, "idle node evicted", func() bool { return len(cacheFiles(t, tmp)) == 0 })
	rows, err := c.Usage(ctx, "node-a", "x")
	wantRowsRead(t, rows, err, 3)
	if n := f.st.downloads.Load(); n != 2 {
		t.Fatalf("downloads %d after eviction, want 2", n)
	}
}

func TestNodeUsageCacheClose(t *testing.T) {
	f := newNodeUsageFix(t)
	ctx := context.Background()
	f.add("node-a", "x", 3)
	tmp := t.TempDir()
	c := NewNodeUsageCache(f.st, tmp)
	if _, err := c.Usage(ctx, "node-a", "x"); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-c.done:
	default:
		t.Fatal("eviction goroutine still running after Close")
	}
	entries, err := os.ReadDir(tmp)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("temp dir after Close: %v", entries)
	}
	if _, err := c.Usage(ctx, "node-a", "x"); !errors.Is(err, ErrNodeUsageClosed) {
		t.Fatalf("Usage after Close: %v, want ErrNodeUsageClosed", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

// A call waiting for another node's refresh gives up when its context ends.
func TestNodeUsageCacheWaitHonorsContext(t *testing.T) {
	f := newNodeUsageFix(t)
	f.add("node-a", "x", 3)
	c := NewNodeUsageCache(f.st, t.TempDir())
	defer c.Close()
	e, err := c.entry("node-a")
	if err != nil {
		t.Fatal(err)
	}
	e.sem <- struct{}{}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := c.Usage(ctx, "node-a", "x"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Usage while busy: %v, want deadline exceeded", err)
	}
	<-e.sem
}
