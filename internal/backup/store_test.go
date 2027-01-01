package backup

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestFileStoreRoundTrip(t *testing.T) {
	ctx := context.Background()
	s, err := OpenStore(ctx, "file://"+t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	for _, k := range []string{"a/2", "a/1", "b/1"} {
		if err := s.Put(ctx, k, bytes.NewReader([]byte("hello "+k))); err != nil {
			t.Fatal(err)
		}
	}

	rc, err := s.Get(ctx, "a/1")
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(rc)
	rc.Close()
	if string(got) != "hello a/1" {
		t.Fatalf("Get = %q", got)
	}

	rc, err = s.GetRange(ctx, "a/1", 2, 3)
	if err != nil {
		t.Fatal(err)
	}
	got, _ = io.ReadAll(rc)
	rc.Close()
	if string(got) != "llo" {
		t.Fatalf("GetRange = %q", got)
	}

	infos, err := s.List(ctx, "a/")
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for _, i := range infos {
		keys = append(keys, i.Key)
		if i.Size != int64(len("hello "+i.Key)) {
			t.Fatalf("size of %s = %d", i.Key, i.Size)
		}
	}
	if !slices.Equal(keys, []string{"a/1", "a/2"}) {
		t.Fatalf("List = %v", keys)
	}

	if err := s.Delete(ctx, "a/1"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get(ctx, "a/1"); !errors.Is(err, ErrNotExist) {
		t.Fatalf("Get deleted: %v", err)
	}
	if _, err := s.GetRange(ctx, "a/1", 0, 1); !errors.Is(err, ErrNotExist) {
		t.Fatalf("GetRange deleted: %v", err)
	}

	if err := s.DeletePrefix(ctx, "a/"); err != nil {
		t.Fatal(err)
	}
	if err := s.DeletePrefix(ctx, "missing/"); err != nil {
		t.Fatalf("DeletePrefix missing: %v", err)
	}
	infos, err = s.List(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(infos) != 1 || infos[0].Key != "b/1" {
		t.Fatalf("List after DeletePrefix = %v", infos)
	}
}

// gateReader blocks its first Read until gate is closed and counts readers
// that reached it.
type gateReader struct {
	gate    chan struct{}
	reached *atomic.Int32
	done    bool
}

func (r *gateReader) Read(p []byte) (int, error) {
	if r.done {
		return 0, io.EOF
	}
	r.reached.Add(1)
	<-r.gate
	r.done = true
	return copy(p, "x"), nil
}

func TestPutConcurrencyIsBounded(t *testing.T) {
	ctx := context.Background()
	s, err := OpenStore(ctx, "file://"+t.TempDir(), 3)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	gate := make(chan struct{})
	var reached atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := s.Put(ctx, fmt.Sprintf("k/%d", i), &gateReader{gate: gate, reached: &reached}); err != nil {
				t.Error(err)
			}
		}()
	}
	waitFor(t, "puts to start", func() bool { return reached.Load() >= 3 })
	time.Sleep(50 * time.Millisecond)
	if n := reached.Load(); n != 3 {
		t.Fatalf("%d Puts in flight, want 3", n)
	}

	// A Put waiting for a slot gives up when its context ends.
	cctx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if err := s.Put(cctx, "k/late", strings.NewReader("x")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiting Put err = %v", err)
	}

	close(gate)
	wg.Wait()
	objs, err := s.List(ctx, "k/")
	if err != nil || len(objs) != 8 {
		t.Fatalf("stored %d objects, %v", len(objs), err)
	}
}

func TestListDirs(t *testing.T) {
	ctx := context.Background()
	s, err := OpenStore(ctx, "file://"+t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for _, k := range []string{"dbs/a/manifest.json", "dbs/a/ltx/0/x", "dbs/ab/manifest.json", "dbs/b/ltx/0/y", "dbs/loose"} {
		if err := s.Put(ctx, k, strings.NewReader("x")); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.ListDirs(ctx, "dbs/")
	if err != nil || !slices.Equal(got, []string{"a", "ab", "b"}) {
		t.Fatalf("ListDirs = %v, %v", got, err)
	}
	if got, err := s.ListDirs(ctx, "none/"); err != nil || len(got) != 0 {
		t.Fatalf("ListDirs of a missing prefix = %v, %v", got, err)
	}
}

func TestOpenStoreDefaultLimit(t *testing.T) {
	ctx := context.Background()
	s, err := OpenStore(ctx, "file://"+t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	gate := make(chan struct{})
	var reached atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < DefaultMaxConcurrentPuts+1; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := s.Put(ctx, fmt.Sprintf("k/%d", i), &gateReader{gate: gate, reached: &reached}); err != nil {
				t.Error(err)
			}
		}()
	}
	waitFor(t, "puts to start", func() bool { return reached.Load() >= int32(DefaultMaxConcurrentPuts) })
	time.Sleep(50 * time.Millisecond)
	if n := reached.Load(); n != int32(DefaultMaxConcurrentPuts) {
		t.Fatalf("%d Puts in flight, want %d", n, DefaultMaxConcurrentPuts)
	}
	if DefaultMaxConcurrentPuts != 64 {
		t.Fatalf("default = %d, want 64", DefaultMaxConcurrentPuts)
	}
	close(gate)
	wg.Wait()
}

func TestManifestPutUsesOwnLane(t *testing.T) {
	ctx := context.Background()
	s, err := OpenStore(ctx, "file://"+t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	gate := make(chan struct{})
	var reached atomic.Int32
	done := make(chan error, 1)
	go func() { done <- s.Put(ctx, "k/data", &gateReader{gate: gate, reached: &reached}) }()
	waitFor(t, "data put to start", func() bool { return reached.Load() == 1 })

	mctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := s.Put(mctx, ManifestKey("x"), strings.NewReader("m")); err != nil {
		t.Fatalf("manifest Put blocked behind data slot: %v", err)
	}
	close(gate)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestFileStorePutIfNotExist(t *testing.T) {
	ctx := context.Background()
	s, err := OpenStore(ctx, "file://"+t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if err := s.PutIfNotExist(ctx, "a/1", strings.NewReader("first")); err != nil {
		t.Fatal(err)
	}
	if err := s.PutIfNotExist(ctx, "a/1", strings.NewReader("second")); !errors.Is(err, ErrExists) {
		t.Fatalf("second PutIfNotExist: %v, want ErrExists", err)
	}
	rc, err := s.Get(ctx, "a/1")
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(rc)
	rc.Close()
	if string(got) != "first" {
		t.Fatalf("Get = %q, want the first body", got)
	}
}
