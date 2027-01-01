package metering

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

func writeDBFile(t *testing.T, dir, id, name string, n int) {
	t.Helper()
	d := filepath.Join(dir, "dbs", id)
	if err := os.MkdirAll(d, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(d, name), make([]byte, n), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestDatabaseSizeIncludesWAL(t *testing.T) {
	dir := t.TempDir()
	writeDBFile(t, dir, "a", "data.db", 100)
	writeDBFile(t, dir, "a", "data.db-wal", 50)
	writeDBFile(t, dir, "a", "data.db-shm", 30)
	got, err := DatabaseSize(dir, "a")
	if err != nil || got != 150 {
		t.Fatalf("got %d, %v", got, err)
	}
}

func TestDatabaseSizeMissingIsZero(t *testing.T) {
	got, err := DatabaseSize(t.TempDir(), "a")
	if err != nil || got != 0 {
		t.Fatalf("got %d, %v", got, err)
	}
}

func TestDatabaseSizeRejectsInvalidID(t *testing.T) {
	if _, err := DatabaseSize(t.TempDir(), "../x"); err == nil {
		t.Fatal("want error")
	}
}

func TestSampleOneUpdatesStoreAndMarksPending(t *testing.T) {
	e := newEnv(t, nil)
	e.mkDB(t, "a", "t1", 0, 0)
	dir := t.TempDir()
	writeDBFile(t, dir, "a", "data.db", 4096)
	ctx := context.Background()
	s := &Sampler{Store: e.store, Meter: e.m, DataDir: dir, Now: e.clock.Now}
	if err := s.SampleOne(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	d, err := e.store.GetDatabase(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	if d.StorageBytes != 4096 || d.StorageSampledAt == nil || !d.StorageSampledAt.Equal(jan) {
		t.Fatalf("got %d at %v", d.StorageBytes, d.StorageSampledAt)
	}
	if err := e.m.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	recs := e.sink.all()
	if len(recs) != 1 {
		t.Fatalf("want 1 record, got %+v", recs)
	}
	r := recs[0]
	if r.StorageBytes != 4096 || r.RowsReadDelta != 0 || r.RowsWrittenDelta != 0 || r.Active {
		t.Fatalf("got %+v", r)
	}
	if u := e.usage(t, "a", "2027-01"); u.Active || u.RowsRead != 0 || u.RowsWritten != 0 {
		t.Fatalf("usage %+v", u)
	}
}

func TestSampleOneUnknownDatabase(t *testing.T) {
	e := newEnv(t, nil)
	s := &Sampler{Store: e.store, Meter: e.m, DataDir: t.TempDir()}
	if err := s.SampleOne(context.Background(), "nope"); err == nil {
		t.Fatal("want error")
	}
}

func TestRunStartupPassSamplesNonDeleted(t *testing.T) {
	e := newEnv(t, nil)
	ctx := context.Background()
	dir := t.TempDir()
	for _, id := range []string{"a", "b", "c"} {
		e.mkDB(t, id, "t1", 0, 0)
		writeDBFile(t, dir, id, "data.db", 100)
	}
	if err := e.store.DeleteDatabase(ctx, "c", jan); err != nil {
		t.Fatal(err)
	}
	s := &Sampler{Store: e.store, Meter: e.m, DataDir: dir, Interval: time.Hour, Now: e.clock.Now}
	rctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { s.Run(rctx, func() []string { return nil }); close(done) }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		a, b := e.usage(t, "a", "2027-01"), e.usage(t, "b", "2027-01")
		if a.StorageBytes == 100 && b.StorageBytes == 100 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
}

func TestRunSamplesOpenIDsEveryInterval(t *testing.T) {
	e := newEnv(t, nil)
	dir := t.TempDir()
	e.mkDB(t, "a", "t1", 0, 0)
	writeDBFile(t, dir, "a", "data.db", 100)
	s := &Sampler{Store: e.store, Meter: e.m, DataDir: dir, Interval: 10 * time.Millisecond, Now: e.clock.Now}
	var mu sync.Mutex
	calls := 0
	rctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		s.Run(rctx, func() []string { mu.Lock(); calls++; mu.Unlock(); return []string{"a", "missing"} })
		close(done)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		mu.Lock()
		n := calls
		mu.Unlock()
		if n >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
		time.Sleep(5 * time.Millisecond)
	}
	writeDBFile(t, dir, "a", "data.db", 500)
	for e.usage(t, "a", "2027-01").StorageBytes != 500 {
		if time.Now().After(deadline) {
			t.Fatal("size not updated")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
}

func TestQueueOneWritesOnFlush(t *testing.T) {
	e := newEnv(t, nil)
	e.mkDB(t, "a", "t1", 0, 0)
	dir := t.TempDir()
	writeDBFile(t, dir, "a", "data.db", 4096)
	ctx := context.Background()
	s := &Sampler{Store: e.store, Meter: e.m, DataDir: dir, Now: e.clock.Now}
	if err := s.QueueOne("a"); err != nil {
		t.Fatal(err)
	}
	d, _ := e.store.GetDatabase(ctx, "a")
	if d.StorageBytes != 0 {
		t.Fatalf("stored before flush: %d", d.StorageBytes)
	}
	if err := s.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	d, _ = e.store.GetDatabase(ctx, "a")
	if d.StorageBytes != 4096 || d.StorageSampledAt == nil || !d.StorageSampledAt.Equal(jan) {
		t.Fatalf("got %d at %v", d.StorageBytes, d.StorageSampledAt)
	}
	if err := e.m.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	recs := e.sink.all()
	if len(recs) != 1 || recs[0].StorageBytes != 4096 {
		t.Fatalf("records %+v", recs)
	}
}

func TestFlushErrorKeepsSamples(t *testing.T) {
	e := newEnv(t, nil)
	e.mkDB(t, "a", "t1", 0, 0)
	dir := t.TempDir()
	writeDBFile(t, dir, "a", "data.db", 4096)
	ctx := context.Background()
	s := &Sampler{Store: e.store, Meter: e.m, DataDir: dir, Now: e.clock.Now}
	fail := true
	s.setStorages = func(ctx context.Context, samples []meta.StorageSample) ([]string, error) {
		if fail {
			fail = false
			return nil, errors.New("boom")
		}
		return e.store.SetStorages(ctx, samples)
	}
	if err := s.QueueOne("a"); err != nil {
		t.Fatal(err)
	}
	if err := s.Flush(ctx); err == nil {
		t.Fatal("want error")
	}
	d, _ := e.store.GetDatabase(ctx, "a")
	if d.StorageBytes != 0 {
		t.Fatalf("stored after failed flush: %d", d.StorageBytes)
	}
	if err := s.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	d, _ = e.store.GetDatabase(ctx, "a")
	if d.StorageBytes != 4096 {
		t.Fatalf("got %d", d.StorageBytes)
	}
}

func TestFlushKeepsNewerSampleOnError(t *testing.T) {
	e := newEnv(t, nil)
	e.mkDB(t, "a", "t1", 0, 0)
	dir := t.TempDir()
	writeDBFile(t, dir, "a", "data.db", 100)
	ctx := context.Background()
	s := &Sampler{Store: e.store, Meter: e.m, DataDir: dir, Now: e.clock.Now}
	s.setStorages = func(ctx context.Context, samples []meta.StorageSample) ([]string, error) {
		writeDBFile(t, dir, "a", "data.db", 200)
		if err := s.QueueOne("a"); err != nil {
			t.Error(err)
		}
		return nil, errors.New("boom")
	}
	if err := s.QueueOne("a"); err != nil {
		t.Fatal(err)
	}
	if err := s.Flush(ctx); err == nil {
		t.Fatal("want error")
	}
	s.setStorages = nil
	if err := s.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	d, _ := e.store.GetDatabase(ctx, "a")
	if d.StorageBytes != 200 {
		t.Fatalf("got %d, want 200", d.StorageBytes)
	}
}

func TestFlushSkipsDeletedDatabase(t *testing.T) {
	e := newEnv(t, nil)
	e.mkDB(t, "a", "t1", 0, 0)
	dir := t.TempDir()
	ctx := context.Background()
	s := &Sampler{Store: e.store, Meter: e.m, DataDir: dir, Now: e.clock.Now}
	if err := s.QueueOne("a"); err != nil {
		t.Fatal(err)
	}
	if err := e.store.DeleteDatabase(ctx, "a", jan); err != nil {
		t.Fatal(err)
	}
	if err := s.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := e.m.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if recs := e.sink.all(); len(recs) != 0 {
		t.Fatalf("records for deleted database: %+v", recs)
	}
	us, err := e.store.ListUsage(ctx, "2027-01", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(us) != 0 {
		t.Fatalf("usage rows for deleted database: %+v", us)
	}
}

// TestRunStartupPassSkipsOffloaded: an offloaded database has no local file,
// so sampling it would record a size of 0.
func TestRunStartupPassSkipsOffloaded(t *testing.T) {
	e := newEnv(t, nil)
	ctx := context.Background()
	dir := t.TempDir()
	e.mkDB(t, "off", "t1", 0, 0)
	e.mkDB(t, "z", "t1", 0, 0)
	writeDBFile(t, dir, "z", "data.db", 100)
	if err := e.store.SetStorage(ctx, "off", 500, jan); err != nil {
		t.Fatal(err)
	}
	if err := e.store.MarkOffloaded(ctx, "off", meta.OffloadPoint{TXID: 1}); err != nil {
		t.Fatal(err)
	}
	s := &Sampler{Store: e.store, Meter: e.m, DataDir: dir, Interval: time.Hour, Now: e.clock.Now}
	rctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { s.Run(rctx, func() []string { return nil }); close(done) }()
	deadline := time.Now().Add(5 * time.Second)
	// The pass goes in id order, so once z is sampled, off was considered.
	for e.usage(t, "z", "2027-01").StorageBytes != 100 {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
	d, err := e.store.GetDatabase(ctx, "off")
	if err != nil || d.StorageBytes != 500 {
		t.Fatalf("offloaded row storage %d, %v", d.StorageBytes, err)
	}
}
