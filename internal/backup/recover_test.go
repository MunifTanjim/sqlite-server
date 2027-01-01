package backup

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/dbmanager"
	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

// putCounter counts Puts of the meta key.
type putCounter struct {
	Store
	metaPuts atomic.Int32
}

func (s *putCounter) Put(ctx context.Context, key string, r io.Reader) error {
	if key == MetaKey("n1") {
		s.metaPuts.Add(1)
	}
	return s.Store.Put(ctx, key, r)
}

func TestMetaBackupUploadsOnChange(t *testing.T) {
	h := newHarness(t, nil)
	cs := &putCounter{Store: h.store}
	mb := &MetaBackup{Store: cs, NodeID: "n1", Meta: h.meta, MetaPath: h.metaPath, Interval: 20 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); mb.Run(ctx) }()
	defer func() { cancel(); <-done }()

	waitFor(t, "first upload", func() bool { return cs.metaPuts.Load() == 1 })
	time.Sleep(200 * time.Millisecond)
	if n := cs.metaPuts.Load(); n != 1 {
		t.Fatalf("uploads without changes = %d, want 1", n)
	}
	if err := h.meta.CreateDatabase(ctx, meta.Database{ID: "a", TenantID: "t", CreatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "second upload", func() bool { return cs.metaPuts.Load() == 2 })
	// metaPuts counts when a Put starts; the temp file is removed after it
	// returns.
	waitFor(t, "temp snapshot removed", func() bool {
		_, err := os.Stat(filepath.Join(filepath.Dir(h.metaPath), "meta-backup.tmp.db"))
		return os.IsNotExist(err)
	})
	assertMetaBackupHas(t, h.store, "a")
	if err := mb.Final(ctx); err != nil {
		t.Fatal(err)
	}
	if n := cs.metaPuts.Load(); n < 3 {
		t.Fatalf("Final did not upload: %d", n)
	}
}

// assertMetaBackupHas downloads MetaKey("n1"), opens it and checks that it holds a
// database row with the given id.
func assertMetaBackupHas(t *testing.T, st Store, id string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "meta.db")
	if err := downloadMeta(context.Background(), st, "n1", path); err != nil {
		t.Fatal(err)
	}
	ms, err := meta.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer ms.Close()
	if _, err := ms.GetDatabase(context.Background(), id); err != nil {
		t.Fatalf("uploaded meta database has no row %q: %v", id, err)
	}
}

func TestRecoverWholeNode(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	now := time.Now()
	create := func(id string, created time.Time, size int64) {
		t.Helper()
		d := meta.Database{ID: id, TenantID: "tenant-" + id, CreatedAt: created, MaxSizeBytes: size}
		if err := h.meta.CreateDatabase(ctx, d); err != nil {
			t.Fatal(err)
		}
		if _, err := h.meta.UpdateLimits(ctx, id, meta.Limits{RowsReadQuota: ptr(int64(11)), RowsWrittenQuota: ptr(int64(22))}, created); err != nil {
			t.Fatal(err)
		}
	}
	want := map[string]map[string][][]engine.Value{}
	backUp := func(id string) {
		t.Helper()
		h.backedUp(id, func(c engine.Conn) {
			exec(t, c, "CREATE TABLE t (v TEXT)")
			exec(t, c, "INSERT INTO t VALUES ('"+id+"')")
		})
		want[id] = dump(t, h.localConn(id))
	}
	for _, id := range []string{"live", "del1", "del10"} {
		create(id, now.Add(-20*24*time.Hour), 1<<20)
		backUp(id)
	}
	if err := h.meta.DeleteDatabase(ctx, "del1", now.Add(-24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := h.meta.DeleteDatabase(ctx, "del10", now.Add(-10*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	mb := &MetaBackup{Store: h.store, NodeID: "n1", Meta: h.meta, MetaPath: h.metaPath}
	if err := mb.Final(ctx); err != nil {
		t.Fatal(err)
	}
	// Created after the last meta upload: only its manifest is in the bucket.
	create("late", now.Add(-time.Hour), 2<<20)
	backUp("late")
	h.svc.sweepManifests(ctx)

	dataDir := filepath.Join(t.TempDir(), "newnode")
	rep, err := Recover(ctx, RecoverOptions{
		Store: h.store, NodeID: "n1", Engine: h.eng, DataDir: dataDir,
		DeletedRetention: 7 * 24 * time.Hour, Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if want := []string{"del1", "late", "live"}; !reflect.DeepEqual(rep.Restored, want) {
		t.Fatalf("restored = %v, want %v", rep.Restored, want)
	}
	if want := []string{"del10"}; !reflect.DeepEqual(rep.Skipped, want) {
		t.Fatalf("skipped = %v, want %v", rep.Skipped, want)
	}
	if rep.Reconciled != 1 {
		t.Fatalf("reconciled = %d, want 1", rep.Reconciled)
	}
	for _, id := range rep.Restored {
		got := dump(t, openRestored(t, h.eng, filepath.Join(dbmanager.DBDir(dataDir, id), "data.db")))
		if !reflect.DeepEqual(got, want[id]) {
			t.Fatalf("%s rows = %v, want %v", id, got, want[id])
		}
	}
	if _, err := os.Stat(filepath.Join(dbmanager.DBDir(dataDir, "del10"), "data.db")); !os.IsNotExist(err) {
		t.Fatalf("skipped database has a data file: %v", err)
	}

	ms, err := meta.Open(filepath.Join(dataDir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer ms.Close()
	d, err := ms.GetDatabase(ctx, "late")
	if err != nil {
		t.Fatal(err)
	}
	if d.TenantID != "tenant-late" || d.MaxSizeBytes != 2<<20 || d.DeletedAt != nil {
		t.Fatalf("late row = %+v", d)
	}
	d, err = ms.GetDatabase(ctx, "live")
	if err != nil {
		t.Fatal(err)
	}
	if d.RowsReadQuota != 11 || d.RowsWrittenQuota != 22 {
		t.Fatalf("live row = %+v", d)
	}
	if d, err := ms.GetDatabaseIncludingDeleted(ctx, "del1"); err != nil || d.DeletedAt == nil {
		t.Fatalf("del1 row = %+v, %v", d, err)
	}
	for _, id := range rep.Restored {
		before, err := h.meta.GetBackupState(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		after, err := ms.GetBackupState(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		wantChain := before.Chain + 1
		if id == "late" {
			wantChain = 1 // no backup state in the uploaded meta
		}
		if after.Chain != wantChain || after.CleanChecksum != nil || after.WALOffset != 0 {
			t.Fatalf("%s: backup state after recover = %+v, want chain %d", id, after, wantChain)
		}
	}
}

func TestRecoverPrefersNewerManifest(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	now := time.Now().Truncate(time.Millisecond)
	for _, id := range []string{"a", "b", "c"} {
		d := meta.Database{ID: id, TenantID: "t", CreatedAt: now.Add(-10 * time.Hour), MaxSizeBytes: 1 << 20}
		if err := h.meta.CreateDatabase(ctx, d); err != nil {
			t.Fatal(err)
		}
		h.backedUp(id, func(c engine.Conn) {
			exec(t, c, "CREATE TABLE t (v TEXT)")
		})
	}
	if err := h.meta.DeleteDatabase(ctx, "b", now.Add(-5*time.Hour)); err != nil {
		t.Fatal(err)
	}
	mb := &MetaBackup{Store: h.store, NodeID: "n1", Meta: h.meta, MetaPath: h.metaPath}
	if err := mb.Final(ctx); err != nil {
		t.Fatal(err)
	}

	// Changes after the meta upload reach the bucket only as manifests.
	writeRowManifest := func(id string) {
		t.Helper()
		d, err := h.meta.GetDatabaseIncludingDeleted(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if err := writeManifest(ctx, h.store, ManifestOf(d, nil, nil)); err != nil {
			t.Fatal(err)
		}
	}
	if err := h.meta.DeleteDatabase(ctx, "a", now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	writeRowManifest("a")
	if _, err := h.meta.UndeleteDatabase(ctx, "b", now.Add(-24*time.Hour), now.Add(-2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	writeRowManifest("b")
	if _, err := h.meta.UpdateLimits(ctx, "c", meta.Limits{RowsReadQuota: ptr(int64(77))}, now.Add(-3*time.Hour)); err != nil {
		t.Fatal(err)
	}
	writeRowManifest("c")

	dataDir := filepath.Join(t.TempDir(), "newnode")
	rep, err := Recover(ctx, RecoverOptions{
		Store: h.store, NodeID: "n1", Engine: h.eng, DataDir: dataDir,
		DeletedRetention: 7 * 24 * time.Hour, Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if rep.Reconciled != 3 {
		t.Fatalf("reconciled = %d, want 3", rep.Reconciled)
	}
	if want := []string{"a", "b", "c"}; !reflect.DeepEqual(rep.Restored, want) {
		t.Fatalf("restored = %v, want %v", rep.Restored, want)
	}

	ms, err := meta.Open(filepath.Join(dataDir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer ms.Close()
	a, err := ms.GetDatabaseIncludingDeleted(ctx, "a")
	if err != nil || a.DeletedAt == nil {
		t.Fatalf("a = %+v, %v", a, err)
	}
	b, err := ms.GetDatabase(ctx, "b")
	if err != nil || b.DeletedAt != nil {
		t.Fatalf("b = %+v, %v", b, err)
	}
	c, err := ms.GetDatabase(ctx, "c")
	if err != nil || c.RowsReadQuota != 77 {
		t.Fatalf("c = %+v, %v", c, err)
	}
	if _, err := os.Stat(filepath.Join(dbmanager.DBDir(dataDir, "b"), "data.db")); err != nil {
		t.Fatalf("b not restored: %v", err)
	}
}

func ptr[T any](v T) *T { return &v }

func TestRecoverRefusesExistingMeta(t *testing.T) {
	h := newHarness(t, nil)
	dataDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dataDir, "meta.db"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := Recover(context.Background(), RecoverOptions{Store: h.store, NodeID: "n1", Engine: h.eng, DataDir: dataDir})
	if err == nil {
		t.Fatal("recover succeeded over an existing meta.db")
	}
	if b, _ := os.ReadFile(filepath.Join(dataDir, "meta.db")); string(b) != "x" {
		t.Fatalf("existing meta.db was modified: %q", b)
	}
}
