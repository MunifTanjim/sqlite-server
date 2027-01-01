package backup

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/datadir"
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

// recordStore records the keys recover reads and counts its writes.
type recordStore struct {
	Store
	mu     sync.Mutex
	gets   []string
	writes []string
}

func (s *recordStore) got(key string) {
	s.mu.Lock()
	s.gets = append(s.gets, key)
	s.mu.Unlock()
}

func (s *recordStore) wrote(key string) {
	s.mu.Lock()
	s.writes = append(s.writes, key)
	s.mu.Unlock()
}

func (s *recordStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	s.got(key)
	return s.Store.Get(ctx, key)
}

func (s *recordStore) GetVersioned(ctx context.Context, key string) (io.ReadCloser, string, error) {
	s.got(key)
	return s.Store.GetVersioned(ctx, key)
}

func (s *recordStore) GetRange(ctx context.Context, key string, off, n int64) (io.ReadCloser, error) {
	s.got(key)
	return s.Store.GetRange(ctx, key, off, n)
}

func (s *recordStore) Put(ctx context.Context, key string, r io.Reader) error {
	s.wrote(key)
	return s.Store.Put(ctx, key, r)
}

func (s *recordStore) PutIfNotExist(ctx context.Context, key string, r io.Reader) error {
	s.wrote(key)
	return s.Store.PutIfNotExist(ctx, key, r)
}

func (s *recordStore) PutIfVersion(ctx context.Context, key string, r io.Reader, version string) error {
	s.wrote(key)
	return s.Store.PutIfVersion(ctx, key, r, version)
}

func (s *recordStore) Delete(ctx context.Context, key string) error {
	s.wrote(key)
	return s.Store.Delete(ctx, key)
}

func (s *recordStore) DeletePrefix(ctx context.Context, prefix string) error {
	s.wrote(prefix)
	return s.Store.DeletePrefix(ctx, prefix)
}

// recoverFixture is a bucket shared by nodes n1 and n2, and the meta backup
// of n1, set up by TestRecoverNodeScoped.
type recoverFixture struct {
	h   *harness
	now time.Time
}

func (f recoverFixture) create(id string, gen int64) {
	f.h.t.Helper()
	d := meta.Database{ID: id, TenantID: "tenant-" + id, CreatedAt: f.now.Add(-20 * 24 * time.Hour), MaxSizeBytes: 1 << 20, OwnerGeneration: gen}
	if err := f.h.meta.CreateDatabase(context.Background(), d); err != nil {
		f.h.t.Fatal(err)
	}
}

// backUp stores a backup of id with one row, so a read of its LTX files
// would show up.
func (f recoverFixture) backUp(id string) {
	f.h.t.Helper()
	f.h.backedUp(id, func(c engine.Conn) {
		exec(f.h.t, c, "CREATE TABLE t (v TEXT)")
		exec(f.h.t, c, "INSERT INTO t VALUES ('"+id+"')")
	})
}

func (f recoverFixture) owner(id, node string, gen int64, state string) {
	f.h.t.Helper()
	ctx := context.Background()
	o := Owner{Node: node, Generation: gen, State: state}
	_, version, err := ReadOwner(ctx, f.h.store, id)
	switch {
	case errors.Is(err, ErrNotExist):
		err = CreateOwner(ctx, f.h.store, id, o)
	case err == nil:
		err = UpdateOwner(ctx, f.h.store, id, o, version)
	}
	if err != nil {
		f.h.t.Fatal(err)
	}
}

func (f recoverFixture) manifest(m Manifest) {
	f.h.t.Helper()
	if err := writeManifest(context.Background(), f.h.store, m); err != nil {
		f.h.t.Fatal(err)
	}
}

func (f recoverFixture) metaBackup() {
	f.h.t.Helper()
	mb := &MetaBackup{Store: f.h.store, NodeID: "n1", Meta: f.h.meta, MetaPath: f.h.metaPath}
	if err := mb.Final(context.Background()); err != nil {
		f.h.t.Fatal(err)
	}
}

func TestRecoverNodeScoped(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	now := time.Now().Truncate(time.Millisecond)
	f := recoverFixture{h: h, now: now}
	exp := now.Add(time.Hour)

	// Rows in n1's meta backup.
	for _, id := range []string{"own", "off", "gone", "rel", "bumped", "del1", "del10", "purgedrec", "purging", "mdel", "mundel", "readopted", "relnoman", "lostrec"} {
		f.create(id, 1)
		f.backUp(id)
		f.owner(id, "n1", 1, OwnerOwned)
	}
	f.create("legacy", 0) // from before ownership records: no record
	f.backUp("legacy")
	f.create("relmeta", 1)
	f.owner("relmeta", "n2", 2, OwnerOwned)
	if err := h.meta.MarkTombstone(ctx, "relmeta", false, false); err != nil {
		t.Fatal(err)
	}
	f.create("purged", 1)
	if err := h.meta.DeleteDatabase(ctx, "purged", now.Add(-30*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := h.meta.MarkPurged(ctx, "purged", now.Add(-20*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := h.meta.MarkOffloaded(ctx, "off", meta.OffloadPoint{TXID: 2, Checksum: 42}); err != nil {
		t.Fatal(err)
	}
	if err := h.meta.DeleteDatabase(ctx, "del1", now.Add(-24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := h.meta.DeleteDatabase(ctx, "del10", now.Add(-10*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := h.meta.DeleteDatabase(ctx, "purging", now.Add(-10*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := h.meta.MarkPurging(ctx, "purging", now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := h.meta.DeleteDatabase(ctx, "mundel", now.Add(-2*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	// Released by n1 before the meta backup; both are adopted back after it.
	for _, id := range []string{"readopted", "relnoman"} {
		if err := h.meta.MarkTombstone(ctx, id, false, false); err != nil {
			t.Fatal(err)
		}
	}
	if err := h.meta.CreateToken(ctx, meta.Token{JTI: "own-a", DatabaseID: "own", Access: "rw", CreatedAt: now.Add(-time.Hour), ExpiresAt: &exp}); err != nil {
		t.Fatal(err)
	}
	if err := h.meta.ApplyUsage(ctx, []meta.UsageDelta{{DatabaseID: "own", TenantID: "tenant-own", Month: "2026-12", RowsRead: 5, RowsWritten: 6, Active: true}}, now); err != nil {
		t.Fatal(err)
	}
	f.metaBackup()

	// Changes after the meta backup, seen only in the bucket.
	f.owner("gone", "n2", 2, OwnerOwned) // forced adopt by n2
	f.owner("rel", "n1", 1, OwnerReleased)
	f.owner("bumped", "n1", 3, OwnerOwned) // released, then adopted back
	for _, id := range []string{"purgedrec", "purging", "lostrec"} {
		if err := h.store.Delete(ctx, OwnerKey(id)); err != nil {
			t.Fatal(err)
		}
	}
	// lostrec lost its record but kept its manifest: nothing confirms a
	// purge, so it is recovered as n1's, not tombstoned.
	lost, err := h.meta.GetDatabase(ctx, "lostrec")
	if err != nil {
		t.Fatal(err)
	}
	f.manifest(ManifestOf(lost, nil, nil))
	ownRow, err := h.meta.GetDatabase(ctx, "own")
	if err != nil {
		t.Fatal(err)
	}
	ownRow.RowsReadQuota, ownRow.UpdatedAt = 77, now.Add(-time.Minute)
	m := ManifestOf(ownRow, []meta.Token{
		{JTI: "own-a", Access: "rw", CreatedAt: now.Add(-time.Hour), ExpiresAt: &exp, RevokedAt: &now},
		{JTI: "own-b", Access: "ro", CreatedAt: now.Add(-time.Minute), ExpiresAt: &exp},
	}, nil)
	f.manifest(m)
	// Newer manifests that delete and undelete rows of the meta backup.
	for id, deleted := range map[string]*time.Time{"mdel": ptr(now.Add(-time.Hour)), "mundel": nil} {
		d, err := h.meta.GetDatabaseIncludingDeleted(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		d.DeletedAt, d.UpdatedAt = deleted, now.Add(-time.Minute)
		f.manifest(ManifestOf(d, nil, nil))
	}
	// Adopted back onto n1 after the meta backup: with a release manifest,
	// and without one.
	readopted, err := h.meta.GetDatabaseIncludingDeleted(ctx, "readopted")
	if err != nil {
		t.Fatal(err)
	}
	readopted.State = meta.StateActive
	f.manifest(ManifestOf(readopted, []meta.Token{{JTI: "readopted-tok", Access: "rw", CreatedAt: now, ExpiresAt: &exp}},
		[]meta.Usage{{Month: "2026-12", RowsRead: 3, Active: true}}))
	f.owner("readopted", "n1", 2, OwnerOwned)
	f.owner("relnoman", "n1", 2, OwnerOwned)
	if err := h.store.Delete(ctx, ManifestKey("relnoman")); err != nil && !errors.Is(err, ErrNotExist) {
		t.Fatal(err)
	}

	// Not in the meta backup.
	lateUsage := []meta.Usage{{Month: "2026-12", RowsRead: 9, RowsWritten: 8, QuotaRowsRead: 7, QuotaRowsWritten: 6, Active: true}}
	for _, l := range []struct {
		id    string
		gen   int64
		usage []meta.Usage
	}{{"late", 1, lateUsage}, {"latenousage", 2, nil}} {
		d := meta.Database{ID: l.id, TenantID: "tenant-" + l.id, CreatedAt: now.Add(-time.Hour), UpdatedAt: now.Add(-time.Hour), MaxSizeBytes: 2 << 20}
		f.backUp(l.id)
		f.manifest(ManifestOf(d, []meta.Token{{JTI: l.id + "-tok", Access: "rw", CreatedAt: now.Add(-time.Hour), ExpiresAt: &exp}}, l.usage))
		f.owner(l.id, "n1", l.gen, OwnerOwned)
	}
	f.backUp("other")
	f.manifest(ManifestOf(meta.Database{ID: "other", TenantID: "t", CreatedAt: now, UpdatedAt: now}, nil, nil))
	f.owner("other", "n2", 1, OwnerOwned)
	f.owner("nomanifest", "n1", 1, OwnerOwned)
	// Deleted outside the retention window: not added.
	gone := now.Add(-10 * 24 * time.Hour)
	f.manifest(ManifestOf(meta.Database{ID: "latedel", TenantID: "t", CreatedAt: gone, DeletedAt: &gone, UpdatedAt: gone}, nil, nil))
	f.owner("latedel", "n1", 1, OwnerOwned)

	putNodeMarker(t, h.store, "n1")
	rs := &recordStore{Store: h.store}
	dataDir := filepath.Join(t.TempDir(), "newnode")
	rep, err := Recover(ctx, RecoverOptions{
		Store: rs, NodeID: "n1", DataDir: dataDir,
		DeletedRetention: 7 * 24 * time.Hour, Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("recover: %v", err)
	}

	check := func(name string, got, want any) {
		t.Helper()
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s = %v, want %v", name, got, want)
		}
	}
	check("offloaded", rep.Offloaded, []string{"bumped", "del1", "late", "latenousage", "legacy", "lostrec", "mdel", "mundel", "off", "own", "readopted"})
	check("released", rep.Released, []string{"gone", "purgedrec", "rel", "relmeta", "relnoman"})
	check("added", rep.Added, []string{"late", "latenousage", "readopted"})
	check("skipped", rep.Skipped, []string{"del10", "latedel", "nomanifest", "purged", "purging"})
	check("reconciled", rep.Reconciled, 3)

	// Recover reads only the node marker, the meta backup, ownership records and manifests,
	// and writes nothing to the bucket.
	if len(rs.writes) != 0 {
		t.Fatalf("recover wrote to the bucket: %v", rs.writes)
	}
	for _, k := range rs.gets {
		if k != MetaKey("n1") && k != NodeMarkerKey("n1") && !strings.HasSuffix(k, "/owner.json") && !strings.HasSuffix(k, "/manifest.json") {
			t.Fatalf("recover read %s", k)
		}
	}
	// No database files are written.
	if _, err := os.Stat(filepath.Join(dataDir, "dbs")); !os.IsNotExist(err) {
		t.Fatalf("recover created a database directory: %v", err)
	}

	ms, err := meta.Open(filepath.Join(dataDir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer ms.Close()
	row := func(id string) meta.Database {
		t.Helper()
		d, err := ms.GetDatabaseIncludingDeleted(ctx, id)
		if err != nil {
			t.Fatalf("%s: %v", id, err)
		}
		return d
	}
	for _, id := range rep.Offloaded {
		d := row(id)
		if d.State != meta.StateOffloaded || d.Offload != nil || d.OwnedElsewhere {
			t.Fatalf("%s: offloaded row = %+v", id, d)
		}
		bs, err := ms.GetBackupState(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		before, err := h.meta.GetBackupState(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		wantChain := before.Chain + 1
		if slices.Contains(rep.Added, id) && id != "readopted" {
			wantChain = 1 // no backup state in the meta backup
		}
		if bs.Chain != wantChain || bs.CleanChecksum != nil || bs.WALOffset != 0 {
			t.Fatalf("%s: backup state = %+v, want chain %d", id, bs, wantChain)
		}
	}
	gens := map[string]int64{"readopted": 2, "mdel": 1, "mundel": 1, "own": 1, "off": 1, "bumped": 3, "del1": 1, "legacy": 0, "late": 1, "latenousage": 2, "rel": 1, "del10": 1, "purging": 1}
	for id, want := range gens {
		if g := row(id).OwnerGeneration; g != want {
			t.Fatalf("%s: owner generation = %d, want %d", id, g, want)
		}
	}
	for id, elsewhere := range map[string]bool{"gone": true, "purgedrec": true, "rel": false, "relmeta": false} {
		if d := row(id); d.State != meta.StateReleased || d.OwnedElsewhere != elsewhere || d.OwnerAbsent != (id == "purgedrec") {
			t.Fatalf("%s: released row = %+v, want owned elsewhere %v", id, d, elsewhere)
		}
	}
	if d := row("lostrec"); d.State != meta.StateOffloaded || d.OwnerGeneration != 1 {
		t.Fatalf("lostrec = %+v", d)
	}
	if d := row("del10"); d.State != meta.StateActive || d.DeletedAt == nil {
		t.Fatalf("del10 = %+v", d)
	}
	if d := row("purging"); d.State != meta.StateActive || d.PurgeStartedAt == nil {
		t.Fatalf("purging = %+v", d)
	}
	if d := row("purged"); d.PurgedAt == nil {
		t.Fatalf("purged = %+v", d)
	}
	for _, id := range []string{"other", "nomanifest", "latedel"} {
		if _, err := ms.GetDatabaseIncludingDeleted(ctx, id); !errors.Is(err, meta.ErrNotFound) {
			t.Fatalf("%s: err = %v, want not found", id, err)
		}
	}

	// A row in the meta backup keeps its usage, takes newer limits from its
	// manifest, and gains the manifest's tokens and revocations.
	if d := row("own"); d.RowsReadQuota != 77 {
		t.Fatalf("own = %+v", d)
	}
	if u, err := ms.ListUsageRows(ctx, "own"); err != nil || len(u) != 1 || u[0].RowsRead != 5 {
		t.Fatalf("own usage = %+v, %v", u, err)
	}
	toks, err := ms.ListTokens(ctx, "own")
	if err != nil {
		t.Fatal(err)
	}
	if len(toks) != 2 || toks[0].JTI != "own-a" || toks[0].RevokedAt == nil || toks[1].JTI != "own-b" || toks[1].RevokedAt != nil {
		t.Fatalf("own tokens = %+v", toks)
	}
	// Added rows take tokens from the manifest and usage only from a
	// release manifest.
	if d := row("late"); d.TenantID != "tenant-late" || d.MaxSizeBytes != 2<<20 {
		t.Fatalf("late = %+v", d)
	}
	for id, want := range map[string]int{"late": 1, "latenousage": 0} {
		u, err := ms.ListUsageRows(ctx, id)
		if err != nil || len(u) != want {
			t.Fatalf("%s usage = %+v, %v; want %d rows", id, u, err, want)
		}
		toks, err := ms.ListTokens(ctx, id)
		if err != nil || len(toks) != 1 || toks[0].JTI != id+"-tok" {
			t.Fatalf("%s tokens = %+v, %v", id, toks, err)
		}
	}
	if u, _ := ms.ListUsageRows(ctx, "late"); u[0].RowsRead != 9 || u[0].QuotaRowsWritten != 6 {
		t.Fatalf("late usage = %+v", u)
	}

	// Newer manifests delete and undelete rows.
	if d := row("mdel"); d.DeletedAt == nil {
		t.Fatalf("mdel = %+v, want deleted", d)
	}
	if d := row("mundel"); d.DeletedAt != nil {
		t.Fatalf("mundel = %+v, want live", d)
	}
	// A released row adopted back takes the record's generation and the
	// release manifest's tokens and usage; one without a manifest stays a
	// tombstone.
	if d := row("readopted"); d.OwnerGeneration != 2 || d.OwnedElsewhere {
		t.Fatalf("readopted = %+v", d)
	}
	if toks, err := ms.ListTokens(ctx, "readopted"); err != nil || len(toks) != 1 || toks[0].JTI != "readopted-tok" {
		t.Fatalf("readopted tokens = %+v, %v", toks, err)
	}
	if u, err := ms.ListUsageRows(ctx, "readopted"); err != nil || len(u) != 1 || u[0].RowsRead != 3 {
		t.Fatalf("readopted usage = %+v, %v", u, err)
	}
	if d := row("relnoman"); d.State != meta.StateReleased || d.OwnerGeneration != 1 {
		t.Fatalf("relnoman = %+v", d)
	}
}

// TestRecoverWithoutMetaBackup adds every database whose ownership record
// names the node when the node never uploaded a meta backup.
func TestRecoverWithoutMetaBackup(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	now := time.Now().Truncate(time.Millisecond)
	f := recoverFixture{h: h, now: now}
	for _, id := range []string{"a", "b"} {
		f.manifest(ManifestOf(meta.Database{ID: id, TenantID: "t", CreatedAt: now, UpdatedAt: now}, nil, nil))
	}
	f.owner("a", "n1", 1, OwnerOwned)
	f.owner("b", "n2", 1, OwnerOwned)
	putNodeMarker(t, h.store, "n1")
	rep, err := Recover(ctx, RecoverOptions{Store: h.store, NodeID: "n1", DataDir: filepath.Join(t.TempDir(), "d"), DeletedRetention: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(rep.Offloaded, []string{"a"}) || !reflect.DeepEqual(rep.Added, []string{"a"}) {
		t.Fatalf("report = %+v", rep)
	}
}

// TestRecoverHoldsDataDirLock checks that recover refuses a data directory
// a server holds, and releases the lock when done.
func TestRecoverHoldsDataDirLock(t *testing.T) {
	h := newHarness(t, nil)
	dataDir := t.TempDir()
	unlock, err := datadir.Lock(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	o := RecoverOptions{Store: h.store, NodeID: "n1", DataDir: dataDir, DeletedRetention: time.Hour}
	if _, err := Recover(context.Background(), o); err == nil || !strings.Contains(err.Error(), "locked") {
		t.Fatalf("recover on a locked data directory: err = %v", err)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "meta.db")); !os.IsNotExist(err) {
		t.Fatalf("recover on a locked data directory left a meta.db: %v", err)
	}
	if err := unlock(); err != nil {
		t.Fatal(err)
	}
	if _, err := Recover(context.Background(), o); err != nil {
		t.Fatal(err)
	}
	unlock, err = datadir.Lock(dataDir)
	if err != nil {
		t.Fatalf("lock after recover: %v", err)
	}
	unlock()
}

func ptr[T any](v T) *T { return &v }

func TestRecoverRefusesExistingMeta(t *testing.T) {
	h := newHarness(t, nil)
	dataDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dataDir, "meta.db"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := Recover(context.Background(), RecoverOptions{Store: h.store, NodeID: "n1", DataDir: dataDir})
	if err == nil {
		t.Fatal("recover succeeded over an existing meta.db")
	}
	if b, _ := os.ReadFile(filepath.Join(dataDir, "meta.db")); string(b) != "x" {
		t.Fatalf("existing meta.db was modified: %q", b)
	}
}

// putNodeMarker stores the marker of node, as its first start does.
func putNodeMarker(t *testing.T, st Store, node string) []byte {
	t.Helper()
	b, err := json.Marshal(NodeMarker{Node: node, Instance: "old-host", StartedAt: time.Now().Add(-48 * time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.PutIfNotExist(context.Background(), NodeMarkerKey(node), bytes.NewReader(b)); err != nil {
		t.Fatal(err)
	}
	return b
}

// Recover finds the old node's marker and leaves it as it is.
func TestRecoverKeepsNodeMarker(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	f := recoverFixture{h: h, now: time.Now().Truncate(time.Millisecond)}
	f.create("a", 1)
	f.backUp("a")
	f.owner("a", "n1", 1, OwnerOwned)
	f.metaBackup()
	want := putNodeMarker(t, h.store, "n1")
	rs := &recordStore{Store: h.store}
	if _, err := Recover(ctx, RecoverOptions{Store: rs, NodeID: "n1", DataDir: filepath.Join(t.TempDir(), "d"), DeletedRetention: time.Hour}); err != nil {
		t.Fatal(err)
	}
	if len(rs.writes) != 0 {
		t.Fatalf("recover wrote %v", rs.writes)
	}
	rc, err := h.store.Get(ctx, NodeMarkerKey("n1"))
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	got, _ := io.ReadAll(rc)
	if !bytes.Equal(got, want) {
		t.Fatalf("marker %s, want %s", got, want)
	}
}

// A bucket without the node's marker, while what Recover builds holds
// databases created with ownership records, is refused: the server would
// refuse to start on it.
func TestRecoverRefusesBucketWithoutNodeMarker(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	f := recoverFixture{h: h, now: time.Now().Truncate(time.Millisecond)}
	f.create("a", 1)
	f.backUp("a")
	f.owner("a", "n1", 1, OwnerOwned)
	f.metaBackup()
	dataDir := filepath.Join(t.TempDir(), "d")
	_, err := Recover(ctx, RecoverOptions{Store: h.store, NodeID: "n1", DataDir: dataDir, DeletedRetention: time.Hour})
	if !errors.Is(err, ErrNoNodeMarker) {
		t.Fatalf("recover: %v, want ErrNoNodeMarker", err)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "meta.db")); !os.IsNotExist(err) {
		t.Fatalf("refused recover left a meta.db: %v", err)
	}
	// A node with nothing to recover needs no marker.
	if _, err := Recover(ctx, RecoverOptions{Store: h.store, NodeID: "n9", DataDir: filepath.Join(t.TempDir(), "e"), DeletedRetention: time.Hour}); err != nil {
		t.Fatalf("recover of an empty node: %v", err)
	}
}
