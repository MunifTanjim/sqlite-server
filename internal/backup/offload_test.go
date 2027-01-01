package backup

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

// closedWithRows opens id, writes a table, syncs and closes it cleanly.
func (h *harness) closedWithRows(id string) {
	h.t.Helper()
	db := h.open(id)
	c := h.conn(db)
	exec(h.t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	exec(h.t, c, "INSERT INTO t (v) VALUES ('one'), ('two')")
	h.sync(id)
	c.Close()
	h.close(id, db)
}

func TestSnapshotClosedAtCleanTXID(t *testing.T) {
	h := newHarness(t, nil)
	h.closedWithRows("a")
	before := h.state("a")
	if before.CleanChecksum == nil {
		t.Fatalf("no clean stop: %+v", before)
	}
	txid, sum, err := h.svc.SnapshotClosed(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	if txid != before.TXID || sum != *before.CleanChecksum {
		t.Fatalf("got txid %d sum %d, want %d %d", txid, sum, before.TXID, *before.CleanChecksum)
	}
	local, err := FileChecksum(h.dbPath("a"))
	if err != nil || local != sum {
		t.Fatalf("local checksum %d, %v; snapshot %d", local, err, sum)
	}
	found := false
	for _, k := range h.keys("a", SnapshotLevel) {
		found = found || k == (ltxKey{1, txid})
	}
	if !found {
		t.Fatalf("no snapshot 1..%d in %+v", txid, h.keys("a", SnapshotLevel))
	}
	after := h.state("a")
	if after.Chain != before.Chain || after.TXID != before.TXID || after.CleanChecksum == nil || *after.CleanChecksum != sum {
		t.Fatalf("state changed: before %+v, after %+v", before, after)
	}
	// The restored file is byte for byte the local one.
	got, err := FileChecksum(restoreLatest(t, h.store, "a"))
	if err != nil || got != sum {
		t.Fatalf("restored checksum %d, %v; want %d", got, err, sum)
	}
}

func TestSnapshotClosedNeverReplicatedStartsChain(t *testing.T) {
	h := newHarness(t, nil)
	if err := os.MkdirAll(h.dataDir+"/dbs/a", 0o700); err != nil {
		t.Fatal(err)
	}
	db, err := h.eng.Open(h.dbPath("a"), h.openOpts())
	if err != nil {
		t.Fatal(err)
	}
	c := h.conn(db)
	exec(t, c, "CREATE TABLE t (v)")
	exec(t, c, "INSERT INTO t VALUES (1)")
	c.Close()
	db.Close()
	txid, sum, err := h.svc.SnapshotClosed(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	st := h.state("a")
	if txid != 1 || st.Chain != 1 || st.TXID != 1 || st.CleanChecksum == nil || *st.CleanChecksum != sum {
		t.Fatalf("txid %d, state %+v", txid, st)
	}
	// The next open continues the new chain without another snapshot.
	db = h.open("a")
	c = h.conn(db)
	exec(t, c, "INSERT INTO t VALUES (2)")
	h.sync("a")
	if got := h.state("a"); got.Chain != 1 || got.TXID != 2 {
		t.Fatalf("after reopen: %+v", got)
	}
	if n := len(h.keys("a", SnapshotLevel)); n != 1 {
		t.Fatalf("snapshots = %d", n)
	}
	h.assertRestoreMatches("a", c)
	c.Close()
	h.close("a", db)
}

func (h *harness) openOpts() engine.OpenOptions {
	return engine.OpenOptions{ManualCheckpoint: true}
}

func TestSnapshotClosedRefusesUncleanStop(t *testing.T) {
	h := newHarness(t, nil)
	db := h.open("a")
	c := h.conn(db)
	exec(t, c, "CREATE TABLE t (v)")
	h.sync("a")
	exec(t, c, "INSERT INTO t VALUES (1)")
	c.Close()
	h.svc.abandon("a")
	db.Close()
	if _, _, err := h.svc.SnapshotClosed(context.Background(), "a"); !errors.Is(err, ErrNotClean) {
		t.Fatalf("got %v, want ErrNotClean", err)
	}
}

func TestSnapshotClosedRefusesChangedFile(t *testing.T) {
	h := newHarness(t, nil)
	h.closedWithRows("a")
	db, err := h.eng.Open(h.dbPath("a"), h.openOpts())
	if err != nil {
		t.Fatal(err)
	}
	c := h.conn(db)
	exec(t, c, "INSERT INTO t (v) VALUES ('unreplicated')")
	c.Close()
	db.Close()
	if _, _, err := h.svc.SnapshotClosed(context.Background(), "a"); !errors.Is(err, ErrNotClean) {
		t.Fatalf("got %v, want ErrNotClean", err)
	}
}

func TestSnapshotClosedRefusesWhileReplicating(t *testing.T) {
	h := newHarness(t, nil)
	db := h.open("a")
	defer h.close("a", db)
	if _, _, err := h.svc.SnapshotClosed(context.Background(), "a"); err == nil {
		t.Fatal("snapshot of an open database succeeded")
	}
}

func TestSnapshotClosedStoreFailure(t *testing.T) {
	h := newHarness(t, nil)
	h.closedWithRows("a")
	before := h.state("a")
	h.store.fail.Store(true)
	if _, _, err := h.svc.SnapshotClosed(context.Background(), "a"); err == nil {
		t.Fatal("snapshot succeeded with a failing store")
	}
	if after := h.state("a"); !reflect.DeepEqual(after.LastSnapshotAt, before.LastSnapshotAt) {
		t.Fatalf("state changed: before %+v, after %+v", before, after)
	}
}

// TestRetentionKeepsOffloadSnapshot locks in the spec's retention rule: an
// offloaded database runs no maintenance, and a retention pass long after
// its offload still keeps the snapshot the offload wrote.
func TestRetentionKeepsOffloadSnapshot(t *testing.T) {
	h := newHarness(t, nil)
	h.closedWithRows("a")
	txid, _, err := h.svc.SnapshotClosed(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := applyRetention(ctx, h.store, "a", time.Now().Add(30*24*time.Hour), 7*24*time.Hour); err != nil {
		t.Fatal(err)
	}
	snaps := h.keys("a", SnapshotLevel)
	if len(snaps) != 1 || snaps[0] != (ltxKey{1, txid}) {
		t.Fatalf("snapshots after retention = %+v, want 1..%d", snaps, txid)
	}
	if l0 := h.keys("a", 0); len(l0) != 0 {
		t.Fatalf("level-0 files kept: %+v", l0)
	}
	got, err := FileChecksum(restoreLatest(t, h.store, "a"))
	if err != nil {
		t.Fatal(err)
	}
	if want, _ := FileChecksum(h.dbPath("a")); got != want {
		t.Fatalf("restored checksum %d, want %d", got, want)
	}
}

func TestWriteOffloadManifest(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	if err := h.meta.CreateDatabase(ctx, meta.Database{ID: "a", TenantID: "t", CreatedAt: time.UnixMilli(1000)}); err != nil {
		t.Fatal(err)
	}
	if err := h.svc.WriteOffloadManifest(ctx, "a", meta.OffloadPoint{TXID: 9, Checksum: -3}); err != nil {
		t.Fatal(err)
	}
	m := readManifest(t, h.store, "a")
	if m.OffloadTXID != 9 || m.OffloadChecksum == nil || *m.OffloadChecksum != -3 || m.TenantID != "t" {
		t.Fatalf("manifest %+v", m)
	}
	// A row marked offloaded keeps the point in every later manifest.
	if err := h.meta.MarkOffloaded(ctx, "a", meta.OffloadPoint{TXID: 9, Checksum: -3}); err != nil {
		t.Fatal(err)
	}
	if err := h.svc.WriteManifestOf(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if m := readManifest(t, h.store, "a"); m.OffloadTXID != 9 || m.OffloadChecksum == nil || *m.OffloadChecksum != -3 {
		t.Fatalf("manifest after mark %+v", m)
	}
	// An active row's manifest has no point.
	if err := h.meta.SetState(ctx, "a", meta.StateActive); err != nil {
		t.Fatal(err)
	}
	if err := h.svc.writeManifestLocked(ctx, "a", true); err != nil {
		t.Fatal(err)
	}
	raw := readRaw(t, h.store, ManifestKey("a"))
	var fields map[string]any
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	if _, ok := fields["offload_txid"]; ok {
		t.Fatalf("active manifest has an offload point: %s", raw)
	}
	if _, ok := fields["offload_checksum"]; ok {
		t.Fatalf("active manifest has an offload point: %s", raw)
	}
}

func readRaw(t *testing.T, st Store, key string) []byte {
	t.Helper()
	rc, err := st.Get(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	b, err := io.ReadAll(rc)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func readManifest(t *testing.T, st Store, id string) Manifest {
	t.Helper()
	var m Manifest
	if err := json.Unmarshal(readRaw(t, st, ManifestKey(id)), &m); err != nil {
		t.Fatal(err)
	}
	return m
}

// tamperStore flips one byte of every level-9 object read with Get.
type tamperStore struct{ Store }

func (s tamperStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	rc, err := s.Store.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	b, err := io.ReadAll(rc)
	if err != nil {
		return nil, err
	}
	if level, _, _, ok := ParseLTXKey(key); ok && level == SnapshotLevel {
		b[len(b)/2] ^= 0xff
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}

func TestSnapshotClosedVerifiesStoredCopy(t *testing.T) {
	h := newHarness(t, func(o *Options) { o.Store = tamperStore{o.Store} })
	h.closedWithRows("a")
	before := h.state("a")
	if _, _, err := h.svc.SnapshotClosed(context.Background(), "a"); err == nil || !strings.Contains(err.Error(), "verify snapshot") {
		t.Fatalf("got %v, want a verification error", err)
	}
	if after := h.state("a"); !reflect.DeepEqual(after.LastSnapshotAt, before.LastSnapshotAt) {
		t.Fatalf("state changed: before %+v, after %+v", before, after)
	}
}

// TestSeedRestoredStateContinuesChain: after a closed database's snapshot is
// restored into an empty directory and the state seeded, the next open
// ships new commits as level-0 files above the restored TXID and uploads no
// snapshot, even with the last snapshot older than the snapshot interval.
func TestSeedRestoredStateContinuesChain(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	h.closedWithRows("a")
	txid, sum, err := h.svc.SnapshotClosed(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(h.dataDir + "/dbs/a"); err != nil {
		t.Fatal(err)
	}
	// A stale state: an old snapshot time and a WAL position.
	st := h.state("a")
	old := time.Now().Add(-48 * time.Hour)
	st.LastSnapshotAt = &old
	st.WALOffset, st.WALSalt1 = 4096, 7
	st.CleanChecksum = nil
	if err := h.meta.PutBackupStateUrgent(ctx, st); err != nil {
		t.Fatal(err)
	}
	res, err := RestoreDBWith(ctx, h.store, h.eng, h.dataDir, "a", nil, RestoreOptions{SkipIntegrityCheck: true})
	if err != nil {
		t.Fatal(err)
	}
	if res.TXID != txid || res.PostApplyChecksum != sum {
		t.Fatalf("restore %+v, want txid %d checksum %d", res, txid, sum)
	}
	now := time.Now()
	if err := SeedRestoredState(ctx, h.meta, "a", res.TXID, res.PostApplyChecksum, now); err != nil {
		t.Fatal(err)
	}
	got := h.state("a")
	if got.Chain != st.Chain || got.TXID != txid || got.CleanChecksum == nil || *got.CleanChecksum != sum ||
		posOf(got) != (WALPos{}) || got.Sealed || got.LastSnapshotAt == nil || !got.LastSnapshotAt.Equal(now.Truncate(time.Millisecond)) {
		t.Fatalf("seeded state %+v", got)
	}
	var snapPuts atomic.Int32
	h.store.failPut(func(key string) bool {
		if strings.Contains(key, "/ltx/9/") {
			snapPuts.Add(1)
		}
		return false
	})
	snaps := len(h.keys("a", SnapshotLevel))
	db := h.open("a")
	c := h.conn(db)
	h.sync("a")
	r := h.rep("a")
	r.mu.Lock()
	snapshotting := r.snapshotting
	r.mu.Unlock()
	if snapshotting || snapPuts.Load() != 0 {
		t.Fatalf("snapshot after open: running %v, puts %d", snapshotting, snapPuts.Load())
	}
	exec(t, c, "INSERT INTO t (v) VALUES ('three')")
	h.sync("a")
	if got := h.state("a"); got.Chain != st.Chain || got.TXID != txid+1 {
		t.Fatalf("after write: %+v", got)
	}
	found := false
	for _, k := range h.keys("a", 0) {
		found = found || k == (ltxKey{txid + 1, txid + 1})
	}
	if !found || len(h.keys("a", SnapshotLevel)) != snaps || snapPuts.Load() != 0 {
		t.Fatalf("level 0 %+v, snapshots %+v, snapshot puts %d", h.keys("a", 0), h.keys("a", SnapshotLevel), snapPuts.Load())
	}
	h.assertRestoreMatches("a", c)
	c.Close()
	h.close("a", db)
}
