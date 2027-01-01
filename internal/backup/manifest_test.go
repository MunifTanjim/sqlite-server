package backup

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

func TestReadManifestsAndPurge(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	for _, id := range []string{"ab", "abc"} {
		m := Manifest{ID: id, TenantID: "t", MaxSizeBytes: 1, CreatedAt: time.UnixMilli(1000)}
		if id == "ab" {
			d := time.UnixMilli(2000)
			m.DeletedAt = &d
		}
		if err := writeManifest(ctx, h.store, m); err != nil {
			t.Fatal(err)
		}
		if err := h.store.Put(ctx, LTXKey(id, 0, 2, 2), strings.NewReader("x")); err != nil {
			t.Fatal(err)
		}
		if err := CreateOwner(ctx, h.store, id, Owner{Node: "n", Generation: 1, State: OwnerOwned}); err != nil {
			t.Fatal(err)
		}
	}
	ms, err := ReadManifests(ctx, h.store)
	if err != nil || len(ms) != 2 || ms[0].ID != "ab" || ms[0].DeletedAt == nil || ms[1].ID != "abc" || ms[1].DeletedAt != nil {
		t.Fatalf("manifests %+v, %v", ms, err)
	}

	if err := h.meta.PutBackupState(ctx, meta.BackupState{DatabaseID: "ab", Chain: 1, UpdatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if err := h.svc.Purge(ctx, "ab", "n"); err != nil {
		t.Fatal(err)
	}
	objs, _ := h.store.List(ctx, "dbs/")
	for _, o := range objs {
		if len(o.Key) < 8 || o.Key[:8] != "dbs/abc/" {
			t.Fatalf("object %s survived purge of ab", o.Key)
		}
	}
	if len(objs) != 3 {
		t.Fatalf("abc objects = %v", objs)
	}
	if st, err := h.meta.GetBackupState(ctx, "ab"); err != nil || st.Chain != 0 {
		t.Fatalf("backup state after purge: %+v, %v", st, err)
	}
}

func TestPurgeRefusesActiveReplicator(t *testing.T) {
	h := newHarness(t, nil)
	db := h.open("a")
	defer h.close("a", db)
	if err := h.svc.Purge(context.Background(), "a", "n"); err == nil {
		t.Fatal("Purge succeeded while the replicator was running")
	}
}

func TestManifestOfUTCMilliseconds(t *testing.T) {
	zone := time.FixedZone("x", 6*3600)
	at := func(ns int) time.Time { return time.Date(2026, 1, 2, 3, 4, 5, ns, zone) }
	deleted := at(123456789)
	d := meta.Database{ID: "a", CreatedAt: at(987654321), DeletedAt: &deleted, UpdatedAt: at(555555555)}
	m := ManifestOf(d, nil, nil)
	check := func(name string, got time.Time, want time.Time) {
		t.Helper()
		if got.Location() != time.UTC || !got.Equal(want) || got.Nanosecond()%1e6 != 0 {
			t.Fatalf("%s = %v (%v), want %v UTC", name, got, got.Location(), want)
		}
	}
	check("CreatedAt", m.CreatedAt, time.Date(2026, 1, 1, 21, 4, 5, 987000000, time.UTC))
	check("DeletedAt", *m.DeletedAt, time.Date(2026, 1, 1, 21, 4, 5, 123000000, time.UTC))
	check("UpdatedAt", m.UpdatedAt, time.Date(2026, 1, 1, 21, 4, 5, 555000000, time.UTC))
	if d.DeletedAt != &deleted || !deleted.Equal(at(123456789)) {
		t.Fatal("ManifestOf modified its input")
	}

	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	var back Manifest
	if err := json.Unmarshal(b, &back); err != nil {
		t.Fatal(err)
	}
	if !back.UpdatedAt.Equal(m.UpdatedAt) || !back.CreatedAt.Equal(m.CreatedAt) {
		t.Fatalf("round trip: %+v, want %+v", back, m)
	}
	if !strings.Contains(string(b), `"updated_at"`) {
		t.Fatalf("json = %s", b)
	}
}

func TestReadManifestsSkipsDirsWithoutManifest(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	for _, id := range []string{"c", "a"} {
		if err := writeManifest(ctx, h.store, Manifest{ID: id, TenantID: "t", CreatedAt: time.UnixMilli(1000)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := h.store.Put(ctx, LTXKey("b", 0, 2, 2), strings.NewReader("x")); err != nil {
		t.Fatal(err)
	}
	ms, err := ReadManifests(ctx, h.store)
	if err != nil || len(ms) != 2 || ms[0].ID != "a" || ms[1].ID != "c" {
		t.Fatalf("manifests %+v, %v", ms, err)
	}
}

// clearPending clears the manifest flag of id for the row version written,
// at the flag's current generation.
func clearPending(ctx context.Context, ms *meta.Store, id string, written time.Time) error {
	_, gen, err := ms.ManifestPending(ctx, id)
	if err != nil {
		return err
	}
	return ms.ClearManifestPending(ctx, id, written, gen)
}

func createTokens(t *testing.T, ms *meta.Store, id string) {
	t.Helper()
	ctx := context.Background()
	exp := time.UnixMilli(1_700_000_500_000)
	for _, tk := range []meta.Token{
		{JTI: "j1", DatabaseID: id, Access: "rw", CreatedAt: time.UnixMilli(1_700_000_000_000), ExpiresAt: &exp},
		{JTI: "j2", DatabaseID: id, Access: "ro", CreatedAt: time.UnixMilli(1_700_000_001_000)},
	} {
		if err := ms.CreateToken(ctx, tk); err != nil {
			t.Fatal(err)
		}
	}
	if err := ms.RevokeToken(ctx, "j2", time.UnixMilli(1_700_000_002_345)); err != nil {
		t.Fatal(err)
	}
}

func wantTokens() []ManifestToken {
	exp := time.UnixMilli(1_700_000_500_000).UTC()
	rev := time.UnixMilli(1_700_000_002_345).UTC()
	return []ManifestToken{
		{JTI: "j1", Access: "rw", CreatedAt: time.UnixMilli(1_700_000_000_000).UTC(), ExpiresAt: &exp},
		{JTI: "j2", Access: "ro", CreatedAt: time.UnixMilli(1_700_000_001_000).UTC(), RevokedAt: &rev},
	}
}

func rawFields(t *testing.T, st Store, id string) map[string]json.RawMessage {
	t.Helper()
	var f map[string]json.RawMessage
	if err := json.Unmarshal(readRaw(t, st, ManifestKey(id)), &f); err != nil {
		t.Fatal(err)
	}
	return f
}

func TestManifestCarriesTokens(t *testing.T) {
	h, _ := newManifestHarness(t)
	ctx := context.Background()
	createDB(t, h, "a")
	createTokens(t, h.meta, "a")
	if err := h.svc.WriteManifestOf(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	m := readManifest(t, h.store, "a")
	if !reflect.DeepEqual(m.Tokens, wantTokens()) {
		t.Fatalf("tokens\n got %+v\nwant %+v", m.Tokens, wantTokens())
	}
	if p := h.pending(); len(p) != 0 {
		t.Fatalf("pending %v", p)
	}
	f := rawFields(t, h.store, "a")
	var toks []map[string]any
	if err := json.Unmarshal(f["tokens"], &toks); err != nil || len(toks) != 2 {
		t.Fatalf("tokens json %s, %v", f["tokens"], err)
	}
	for _, k := range []string{"jti", "access", "created_at", "expires_at", "revoked_at"} {
		if _, ok := toks[0][k]; !ok {
			t.Fatalf("token json lacks %q: %s", k, f["tokens"])
		}
	}
}

// A database without tokens has an empty list, not a missing one.
func TestManifestEmptyTokens(t *testing.T) {
	h, _ := newManifestHarness(t)
	createDB(t, h, "a")
	if err := h.svc.WriteManifestOf(context.Background(), "a"); err != nil {
		t.Fatal(err)
	}
	if got := string(rawFields(t, h.store, "a")["tokens"]); got != "[]" {
		t.Fatalf("tokens = %s, want []", got)
	}
}

func applyUsage(t *testing.T, ms *meta.Store, id string) {
	t.Helper()
	if err := ms.ApplyUsage(context.Background(), []meta.UsageDelta{
		{DatabaseID: id, TenantID: "t", Month: "2026-11", RowsRead: 7, RowsWritten: 1},
		{DatabaseID: id, TenantID: "t", Month: "2026-12", RowsRead: 5, Active: true},
	}, time.UnixMilli(5000)); err != nil {
		t.Fatal(err)
	}
}

func TestSweepWritesManifestWithoutUsage(t *testing.T) {
	h, ms := newManifestHarness(t)
	createDB(t, h, "a")
	createTokens(t, h.meta, "a")
	applyUsage(t, h.meta, "a")
	h.svc.sweepManifests(context.Background())
	if n := ms.puts.Load(); n != 1 {
		t.Fatalf("manifest puts %d, want 1", n)
	}
	f := rawFields(t, h.store, "a")
	if _, ok := f["usage"]; ok {
		t.Fatalf("swept manifest has usage: %s", readRaw(t, h.store, ManifestKey("a")))
	}
	if m := readManifest(t, h.store, "a"); !reflect.DeepEqual(m.Tokens, wantTokens()) {
		t.Fatalf("swept manifest tokens %+v", m.Tokens)
	}
}

func TestReleaseManifestCarriesUsage(t *testing.T) {
	h, _ := newManifestHarness(t)
	ctx := context.Background()
	createDB(t, h, "a")
	createTokens(t, h.meta, "a")
	applyUsage(t, h.meta, "a")
	if err := h.svc.writeManifestLocked(ctx, "a", false); err != nil {
		t.Fatal(err)
	}
	if err := h.svc.Release(ctx, "a", nil); err != nil {
		t.Fatal(err)
	}
	m := readManifest(t, h.store, "a")
	want := []ManifestUsage{
		{Month: "2026-11", RowsRead: 7, RowsWritten: 1, QuotaRowsRead: 7, QuotaRowsWritten: 1},
		{Month: "2026-12", RowsRead: 5, QuotaRowsRead: 5, Active: true},
	}
	if !reflect.DeepEqual(m.Usage, want) {
		t.Fatalf("usage\n got %+v\nwant %+v", m.Usage, want)
	}
	if !reflect.DeepEqual(m.Tokens, wantTokens()) {
		t.Fatalf("tokens %+v", m.Tokens)
	}
	f := rawFields(t, h.store, "a")
	var rows []map[string]any
	if err := json.Unmarshal(f["usage"], &rows); err != nil || len(rows) != 2 {
		t.Fatalf("usage json %s, %v", f["usage"], err)
	}
	for _, k := range []string{"month", "rows_read", "rows_written", "quota_rows_read", "quota_rows_written", "active"} {
		if _, ok := rows[0][k]; !ok {
			t.Fatalf("usage json lacks %q: %s", k, f["usage"])
		}
	}
}

func TestOffloadManifestCarriesTokens(t *testing.T) {
	h, _ := newManifestHarness(t)
	ctx := context.Background()
	createDB(t, h, "a")
	createTokens(t, h.meta, "a")
	applyUsage(t, h.meta, "a")
	if err := h.svc.WriteOffloadManifest(ctx, "a", meta.OffloadPoint{TXID: 9, Checksum: -3}); err != nil {
		t.Fatal(err)
	}
	m := readManifest(t, h.store, "a")
	if !reflect.DeepEqual(m.Tokens, wantTokens()) || m.OffloadTXID != 9 {
		t.Fatalf("offload manifest %+v", m)
	}
	if _, ok := rawFields(t, h.store, "a")["usage"]; ok {
		t.Fatal("offload manifest has usage")
	}
}

// Tokens created while manifest puts are in flight, after the writer read
// the tokens, are not lost: the writer rewrites once, and a change during the
// rewrite leaves the flag set for the next write.
func TestTokenCreatedDuringManifestWriteIsNotLost(t *testing.T) {
	h, ms := newManifestHarness(t)
	ctx := context.Background()
	createDB(t, h, "a")
	var n atomic.Int32
	hook := func(key string) {
		if !strings.HasSuffix(key, "/manifest.json") {
			return
		}
		if i := n.Add(1); i <= 2 {
			jti := fmt.Sprintf("late%d", i)
			if err := h.meta.CreateToken(ctx, meta.Token{JTI: jti, DatabaseID: "a", Access: "rw", CreatedAt: time.UnixMilli(int64(i))}); err != nil {
				t.Error(err)
			}
		}
	}
	ms.onPut.Store(&hook)
	if err := h.svc.WriteManifestOf(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if m := readManifest(t, h.store, "a"); len(m.Tokens) != 1 || m.Tokens[0].JTI != "late1" {
		t.Fatalf("tokens after first write %+v, want [late1]", m.Tokens)
	}
	if p := h.pending(); len(p) != 1 {
		t.Fatalf("pending %v, want [a]", p)
	}
	if err := h.svc.WriteManifestOf(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if m := readManifest(t, h.store, "a"); len(m.Tokens) != 2 || m.Tokens[1].JTI != "late2" {
		t.Fatalf("tokens %+v, want [late1 late2]", m.Tokens)
	}
	if p := h.pending(); len(p) != 0 {
		t.Fatalf("pending %v", p)
	}
}

func TestReleaseWritesManifestAndMarksRow(t *testing.T) {
	h, _ := newManifestHarness(t)
	ctx := context.Background()
	createDB(t, h, "a")
	createTokens(t, h.meta, "a")
	applyUsage(t, h.meta, "a")
	p := &meta.OffloadPoint{TXID: 12, Checksum: -5}
	if err := h.svc.Release(ctx, "a", p); err != nil {
		t.Fatal(err)
	}
	m := readManifest(t, h.store, "a")
	if m.OffloadTXID != 12 || m.OffloadChecksum == nil || *m.OffloadChecksum != -5 {
		t.Fatalf("release point %d %v, want 12 -5", m.OffloadTXID, m.OffloadChecksum)
	}
	if !reflect.DeepEqual(m.Tokens, wantTokens()) || len(m.Usage) != 2 {
		t.Fatalf("release manifest %+v", m)
	}
	d, err := h.meta.GetDatabase(ctx, "a")
	if err != nil || d.State != meta.StateReleased || d.Offload == nil || *d.Offload != *p {
		t.Fatalf("row %+v, %v", d, err)
	}
	if p := h.pending(); len(p) != 0 {
		t.Fatalf("pending %v", p)
	}
	if err := h.svc.Release(ctx, "a", p); !errors.Is(err, ErrReleased) {
		t.Fatalf("second release: %v, want ErrReleased", err)
	}
}

// A token created after the release manifest was built but before the row
// is marked is in the manifest: the mark is refused and the manifest
// rewritten.
func TestReleaseCarriesTokenCreatedDuringWrite(t *testing.T) {
	h, ms := newManifestHarness(t)
	ctx := context.Background()
	createDB(t, h, "a")
	var n atomic.Int32
	hook := func(key string) {
		if strings.HasSuffix(key, "/manifest.json") && n.Add(1) == 1 {
			if err := h.meta.CreateToken(ctx, meta.Token{JTI: "late", DatabaseID: "a", Access: "rw", CreatedAt: time.UnixMilli(1)}); err != nil {
				t.Error(err)
			}
		}
	}
	ms.onPut.Store(&hook)
	if err := h.svc.Release(ctx, "a", nil); err != nil {
		t.Fatal(err)
	}
	if m := readManifest(t, h.store, "a"); len(m.Tokens) != 1 || m.Tokens[0].JTI != "late" || m.OffloadChecksum != nil {
		t.Fatalf("release manifest %+v, want token late and no point", m)
	}
	if n.Load() != 2 {
		t.Fatalf("manifest puts %d, want 2", n.Load())
	}
}

// Once released, the database's manifest belongs to the node that owns it:
// no writer on this node replaces it.
func TestNoManifestWriteAfterRelease(t *testing.T) {
	h, ms := newManifestHarness(t)
	ctx := context.Background()
	createDB(t, h, "a")
	if err := h.svc.Release(ctx, "a", &meta.OffloadPoint{TXID: 3, Checksum: 4}); err != nil {
		t.Fatal(err)
	}
	before := string(readRaw(t, h.store, ManifestKey("a")))
	puts := ms.puts.Load()
	if err := h.meta.MarkManifestPending(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	h.svc.sweepManifests(ctx)
	if p := h.pending(); len(p) != 0 {
		t.Fatalf("pending after sweep %v", p)
	}
	if err := h.meta.MarkManifestPending(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if err := h.svc.WriteManifestOf(ctx, "a"); !errors.Is(err, ErrReleased) {
		t.Fatalf("WriteManifestOf: %v, want ErrReleased", err)
	}
	if err := h.svc.writeManifestLocked(ctx, "a", true); !errors.Is(err, ErrReleased) {
		t.Fatalf("forced write: %v, want ErrReleased", err)
	}
	if err := h.svc.WriteOffloadManifest(ctx, "a", meta.OffloadPoint{TXID: 9}); !errors.Is(err, ErrReleased) {
		t.Fatalf("WriteOffloadManifest: %v, want ErrReleased", err)
	}
	if got := string(readRaw(t, h.store, ManifestKey("a"))); got != before || ms.puts.Load() != puts {
		t.Fatalf("manifest replaced after release:\n%s\nwas\n%s", got, before)
	}
	if h.svc.PendingManifests() != 0 {
		t.Fatalf("pending manifests %d", h.svc.PendingManifests())
	}
}

func TestReleaseRefusesDeletedRow(t *testing.T) {
	h, _ := newManifestHarness(t)
	ctx := context.Background()
	createDB(t, h, "a")
	if err := h.meta.DeleteDatabase(ctx, "a", time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := h.svc.Release(ctx, "a", nil); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("got %v, want ErrNotFound", err)
	}
}

func TestManifestOfReleasedCarriesPoint(t *testing.T) {
	d := meta.Database{ID: "a", State: meta.StateReleased, Offload: &meta.OffloadPoint{TXID: 7, Checksum: -1}}
	m := ManifestOf(d, nil, nil)
	if m.OffloadTXID != 7 || m.OffloadChecksum == nil || *m.OffloadChecksum != -1 {
		t.Fatalf("got %+v", m)
	}
	d.State = meta.StateActive
	if m := ManifestOf(d, nil, nil); m.OffloadTXID != 0 || m.OffloadChecksum != nil {
		t.Fatalf("active row carries a point: %+v", m)
	}
}

// A token change committed after the release is never taken for written,
// even once another writer has seen the flag: every later write reports
// ErrReleased, so the admin call answers 421 instead of success.
func TestTokenChangeAfterReleaseIsReported(t *testing.T) {
	h, _ := newManifestHarness(t)
	ctx := context.Background()
	createDB(t, h, "a")
	createTokens(t, h.meta, "a")
	if err := h.svc.Release(ctx, "a", nil); err != nil {
		t.Fatal(err)
	}
	if err := h.meta.RevokeToken(ctx, "j1", time.UnixMilli(1_700_000_009_000)); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := h.svc.WriteManifestOf(ctx, "a"); !errors.Is(err, ErrReleased) {
			t.Fatalf("write %d: %v, want ErrReleased", i, err)
		}
	}
	if p, _, err := h.meta.ManifestPending(ctx, "a"); err != nil || !p {
		t.Fatalf("flag %v, %v; want kept", p, err)
	}
	// Even with the flag cleared by hand.
	_, gen, _ := h.meta.ManifestPending(ctx, "a")
	if _, err := h.meta.GetDatabase(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if err := h.meta.ClearManifestPending(ctx, "a", time.Time{}, gen); err != nil {
		t.Fatal(err)
	}
	if err := h.svc.WriteManifestOf(ctx, "a"); !errors.Is(err, ErrReleased) {
		t.Fatalf("write without flag: %v, want ErrReleased", err)
	}
}

// A failed release that may have stored its manifest flags the row, so the
// sweeper replaces it with the manifest of the row that stays here.
func TestFailedReleaseFlagsManifest(t *testing.T) {
	h, ms := newManifestHarness(t)
	ctx := context.Background()
	createDB(t, h, "a")
	if err := h.svc.WriteManifestOf(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if p := h.pending(); len(p) != 0 {
		t.Fatalf("pending %v", p)
	}
	ms.failures.Store(-1)
	err := h.svc.Release(ctx, "a", &meta.OffloadPoint{TXID: 1})
	ms.failures.Store(0)
	if err == nil {
		t.Fatal("release succeeded with failing puts")
	}
	if d, _ := h.meta.GetDatabase(ctx, "a"); d.State != meta.StateActive {
		t.Fatalf("row %+v", d)
	}
	if p := h.pending(); len(p) != 1 || p[0] != "a" {
		t.Fatalf("pending %v, want [a]", p)
	}
	// The id is not fenced: the row is still this node's.
	if err := h.svc.WriteManifestOf(ctx, "a"); err != nil {
		t.Fatal(err)
	}
}

// After a release, or a fence, the service writes and deletes nothing under
// the database's prefix; ownership records go through Store, unfenced.
func TestFenceRefusesBucketWrites(t *testing.T) {
	h, _ := newManifestHarness(t)
	ctx := context.Background()
	createDB(t, h, "a")
	createDB(t, h, "b")
	if err := h.svc.Release(ctx, "a", nil); err != nil {
		t.Fatal(err)
	}
	h.svc.Fence("b")
	for _, id := range []string{"a", "b"} {
		st := h.svc.o.Store
		key := LTXKey(id, 0, 1, 1)
		if err := st.Put(ctx, key, strings.NewReader("x")); !errors.Is(err, ErrFenced) {
			t.Fatalf("%s put: %v", id, err)
		}
		if err := st.PutIfNotExist(ctx, key, strings.NewReader("x")); !errors.Is(err, ErrFenced) {
			t.Fatalf("%s put if not exist: %v", id, err)
		}
		if err := st.Delete(ctx, ManifestKey(id)); !errors.Is(err, ErrFenced) {
			t.Fatalf("%s delete: %v", id, err)
		}
		if err := st.DeletePrefix(ctx, DBRoot(id)+"/"); !errors.Is(err, ErrFenced) {
			t.Fatalf("%s delete prefix: %v", id, err)
		}
		if err := h.svc.Purge(ctx, id, "n"); err == nil {
			t.Fatalf("%s purged while fenced", id)
		}
		if err := CreateOwner(ctx, h.svc.Store(), id, Owner{Node: "n", State: OwnerReleased}); err != nil {
			t.Fatalf("%s owner through Store: %v", id, err)
		}
	}
	if err := h.svc.o.Store.Put(ctx, LTXKey("ab", 0, 1, 1), strings.NewReader("x")); err != nil {
		t.Fatalf("another id fenced: %v", err)
	}
	h.svc.Unfence("b")
	if err := h.svc.o.Store.Put(ctx, LTXKey("b", 0, 1, 1), strings.NewReader("x")); err != nil {
		t.Fatalf("after unfence: %v", err)
	}
}

func TestFenceAtStart(t *testing.T) {
	h, _ := newManifestHarness(t)
	ctx := context.Background()
	createDB(t, h, "a")
	createDB(t, h, "r")
	createDB(t, h, "p")
	if err := h.meta.SetState(ctx, "r", meta.StateReleased); err != nil {
		t.Fatal(err)
	}
	if err := h.meta.DeleteDatabase(ctx, "p", time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := h.meta.MarkPurged(ctx, "p", time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := h.svc.FenceAtStart(ctx); err != nil {
		t.Fatal(err)
	}
	// Every database until its ownership is checked; purged ones have no
	// backup left.
	if !h.svc.Fenced("r") || !h.svc.Fenced("a") || h.svc.Fenced("p") {
		t.Fatalf("fenced r %v, a %v, p %v", h.svc.Fenced("r"), h.svc.Fenced("a"), h.svc.Fenced("p"))
	}
	// No close-time maintenance is queued for a fenced id.
	h.svc.queueMaintenance("r", nil)
	h.svc.mu.Lock()
	queued := h.svc.maint["r"] != nil
	h.svc.mu.Unlock()
	if queued {
		t.Fatal("maintenance queued for a fenced id")
	}
}

// purgeLogStore lists keys in reverse order, so a purge relying on list
// order would delete owner.json first, and records each delete.
type purgeLogStore struct {
	Store
	mu       sync.Mutex
	deleted  []string
	onDelete func(key string)
}

func (s *purgeLogStore) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	objs, err := s.Store.List(ctx, prefix)
	slices.Reverse(objs)
	return objs, err
}

func (s *purgeLogStore) Delete(ctx context.Context, key string) error {
	s.mu.Lock()
	s.deleted = append(s.deleted, key)
	fn := s.onDelete
	s.mu.Unlock()
	if fn != nil {
		fn(key)
	}
	return s.Store.Delete(ctx, key)
}

func newPurgeHarness(t *testing.T, owner *Owner) (*harness, *purgeLogStore) {
	t.Helper()
	var ps *purgeLogStore
	h := newHarness(t, func(o *Options) {
		ps = &purgeLogStore{Store: o.Store}
		o.Store = ps
	})
	ctx := context.Background()
	if err := writeManifest(ctx, h.store, Manifest{ID: "a", TenantID: "t", MaxSizeBytes: 1, CreatedAt: time.UnixMilli(1000)}); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{LTXKey("a", 0, 1, 1), LTXKey("a", 0, 2, 2)} {
		if err := h.store.Put(ctx, k, strings.NewReader("x")); err != nil {
			t.Fatal(err)
		}
	}
	if owner != nil {
		if err := CreateOwner(ctx, h.store, "a", *owner); err != nil {
			t.Fatal(err)
		}
	}
	if err := h.meta.PutBackupState(ctx, meta.BackupState{DatabaseID: "a", Chain: 1, UpdatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	return h, ps
}

func (h *harness) prefixKeys(id string) []string {
	h.t.Helper()
	objs, err := h.store.List(context.Background(), DBRoot(id)+"/")
	if err != nil {
		h.t.Fatal(err)
	}
	var out []string
	for _, o := range objs {
		out = append(out, o.Key)
	}
	return out
}

func TestPurgeDeletesOwnerLast(t *testing.T) {
	h, ps := newPurgeHarness(t, &Owner{Node: "n", Generation: 1, State: OwnerOwned})
	if err := h.svc.Purge(context.Background(), "a", "n"); err != nil {
		t.Fatal(err)
	}
	if k := h.prefixKeys("a"); len(k) != 0 {
		t.Fatalf("keys after purge: %v", k)
	}
	if n := len(ps.deleted); n != 4 || ps.deleted[n-1] != OwnerKey("a") {
		t.Fatalf("deletes %v, want owner.json last of 4", ps.deleted)
	}
	if st, err := h.meta.GetBackupState(context.Background(), "a"); err != nil || st.Chain != 0 {
		t.Fatalf("backup state after purge: %+v, %v", st, err)
	}
}

// A missing record means an earlier purge already deleted the backup: the
// keys present now are another node's.
func TestPurgeWithoutOwnerDeletesNothing(t *testing.T) {
	h, ps := newPurgeHarness(t, nil)
	before := h.prefixKeys("a")
	if err := h.svc.Purge(context.Background(), "a", "n"); err != nil {
		t.Fatal(err)
	}
	if after := h.prefixKeys("a"); !reflect.DeepEqual(after, before) || len(ps.deleted) != 0 {
		t.Fatalf("keys %v -> %v, deletes %v", before, after, ps.deleted)
	}
	if st, err := h.meta.GetBackupState(context.Background(), "a"); err != nil || st.Chain != 0 {
		t.Fatalf("backup state after purge: %+v, %v", st, err)
	}
}

func TestPurgeOwnedElsewhereDeletesNothing(t *testing.T) {
	h, ps := newPurgeHarness(t, &Owner{Node: "other", Generation: 2, State: OwnerOwned})
	before := h.prefixKeys("a")
	if err := h.svc.Purge(context.Background(), "a", "n"); !errors.Is(err, ErrPurgeOwnedElsewhere) {
		t.Fatalf("Purge = %v, want ErrPurgeOwnedElsewhere", err)
	}
	if after := h.prefixKeys("a"); !reflect.DeepEqual(after, before) || len(ps.deleted) != 0 {
		t.Fatalf("keys %v -> %v, deletes %v", before, after, ps.deleted)
	}
}

// A forced adopt that rewrites the record while the purge runs keeps it.
func TestPurgeKeepsOwnerTakenMeanwhile(t *testing.T) {
	h, ps := newPurgeHarness(t, &Owner{Node: "n", Generation: 1, State: OwnerOwned})
	ctx := context.Background()
	var once sync.Once
	ps.onDelete = func(string) {
		once.Do(func() {
			_, v, err := ReadOwner(ctx, h.store, "a")
			if err == nil {
				err = UpdateOwner(ctx, h.store, "a", Owner{Node: "other", Generation: 2, State: OwnerOwned}, v)
			}
			if err != nil {
				t.Error(err)
			}
		})
	}
	if err := h.svc.Purge(ctx, "a", "n"); !errors.Is(err, ErrPurgeOwnedElsewhere) {
		t.Fatalf("Purge = %v, want ErrPurgeOwnedElsewhere", err)
	}
	if o, _, err := ReadOwner(ctx, h.store, "a"); err != nil || o.Node != "other" {
		t.Fatalf("owner %+v, %v", o, err)
	}
}
