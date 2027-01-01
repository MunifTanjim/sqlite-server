package backup

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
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
	}
	ms, err := ReadManifests(ctx, h.store)
	if err != nil || len(ms) != 2 || ms[0].ID != "ab" || ms[0].DeletedAt == nil || ms[1].ID != "abc" || ms[1].DeletedAt != nil {
		t.Fatalf("manifests %+v, %v", ms, err)
	}

	if err := h.meta.PutBackupState(ctx, meta.BackupState{DatabaseID: "ab", Chain: 1, UpdatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if err := h.svc.Purge(ctx, "ab"); err != nil {
		t.Fatal(err)
	}
	objs, _ := h.store.List(ctx, "dbs/")
	for _, o := range objs {
		if len(o.Key) < 8 || o.Key[:8] != "dbs/abc/" {
			t.Fatalf("object %s survived purge of ab", o.Key)
		}
	}
	if len(objs) != 2 {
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
	if err := h.svc.Purge(context.Background(), "a"); err == nil {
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

func TestWriteManifestWithUsage(t *testing.T) {
	h, _ := newManifestHarness(t)
	ctx := context.Background()
	createDB(t, h, "a")
	createTokens(t, h.meta, "a")
	applyUsage(t, h.meta, "a")
	if err := h.svc.writeManifestLocked(ctx, "a", false); err != nil {
		t.Fatal(err)
	}
	if err := h.svc.WriteManifestWithUsage(ctx, "a"); err != nil {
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
