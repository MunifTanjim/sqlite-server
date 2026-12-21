package backup

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

func TestManifestWrittenAtChainStart(t *testing.T) {
	h := newHarness(t, nil)
	created := time.UnixMilli(1700000000000)
	if err := h.meta.CreateDatabase(context.Background(), meta.Database{ID: "a", TenantID: "t1", CreatedAt: created, MaxSizeBytes: 123456}); err != nil {
		t.Fatal(err)
	}
	db := h.open("a")
	defer h.close("a", db)
	waitFor(t, "manifest", func() bool {
		ms, err := ReadManifests(context.Background(), h.store)
		return err == nil && len(ms) == 1
	})
	ms, _ := ReadManifests(context.Background(), h.store)
	m := ms[0]
	if m.ID != "a" || m.TenantID != "t1" || m.MaxSizeBytes != 123456 || !m.CreatedAt.Equal(created) || m.DeletedAt != nil {
		t.Fatalf("manifest %+v", m)
	}
}

func TestManifestFailureDoesNotStallSync(t *testing.T) {
	h := newHarness(t, nil)
	if err := h.meta.CreateDatabase(context.Background(), meta.Database{ID: "a", TenantID: "t1", CreatedAt: time.Now(), MaxSizeBytes: 1 << 20}); err != nil {
		t.Fatal(err)
	}
	h.store.failPut(func(key string) bool { return key == ManifestKey("a") })
	db := h.open("a")
	defer h.close("a", db)
	waitFor(t, "first snapshot", func() bool { return len(h.keys("a", SnapshotLevel)) == 1 && h.state("a").Chain != 0 })
	if st := h.state("a"); st.Chain != 1 {
		t.Fatalf("state %+v", st)
	}
}

func TestReadManifestsAndPurge(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	for _, id := range []string{"ab", "abc"} {
		m := Manifest{ID: id, TenantID: "t", MaxSizeBytes: 1, CreatedAt: time.UnixMilli(1000)}
		if id == "ab" {
			d := time.UnixMilli(2000)
			m.DeletedAt = &d
		}
		if err := h.svc.WriteManifest(ctx, m); err != nil {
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
	m := ManifestOf(d)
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
		if err := h.svc.WriteManifest(ctx, Manifest{ID: id, TenantID: "t", CreatedAt: time.UnixMilli(1000)}); err != nil {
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
