package backup

import (
	"context"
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
	waitFor(t, "first snapshot", func() bool { return len(h.keys("a", SnapshotLevel)) == 1 })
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
