package backup

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestOnSyncReportsSyncs(t *testing.T) {
	var mu sync.Mutex
	var errs []error
	h := newHarness(t, func(o *Options) {
		noBackgroundSync(o)
		o.OnSync = func(d time.Duration, err error) {
			if d <= 0 {
				t.Errorf("sync duration %v", d)
			}
			mu.Lock()
			errs = append(errs, err)
			mu.Unlock()
		}
	})
	synced := func(failed bool) func() bool {
		return func() bool {
			mu.Lock()
			defer mu.Unlock()
			for _, err := range errs {
				if (err != nil) == failed {
					return true
				}
			}
			return false
		}
	}
	db := h.open("a")
	defer h.close("a", db)
	waitFor(t, "a successful sync", synced(false))
	if synced(true)() {
		t.Fatalf("failure reported: %v", errs)
	}
	h.store.fail.Store(true)
	exec(t, h.conn(db), "CREATE TABLE t (v)")
	if err := h.rep("a").Sync(context.Background()); err == nil {
		t.Fatal("sync succeeded with a failing store")
	}
	if !synced(true)() {
		t.Fatal("failed sync not reported")
	}
	h.store.fail.Store(false)
}

func TestPendingManifestsAfterSweep(t *testing.T) {
	h, ms := newManifestHarness(t)
	for _, id := range []string{"a", "b", "c"} {
		createDB(t, h, id)
		if err := h.meta.MarkManifestPending(context.Background(), id); err != nil {
			t.Fatal(err)
		}
	}
	if n := h.svc.PendingManifests(); n != 0 {
		t.Fatalf("pending before a sweep = %d", n)
	}
	ms.failures.Store(-1)
	h.svc.sweepManifests(context.Background())
	if n := h.svc.PendingManifests(); n != 3 {
		t.Fatalf("pending after a failed sweep = %d, want 3", n)
	}
	ms.failures.Store(0)
	h.svc.sweepManifests(context.Background())
	if n := h.svc.PendingManifests(); n != 0 {
		t.Fatalf("pending after a successful sweep = %d, want 0", n)
	}
}

func TestMetaBackupLastSuccess(t *testing.T) {
	h := newHarness(t, nil)
	mb := &MetaBackup{Store: h.store, NodeID: "n1", Meta: h.meta, MetaPath: h.metaPath}
	if !mb.LastSuccess().IsZero() {
		t.Fatalf("LastSuccess before an upload = %v", mb.LastSuccess())
	}
	h.store.fail.Store(true)
	if err := mb.Final(context.Background()); err == nil {
		t.Fatal("upload succeeded with a failing store")
	}
	if !mb.LastSuccess().IsZero() {
		t.Fatalf("LastSuccess after a failed upload = %v", mb.LastSuccess())
	}
	h.store.fail.Store(false)
	before := time.Now()
	if err := mb.Final(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := mb.LastSuccess(); got.Before(before) || got.After(time.Now()) {
		t.Fatalf("LastSuccess = %v, want after %v", got, before)
	}
}
