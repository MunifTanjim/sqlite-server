package backup

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// After an outage longer than the longest back-off, writes resume within a
// few seconds of the bucket coming back: the probe kicks the failing
// replicator instead of leaving it to its back-off.
func TestProbeResumesSyncAfterOutage(t *testing.T) {
	setVar(t, &probeInterval, 50*time.Millisecond)
	var gets *getFailStore
	h := newHarness(t, func(o *Options) {
		o.NodeID = "n1"
		gets = &getFailStore{Store: o.Store}
		o.Store = gets
	})
	// A back-off far longer than the test's deadline. Set before the
	// replicator starts.
	setVar(t, &retryMin, time.Minute)
	setVar(t, &retryMax, time.Minute)
	db := h.open("a")
	c := h.conn(db)
	exec(t, c, "CREATE TABLE t (v)")
	h.sync("a")
	waitFor(t, "first sync", func() bool { return h.svc.UnsyncedAge("a") == 0 })

	// The bucket goes away: puts and reads fail.
	h.store.fail.Store(true)
	gets.fail.Store(true)
	exec(t, c, "INSERT INTO t VALUES (1)")
	waitFor(t, "a failed sync", func() bool {
		h.svc.mu.Lock()
		defer h.svc.mu.Unlock()
		return h.svc.reps["a"].failing.Load()
	})
	time.Sleep(200 * time.Millisecond) // several probes without an answer
	if h.svc.UnsyncedAge("a") == 0 {
		t.Fatal("write shipped during the outage")
	}

	back := time.Now()
	h.store.fail.Store(false)
	gets.fail.Store(false)
	deadline := back.Add(5 * time.Second)
	for h.svc.UnsyncedAge("a") != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("write not shipped %s after the bucket came back", time.Since(back))
		}
		time.Sleep(10 * time.Millisecond)
	}
	if h.svc.probeKicks.Load() == 0 {
		t.Fatal("shipped without a probe kick")
	}
	h.close("a", db)
	h.svc.Close()
	select {
	case <-h.svc.probeDone:
	case <-time.After(5 * time.Second):
		t.Fatal("probe still running after Close")
	}
}

// While reads answer but syncs keep failing, the probe kicks a failing
// replicator once, not every probe interval.
func TestProbeKicksOncePerFailure(t *testing.T) {
	setVar(t, &probeInterval, 20*time.Millisecond)
	h := newHarness(t, func(o *Options) { o.NodeID = "n1" })
	setVar(t, &retryMin, time.Minute)
	setVar(t, &retryMax, time.Minute)
	db := h.open("a")
	c := h.conn(db)
	exec(t, c, "CREATE TABLE t (v)")
	h.sync("a")
	waitFor(t, "first sync", func() bool { return h.svc.UnsyncedAge("a") == 0 })
	h.store.fail.Store(true)
	exec(t, c, "INSERT INTO t VALUES (1)")
	time.Sleep(500 * time.Millisecond)
	if n := h.svc.probeKicks.Load(); n != 1 {
		t.Fatalf("%d probe kicks, want 1", n)
	}
	h.store.fail.Store(false)
	h.close("a", db)
}

// A put that hangs until its context ends fails the sync within the pass
// timeout, and a later sync ships the write once the store recovers.
func TestHungPutFailsSyncWithinTimeout(t *testing.T) {
	setVar(t, &minPassTimeout, 2*time.Second)
	h := newHarness(t, nil)
	db := h.open("a")
	c := h.conn(db)
	exec(t, c, "CREATE TABLE t (v)")
	h.sync("a")
	waitFor(t, "first sync", func() bool { return h.svc.UnsyncedAge("a") == 0 })

	entered, release := h.blockStore(func(op, key string) bool { return op == "put" && strings.Contains(key, "/ltx/0/") })
	exec(t, c, "INSERT INTO t VALUES (1)")
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("no put")
	}
	hung := time.Now()
	waitFor(t, "the hung sync to fail", func() bool {
		st, err := h.svc.Status(context.Background(), "a")
		return err == nil && st.LastErrorAt != nil && st.LastErrorAt.After(hung.Add(-time.Second))
	})
	if d := time.Since(hung); d > 8*time.Second {
		t.Fatalf("hung sync failed after %s", d)
	}
	release()
	waitFor(t, "the write to ship", func() bool { return h.svc.UnsyncedAge("a") == 0 })
	h.close("a", db)
}

// A sync's timeout leaves room for the snapshot of a large database, which
// a new chain uploads inside the sync.
func TestSnapshotAllowanceGrowsWithSize(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data.db")
	if got := snapshotAllowance(path); got != 0 {
		t.Fatalf("missing file: %s", got)
	}
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(path, 1<<30); err != nil {
		t.Fatal(err)
	}
	if got := snapshotAllowance(path); got != 128*time.Second {
		t.Fatalf("1 GiB: %s, want 128s", got)
	}
}
