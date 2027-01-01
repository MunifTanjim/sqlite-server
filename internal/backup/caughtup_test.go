package backup

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/dbmanager"
	"github.com/MunifTanjim/sqlite-server/internal/engine"
)

func (h *harness) waitFirstSync(id string) {
	h.t.Helper()
	waitFor(h.t, "first sync", func() bool { snap := h.rep(id).snap.Load(); return snap != nil && snap.synced })
}

func TestCaughtUpWithoutWAL(t *testing.T) {
	h := newHarness(t, noBackgroundSync)
	db := h.open("a")
	defer h.close("a", db)
	h.waitFirstSync("a")
	// An open database may have created an empty WAL; a fresh mtime is not
	// trusted yet, so age it as a second of quiet would.
	if _, err := os.Stat(h.dbPath("a") + "-wal"); err == nil {
		h.ageWAL("a")
	}
	h.sync("a")
	if !h.svc.CaughtUp("a") {
		t.Fatal("CaughtUp = false for a database with no writes")
	}
}

func TestCaughtUpFalseWhileUnshipped(t *testing.T) {
	h, ms := newManifestHarness(t)
	db := h.open("a")
	defer h.close("a", db)
	h.waitFirstSync("a")
	c := h.conn(db)
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	exec(t, c, "INSERT INTO t (v) VALUES ('one')")

	gate := make(chan struct{})
	entered := make(chan struct{}, 16)
	hook := func(key string) {
		if strings.Contains(key, "/ltx/") {
			entered <- struct{}{}
			<-gate
		}
	}
	ms.onPut.Store(&hook)
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.sync("a")
	}()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("sync did not reach the store")
	}
	if h.svc.CaughtUp("a") {
		t.Fatal("CaughtUp = true while a write is being uploaded")
	}
	close(gate)
	<-done
	if h.svc.CaughtUp("a") {
		t.Fatal("CaughtUp = true right after shipping, before a sync confirmed nothing is left")
	}
	h.ageWAL("a")
	h.sync("a")
	if !h.svc.CaughtUp("a") {
		t.Fatal("CaughtUp = false after the WAL was shipped and stayed unchanged")
	}
	exec(t, c, "INSERT INTO t (v) VALUES ('two')")
	if h.svc.CaughtUp("a") {
		t.Fatal("CaughtUp = true after a new write")
	}
}

func TestCaughtUpTrueAfterFailedSync(t *testing.T) {
	h := newHarness(t, noBackgroundSync)
	db := h.open("a")
	defer h.close("a", db)
	h.waitFirstSync("a")
	c := h.conn(db)
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	exec(t, c, "INSERT INTO t (v) VALUES ('one')")
	if h.svc.CaughtUp("a") {
		t.Fatal("CaughtUp = true with an unshipped write")
	}
	h.store.fail.Store(true)
	if err := h.rep("a").Sync(context.Background()); err == nil {
		t.Fatal("sync succeeded with a failing store")
	}
	if !h.svc.CaughtUp("a") {
		t.Fatal("CaughtUp = false after a failed sync")
	}
	h.store.fail.Store(false)
	h.sync("a")
	if h.svc.CaughtUp("a") {
		t.Fatal("CaughtUp = true after a successful sync that shipped frames")
	}
}

func TestCaughtUpUnknownID(t *testing.T) {
	h := newHarness(t, noBackgroundSync)
	if !h.svc.CaughtUp("nope") {
		t.Fatal("CaughtUp = false for an unknown id")
	}
}

type lockedBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuf) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func TestIdleCloseWaitsForRecentWrite(t *testing.T) {
	var delay atomic.Bool
	var ms *manifestStore
	h := newHarness(t, func(o *Options) {
		ms = &manifestStore{Store: o.Store}
		o.Store = ms
		o.SyncInterval = 20 * time.Millisecond
	})
	createDB(t, h, "a")
	hook := func(key string) {
		if strings.Contains(key, "/ltx/") && delay.Load() {
			time.Sleep(time.Second)
		}
	}
	ms.onPut.Store(&hook)

	logs := &lockedBuf{}
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(old)

	var closes int32
	var cmu sync.Mutex
	var wantTXID atomic.Uint64
	mgr := dbmanager.New(h.eng, h.dataDir, dbmanager.Options{
		IdleTimeout: 200 * time.Millisecond,
		OnOpen:      h.svc.Start,
		BeforeClose: func(id string, _ engine.DB) {
			// The write must be shipped by the sync loop before the close
			// begins, not by the final sync inside Stop.
			if got, want := h.state(id).TXID, wantTXID.Load(); got < want {
				t.Errorf("close began with stored txid %d, want at least %d: the write was not shipped first", got, want)
			}
			cmu.Lock()
			closes++
			cmu.Unlock()
			h.svc.Stop(id)
		},
		CanIdleClose: h.svc.CaughtUp,
	})
	defer mgr.Close()
	closed := func() bool { cmu.Lock(); defer cmu.Unlock(); return closes > 0 }

	hd, err := mgr.Acquire(context.Background(), "a", engine.OpenOptions{ManualCheckpoint: true})
	if err != nil {
		t.Fatal(err)
	}
	c, err := hd.Connect()
	if err != nil {
		t.Fatal(err)
	}
	exec(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	waitFor(t, "initial ship", func() bool { return h.state("a").TXID > 0 })
	delay.Store(true)
	wantTXID.Store(h.state("a").TXID + 1)
	exec(t, c, "INSERT INTO t (v) VALUES ('one')")
	c.Close()
	hd.Release()
	start := time.Now()
	waitFor(t, "idle close", closed)
	if d := time.Since(start); d < 700*time.Millisecond {
		t.Fatalf("closed %v after release; want it to wait for the delayed upload", d)
	}
	st := h.state("a")
	delay.Store(false)
	hd, err = mgr.Acquire(context.Background(), "a", engine.OpenOptions{ManualCheckpoint: true})
	if err != nil {
		t.Fatal(err)
	}
	defer hd.Release()
	waitFor(t, "reopen sync", func() bool { return h.svc.CaughtUp("a") })
	if got := h.state("a").Chain; got != st.Chain {
		t.Fatalf("chain changed from %d to %d on reopen", st.Chain, got)
	}
	if strings.Contains(logs.String(), "does not continue") {
		t.Fatalf("reopen started a new chain:\n%s", logs.String())
	}
}
