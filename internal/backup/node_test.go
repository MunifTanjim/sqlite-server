package backup

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

// getFailStore fails every Get and GetVersioned while fail is set.
type getFailStore struct {
	Store
	fail atomic.Bool
}

var errGet = errors.New("injected get failure")

func (s *getFailStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	if s.fail.Load() {
		return nil, errGet
	}
	return s.Store.Get(ctx, key)
}

func (s *getFailStore) GetVersioned(ctx context.Context, key string) (io.ReadCloser, string, error) {
	if s.fail.Load() {
		return nil, "", errGet
	}
	return s.Store.GetVersioned(ctx, key)
}

// markerService returns a service of node n1 over st and ms with its own
// data directory dataDir.
func markerService(t *testing.T, st Store, ms *meta.Store, dataDir string) *Service {
	t.Helper()
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		t.Fatal(err)
	}
	svc := NewService(Options{Store: st, Meta: ms, DataDir: dataDir, NodeID: "n1"})
	t.Cleanup(func() { svc.Close() })
	return svc
}

func readMarker(t *testing.T, st Store) NodeMarker {
	t.Helper()
	m, _, err := ReadNodeMarker(context.Background(), st, "n1")
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// captureLogs collects log lines until the test ends.
func captureLogs(t *testing.T) *lockedBuf {
	t.Helper()
	logs := &lockedBuf{}
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(logs, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	return logs
}

func TestNodeMarkerCreatedOnFirstStart(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	svc := markerService(t, h.store, h.meta, h.dataDir)
	if svc.NodeMarkerVerified() {
		t.Fatal("verified before the check")
	}
	if err := svc.StartNodeMarker(ctx); err != nil {
		t.Fatal(err)
	}
	if !svc.NodeMarkerVerified() {
		t.Fatal("not verified after the marker was created")
	}
	m := readMarker(t, h.store)
	if m.Node != "n1" || m.Instance != svc.instance || m.StartedAt.IsZero() {
		t.Fatalf("marker %+v", m)
	}
	if got := svc.lastInstance(); got != svc.instance {
		t.Fatalf("recorded instance %q, want %q", got, svc.instance)
	}
}

// The first start with the marker change on a node whose meta.db has only
// databases from before ownership records creates the marker.
func TestNodeMarkerCreatedForLegacyRows(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	if err := h.meta.CreateDatabase(ctx, meta.Database{ID: "a", CreatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	svc := markerService(t, h.store, h.meta, h.dataDir)
	if err := svc.StartNodeMarker(ctx); err != nil {
		t.Fatal(err)
	}
	readMarker(t, h.store)
}

func TestNodeMarkerMissingRefusesStart(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	if err := h.meta.CreateDatabase(ctx, meta.Database{ID: "a", CreatedAt: time.Now(), OwnerGeneration: 1}); err != nil {
		t.Fatal(err)
	}
	svc := markerService(t, h.store, h.meta, h.dataDir)
	err := svc.StartNodeMarker(ctx)
	if !errors.Is(err, ErrNoNodeMarker) {
		t.Fatalf("start: %v, want ErrNoNodeMarker", err)
	}
	if !strings.Contains(err.Error(), "wrong bucket, region or credentials") {
		t.Fatalf("error %q does not say what is wrong", err)
	}
	if svc.NodeMarkerVerified() {
		t.Fatal("verified without a marker")
	}
	if _, _, err := ReadNodeMarker(ctx, h.store, "n1"); !errors.Is(err, ErrNotExist) {
		t.Fatalf("marker created: %v", err)
	}
}

func TestNodeMarkerRewrittenOnStart(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	first := markerService(t, h.store, h.meta, h.dataDir)
	if err := first.StartNodeMarker(ctx); err != nil {
		t.Fatal(err)
	}
	first.Close()
	logs := captureLogs(t)
	second := markerService(t, h.store, h.meta, h.dataDir)
	if err := second.StartNodeMarker(ctx); err != nil {
		t.Fatal(err)
	}
	if m := readMarker(t, h.store); m.Instance != second.instance || m.Instance == first.instance {
		t.Fatalf("marker %+v, want instance %s", m, second.instance)
	}
	if strings.Contains(logs.String(), "another process may be running") {
		t.Fatalf("restart of the same data directory warned:\n%s", logs.String())
	}
}

// A data directory whose last instance is not the one in the marker, which
// another instance wrote recently, warns of a second process with the same
// node id.
func TestNodeMarkerWarnsOfClone(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	a := markerService(t, h.store, h.meta, h.dataDir)
	if err := a.StartNodeMarker(ctx); err != nil {
		t.Fatal(err)
	}
	// A clone with its own data directory starts with the same node id.
	clone := markerService(t, h.store, h.meta, filepath.Join(t.TempDir(), "clone"))
	logs := captureLogs(t)
	if err := clone.StartNodeMarker(ctx); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(logs.String(), "another process may be running") {
		t.Fatalf("a data directory with no recorded instance warned:\n%s", logs.String())
	}
	// The first node restarts and finds the clone's instance.
	a2 := markerService(t, h.store, h.meta, h.dataDir)
	if err := a2.StartNodeMarker(ctx); err != nil {
		t.Fatal(err)
	}
	out := logs.String()
	if !strings.Contains(out, "another process may be running with the same node id") || !strings.Contains(out, clone.instance) {
		t.Fatalf("no clone warning:\n%s", out)
	}
	if !a2.NodeMarkerVerified() {
		t.Fatal("the warning is detection only; the start must go on")
	}
}

// An old marker written by another instance does not warn.
func TestNodeMarkerOldOtherInstanceDoesNotWarn(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	a := markerService(t, h.store, h.meta, h.dataDir)
	if err := a.StartNodeMarker(ctx); err != nil {
		t.Fatal(err)
	}
	other := markerService(t, h.store, h.meta, filepath.Join(t.TempDir(), "other"))
	other.startedAt = time.Now().Add(-2 * cloneWarnWindow)
	if err := other.StartNodeMarker(ctx); err != nil {
		t.Fatal(err)
	}
	logs := captureLogs(t)
	a2 := markerService(t, h.store, h.meta, h.dataDir)
	if err := a2.StartNodeMarker(ctx); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(logs.String(), "another process may be running") {
		t.Fatalf("an old marker warned:\n%s", logs.String())
	}
}

// A marker that cannot be read at startup does not stop the start; the
// probe checks it once the bucket answers.
func TestNodeMarkerCheckedInBackground(t *testing.T) {
	setVar(t, &probeInterval, 20*time.Millisecond)
	h := newHarness(t, nil)
	ctx := context.Background()
	if err := h.meta.CreateDatabase(ctx, meta.Database{ID: "a", CreatedAt: time.Now(), OwnerGeneration: 1}); err != nil {
		t.Fatal(err)
	}
	putNodeMarker(t, h.store, "n1")
	st := &getFailStore{Store: h.store}
	st.fail.Store(true)
	svc := markerService(t, st, h.meta, h.dataDir)
	if err := svc.StartNodeMarker(ctx); err != nil {
		t.Fatalf("start with an unreadable marker: %v", err)
	}
	if svc.NodeMarkerVerified() {
		t.Fatal("verified without a read")
	}
	time.Sleep(100 * time.Millisecond)
	if svc.NodeMarkerVerified() {
		t.Fatal("verified while reads fail")
	}
	st.fail.Store(false)
	waitFor(t, "background marker check", svc.NodeMarkerVerified)
	if m := readMarker(t, h.store); m.Instance != svc.instance {
		t.Fatalf("marker %+v not rewritten", m)
	}
}
