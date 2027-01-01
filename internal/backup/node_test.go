package backup

import (
	"bytes"
	"context"
	"encoding/json"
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

// putMarker stores m as node n1's marker, replacing any.
func putMarker(t *testing.T, st Store, m NodeMarker) []byte {
	t.Helper()
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Put(context.Background(), NodeMarkerKey(m.Node), bytes.NewReader(b)); err != nil {
		t.Fatal(err)
	}
	return b
}

func rawMarker(t *testing.T, st Store) []byte {
	t.Helper()
	rc, err := st.Get(context.Background(), NodeMarkerKey("n1"))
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

func TestNodeMarkerRecordsBucketID(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	first := markerService(t, h.store, h.meta, h.dataDir)
	if err := first.StartNodeMarker(ctx); err != nil {
		t.Fatal(err)
	}
	m := readMarker(t, h.store)
	if m.Bucket == "" {
		t.Fatalf("marker %+v has no bucket id", m)
	}
	if got := first.bucketID(t); got != m.Bucket {
		t.Fatalf("recorded bucket %q, want %q", got, m.Bucket)
	}
	first.Close()
	// A rewrite keeps the bucket id.
	second := markerService(t, h.store, h.meta, h.dataDir)
	if err := second.StartNodeMarker(ctx); err != nil {
		t.Fatal(err)
	}
	if m2 := readMarker(t, h.store); m2.Bucket != m.Bucket || m2.Instance != second.instance {
		t.Fatalf("marker %+v after rewrite, want bucket %s", m2, m.Bucket)
	}
}

// A marker from another deployment that reuses the node id: the data
// directory recorded another bucket id. The start is refused and changes
// nothing.
func TestNodeMarkerWrongBucketRefusesStart(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	first := markerService(t, h.store, h.meta, h.dataDir)
	if err := first.StartNodeMarker(ctx); err != nil {
		t.Fatal(err)
	}
	ours := first.bucketID(t)
	first.Close()
	if err := h.meta.CreateDatabase(ctx, meta.Database{ID: "a", CreatedAt: time.Now(), OwnerGeneration: 1}); err != nil {
		t.Fatal(err)
	}
	before := putMarker(t, h.store, NodeMarker{Node: "n1", Bucket: "other-deployment", Instance: "staging-host", StartedAt: time.Now().Add(-time.Hour)})
	rowBefore, err := h.meta.GetDatabase(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	svc := markerService(t, h.store, h.meta, h.dataDir)
	err = svc.StartNodeMarker(ctx)
	if !errors.Is(err, ErrWrongBucket) {
		t.Fatalf("start: %v, want ErrWrongBucket", err)
	}
	if !strings.Contains(err.Error(), "another deployment") {
		t.Fatalf("error %q does not say what is wrong", err)
	}
	if svc.NodeMarkerVerified() {
		t.Fatal("verified on another deployment's marker")
	}
	if after := rawMarker(t, h.store); !bytes.Equal(after, before) {
		t.Fatalf("marker rewritten:\n%s\nwas\n%s", after, before)
	}
	if got := svc.bucketID(t); got != ours {
		t.Fatalf("recorded bucket %q, want %q", got, ours)
	}
	if d, err := h.meta.GetDatabase(ctx, "a"); err != nil || d.State != rowBefore.State || d.OwnedElsewhere || d.OwnerAbsent || d.OwnerGeneration != rowBefore.OwnerGeneration {
		t.Fatalf("row %+v (%v), was %+v", d, err, rowBefore)
	}
}

// A marker that cannot be read at startup and then turns out to be another
// deployment's is never accepted by the background check, nor rewritten.
func TestNodeMarkerWrongBucketNotRetriedInBackground(t *testing.T) {
	setVar(t, &probeInterval, 20*time.Millisecond)
	h := newHarness(t, nil)
	ctx := context.Background()
	first := markerService(t, h.store, h.meta, h.dataDir)
	if err := first.StartNodeMarker(ctx); err != nil {
		t.Fatal(err)
	}
	first.Close()
	before := putMarker(t, h.store, NodeMarker{Node: "n1", Bucket: "other-deployment", Instance: "staging-host", StartedAt: time.Now()})
	st := &getFailStore{Store: h.store}
	st.fail.Store(true)
	logs := captureLogs(t)
	svc := markerService(t, st, h.meta, h.dataDir)
	if err := svc.StartNodeMarker(ctx); err != nil {
		t.Fatalf("start with an unreadable marker: %v", err)
	}
	st.fail.Store(false)
	waitFor(t, "wrong bucket logged", func() bool { return strings.Contains(logs.String(), "another deployment") })
	time.Sleep(100 * time.Millisecond)
	if svc.NodeMarkerVerified() {
		t.Fatal("background check accepted another deployment's marker")
	}
	if after := rawMarker(t, h.store); !bytes.Equal(after, before) {
		t.Fatalf("marker rewritten:\n%s\nwas\n%s", after, before)
	}
	if n := strings.Count(logs.String(), "another deployment"); n != 1 {
		t.Fatalf("wrong bucket logged %d times, want once:\n%s", n, logs.String())
	}
}

// A marker written before bucket ids, and a data directory without one:
// accepted, and both get the id.
func TestNodeMarkerLegacyWithoutBucketID(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	if err := h.meta.CreateDatabase(ctx, meta.Database{ID: "a", CreatedAt: time.Now(), OwnerGeneration: 1}); err != nil {
		t.Fatal(err)
	}
	putNodeMarker(t, h.store, "n1")
	svc := markerService(t, h.store, h.meta, h.dataDir)
	if err := svc.StartNodeMarker(ctx); err != nil {
		t.Fatal(err)
	}
	if !svc.NodeMarkerVerified() {
		t.Fatal("not verified")
	}
	m := readMarker(t, h.store)
	if m.Bucket == "" || svc.bucketID(t) != m.Bucket {
		t.Fatalf("marker %+v, recorded %q", m, svc.bucketID(t))
	}
	svc.Close()
	again := markerService(t, h.store, h.meta, h.dataDir)
	if err := again.StartNodeMarker(ctx); err != nil {
		t.Fatal(err)
	}
	if m2 := readMarker(t, h.store); m2.Bucket != m.Bucket || again.bucketID(t) != m.Bucket {
		t.Fatalf("marker %+v, recorded %q, want %s", m2, again.bucketID(t), m.Bucket)
	}
}

// A data directory that recorded no bucket id (fresh, or from before bucket
// ids) accepts the marker's and records it.
func TestNodeMarkerRecordsExistingBucketID(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	if err := h.meta.CreateDatabase(ctx, meta.Database{ID: "a", CreatedAt: time.Now(), OwnerGeneration: 1}); err != nil {
		t.Fatal(err)
	}
	putMarker(t, h.store, NodeMarker{Node: "n1", Bucket: "bucket-b", Instance: "old-host", StartedAt: time.Now().Add(-48 * time.Hour)})
	svc := markerService(t, h.store, h.meta, h.dataDir)
	if err := svc.StartNodeMarker(ctx); err != nil {
		t.Fatal(err)
	}
	if m := readMarker(t, h.store); m.Bucket != "bucket-b" || m.Instance != svc.instance {
		t.Fatalf("marker %+v", m)
	}
	if got := svc.bucketID(t); got != "bucket-b" {
		t.Fatalf("recorded bucket %q", got)
	}
}

// bucketID returns the bucket id the data directory of s recorded.
func (s *Service) bucketID(t *testing.T) string {
	t.Helper()
	id, err := s.recordedBucket()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// A marker without a bucket id, as one rewritten by a binary from before
// bucket ids, while the data directory recorded one: refused, nothing
// written.
func TestNodeMarkerWithoutBucketIDRefusedWhenRecorded(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	first := markerService(t, h.store, h.meta, h.dataDir)
	if err := first.StartNodeMarker(ctx); err != nil {
		t.Fatal(err)
	}
	ours := first.bucketID(t)
	first.Close()
	before := putMarker(t, h.store, NodeMarker{Node: "n1", Instance: "staging-host", StartedAt: time.Now()})
	svc := markerService(t, h.store, h.meta, h.dataDir)
	if err := svc.StartNodeMarker(ctx); !errors.Is(err, ErrWrongBucket) {
		t.Fatalf("start: %v, want ErrWrongBucket", err)
	}
	if svc.NodeMarkerVerified() || !svc.NodeMarkerRefused() {
		t.Fatalf("verified %v, refused %v", svc.NodeMarkerVerified(), svc.NodeMarkerRefused())
	}
	if after := rawMarker(t, h.store); !bytes.Equal(after, before) {
		t.Fatalf("marker rewritten:\n%s\nwas\n%s", after, before)
	}
	if got := svc.bucketID(t); got != ours {
		t.Fatalf("recorded bucket %q, want %q", got, ours)
	}
}

// A data directory that recorded a bucket id never creates a marker: the
// bucket without one is not the one it verified, even with no database
// created with an ownership record.
func TestNodeMarkerMissingRefusedWhenBucketRecorded(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	first := markerService(t, h.store, h.meta, h.dataDir)
	if err := first.StartNodeMarker(ctx); err != nil {
		t.Fatal(err)
	}
	first.Close()
	if err := h.store.Delete(ctx, NodeMarkerKey("n1")); err != nil {
		t.Fatal(err)
	}
	svc := markerService(t, h.store, h.meta, h.dataDir)
	if err := svc.StartNodeMarker(ctx); !errors.Is(err, ErrNoNodeMarker) {
		t.Fatalf("start: %v, want ErrNoNodeMarker", err)
	}
	if svc.NodeMarkerVerified() {
		t.Fatal("verified without a marker")
	}
	if _, _, err := ReadNodeMarker(ctx, h.store, "n1"); !errors.Is(err, ErrNotExist) {
		t.Fatalf("marker created: %v", err)
	}
}

// A bucket id that cannot be recorded fails the check: nothing is verified
// until a retry records it.
func TestNodeMarkerBucketRecordFailureNotVerified(t *testing.T) {
	setVar(t, &probeInterval, 20*time.Millisecond)
	h := newHarness(t, nil)
	ctx := context.Background()
	if err := os.MkdirAll(h.dataDir, 0o700); err != nil {
		t.Fatal(err)
	}
	// The atomic write's temporary file cannot be created.
	tmp := filepath.Join(h.dataDir, bucketFile+".tmp")
	if err := os.MkdirAll(filepath.Join(tmp, "x"), 0o700); err != nil {
		t.Fatal(err)
	}
	svc := markerService(t, h.store, h.meta, h.dataDir)
	if err := svc.StartNodeMarker(ctx); err != nil {
		t.Fatalf("start: %v, want a background retry", err)
	}
	if svc.NodeMarkerVerified() {
		t.Fatal("verified without a recorded bucket id")
	}
	time.Sleep(100 * time.Millisecond)
	if svc.NodeMarkerVerified() {
		t.Fatal("verified while the bucket id cannot be recorded")
	}
	if err := os.RemoveAll(tmp); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "background marker check", svc.NodeMarkerVerified)
	if m := readMarker(t, h.store); m.Bucket == "" || svc.bucketID(t) != m.Bucket {
		t.Fatalf("marker %+v, recorded %q", m, svc.bucketID(t))
	}
}

// A node-bucket file that cannot be read fails the check, which writes
// nothing.
func TestNodeMarkerUnreadableBucketFile(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	if err := os.MkdirAll(filepath.Join(h.dataDir, bucketFile), 0o700); err != nil {
		t.Fatal(err)
	}
	putNodeMarker(t, h.store, "n1")
	before := rawMarker(t, h.store)
	svc := markerService(t, h.store, h.meta, h.dataDir)
	if err := svc.StartNodeMarker(ctx); err != nil {
		t.Fatalf("start: %v, want a background retry", err)
	}
	if svc.NodeMarkerVerified() {
		t.Fatal("verified with an unreadable node-bucket")
	}
	if after := rawMarker(t, h.store); !bytes.Equal(after, before) {
		t.Fatalf("marker rewritten:\n%s\nwas\n%s", after, before)
	}
}
