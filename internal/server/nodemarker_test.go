package server

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/backup"
	"github.com/MunifTanjim/sqlite-server/internal/config"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

// A node whose meta.db holds databases created with ownership records
// refuses to start on a bucket without its marker, and changes nothing.
func TestStartRefusesBucketWithoutNodeMarker(t *testing.T) {
	c := newCluster(t)
	n := c.start("n1", nil)
	if code, m := n.adminReq("POST", "/v1/databases", `{"id":"a","tenant_id":"t1"}`); code != 201 {
		t.Fatalf("create: %d %v", code, m)
	}
	n.mustSQL("a", "CREATE TABLE t (v)", "INSERT INTO t VALUES (1)")
	n.waitSynced("a")
	ctx := context.Background()
	st, err := backup.OpenStore(ctx, c.url, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if _, _, err := backup.ReadNodeMarker(ctx, st, "n1"); err != nil {
		t.Fatalf("first start left no marker: %v", err)
	}
	n.stop()

	if err := st.Delete(ctx, backup.NodeMarkerKey("n1")); err != nil {
		t.Fatal(err)
	}
	dataDir := n.dataDir
	cfg := fixtureConfig(t, func(cfg *config.Config) {
		n.mod(cfg)
		cfg.DataDir = dataDir
	})
	s, err := New(cfg)
	if err == nil {
		s.closeResources()
		t.Fatal("started on a bucket without the node marker")
	}
	if !errors.Is(err, backup.ErrNoNodeMarker) {
		t.Fatalf("start: %v, want ErrNoNodeMarker", err)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "dbs", "a", "data.db")); err != nil {
		t.Fatalf("local file gone: %v", err)
	}
	ms, err := meta.Open(filepath.Join(dataDir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	d, err := ms.GetDatabase(ctx, "a")
	ms.Close()
	if err != nil || d.State != meta.StateActive || d.OwnedElsewhere {
		t.Fatalf("row %+v (%v)", d, err)
	}
	if _, _, err := backup.ReadNodeMarker(ctx, st, "n1"); !errors.Is(err, backup.ErrNotExist) {
		t.Fatalf("refused start created the marker: %v", err)
	}
}

// A node pointed at another deployment's bucket that holds a marker with the
// same node id refuses to start: no database becomes a tombstone and the
// local files stay.
func TestStartRefusesOtherDeploymentsBucket(t *testing.T) {
	c := newCluster(t)
	n := c.start("n1", nil)
	if code, m := n.adminReq("POST", "/v1/databases", `{"id":"a","tenant_id":"t1"}`); code != 201 {
		t.Fatalf("create: %d %v", code, m)
	}
	n.mustSQL("a", "CREATE TABLE t (v)", "INSERT INTO t VALUES (1)")
	n.waitSynced("a")
	n.stop()
	if _, err := os.Stat(filepath.Join(n.dataDir, "node-bucket")); err != nil {
		t.Fatalf("no bucket id recorded: %v", err)
	}

	// Another deployment's bucket, where its own node n1 wrote a marker.
	other := newCluster(t)
	o := other.start("n1", nil)
	o.stop()
	ctx := context.Background()
	st, err := backup.OpenStore(ctx, other.url, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	before, _, err := backup.ReadNodeMarker(ctx, st, "n1")
	if err != nil {
		t.Fatal(err)
	}

	dataDir := n.dataDir
	cfg := fixtureConfig(t, func(cfg *config.Config) {
		n.mod(cfg)
		cfg.DataDir = dataDir
		cfg.BackupURL = other.url
	})
	s, err := New(cfg)
	if err == nil {
		s.closeResources()
		t.Fatal("started on another deployment's bucket")
	}
	if !errors.Is(err, backup.ErrWrongBucket) {
		t.Fatalf("start: %v, want ErrWrongBucket", err)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "dbs", "a", "data.db")); err != nil {
		t.Fatalf("local file gone: %v", err)
	}
	ms, err := meta.Open(filepath.Join(dataDir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	d, err := ms.GetDatabase(ctx, "a")
	ms.Close()
	if err != nil || d.State != meta.StateActive || d.OwnedElsewhere || d.OwnerAbsent {
		t.Fatalf("row %+v (%v)", d, err)
	}
	if after, _, err := backup.ReadNodeMarker(ctx, st, "n1"); err != nil || after != before {
		t.Fatalf("marker %+v (%v), was %+v", after, err, before)
	}

	// Back on its own bucket the node starts and serves the database.
	n.fixture = newFixtureWith(t, n.mod)
	n.mustSQL("a", "INSERT INTO t VALUES (2)")
	n.waitSynced("a")
}

// A database that became a tombstone because its owner.json and manifest
// were missing from the bucket (as when the node ran against the wrong
// bucket) is served again, with its local data, once a start finds
// owner.json naming this node again.
func TestStartHealsTombstoneWhenRecordReturns(t *testing.T) {
	c := newCluster(t)
	n := c.start("n1", nil)
	if code, m := n.adminReq("POST", "/v1/databases", `{"id":"a","tenant_id":"t1"}`); code != 201 {
		t.Fatalf("create: %d %v", code, m)
	}
	tok := n.adminToken("a")
	n.mustSQL("a", "CREATE TABLE t (v)", "INSERT INTO t VALUES (1)")
	n.waitSynced("a")
	n.stop()

	ctx := context.Background()
	st, err := backup.OpenStore(ctx, c.url, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	saved := map[string][]byte{}
	for _, k := range []string{backup.OwnerKey("a"), backup.ManifestKey("a")} {
		rc, err := st.Get(ctx, k)
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(rc)
		rc.Close()
		if err != nil {
			t.Fatal(err)
		}
		saved[k] = b
		if err := st.Delete(ctx, k); err != nil {
			t.Fatal(err)
		}
	}
	n.fixture = newFixtureWith(t, n.mod)
	wantNotOnNode(t, n.sqlTok("a", tok, "SELECT 1"))
	if d := n.state("a"); d.State != meta.StateReleased || !d.OwnerAbsent {
		t.Fatalf("row %+v, want a tombstone for a gone record", d)
	}
	n.stop()

	for k, b := range saved {
		if err := st.Put(ctx, k, bytes.NewReader(b)); err != nil {
			t.Fatal(err)
		}
	}
	n.fixture = newFixtureWith(t, n.mod)
	deadline := time.Now().Add(10 * time.Second)
	for n.state("a").State != meta.StateActive {
		if time.Now().After(deadline) {
			t.Fatalf("not healed: %+v", n.state("a"))
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := n.countWith("a", tok); got != 1 {
		t.Fatalf("read %d rows, want 1", got)
	}
	if rec := n.sqlTok("a", tok, "INSERT INTO t VALUES (2)"); rec.Code != 200 || strings.Contains(rec.Body.String(), `"error"`) {
		t.Fatalf("write: %d %s", rec.Code, rec.Body)
	}
	n.waitSynced("a")
	if d := n.state("a"); d.OwnedElsewhere || d.OwnerAbsent || n.s.backups.Fenced("a") {
		t.Fatalf("row %+v, fenced %v", d, n.s.backups.Fenced("a"))
	}
}
