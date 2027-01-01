package server

import (
	"context"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/MunifTanjim/sqlite-server/internal/backup"
	"github.com/MunifTanjim/sqlite-server/internal/config"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

func (n *node) mustCreate(id string) {
	n.t.Helper()
	if code, m := n.adminReq("POST", "/v1/databases", `{"id":"`+id+`","tenant_id":"t1"}`); code != 201 {
		n.t.Fatalf("create %s: %d %v", id, code, m)
	}
}

func (f *fixture) mustWrite(id, tok string, stmts ...string) {
	f.t.Helper()
	if rec := f.sqlTok(id, tok, stmts...); rec.Code != 200 || strings.Contains(rec.Body.String(), `"error"`) {
		f.t.Fatalf("write %s: %d %s", id, rec.Code, rec.Body)
	}
}

// Create stores the first snapshot; the first open continues its chain
// with level-0 files and uploads no other snapshot.
func TestCreatedDatabaseFirstOpenContinuesChain(t *testing.T) {
	c := newCluster(t)
	a := c.start("node-a", nil)
	a.mustCreate("nw")
	snap := backup.LTXKey("nw", backup.SnapshotLevel, 1, 1)
	if got := a.ltxKeys("nw"); !reflect.DeepEqual(got, []string{snap}) {
		t.Fatalf("keys after create = %v, want %v", got, []string{snap})
	}
	if a.hasDir("nw") != true {
		t.Fatal("create left no local file")
	}
	tok := a.adminToken("nw")
	// One transaction, so one sync ships it whatever the timing: a sync
	// between two autocommit statements would ship them as TXIDs 2 and 3.
	a.mustWrite("nw", tok, "BEGIN", "CREATE TABLE t (v)", "INSERT INTO t VALUES (1)", "COMMIT")
	a.waitSynced("nw")
	want := []string{backup.LTXKey("nw", 0, 2, 2), snap}
	if got := a.ltxKeys("nw"); !reflect.DeepEqual(got, want) {
		t.Fatalf("keys after first write = %v, want %v", got, want)
	}
	if chain := a.backupStatus("nw")["chain"].(float64); chain != 1 {
		t.Fatalf("chain = %v, want 1", chain)
	}
}

// A database offloaded before it was ever used restores as an empty
// database.
func TestCreatedDatabaseOffloads(t *testing.T) {
	c := newCluster(t)
	a := c.start("node-a", nil)
	a.mustCreate("nw")
	tok := a.adminToken("nw")
	if code, m := a.adminReq("POST", "/v1/databases/nw/offload", ""); code != 204 {
		t.Fatalf("offload: %d %v", code, m)
	}
	if d := a.state("nw"); d.State != meta.StateOffloaded || a.hasDir("nw") {
		t.Fatalf("after offload: %+v, local files %v", d, a.hasDir("nw"))
	}
	a.mustWrite("nw", tok, "CREATE TABLE t (v)", "INSERT INTO t VALUES (1)")
	if n := a.countWith("nw", tok); n != 1 {
		t.Fatalf("count = %d, want 1", n)
	}
}

// A database released before it was ever used is adopted and served by
// another node.
func TestCreatedDatabaseReleaseThenAdopt(t *testing.T) {
	c := newCluster(t)
	a, b := c.start("node-a", nil), c.start("node-b", nil)
	a.mustCreate("nw")
	tok := a.adminToken("nw")
	if code, m := a.adminReq("POST", "/v1/databases/nw/release", ""); code != 200 {
		t.Fatalf("release: %d %v", code, m)
	}
	if code, m := b.adminReq("POST", "/v1/databases/nw/adopt", `{"force":false}`); code != 200 {
		t.Fatalf("adopt: %d %v", code, m)
	}
	b.mustWrite("nw", tok, "CREATE TABLE t (v)", "INSERT INTO t VALUES (1)")
	if n := b.countWith("nw", tok); n != 1 {
		t.Fatalf("count = %d, want 1", n)
	}
}

// A database never used before its node was lost cold-starts after recover
// as an empty database that accepts writes.
func TestCreatedDatabaseRecovered(t *testing.T) {
	c := newCluster(t)
	a := c.start("node-a", nil)
	a.mustCreate("nw")
	tok := a.adminToken("nw")
	a.stop()
	st, err := backup.OpenStore(context.Background(), c.url, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	dir := filepath.Join(t.TempDir(), "recovered")
	rep, err := backup.Recover(context.Background(), backup.RecoverOptions{Store: st, NodeID: "node-a", DataDir: dir, DeletedRetention: config.DefaultDeletedRetention})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(rep.Offloaded, []string{"nw"}) {
		t.Fatalf("recover report %+v", rep)
	}
	r := c.start("node-a", func(cfg *config.Config) { cfg.DataDir = dir })
	r.mustWrite("nw", tok, "CREATE TABLE t (v)", "INSERT INTO t VALUES (1)")
	if n := r.countWith("nw", tok); n != 1 {
		t.Fatalf("count = %d, want 1", n)
	}
}

// An offloaded database without any backup, as one created before create
// stored a snapshot and never opened, fails its cold start explicitly; it
// is never served as an empty database.
func TestColdStartWithoutBackup(t *testing.T) {
	f := backupFixture(t)
	f.createDB("old")
	if err := f.s.store.SetState(context.Background(), "old", meta.StateOffloaded); err != nil {
		t.Fatal(err)
	}
	code, rec := f.sql("old", "SELECT 1")
	if code != 503 || !strings.Contains(rec.Body.String(), "database has no backup") {
		t.Fatalf("got %d %s, want 503 database has no backup", code, rec.Body)
	}
	if d := f.state("old"); d.State != meta.StateOffloaded || f.hasDir("old") {
		t.Fatalf("after failed cold start: %+v, local files %v", d, f.hasDir("old"))
	}
}
