package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/backup"
	"github.com/MunifTanjim/sqlite-server/internal/config"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
	"github.com/MunifTanjim/sqlite-server/internal/tier"
)

// bucketKeys returns the keys under the backup prefix of id.
func (f *fixture) bucketKeys(id string) []string {
	f.t.Helper()
	objs, err := f.s.backupStore.List(context.Background(), backup.DBRoot(id)+"/")
	if err != nil {
		f.t.Fatal(err)
	}
	var keys []string
	for _, o := range objs {
		keys = append(keys, o.Key)
	}
	return keys
}

func TestReleasedDatabaseAnswersNotOnNode(t *testing.T) {
	f := backupFixture(t)
	if code, m := f.adminReq("POST", "/v1/databases", `{"id":"rel","tenant_id":"t1"}`); code != 201 {
		t.Fatalf("create: %d %v", code, m)
	}
	f.mustSQL("rel", "CREATE TABLE t (v)", "INSERT INTO t VALUES (1)")
	f.waitSynced("rel")
	tok := f.token("rel")

	code, m := f.adminReq("POST", "/v1/databases/rel/release", "")
	if code != 200 {
		t.Fatalf("release: %d %v", code, m)
	}
	if txid, _ := m["released_txid"].(float64); txid <= 0 {
		t.Fatalf("release body %v", m)
	}

	rec := f.post("/db/rel/v3/pipeline", tok)
	if rec.Code != http.StatusMisdirectedRequest {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || body["code"] != "database_not_on_node" || body["error"] == "" {
		t.Fatalf("body %s (%v)", rec.Body, err)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("content type %q", ct)
	}
	// An id this node never held is still unknown.
	if rec := f.post("/db/never/v3/pipeline", f.token("never")); rec.Code != http.StatusNotFound {
		t.Fatalf("unknown id: %d %s", rec.Code, rec.Body)
	}
}

// Purge never deletes the bucket prefix of a released database: it belongs
// to the node that owns the database now.
func TestPurgeKeepsReleasedBucketPrefix(t *testing.T) {
	f := backupFixture(t)
	ctx := context.Background()
	if code, m := f.adminReq("POST", "/v1/databases", `{"id":"rel","tenant_id":"t1"}`); code != 201 {
		t.Fatalf("create: %d %v", code, m)
	}
	f.mustSQL("rel", "CREATE TABLE t (v)")
	f.waitSynced("rel")
	// A released tombstone that is also deleted, past retention: deleted,
	// then found owned elsewhere by an ownership check (a delete of a
	// released row is refused).
	if err := f.s.store.DeleteDatabase(ctx, "rel", time.Now().Add(-48*time.Hour)); err != nil {
		t.Fatal(err)
	}
	f.s.registry.CloseDB("rel")
	if err := f.s.manager.Remove("rel"); err != nil {
		t.Fatal(err)
	}
	f.s.backups.Fence("rel")
	if err := f.s.store.MarkTombstone(ctx, "rel", true, false); err != nil {
		t.Fatal(err)
	}
	before := f.bucketKeys("rel")
	if len(before) == 0 {
		t.Fatal("no backup objects")
	}
	f.s.purgeOnce(ctx, time.Now().Add(f.s.cfg.DeletedRetention))
	if after := f.bucketKeys("rel"); strings.Join(after, ",") != strings.Join(before, ",") {
		t.Fatalf("bucket keys changed by purge:\n%v\nwas\n%v", after, before)
	}
	d, err := f.s.store.GetDatabaseIncludingDeleted(ctx, "rel")
	if err != nil || d.PurgedAt != nil || d.State != meta.StateReleased {
		t.Fatalf("row %+v, %v", d, err)
	}
	// purgeID rechecks under the lock: called directly, it skips too.
	if err := f.s.purgeID(ctx, "rel", time.Now(), time.Now()); err != nil {
		t.Fatal(err)
	}
	if after := f.bucketKeys("rel"); len(after) != len(before) {
		t.Fatalf("bucket keys after purgeID %v", after)
	}
}

// Released rows are fenced at startup from the meta database alone, even
// when removing their leftover files fails.
func TestRestartFencesReleasedDespiteCleanupFailure(t *testing.T) {
	dir := t.TempDir()
	url := "file://" + t.TempDir()
	mod := func(c *config.Config) {
		c.DataDir = dir
		c.KeyFile = filepath.Join(dir, "token-key.pem")
		c.BackupURL = url
		c.NodeID = "n1"
		c.BackupSyncInterval = testSyncInterval
	}
	f := newFixtureWith(t, mod)
	f.createDB("rel")
	f.mustSQL("rel", "CREATE TABLE t (v)")
	if err := f.s.closeResources(); err != nil {
		t.Fatal(err)
	}
	ms, err := meta.Open(filepath.Join(dir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	if err := ms.SetState(context.Background(), "rel", meta.StateReleased); err != nil {
		t.Fatal(err)
	}
	ms.Close()
	// The files of the released row cannot be removed.
	dbs := filepath.Join(dir, "dbs")
	rel := filepath.Join(dbs, "rel")
	if err := os.Chmod(rel, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(rel, 0o700) })

	f = newFixtureWith(t, mod)
	if _, err := os.Stat(filepath.Join(dbs, "rel", "data.db")); err != nil {
		t.Skipf("cleanup removed the files despite the read-only directory (running as root?): %v", err)
	}
	if !f.s.backups.Fenced("rel") {
		t.Fatal("released database not fenced after restart")
	}
}

// node is one server of a multi-node test. All nodes share the bucket and
// the signing key; each has its own data directory and node id.
type node struct {
	*fixture
	mod func(*config.Config)
}

// cluster is the shared bucket and signing key of a multi-node test.
type cluster struct {
	t       *testing.T
	url     string
	keyFile string
}

func newCluster(t *testing.T) *cluster {
	t.Helper()
	dir := t.TempDir()
	return &cluster{t: t, url: "file://" + filepath.Join(dir, "bucket") + "?create_dir=true", keyFile: filepath.Join(dir, "token-key.pem")}
}

// start builds node id on its own data directory. extra, when set, changes
// the config further.
func (c *cluster) start(id string, extra func(*config.Config)) *node {
	c.t.Helper()
	dir := c.t.TempDir()
	mod := func(cfg *config.Config) {
		cfg.DataDir = dir
		cfg.KeyFile = c.keyFile
		cfg.BackupURL = c.url
		cfg.NodeID = id
		cfg.BackupSyncInterval = testSyncInterval
		cfg.ColdStartTimeout = 10 * time.Second
		if extra != nil {
			extra(cfg)
		}
	}
	return &node{fixture: newFixtureWith(c.t, mod), mod: mod}
}

// restart closes n and starts it again on the same data directory.
func (n *node) restart() {
	n.t.Helper()
	if err := n.s.closeResources(); err != nil {
		n.t.Fatal(err)
	}
	n.fixture = newFixtureWith(n.t, n.mod)
}

// stop closes n, as a terminated node.
func (n *node) stop() {
	n.t.Helper()
	if err := n.s.closeResources(); err != nil {
		n.t.Fatal(err)
	}
}

// sqlTok runs statements with token tok and returns the response.
func (f *fixture) sqlTok(id, tok string, stmts ...string) *httptest.ResponseRecorder {
	f.t.Helper()
	var reqs []string
	for _, q := range stmts {
		reqs = append(reqs, fmt.Sprintf(`{"type":"execute","stmt":{"sql":%q}}`, q))
	}
	body := `{"requests":[` + strings.Join(reqs, ",") + `,{"type":"close"}]}`
	req := httptest.NewRequest("POST", "/db/"+id+"/v3/pipeline", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+tok)
	rec := httptest.NewRecorder()
	f.s.ClientHandler().ServeHTTP(rec, req)
	return rec
}

// adminToken creates a read-write token for id through the admin API, so it
// is recorded in the manifest.
func (f *fixture) adminToken(id string) string {
	f.t.Helper()
	code, m := f.adminReq("POST", "/v1/tokens", `{"database_id":"`+id+`","access":"rw"}`)
	if code != 201 {
		f.t.Fatalf("create token: %d %v", code, m)
	}
	return m["token"].(string)
}

// countWith returns SELECT count(*) FROM t on id, using token tok.
func (f *fixture) countWith(id, tok string) int {
	f.t.Helper()
	rec := f.sqlTok(id, tok, "SELECT count(*) FROM t")
	if rec.Code != 200 {
		f.t.Fatalf("count: status %d: %s", rec.Code, rec.Body)
	}
	n, err := countOf(rec.Body.Bytes())
	if err != nil {
		f.t.Fatalf("count body %s: %v", rec.Body, err)
	}
	return n
}

// ltxKeys returns the LTX keys stored for id, sorted.
func (f *fixture) ltxKeys(id string) []string {
	f.t.Helper()
	var out []string
	for _, k := range f.bucketKeys(id) {
		if strings.Contains(k, "/ltx/") {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

func (f *fixture) usage(id string) map[string]any {
	f.t.Helper()
	code, m := f.adminReq("GET", "/v1/databases/"+id+"/usage", "")
	if code != 200 {
		f.t.Fatalf("usage: %d %v", code, m)
	}
	return m
}

func usageNum(m map[string]any, k string) uint64 {
	v, _ := m[k].(float64)
	return uint64(v)
}

func wantNotOnNode(t *testing.T, rec *httptest.ResponseRecorder) {
	t.Helper()
	if rec.Code != http.StatusMisdirectedRequest || !strings.Contains(rec.Body.String(), "database_not_on_node") {
		t.Fatalf("got %d %s, want 421", rec.Code, rec.Body)
	}
}

// A normal move: release on A, adopt on B. B serves the data with A's token,
// verified against the release point, and A answers 421.
func TestMultiNodeReleaseThenAdopt(t *testing.T) {
	c := newCluster(t)
	a, b := c.start("node-a", nil), c.start("node-b", nil)
	if code, m := a.adminReq("POST", "/v1/databases", `{"id":"mv","tenant_id":"t1"}`); code != 201 {
		t.Fatalf("create: %d %v", code, m)
	}
	tok := a.adminToken("mv")
	if rec := a.sqlTok("mv", tok, "CREATE TABLE t (v)", "INSERT INTO t VALUES (1),(2),(3)"); rec.Code != 200 || strings.Contains(rec.Body.String(), `"error"`) {
		t.Fatalf("write on A: %d %s", rec.Code, rec.Body)
	}
	a.waitSynced("mv")
	code, m := a.adminReq("POST", "/v1/databases/mv/release", "")
	if code != 200 {
		t.Fatalf("release: %d %v", code, m)
	}
	released := uint64(m["released_txid"].(float64))

	if code, m := b.adminReq("POST", "/v1/databases/mv/adopt", `{"force":false}`); code != 200 {
		t.Fatalf("adopt: %d %v", code, m)
	}
	o, _, err := backup.ReadOwner(context.Background(), b.s.backupStore, "mv")
	if err != nil || o != (backup.Owner{Node: "node-b", Generation: 2, State: backup.OwnerOwned}) {
		t.Fatalf("owner %+v, %v", o, err)
	}
	d := b.state("mv")
	if d.State != meta.StateOffloaded || d.OwnerGeneration != 2 || d.Offload == nil || d.Offload.TXID != released || d.OwnedElsewhere {
		t.Fatalf("adopted row %+v (point %+v)", d, d.Offload)
	}
	if b.hasDir("mv") {
		t.Fatal("adopt downloaded data")
	}
	// The cold start verifies against the release point.
	if n := b.countWith("mv", tok); n != 3 {
		t.Fatalf("B reads %d rows, want 3", n)
	}
	if rec := b.sqlTok("mv", tok, "INSERT INTO t VALUES (4)"); rec.Code != 200 || strings.Contains(rec.Body.String(), `"error"`) {
		t.Fatalf("write on B: %d %s", rec.Code, rec.Body)
	}
	b.waitSynced("mv")
	wantNotOnNode(t, a.sqlTok("mv", tok, "SELECT 1"))
	// Adopting again is a no-op.
	if code, m := b.adminReq("POST", "/v1/databases/mv/adopt", ""); code != 200 {
		t.Fatalf("second adopt: %d %v", code, m)
	}
	if n := b.countWith("mv", tok); n != 4 {
		t.Fatalf("B reads %d rows after the second adopt, want 4", n)
	}
}

// Adopt refuses a database another node owns unless forced, and a database
// the bucket does not hold.
func TestMultiNodeAdoptRefusals(t *testing.T) {
	c := newCluster(t)
	a, b := c.start("node-a", nil), c.start("node-b", nil)
	if code, m := a.adminReq("POST", "/v1/databases", `{"id":"own","tenant_id":"t1"}`); code != 201 {
		t.Fatalf("create: %d %v", code, m)
	}
	code, m := b.adminReq("POST", "/v1/databases/own/adopt", `{"force":false}`)
	if code != 409 || m["error"] != "database is owned by node node-a; release it or force after terminating that node" {
		t.Fatalf("adopt while owned: %d %v", code, m)
	}
	if code, m := b.adminReq("POST", "/v1/databases/nothere/adopt", `{"force":true}`); code != 404 || m["error"] != "database not found in bucket" {
		t.Fatalf("adopt of unknown id: %d %v", code, m)
	}
	if _, err := b.s.store.GetDatabaseIncludingDeleted(context.Background(), "own"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("refused adopt left a row: %v", err)
	}
	// Owned here: a no-op.
	if code, m := a.adminReq("POST", "/v1/databases/own/adopt", `{"force":true}`); code != 200 {
		t.Fatalf("adopt on the owner: %d %v", code, m)
	}
	if o, _, _ := backup.ReadOwner(context.Background(), a.s.backupStore, "own"); o.Generation != 1 {
		t.Fatalf("no-op adopt changed the owner: %+v", o)
	}
}

// Adopt without backups is refused.
func TestMultiNodeAdoptWithoutBackups(t *testing.T) {
	f := newFixture(t)
	if code, m := f.adminReq("POST", "/v1/databases/x/adopt", ""); code != 409 || m["error"] != "backups are not enabled" {
		t.Fatalf("got %d %v", code, m)
	}
}

// A forced takeover from a terminated node that wrote past its last
// manifest: B restores every write, and A, started again with its old data
// directory, answers 421 and uploads nothing.
func TestMultiNodeForcedAdoptAndOldNodeRestart(t *testing.T) {
	c := newCluster(t)
	a, b := c.start("node-a", nil), c.start("node-b", nil)
	ctx := context.Background()
	if code, m := a.adminReq("POST", "/v1/databases", `{"id":"fx","tenant_id":"t1"}`); code != 201 {
		t.Fatalf("create: %d %v", code, m)
	}
	tok := a.adminToken("fx")
	a.mustSQL("fx", "CREATE TABLE t (v)", "INSERT INTO t VALUES (1)")
	a.waitSynced("fx")
	// A stale manifest that carries a point below A's later writes, as a
	// crash can leave: a forced adopt must not verify against it.
	d := a.state("fx")
	toks, err := a.s.store.ListTokens(ctx, "fx")
	if err != nil {
		t.Fatal(err)
	}
	d.State, d.Offload = meta.StateReleased, &meta.OffloadPoint{TXID: 1, Checksum: 12345}
	raw, err := json.Marshal(backup.ManifestOf(d, toks, nil))
	if err != nil {
		t.Fatal(err)
	}
	if err := a.s.backupStore.Put(ctx, backup.ManifestKey("fx"), bytes.NewReader(raw)); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		a.mustSQL("fx", "INSERT INTO t VALUES (2)")
	}
	a.waitSynced("fx")
	a.stop()

	if code, m := b.adminReq("POST", "/v1/databases/fx/adopt", `{"force":true}`); code != 200 {
		t.Fatalf("forced adopt: %d %v", code, m)
	}
	if d := b.state("fx"); d.Offload != nil || d.OwnerGeneration != 2 {
		t.Fatalf("forced adopt row %+v (point %+v)", d, d.Offload)
	}
	if n := b.countWith("fx", tok); n != 5 {
		t.Fatalf("B reads %d rows, want 5", n)
	}
	if rec := b.sqlTok("fx", tok, "INSERT INTO t VALUES (3)"); rec.Code != 200 || strings.Contains(rec.Body.String(), `"error"`) {
		t.Fatalf("write on B: %d %s", rec.Code, rec.Body)
	}
	b.waitSynced("fx")
	before := b.ltxKeys("fx")

	// A comes back with its old disk.
	a.fixture = newFixtureWith(t, a.mod)
	if !a.s.backups.Fenced("fx") {
		t.Fatal("A's database not fenced before its ownership check")
	}
	wantNotOnNode(t, a.sqlTok("fx", tok, "INSERT INTO t VALUES (9)"))
	wantNotOnNode(t, a.sqlTok("fx", tok, "SELECT 1"))
	row := a.state("fx")
	if row.State != meta.StateReleased || !row.OwnedElsewhere {
		t.Fatalf("A's row %+v", row)
	}
	if a.hasDir("fx") {
		t.Fatal("A kept its local files")
	}
	time.Sleep(10 * testSyncInterval)
	if after := b.ltxKeys("fx"); strings.Join(after, ",") != strings.Join(before, ",") {
		t.Fatalf("LTX keys changed after A restarted:\n%v\nwas\n%v", after, before)
	}
	if n := b.countWith("fx", tok); n != 6 {
		t.Fatalf("B reads %d rows, want 6", n)
	}
}

// A database moved back to the node that gave it away replaces that node's
// tombstone.
func TestMultiNodeAdoptBackReplacesTombstone(t *testing.T) {
	c := newCluster(t)
	a, b := c.start("node-a", nil), c.start("node-b", nil)
	if code, m := a.adminReq("POST", "/v1/databases", `{"id":"rt","tenant_id":"t1"}`); code != 201 {
		t.Fatalf("create: %d %v", code, m)
	}
	tok := a.adminToken("rt")
	a.mustSQL("rt", "CREATE TABLE t (v)", "INSERT INTO t VALUES (1)")
	a.waitSynced("rt")
	if code, m := a.adminReq("POST", "/v1/databases/rt/release", ""); code != 200 {
		t.Fatalf("release on A: %d %v", code, m)
	}
	if code, m := b.adminReq("POST", "/v1/databases/rt/adopt", ""); code != 200 {
		t.Fatalf("adopt on B: %d %v", code, m)
	}
	if rec := b.sqlTok("rt", tok, "INSERT INTO t VALUES (2)"); rec.Code != 200 || strings.Contains(rec.Body.String(), `"error"`) {
		t.Fatalf("write on B: %d %s", rec.Code, rec.Body)
	}
	b.waitSynced("rt")
	if code, m := b.adminReq("POST", "/v1/databases/rt/release", ""); code != 200 {
		t.Fatalf("release on B: %d %v", code, m)
	}
	if !a.s.backups.Fenced("rt") {
		t.Fatal("tombstone not fenced")
	}
	if code, m := a.adminReq("POST", "/v1/databases/rt/adopt", ""); code != 200 {
		t.Fatalf("adopt back on A: %d %v", code, m)
	}
	d := a.state("rt")
	if d.State != meta.StateOffloaded || d.OwnerGeneration != 3 || d.OwnedElsewhere {
		t.Fatalf("A's row %+v", d)
	}
	if a.s.backups.Fenced("rt") {
		t.Fatal("adopted database still fenced")
	}
	if n := a.countWith("rt", tok); n != 2 {
		t.Fatalf("A reads %d rows, want 2", n)
	}
	if rec := a.sqlTok("rt", tok, "INSERT INTO t VALUES (3)"); rec.Code != 200 || strings.Contains(rec.Body.String(), `"error"`) {
		t.Fatalf("write on A: %d %s", rec.Code, rec.Body)
	}
	a.waitSynced("rt")
	wantNotOnNode(t, b.sqlTok("rt", tok, "SELECT 1"))
}

// Usage moves with a release: B's totals are A's plus B's own counts, and a
// database at its write quota on A is at it on B.
func TestMultiNodeAdoptCarriesUsage(t *testing.T) {
	c := newCluster(t)
	a, b := c.start("node-a", nil), c.start("node-b", nil)
	if code, m := a.adminReq("POST", "/v1/databases", `{"id":"us","tenant_id":"t1"}`); code != 201 {
		t.Fatalf("create: %d %v", code, m)
	}
	tok := a.adminToken("us")
	if rec := a.sqlTok("us", tok, "CREATE TABLE t (v)", "INSERT INTO t VALUES (1),(2),(3)"); rec.Code != 200 || strings.Contains(rec.Body.String(), `"error"`) {
		t.Fatalf("write on A: %d %s", rec.Code, rec.Body)
	}
	if code, m := a.adminReq("PATCH", "/v1/databases/us", `{"rows_written_quota":3}`); code != 200 {
		t.Fatalf("patch: %d %v", code, m)
	}
	if rec := a.sqlTok("us", tok, "INSERT INTO t VALUES (4)"); !strings.Contains(rec.Body.String(), "QUOTA_EXCEEDED") {
		t.Fatalf("write over quota on A: %d %s", rec.Code, rec.Body)
	}
	// One read, to learn what it adds to the counts.
	u0 := a.usage("us")
	a.countWith("us", tok)
	u1 := a.usage("us")
	readDelta := usageNum(u1, "rows_read") - usageNum(u0, "rows_read")
	if readDelta == 0 {
		t.Fatalf("a read added nothing: %v then %v", u0, u1)
	}
	a.waitSynced("us")
	if code, m := a.adminReq("POST", "/v1/databases/us/release", ""); code != 200 {
		t.Fatalf("release: %d %v", code, m)
	}
	if code, m := b.adminReq("POST", "/v1/databases/us/adopt", ""); code != 200 {
		t.Fatalf("adopt: %d %v", code, m)
	}
	ub := b.usage("us")
	for _, k := range []string{"rows_read", "rows_written", "quota_rows_read", "quota_rows_written"} {
		if usageNum(ub, k) != usageNum(u1, k) {
			t.Fatalf("B usage %s = %d, A had %d (B %v, A %v)", k, usageNum(ub, k), usageNum(u1, k), ub, u1)
		}
	}
	b.countWith("us", tok)
	if got := usageNum(b.usage("us"), "rows_read"); got != usageNum(u1, "rows_read")+readDelta {
		t.Fatalf("B rows_read %d, want %d + %d", got, usageNum(u1, "rows_read"), readDelta)
	}
	if rec := b.sqlTok("us", tok, "INSERT INTO t VALUES (5)"); !strings.Contains(rec.Body.String(), "QUOTA_EXCEEDED") {
		t.Fatalf("write over quota on B: %d %s", rec.Code, rec.Body)
	}
}

// A forced adopt takes usage from the old node's last meta backup.
func TestMultiNodeForcedAdoptUsage(t *testing.T) {
	c := newCluster(t)
	a, b := c.start("node-a", nil), c.start("node-b", nil)
	if code, m := a.adminReq("POST", "/v1/databases", `{"id":"fu","tenant_id":"t1"}`); code != 201 {
		t.Fatalf("create: %d %v", code, m)
	}
	tok := a.adminToken("fu")
	if rec := a.sqlTok("fu", tok, "CREATE TABLE t (v)", "INSERT INTO t VALUES (1),(2)"); rec.Code != 200 {
		t.Fatalf("write on A: %d %s", rec.Code, rec.Body)
	}
	a.countWith("fu", tok)
	a.waitSynced("fu")
	dataDir := a.dataDir
	a.stop() // the final meta backup carries the flushed usage

	ms, err := meta.OpenReadOnly(filepath.Join(dataDir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	want, err := ms.ListUsageRows(context.Background(), "fu")
	ms.Close()
	if err != nil || len(want) != 1 {
		t.Fatalf("A's usage rows %v, %v", want, err)
	}
	if code, m := b.adminReq("POST", "/v1/databases/fu/adopt", `{"force":true}`); code != 200 {
		t.Fatalf("forced adopt: %d %v", code, m)
	}
	ub := b.usage("fu")
	if usageNum(ub, "rows_read") != want[0].RowsRead || usageNum(ub, "rows_written") != want[0].RowsWritten ||
		usageNum(ub, "quota_rows_written") != want[0].QuotaRowsWritten || want[0].RowsRead == 0 {
		t.Fatalf("B usage %v, A's meta backup %+v", ub, want[0])
	}
}

// ownerOutageStore fails reads of ownership records while fail is set.
type ownerOutageStore struct {
	backup.Store
	fail *atomic.Bool
}

var errOwnerOutage = errors.New("bucket unreachable")

func (s ownerOutageStore) GetVersioned(ctx context.Context, key string) (io.ReadCloser, string, error) {
	if s.fail.Load() && strings.HasSuffix(key, "/owner.json") {
		return nil, "", errOwnerOutage
	}
	return s.Store.GetVersioned(ctx, key)
}

// With the ownership record unreadable at the first open, reads work, writes
// are refused at once and nothing uploads. When the record can be read
// again, the timed recheck passes and writes ship.
func TestMultiNodeOwnerCheckDuringBucketOutage(t *testing.T) {
	fail := &atomic.Bool{}
	old := wrapBackupStore
	wrapBackupStore = func(s backup.Store) backup.Store { return ownerOutageStore{s, fail} }
	t.Cleanup(func() { wrapBackupStore = old })
	t.Cleanup(tier.SetOwnerRecheckInterval(100 * time.Millisecond))
	c := newCluster(t)
	n := c.start("node-a", nil)
	if code, m := n.adminReq("POST", "/v1/databases", `{"id":"out","tenant_id":"t1"}`); code != 201 {
		t.Fatalf("create: %d %v", code, m)
	}
	tok := n.adminToken("out")
	n.mustSQL("out", "CREATE TABLE t (v)", "INSERT INTO t VALUES (1)")
	n.waitSynced("out")
	fail.Store(true)
	n.restart()
	before := n.ltxKeys("out")

	if got := n.countWith("out", tok); got != 1 {
		t.Fatalf("read during the outage: %d rows", got)
	}
	if !n.s.backups.Fenced("out") {
		t.Fatal("unchecked database not fenced")
	}
	// Refused at once: an acknowledged write could later be deleted with a
	// tombstone.
	if rec := n.sqlTok("out", tok, "INSERT INTO t VALUES (2)"); !strings.Contains(rec.Body.String(), "BACKUP_UNAVAILABLE") {
		t.Fatalf("write during the outage: %d %s", rec.Code, rec.Body)
	}
	if got := n.countWith("out", tok); got != 1 {
		t.Fatalf("refused write landed: %d rows", got)
	}
	if after := n.ltxKeys("out"); strings.Join(after, ",") != strings.Join(before, ",") {
		t.Fatalf("uploaded before the ownership check:\n%v\nwas\n%v", after, before)
	}

	fail.Store(false)
	deadline := time.Now().Add(10 * time.Second)
	for n.s.backups.Fenced("out") {
		// No request: the timed recheck finds it.
		if time.Now().After(deadline) {
			t.Fatal("ownership check never passed after the outage")
		}
		time.Sleep(50 * time.Millisecond)
	}
	deadline = time.Now().Add(15 * time.Second)
	for {
		rec := n.sqlTok("out", tok, "INSERT INTO t VALUES (4)")
		if rec.Code == 200 && !strings.Contains(rec.Body.String(), `"error"`) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("writes still refused after the check passed: %s", rec.Body)
		}
		time.Sleep(100 * time.Millisecond)
	}
	n.waitSynced("out")
	if after := n.ltxKeys("out"); len(after) <= len(before) {
		t.Fatalf("nothing shipped after the check passed: %v", after)
	}
}

// A database created before ownership records gets one on its first open.
func TestMultiNodeFirstOpenCreatesMissingOwner(t *testing.T) {
	c := newCluster(t)
	n := c.start("node-a", nil)
	n.createDB("old") // generation 0, no ownership record
	n.restart()
	n.mustSQL("old", "CREATE TABLE t (v)")
	o, _, err := backup.ReadOwner(context.Background(), n.s.backupStore, "old")
	if err != nil || o != (backup.Owner{Node: "node-a", Generation: 1, State: backup.OwnerOwned}) {
		t.Fatalf("owner %+v, %v", o, err)
	}
	if d := n.state("old"); d.OwnerGeneration != 1 {
		t.Fatalf("row generation %d", d.OwnerGeneration)
	}
	if n.s.backups.Fenced("old") {
		t.Fatal("checked database still fenced")
	}
	n.waitSynced("old")
}

// Purge of a deleted database not opened since the start checks its owner
// first: a database adopted elsewhere keeps its bucket prefix.
func TestMultiNodePurgeChecksOwner(t *testing.T) {
	c := newCluster(t)
	n := c.start("node-a", nil)
	ctx := context.Background()
	if code, m := n.adminReq("POST", "/v1/databases", `{"id":"pg","tenant_id":"t1"}`); code != 201 {
		t.Fatalf("create: %d %v", code, m)
	}
	n.mustSQL("pg", "CREATE TABLE t (v)")
	n.waitSynced("pg")
	if code, m := n.adminReq("DELETE", "/v1/databases/pg", ""); code != 204 {
		t.Fatalf("delete: %d %v", code, m)
	}
	n.stop()
	// Another node adopted it meanwhile.
	st, err := backup.OpenStore(ctx, c.url, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	_, v, err := backup.ReadOwner(ctx, st, "pg")
	if err != nil {
		t.Fatal(err)
	}
	if err := backup.UpdateOwner(ctx, st, "pg", backup.Owner{Node: "node-b", Generation: 2, State: backup.OwnerOwned}, v); err != nil {
		t.Fatal(err)
	}
	n.fixture = newFixtureWith(t, n.mod)
	before := n.bucketKeys("pg")
	n.s.purgeOnce(ctx, time.Now().Add(n.s.cfg.DeletedRetention+time.Hour))
	if after := n.bucketKeys("pg"); strings.Join(after, ",") != strings.Join(before, ",") {
		t.Fatalf("purge changed the bucket:\n%v\nwas\n%v", after, before)
	}
	if d := n.state("pg"); d.PurgedAt != nil || d.State != meta.StateReleased || !d.OwnedElsewhere {
		t.Fatalf("row %+v", d)
	}
}

// purgeHookStore runs onOwnerRead after each read of an ownership record and
// onDelete before each delete, and counts the deletes under dbs/.
type purgeHookStore struct {
	backup.Store
	onOwnerRead *atomic.Pointer[func(err error)]
	onDelete    *atomic.Pointer[func(key string)]
	deletes     *atomic.Int32
}

func (s purgeHookStore) GetVersioned(ctx context.Context, key string) (io.ReadCloser, string, error) {
	rc, v, err := s.Store.GetVersioned(ctx, key)
	if fn := s.onOwnerRead.Load(); fn != nil && strings.HasSuffix(key, "/owner.json") {
		(*fn)(err)
	}
	return rc, v, err
}

func (s purgeHookStore) Delete(ctx context.Context, key string) error {
	if strings.HasPrefix(key, "dbs/") {
		s.deletes.Add(1)
	}
	if fn := s.onDelete.Load(); fn != nil {
		(*fn)(key)
	}
	return s.Store.Delete(ctx, key)
}

func (s purgeHookStore) DeletePrefix(ctx context.Context, prefix string) error {
	if strings.HasPrefix(prefix, "dbs/") {
		s.deletes.Add(1)
	}
	return s.Store.DeletePrefix(ctx, prefix)
}

type purgeHooks struct {
	onOwnerRead atomic.Pointer[func(err error)]
	onDelete    atomic.Pointer[func(key string)]
	deletes     atomic.Int32
}

func withPurgeHooks(t *testing.T) *purgeHooks {
	h := &purgeHooks{}
	old := wrapBackupStore
	wrapBackupStore = func(s backup.Store) backup.Store {
		return purgeHookStore{s, &h.onOwnerRead, &h.onDelete, &h.deletes}
	}
	t.Cleanup(func() { wrapBackupStore = old })
	return h
}

// deletedDB creates id on n with a synced table and deletes it.
func deletedDB(t *testing.T, n *node, id string) {
	t.Helper()
	if code, m := n.adminReq("POST", "/v1/databases", `{"id":"`+id+`","tenant_id":"t1"}`); code != 201 {
		t.Fatalf("create: %d %v", code, m)
	}
	n.mustSQL(id, "CREATE TABLE t (v)")
	n.waitSynced(id)
	if code, m := n.adminReq("DELETE", "/v1/databases/"+id, ""); code != 204 {
		t.Fatalf("delete: %d %v", code, m)
	}
}

// crashPurge leaves the state of a purge of id cut short: the row marked,
// and every key deleted except owner.json, which keepOwner keeps.
func crashPurge(t *testing.T, n *node, id string, keepOwner bool) {
	t.Helper()
	ctx := context.Background()
	if err := n.s.store.MarkPurging(ctx, id, time.Now()); err != nil {
		t.Fatal(err)
	}
	for _, k := range n.bucketKeys(id) {
		if keepOwner && k == backup.OwnerKey(id) {
			continue
		}
		if err := n.s.backupStore.Delete(ctx, k); err != nil {
			t.Fatal(err)
		}
	}
}

func (n *node) purgeDue() {
	n.s.purgeOnce(context.Background(), time.Now().Add(n.s.cfg.DeletedRetention+time.Hour))
}

// A purge cut short after it deleted every key but owner.json is resumed in
// full by the next pass after a restart.
func TestMultiNodePurgeResumesBeforeOwnerDeleted(t *testing.T) {
	c := newCluster(t)
	n := c.start("node-a", nil)
	deletedDB(t, n, "pc")
	crashPurge(t, n, "pc", true)
	n.restart()
	if keys := n.bucketKeys("pc"); len(keys) != 1 || keys[0] != backup.OwnerKey("pc") {
		t.Fatalf("keys before the resume: %v", keys)
	}
	n.purgeDue()
	if keys := n.bucketKeys("pc"); len(keys) != 0 {
		t.Fatalf("purge not resumed: %v", keys)
	}
	if d := n.state("pc"); d.PurgedAt == nil || d.State == meta.StateReleased {
		t.Fatalf("row %+v", d)
	}
}

// A purge cut short after it deleted owner.json is done in the bucket: the
// resume only marks the row purged. The id is then free, and the keys of
// another node's create of it survive.
func TestMultiNodePurgeResumesAfterOwnerDeleted(t *testing.T) {
	h := withPurgeHooks(t)
	c := newCluster(t)
	a := c.start("node-a", nil)
	deletedDB(t, a, "pc")
	crashPurge(t, a, "pc", false)
	a.restart()
	h.deletes.Store(0)
	a.purgeDue()
	if n := h.deletes.Load(); n != 0 {
		t.Fatalf("resumed purge deleted %d keys", n)
	}
	if d := a.state("pc"); d.PurgedAt == nil || d.State == meta.StateReleased {
		t.Fatalf("row %+v", d)
	}

	b := c.start("node-b", nil)
	if code, m := b.adminReq("POST", "/v1/databases", `{"id":"pc","tenant_id":"t1"}`); code != 201 {
		t.Fatalf("create on node-b: %d %v", code, m)
	}
	b.mustSQL("pc", "CREATE TABLE t (v)", "INSERT INTO t VALUES (1)")
	b.waitSynced("pc")
	before := b.bucketKeys("pc")
	a.purgeDue()
	a.restart()
	a.purgeDue()
	if after := b.bucketKeys("pc"); strings.Join(after, ",") != strings.Join(before, ",") {
		t.Fatalf("node-b keys changed:\n%v\nwas\n%v", after, before)
	}
	if o, _, err := backup.ReadOwner(context.Background(), b.s.backupStore, "pc"); err != nil || o.Node != "node-b" {
		t.Fatalf("owner %+v, %v", o, err)
	}
}

// Another node creates the id right after the resumed purge's ownership
// check read no record: the purge deletes none of its keys.
func TestMultiNodeResumedPurgeKeepsCreateAfterCheck(t *testing.T) {
	h := withPurgeHooks(t)
	c := newCluster(t)
	a := c.start("node-a", nil)
	deletedDB(t, a, "pc")
	crashPurge(t, a, "pc", false)
	a.restart()
	ctx := context.Background()
	var foreign []string
	create := func(err error) {
		if !errors.Is(err, backup.ErrNotExist) {
			return
		}
		h.onOwnerRead.Store(nil)
		if err := backup.CreateOwner(ctx, a.s.backupStore, "pc", backup.Owner{Node: "node-b", Generation: 1, State: backup.OwnerOwned}); err != nil {
			t.Error(err)
		}
		k := backup.LTXKey("pc", 0, 1, 1)
		if err := a.s.backupStore.Put(ctx, k, strings.NewReader("x")); err != nil {
			t.Error(err)
		}
		foreign = []string{k, backup.OwnerKey("pc")}
	}
	h.onOwnerRead.Store(&create)
	h.deletes.Store(0)
	a.purgeDue()
	if foreign == nil {
		t.Fatal("the purge read no ownership record")
	}
	if n := h.deletes.Load(); n != 0 {
		t.Fatalf("purge deleted %d keys", n)
	}
	if keys := a.bucketKeys("pc"); strings.Join(keys, ",") != strings.Join(foreign, ",") {
		t.Fatalf("keys %v, want %v", keys, foreign)
	}
	if d := a.state("pc"); d.PurgedAt != nil || d.State != meta.StateReleased || !d.OwnedElsewhere {
		t.Fatalf("row %+v", d)
	}
}

// owner.json is deleted last, so while a purge runs another node's create of
// the id is refused.
func TestMultiNodeCreateDuringPurgeConflicts(t *testing.T) {
	h := withPurgeHooks(t)
	c := newCluster(t)
	a := c.start("node-a", nil)
	b := c.start("node-b", nil)
	deletedDB(t, a, "pc")
	var codes []int
	var ownerDeleted bool
	hook := func(key string) {
		if !strings.HasPrefix(key, "dbs/pc/") {
			return
		}
		if key == backup.OwnerKey("pc") {
			ownerDeleted = true
			return
		}
		code, m := b.adminReq("POST", "/v1/databases", `{"id":"pc","tenant_id":"t1"}`)
		if code != 409 {
			t.Errorf("create during purge, before deleting %s: %d %v", key, code, m)
		}
		codes = append(codes, code)
	}
	h.onDelete.Store(&hook)
	a.purgeDue()
	h.onDelete.Store(nil)
	if len(codes) == 0 || !ownerDeleted {
		t.Fatalf("creates %v, owner deleted %v", codes, ownerDeleted)
	}
	if d := a.state("pc"); d.PurgedAt == nil {
		t.Fatalf("row %+v", d)
	}
	if keys := a.bucketKeys("pc"); len(keys) != 0 {
		t.Fatalf("keys after purge: %v", keys)
	}
}
