package server

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/backup"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

func (f *fixture) dbDir(id string) string { return filepath.Join(f.dataDir, "dbs", id) }

func TestPurgeOnce(t *testing.T) {
	f := backupFixture(t)
	ctx := context.Background()
	f.createDB("gone")
	f.createDB("recent")
	f.createDB("live")
	for _, id := range []string{"gone", "recent", "live"} {
		f.mustSQL(id, "CREATE TABLE t (v)", "INSERT INTO t VALUES (1)")
		f.waitSynced(id)
	}
	month := time.Now().UTC().Format("2006-01")
	if err := f.s.store.ApplyUsage(ctx, []meta.UsageDelta{{DatabaseID: "gone", TenantID: "t1", Month: month, RowsRead: 5}}, time.Now()); err != nil {
		t.Fatal(err)
	}

	base := time.Now()
	if err := f.s.store.DeleteDatabase(ctx, "gone", base.Add(-48*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := f.s.store.DeleteDatabase(ctx, "recent", base); err != nil {
		t.Fatal(err)
	}
	if code, _ := f.sql("gone", "SELECT 1"); code == 200 {
		t.Fatal("deleted database still served")
	}
	// Close the deleted databases the way the delete endpoint does.
	for _, id := range []string{"gone", "recent"} {
		if err := f.s.manager.Remove(id); err != nil {
			t.Fatal(err)
		}
	}

	retention := f.s.cfg.DeletedRetention
	// Nothing is old enough yet.
	f.s.purgeOnce(ctx, base.Add(-48*time.Hour).Add(retention).Add(-time.Minute))
	if _, err := os.Stat(f.dbDir("gone")); err != nil {
		t.Fatalf("purged too early: %v", err)
	}

	f.s.purgeOnce(ctx, base.Add(-48*time.Hour).Add(retention).Add(time.Minute))

	if _, err := os.Stat(f.dbDir("gone")); !os.IsNotExist(err) {
		t.Fatalf("files of purged database remain: %v", err)
	}
	for _, id := range []string{"recent", "live"} {
		if _, err := os.Stat(f.dbDir(id)); err != nil {
			t.Fatalf("%s files: %v", id, err)
		}
	}
	objs, err := f.s.backupStore.List(ctx, "dbs/")
	if err != nil {
		t.Fatal(err)
	}
	var gone, other int
	for _, o := range objs {
		if strings.HasPrefix(o.Key, backup.DBRoot("gone")+"/") {
			gone++
		} else {
			other++
		}
	}
	if gone != 0 || other == 0 {
		t.Fatalf("backup objects: %d of purged database, %d of others", gone, other)
	}
	if st, _ := f.s.store.GetBackupState(ctx, "gone"); st.Chain != 0 {
		t.Fatalf("backup state remains: %+v", st)
	}
	if ids, _ := f.s.store.ListPurgeable(ctx, base.Add(time.Hour*24*365)); len(ids) != 1 || ids[0] != "recent" {
		t.Fatalf("purgeable after purge: %v", ids)
	}
	if u, err := f.s.store.GetUsage(ctx, "gone", month); err != nil || u.RowsRead != 5 {
		t.Fatalf("usage row: %+v, %v", u, err)
	}
	if _, err := f.s.store.UndeleteDatabase(ctx, "gone", time.Time{}, time.Now()); err == nil {
		t.Fatal("purged database can be undeleted")
	}
}

func TestPurgeOnceWithoutBackups(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	f.createDB("gone")
	f.mustSQL("gone", "CREATE TABLE t (v)")
	if err := f.s.store.DeleteDatabase(ctx, "gone", time.Now().Add(-30*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := f.s.manager.Remove("gone"); err != nil {
		t.Fatal(err)
	}
	f.s.purgeOnce(ctx, time.Now())
	if _, err := os.Stat(f.dbDir("gone")); !os.IsNotExist(err) {
		t.Fatalf("files remain: %v", err)
	}
	if ids, _ := f.s.store.ListPurgeable(ctx, time.Now()); len(ids) != 0 {
		t.Fatalf("still purgeable: %v", ids)
	}
}

func TestPurgeSkipsIDOnFailure(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	for _, id := range []string{"aaa", "bbb"} {
		f.createDB(id)
		f.mustSQL(id, "CREATE TABLE t (v)")
		if err := f.s.store.DeleteDatabase(ctx, id, time.Now().Add(-30*24*time.Hour)); err != nil {
			t.Fatal(err)
		}
		if err := f.s.manager.Remove(id); err != nil {
			t.Fatal(err)
		}
	}
	// While "aaa" is held exclusively, purgeOnce gets ErrUnavailable for it,
	// skips it and still purges "bbb" in the same pass.
	err := f.s.manager.Exclusive(ctx, "aaa", func() error {
		f.s.purgeOnce(ctx, time.Now())
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if ids, _ := f.s.store.ListPurgeable(ctx, time.Now()); len(ids) != 1 || ids[0] != "aaa" {
		t.Fatalf("purgeable after pass with a failing id: %v", ids)
	}
	if _, err := os.Stat(f.dbDir("aaa")); err != nil {
		t.Fatalf("aaa files: %v", err)
	}
	if _, err := os.Stat(f.dbDir("bbb")); !os.IsNotExist(err) {
		t.Fatalf("bbb files remain: %v", err)
	}
	f.s.purgeOnce(ctx, time.Now())
	if ids, _ := f.s.store.ListPurgeable(ctx, time.Now()); len(ids) != 0 {
		t.Fatalf("purgeable after retry: %v", ids)
	}
}

func TestUndeleteKeepsTokensValid(t *testing.T) {
	f := newFixture(t)
	f.createDB("abc")
	tok := f.token("abc")
	if rec := f.post("/db/abc/v3/pipeline", tok); rec.Code != 200 {
		t.Fatalf("before delete: %d %s", rec.Code, rec.Body)
	}
	if code, m := f.adminReq("DELETE", "/v1/databases/abc", ""); code != 204 {
		t.Fatalf("delete: %d %v", code, m)
	}
	if rec := f.post("/db/abc/v3/pipeline", tok); rec.Code == 200 {
		t.Fatal("deleted database still served")
	}
	if code, m := f.adminReq("POST", "/v1/databases/abc/undelete", ""); code != 200 {
		t.Fatalf("undelete: %d %v", code, m)
	}
	if rec := f.post("/db/abc/v3/pipeline", tok); rec.Code != 200 {
		t.Fatalf("after undelete: %d %s", rec.Code, rec.Body)
	}
}

func TestCreateWithSoftDeletedIDConflicts(t *testing.T) {
	f := newFixture(t)
	f.createDB("abc")
	if code, _ := f.adminReq("DELETE", "/v1/databases/abc", ""); code != 204 {
		t.Fatalf("delete: %d", code)
	}
	if code, m := f.adminReq("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`); code != 409 {
		t.Fatalf("create: %d %v", code, m)
	}
}

// A purge pass that listed an id before it was undeleted must leave it alone.
func TestPurgeSkipsUndeletedDatabase(t *testing.T) {
	f := backupFixture(t)
	ctx := context.Background()
	f.createDB("abc")
	f.mustSQL("abc", "CREATE TABLE t (v)", "INSERT INTO t VALUES (1)")
	f.waitSynced("abc")

	now := time.Now()
	if err := f.s.store.DeleteDatabase(ctx, "abc", now); err != nil {
		t.Fatal(err)
	}
	if err := f.s.manager.Remove("abc"); err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.store.UndeleteDatabase(ctx, "abc", now.Add(-time.Hour), now); err != nil {
		t.Fatal(err)
	}

	if err := f.s.purgeID(ctx, "abc", now.Add(time.Hour), now); err != nil {
		t.Fatalf("purgeID: %v", err)
	}
	if _, err := os.Stat(f.dbDir("abc")); err != nil {
		t.Fatalf("files removed: %v", err)
	}
	objs, err := f.s.backupStore.List(ctx, backup.DBRoot("abc")+"/")
	if err != nil || len(objs) == 0 {
		t.Fatalf("backup objects: %d, %v", len(objs), err)
	}
	d, err := f.s.store.GetDatabaseIncludingDeleted(ctx, "abc")
	if err != nil || d.PurgedAt != nil || d.DeletedAt != nil {
		t.Fatalf("row after purgeID: %+v, %v", d, err)
	}
	if n := f.count("abc"); n != 1 {
		t.Fatalf("row count %d, want 1", n)
	}
}

func TestPurgeIDSkipsReleased(t *testing.T) {
	f := backupFixture(t)
	ctx := context.Background()
	f.createDB("rel")
	f.mustSQL("rel", "CREATE TABLE t (v)", "INSERT INTO t VALUES (1)")
	f.waitSynced("rel")
	if err := f.s.store.DeleteDatabase(ctx, "rel", time.Now().Add(-30*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := f.s.manager.Remove("rel"); err != nil {
		t.Fatal(err)
	}
	cutoff := time.Now().Add(-f.s.cfg.DeletedRetention)
	ids, err := f.s.store.ListPurgeable(ctx, cutoff)
	if err != nil || len(ids) != 1 || ids[0] != "rel" {
		t.Fatalf("purgeable: %v, %v", ids, err)
	}
	if err := f.s.store.SetState(ctx, "rel", meta.StateReleased); err != nil {
		t.Fatal(err)
	}
	if err := f.s.purgeID(ctx, "rel", cutoff, time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(f.dbDir("rel")); err != nil {
		t.Fatalf("local files removed: %v", err)
	}
	objs, err := f.s.backupStore.List(ctx, backup.DBRoot("rel")+"/")
	if err != nil || len(objs) == 0 {
		t.Fatalf("bucket objects: %d, %v", len(objs), err)
	}
	d, err := f.s.store.GetDatabaseIncludingDeleted(ctx, "rel")
	if err != nil || d.PurgedAt != nil {
		t.Fatalf("marked purged: %+v, %v", d, err)
	}
}
