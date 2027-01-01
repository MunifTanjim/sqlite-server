package meta

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"
	"time"
)

const month = "2026-12"

func mkDB(t *testing.T, s *Store, id, tenant string) {
	t.Helper()
	if err := s.CreateDatabase(context.Background(), Database{ID: id, TenantID: tenant, CreatedAt: time.UnixMilli(1000)}); err != nil {
		t.Fatal(err)
	}
}

func TestApplyUsageAdds(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	mkDB(t, s, "a", "t1")
	d := UsageDelta{DatabaseID: "a", TenantID: "t1", Month: month, RowsRead: 10, RowsWritten: 3}
	if err := s.ApplyUsage(ctx, []UsageDelta{d}, time.UnixMilli(5000)); err != nil {
		t.Fatal(err)
	}
	d.Active = true
	if err := s.ApplyUsage(ctx, []UsageDelta{d}, time.UnixMilli(6000)); err != nil {
		t.Fatal(err)
	}
	// a later inactive delta must not clear active
	d.Active = false
	if err := s.ApplyUsage(ctx, []UsageDelta{d}, time.UnixMilli(7000)); err != nil {
		t.Fatal(err)
	}
	u, err := s.GetUsage(ctx, "a", month)
	if err != nil {
		t.Fatal(err)
	}
	if u.RowsRead != 30 || u.RowsWritten != 9 || u.QuotaRowsRead != 30 || u.QuotaRowsWritten != 9 || !u.Active || u.TenantID != "t1" || !u.UpdatedAt.Equal(time.UnixMilli(7000)) {
		t.Fatalf("got %+v", u)
	}
}

func TestResetQuotaUsage(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	mkDB(t, s, "a", "t1")
	s.ApplyUsage(ctx, []UsageDelta{{DatabaseID: "a", TenantID: "t1", Month: month, RowsRead: 10, RowsWritten: 3, Active: true}}, time.UnixMilli(5000))
	if err := s.ResetQuotaUsage(ctx, "a", month); err != nil {
		t.Fatal(err)
	}
	u, _ := s.GetUsage(ctx, "a", month)
	if u.RowsRead != 10 || u.RowsWritten != 3 || u.QuotaRowsRead != 0 || u.QuotaRowsWritten != 0 || !u.Active {
		t.Fatalf("got %+v", u)
	}
	if err := s.ResetQuotaUsage(ctx, "a", "2000-01"); err != nil {
		t.Fatalf("reset with no row: %v", err)
	}
}

func TestGetUsageNoRow(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	mkDB(t, s, "a", "t1")
	if err := s.SetStorage(ctx, "a", 777, time.UnixMilli(1)); err != nil {
		t.Fatal(err)
	}
	u, err := s.GetUsage(ctx, "a", month)
	if err != nil {
		t.Fatal(err)
	}
	if u.DatabaseID != "a" || u.Month != month || u.TenantID != "t1" || u.StorageBytes != 777 || u.RowsRead != 0 || u.Active {
		t.Fatalf("got %+v", u)
	}
	u, err = s.GetUsage(ctx, "ghost", month)
	if err != nil || u.DatabaseID != "ghost" || u.Month != month || u.TenantID != "" {
		t.Fatalf("got %+v, %v", u, err)
	}
}

func TestListUsage(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	mkDB(t, s, "a", "t1")
	mkDB(t, s, "b", "t1")
	mkDB(t, s, "c", "t2")
	mkDB(t, s, "dead-used", "t1")
	mkDB(t, s, "dead-unused", "t1")
	s.SetStorage(ctx, "b", 42, time.UnixMilli(1))
	s.ApplyUsage(ctx, []UsageDelta{
		{DatabaseID: "a", TenantID: "t1", Month: month, RowsRead: 1, Active: true},
		{DatabaseID: "a", TenantID: "t1", Month: "2026-11", RowsRead: 100},
		{DatabaseID: "dead-used", TenantID: "t1", Month: month, RowsWritten: 2, Active: true},
	}, time.UnixMilli(5000))
	s.DeleteDatabase(ctx, "dead-used", time.UnixMilli(6000))
	s.DeleteDatabase(ctx, "dead-unused", time.UnixMilli(6000))

	got, err := s.ListUsage(ctx, month, "")
	if err != nil {
		t.Fatal(err)
	}
	ids := ""
	for _, u := range got {
		ids += u.DatabaseID + ","
	}
	if ids != "a,b,c,dead-used," {
		t.Fatalf("ids = %s", ids)
	}
	if got[0].RowsRead != 1 || !got[0].Active || got[0].TenantID != "t1" {
		t.Fatalf("a: %+v", got[0])
	}
	if got[1].RowsRead != 0 || got[1].Active || got[1].StorageBytes != 42 || got[1].TenantID != "t1" || got[1].Month != month {
		t.Fatalf("b: %+v", got[1])
	}

	got, err = s.ListUsage(ctx, month, "t1")
	if err != nil || len(got) != 3 {
		t.Fatalf("t1: %+v, %v", got, err)
	}
	got, err = s.ListUsage(ctx, month, "nobody")
	if err != nil || got == nil || len(got) != 0 {
		t.Fatalf("empty: %#v, %v", got, err)
	}
	got, err = s.ListUsage(ctx, "2026-11", "")
	if err != nil || len(got) != 3 { // a (usage) + b, c (zeros); dead-used has no Nov row
		t.Fatalf("nov: %+v, %v", got, err)
	}
}

func TestUpdateLimits(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	if err := s.CreateDatabase(ctx, Database{ID: "a", CreatedAt: time.UnixMilli(1), MaxSizeBytes: 100000}); err != nil {
		t.Fatal(err)
	}
	rr, rw := int64(50), int64(7)
	d, err := s.UpdateLimits(ctx, "a", Limits{RowsReadQuota: &rr}, time.UnixMilli(5000))
	if err != nil {
		t.Fatal(err)
	}
	if d.RowsReadQuota != 50 || d.RowsWrittenQuota != 0 || d.MaxSizeBytes != 100000 {
		t.Fatalf("got %+v", d)
	}
	d, err = s.UpdateLimits(ctx, "a", Limits{RowsWrittenQuota: &rw}, time.UnixMilli(5000))
	if err != nil || d.RowsReadQuota != 50 || d.RowsWrittenQuota != 7 {
		t.Fatalf("got %+v, %v", d, err)
	}
	zero := int64(0)
	d, _ = s.UpdateLimits(ctx, "a", Limits{RowsReadQuota: &zero}, time.UnixMilli(5000))
	if d.RowsReadQuota != 0 || d.RowsWrittenQuota != 7 {
		t.Fatalf("got %+v", d)
	}
	if _, err := s.UpdateLimits(ctx, "ghost", Limits{RowsReadQuota: &rr}, time.UnixMilli(5000)); err != ErrNotFound {
		t.Fatalf("err = %v", err)
	}
	s.DeleteDatabase(ctx, "a", time.UnixMilli(2))
	if _, err := s.UpdateLimits(ctx, "a", Limits{RowsReadQuota: &rr}, time.UnixMilli(5000)); err != ErrNotFound {
		t.Fatalf("deleted err = %v", err)
	}
}

func TestSetStorage(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	mkDB(t, s, "a", "")
	at := time.UnixMilli(123456)
	if err := s.SetStorage(ctx, "a", 4096, at); err != nil {
		t.Fatal(err)
	}
	d, _ := s.GetDatabase(ctx, "a")
	if d.StorageBytes != 4096 || d.StorageSampledAt == nil || !d.StorageSampledAt.Equal(at) {
		t.Fatalf("got %+v", d)
	}
	if err := s.SetStorage(ctx, "ghost", 1, at); err != ErrNotFound {
		t.Fatalf("err = %v", err)
	}
}

func TestSetStoragesKeepsNewerSample(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	mkDB(t, s, "a", "")
	mkDB(t, s, "b", "")
	t1, t2 := time.UnixMilli(1000), time.UnixMilli(2000)
	if err := s.SetStorage(ctx, "a", 222, t2); err != nil {
		t.Fatal(err)
	}
	updated, err := s.SetStorages(ctx, []StorageSample{{"a", 111, t1}, {"b", 5, t1}})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(updated, []string{"b"}) {
		t.Errorf("updated = %v, want [b]", updated)
	}
	d, _ := s.GetDatabase(ctx, "a")
	if d.StorageBytes != 222 || d.StorageSampledAt == nil || !d.StorageSampledAt.Equal(t2) {
		t.Fatalf("older sample overwrote newer: %+v", d)
	}
}

func TestSetStoragesSkipsDeleted(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	mkDB(t, s, "a", "")
	mkDB(t, s, "b", "")
	mkDB(t, s, "c", "")
	if err := s.SetStorage(ctx, "b", 7, time.UnixMilli(5)); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteDatabase(ctx, "b", time.UnixMilli(10)); err != nil {
		t.Fatal(err)
	}
	at := time.UnixMilli(123456)
	updated, err := s.SetStorages(ctx, []StorageSample{
		{"a", 100, at}, {"b", 200, at}, {"c", 300, at}, {"ghost", 400, at},
	})
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(updated)
	if !reflect.DeepEqual(updated, []string{"a", "c"}) {
		t.Errorf("updated = %v, want [a c]", updated)
	}
	for id, want := range map[string]int64{"a": 100, "c": 300} {
		d, _ := s.GetDatabase(ctx, id)
		if d.StorageBytes != want || d.StorageSampledAt == nil || !d.StorageSampledAt.Equal(at) {
			t.Errorf("%s: got %+v", id, d)
		}
	}
	var bytes int64
	var sampled int64
	if err := s.r.QueryRowContext(ctx, `SELECT storage_bytes, storage_sampled_at FROM databases WHERE id = 'b'`).Scan(&bytes, &sampled); err != nil {
		t.Fatal(err)
	}
	if bytes != 7 || sampled != 5 {
		t.Errorf("deleted row changed: bytes=%d sampled=%d", bytes, sampled)
	}
}

func TestListUsageRows(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	mkDB(t, s, "a", "t1")
	mkDB(t, s, "b", "t1")
	if err := s.ApplyUsage(ctx, []UsageDelta{
		{DatabaseID: "a", TenantID: "t1", Month: "2026-12", RowsRead: 5, RowsWritten: 2, Active: true},
		{DatabaseID: "a", TenantID: "t1", Month: "2026-11", RowsRead: 7},
		{DatabaseID: "b", TenantID: "t1", Month: "2026-12", RowsRead: 1},
	}, time.UnixMilli(5000)); err != nil {
		t.Fatal(err)
	}
	if err := s.ResetQuotaUsage(ctx, "a", "2026-12"); err != nil {
		t.Fatal(err)
	}
	got, err := s.ListUsageRows(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	want := []Usage{
		{DatabaseID: "a", TenantID: "t1", Month: "2026-11", RowsRead: 7, QuotaRowsRead: 7, UpdatedAt: time.UnixMilli(5000)},
		{DatabaseID: "a", TenantID: "t1", Month: "2026-12", RowsRead: 5, RowsWritten: 2, Active: true, UpdatedAt: time.UnixMilli(5000)},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("rows\n got %+v\nwant %+v", got, want)
	}
	if got, err := s.ListUsageRows(ctx, "none"); err != nil || len(got) != 0 {
		t.Fatalf("unknown: %v, %v", got, err)
	}
}

func TestInsertUsageRowsReplaces(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	mkDB(t, s, "a", "t1")
	mkDB(t, s, "b", "t1")
	if err := s.ApplyUsage(ctx, []UsageDelta{
		{DatabaseID: "a", TenantID: "t1", Month: "2026-10", RowsRead: 99},
		{DatabaseID: "b", TenantID: "t1", Month: "2026-10", RowsRead: 1},
	}, time.UnixMilli(5000)); err != nil {
		t.Fatal(err)
	}
	rows := []Usage{
		{Month: "2026-11", RowsRead: 7, RowsWritten: 1, QuotaRowsRead: 3, QuotaRowsWritten: 0, UpdatedAt: time.UnixMilli(6000)},
		{Month: "2026-12", RowsRead: 5, Active: true, UpdatedAt: time.UnixMilli(6000)},
	}
	tx, err := s.w.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.InsertUsageRows(ctx, tx, "a", "t2", rows); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	got, err := s.ListUsageRows(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	want := []Usage{
		{DatabaseID: "a", TenantID: "t2", Month: "2026-11", RowsRead: 7, RowsWritten: 1, QuotaRowsRead: 3, UpdatedAt: time.UnixMilli(6000)},
		{DatabaseID: "a", TenantID: "t2", Month: "2026-12", RowsRead: 5, Active: true, UpdatedAt: time.UnixMilli(6000)},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("rows\n got %+v\nwant %+v", got, want)
	}
	if b, err := s.ListUsageRows(ctx, "b"); err != nil || len(b) != 1 || b[0].RowsRead != 1 {
		t.Fatalf("other database touched: %+v, %v", b, err)
	}
}

func TestOpenReadOnly(t *testing.T) {
	path := filepath.Join(t.TempDir(), "meta.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	mkDB(t, s, "a", "t1")
	if err := s.ApplyUsage(ctx, []UsageDelta{{DatabaseID: "a", TenantID: "t1", Month: month, RowsRead: 4}}, time.UnixMilli(5000)); err != nil {
		t.Fatal(err)
	}
	snap := filepath.Join(t.TempDir(), "snap.db")
	if err := s.SnapshotTo(ctx, snap); err != nil {
		t.Fatal(err)
	}
	s.Close()
	before, err := os.ReadFile(snap)
	if err != nil {
		t.Fatal(err)
	}

	ro, err := OpenReadOnly(snap)
	if err != nil {
		t.Fatal(err)
	}
	got, err := ro.ListUsageRows(ctx, "a")
	if err != nil || len(got) != 1 || got[0].RowsRead != 4 {
		t.Fatalf("rows %+v, %v", got, err)
	}
	if err := ro.ApplyUsage(ctx, []UsageDelta{{DatabaseID: "a", TenantID: "t1", Month: month, RowsRead: 1}}, time.UnixMilli(6000)); err == nil {
		t.Fatal("write through a read-only store succeeded")
	}
	if err := ro.Close(); err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(snap)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("read-only open changed the file")
	}
	entries, err := os.ReadDir(filepath.Dir(snap))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("files beside the snapshot: %v", entries)
	}
}

// A meta database at an older schema, without the newest columns, still
// yields its usage rows read-only.
func TestOpenReadOnlyOlderSchema(t *testing.T) {
	path := filepath.Join(t.TempDir(), "old.db")
	raw, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if _, err := raw.Exec(migrations[i]); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := raw.Exec(`PRAGMA user_version = 2`); err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Exec(`INSERT INTO usage (database_id, month, tenant_id, rows_read, updated_at) VALUES ('a', '2026-12', 't1', 3, 5000)`); err != nil {
		t.Fatal(err)
	}
	raw.Close()
	ro, err := OpenReadOnly(path)
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	got, err := ro.ListUsageRows(context.Background(), "a")
	if err != nil || len(got) != 1 || got[0].RowsRead != 3 || got[0].TenantID != "t1" {
		t.Fatalf("rows %+v, %v", got, err)
	}
}

// Only the node that owns a database reports its usage.
func TestUsageOmitsReleased(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	mkDB(t, s, "a", "t1")
	mkDB(t, s, "r", "t1")
	mkDB(t, s, "rdel", "t1")
	s.ApplyUsage(ctx, []UsageDelta{
		{DatabaseID: "a", TenantID: "t1", Month: month, RowsRead: 1},
		{DatabaseID: "r", TenantID: "t1", Month: month, RowsRead: 2},
		{DatabaseID: "rdel", TenantID: "t1", Month: month, RowsRead: 3},
	}, time.UnixMilli(5000))
	s.DeleteDatabase(ctx, "rdel", time.UnixMilli(6000))
	for _, id := range []string{"r", "rdel"} {
		if err := s.SetState(ctx, id, StateReleased); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.ListUsage(ctx, month, "")
	if err != nil || len(got) != 1 || got[0].DatabaseID != "a" {
		t.Fatalf("got %+v, %v", got, err)
	}
	for _, id := range []string{"r", "rdel"} {
		if _, err := s.GetUsage(ctx, id, month); !errors.Is(err, ErrNotFound) {
			t.Fatalf("%s: %v, want ErrNotFound", id, err)
		}
	}
	if u, err := s.GetUsage(ctx, "a", month); err != nil || u.RowsRead != 1 {
		t.Fatalf("a: %+v, %v", u, err)
	}
}
