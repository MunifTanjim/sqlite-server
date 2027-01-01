package meta

import (
	"context"
	"database/sql"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func userVersion(t *testing.T, s *Store) int {
	t.Helper()
	var v int
	if err := s.w.QueryRow(`PRAGMA user_version`).Scan(&v); err != nil {
		t.Fatal(err)
	}
	return v
}

func TestMigratePlan1File(t *testing.T) {
	path := filepath.Join(t.TempDir(), "meta.db")
	raw, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Exec(migrations[0]); err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Exec(`INSERT INTO databases (id, tenant_id, created_at, max_size_bytes) VALUES ('old', 't', 1000, 99)`); err != nil {
		t.Fatal(err)
	}
	raw.Close()

	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if v := userVersion(t, s); v != len(migrations) {
		t.Fatalf("user_version = %d", v)
	}
	d, err := s.GetDatabase(context.Background(), "old")
	if err != nil {
		t.Fatal(err)
	}
	if d.TenantID != "t" || d.MaxSizeBytes != 99 || d.RowsReadQuota != 0 || d.StorageSampledAt != nil {
		t.Fatalf("got %+v", d)
	}
	if err := s.SetStorage(context.Background(), "old", 5, time.UnixMilli(2000)); err != nil {
		t.Fatal(err)
	}
	s.Close()

	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if v := userVersion(t, s); v != len(migrations) {
		t.Fatalf("user_version after reopen = %d", v)
	}
	d, err = s.GetDatabase(context.Background(), "old")
	if err != nil || d.StorageBytes != 5 {
		t.Fatalf("got %+v, %v", d, err)
	}
}

func TestFreshOpenIsLatestVersion(t *testing.T) {
	s := openTest(t)
	if v := userVersion(t, s); v != len(migrations) {
		t.Fatalf("user_version = %d", v)
	}
}

func TestMigrateV3ToV4SetsUpdatedAt(t *testing.T) {
	path := filepath.Join(t.TempDir(), "meta.db")
	raw, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := raw.Exec(migrations[i]); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := raw.Exec(`PRAGMA user_version = 3`); err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Exec(`INSERT INTO databases (id, tenant_id, created_at, deleted_at, max_size_bytes) VALUES
		('live', 't', 1000, NULL, 1), ('gone', 't', 1000, 3000, 1)`); err != nil {
		t.Fatal(err)
	}
	raw.Close()

	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if v := userVersion(t, s); v != len(migrations) {
		t.Fatalf("user_version = %d", v)
	}
	ctx := context.Background()
	live, err := s.GetDatabase(ctx, "live")
	if err != nil || !live.UpdatedAt.Equal(time.UnixMilli(1000)) {
		t.Fatalf("live = %+v, %v", live, err)
	}
	gone, err := s.GetDatabaseIncludingDeleted(ctx, "gone")
	if err != nil || !gone.UpdatedAt.Equal(time.UnixMilli(3000)) {
		t.Fatalf("gone = %+v, %v", gone, err)
	}
}

func TestMigration5(t *testing.T) {
	path := filepath.Join(t.TempDir(), "meta.db")
	raw, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if _, err := raw.Exec(migrations[i]); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := raw.Exec(`PRAGMA user_version = 4`); err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Exec(`INSERT INTO backups (database_id, updated_at) VALUES ('old', 1)`); err != nil {
		t.Fatal(err)
	}
	raw.Close()

	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if v := userVersion(t, s); v != len(migrations) {
		t.Fatalf("user_version = %d", v)
	}
	var flag int
	if err := s.r.QueryRow(`SELECT manifest_pending FROM backups WHERE database_id = 'old'`).Scan(&flag); err != nil || flag != 0 {
		t.Fatalf("flag = %d, %v", flag, err)
	}
}

func TestManifestPendingFlag(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	list := func() []string {
		t.Helper()
		ids, err := s.ListManifestPending(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return ids
	}
	for _, id := range []string{"a", "b"} {
		if err := s.CreateDatabase(ctx, Database{ID: id, TenantID: "t", CreatedAt: time.UnixMilli(1000), MaxSizeBytes: 1}); err != nil {
			t.Fatal(err)
		}
	}
	if got := list(); !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("list = %v", got)
	}
	_, gen, err := s.ManifestPending(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.ClearManifestPending(ctx, "a", time.UnixMilli(1000), gen); err != nil {
		t.Fatal(err)
	}
	if got := list(); !slices.Equal(got, []string{"b"}) {
		t.Fatalf("list = %v", got)
	}
	if err := s.ClearManifestPending(ctx, "zzz", time.Time{}, 0); err != nil {
		t.Fatal(err)
	}
	if err := s.PutBackupState(ctx, BackupState{DatabaseID: "b", TXID: 7, UpdatedAt: time.UnixMilli(5)}); err != nil {
		t.Fatal(err)
	}
	if got := list(); !slices.Equal(got, []string{"b"}) {
		t.Fatalf("after put list = %v", got)
	}
	if err := s.DeleteBackupState(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	if got := list(); len(got) != 0 {
		t.Fatalf("after delete list = %v", got)
	}
}

func TestMigration6FlagsUnpurged(t *testing.T) {
	path := filepath.Join(t.TempDir(), "meta.db")
	raw, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if _, err := raw.Exec(migrations[i]); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := raw.Exec(`PRAGMA user_version = 5`); err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Exec(`INSERT INTO databases (id, tenant_id, created_at, deleted_at, purged_at, max_size_bytes) VALUES
		('live', 't', 1000, NULL, NULL, 1), ('del', 't', 1000, 3000, NULL, 1), ('pur', 't', 1000, 3000, 4000, 1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Exec(`INSERT INTO backups (database_id, txid, updated_at, manifest_pending) VALUES ('live', 7, 1, 0)`); err != nil {
		t.Fatal(err)
	}
	raw.Close()

	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	wantPending(t, s, "del", "live")
	b, err := s.GetBackupState(context.Background(), "live")
	if err != nil || b.TXID != 7 {
		t.Fatalf("state = %+v, %v", b, err)
	}
}

func TestMigrateV6ToLatestKeepsRowsActive(t *testing.T) {
	path := filepath.Join(t.TempDir(), "meta.db")
	raw, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 6; i++ {
		if _, err := raw.Exec(migrations[i]); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := raw.Exec(`PRAGMA user_version = 6`); err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Exec(`INSERT INTO databases (id, tenant_id, created_at, max_size_bytes, updated_at) VALUES ('old', 't', 1000, 99, 1000)`); err != nil {
		t.Fatal(err)
	}
	raw.Close()

	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if v := userVersion(t, s); v != len(migrations) {
		t.Fatalf("user_version = %d", v)
	}
	d, err := s.GetDatabase(context.Background(), "old")
	if err != nil {
		t.Fatal(err)
	}
	if d.State != StateActive || d.OwnerGeneration != 0 || d.MaxSizeBytes != 99 || d.OwnedElsewhere || d.OwnerAbsent {
		t.Fatalf("got %+v", d)
	}
	// Seeded with the migration time, so the first offload sweep does not
	// take every database as idle since its creation.
	if d.LastUsedAt == nil || time.Since(*d.LastUsedAt) > time.Minute || time.Since(*d.LastUsedAt) < 0 {
		t.Fatalf("last_used_at = %v, want the migration time", d.LastUsedAt)
	}
	ids, err := s.ListOffloadCandidates(context.Background(), time.Now().Add(-10*time.Minute), 10)
	if err != nil || len(ids) != 0 {
		t.Fatalf("offload candidates after upgrade: %v, %v", ids, err)
	}
}
