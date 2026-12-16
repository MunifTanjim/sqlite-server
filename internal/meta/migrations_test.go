package meta

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"
)

func userVersion(t *testing.T, s *Store) int {
	t.Helper()
	var v int
	if err := s.db.QueryRow(`PRAGMA user_version`).Scan(&v); err != nil {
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
	if v := userVersion(t, s); v != 4 {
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
	if v := userVersion(t, s); v != 4 {
		t.Fatalf("user_version after reopen = %d", v)
	}
	d, err = s.GetDatabase(context.Background(), "old")
	if err != nil || d.StorageBytes != 5 {
		t.Fatalf("got %+v, %v", d, err)
	}
}

func TestFreshOpenIsVersion4(t *testing.T) {
	s := openTest(t)
	if v := userVersion(t, s); v != 4 {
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
	if v := userVersion(t, s); v != 4 {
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
