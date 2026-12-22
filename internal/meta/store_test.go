package meta

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func openTest(t *testing.T) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestCreateGetRoundTrip(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	created := time.UnixMilli(1700000000123)
	d := Database{ID: "my-db", TenantID: "t1", CreatedAt: created, MaxSizeBytes: 1024}
	if err := s.CreateDatabase(ctx, d); err != nil {
		t.Fatal(err)
	}
	got, err := s.GetDatabase(ctx, "my-db")
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != d.ID || got.TenantID != "t1" || !got.CreatedAt.Equal(created) || got.MaxSizeBytes != 1024 || got.DeletedAt != nil {
		t.Fatalf("got %+v", got)
	}
}

func TestDuplicateID(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	d := Database{ID: "a1", CreatedAt: time.Now()}
	if err := s.CreateDatabase(ctx, d); err != nil {
		t.Fatal(err)
	}
	if err := s.CreateDatabase(ctx, d); !errors.Is(err, ErrExists) {
		t.Fatalf("got %v", err)
	}
}

func TestInvalidIDs(t *testing.T) {
	s := openTest(t)
	for _, id := range []string{"", "A", "-a", "a-", "../x", "a.b", strings.Repeat("a", 64)} {
		err := s.CreateDatabase(context.Background(), Database{ID: id, CreatedAt: time.Now()})
		if !errors.Is(err, ErrInvalidID) {
			t.Errorf("%q: got %v", id, err)
		}
	}
	for _, id := range []string{"a", "ab", "a-b", strings.Repeat("a", 63)} {
		if !ValidID(id) {
			t.Errorf("%q should be valid", id)
		}
	}
}

func TestListFiltersAndExcludesDeleted(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	now := time.Now()
	for _, d := range []Database{
		{ID: "a1", TenantID: "t1"}, {ID: "a2", TenantID: "t1"}, {ID: "b1", TenantID: "t2"},
	} {
		d.CreatedAt = now
		if err := s.CreateDatabase(ctx, d); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.DeleteDatabase(ctx, "a2", now); err != nil {
		t.Fatal(err)
	}
	l, err := s.ListDatabases(ctx, "t1")
	if err != nil || len(l) != 1 || l[0].ID != "a1" {
		t.Fatalf("t1: %v %+v", err, l)
	}
	l, err = s.ListDatabases(ctx, "")
	if err != nil || len(l) != 2 {
		t.Fatalf("all: %v %+v", err, l)
	}
}

func TestDeleteAndNotFound(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	if err := s.DeleteDatabase(ctx, "nope", time.Now()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("got %v", err)
	}
	if err := s.CreateDatabase(ctx, Database{ID: "a1", CreatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteDatabase(ctx, "a1", time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetDatabase(ctx, "a1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("got %v", err)
	}
	if err := s.DeleteDatabase(ctx, "a1", time.Now()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("second delete: %v", err)
	}
}

func TestGetInvalidID(t *testing.T) {
	s := openTest(t)
	if _, err := s.GetDatabase(context.Background(), "../x"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("got %v", err)
	}
}

func TestTokens(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	created := time.UnixMilli(1700000000000)
	exp := created.Add(time.Hour)
	tok := Token{JTI: "j1", DatabaseID: "a1", TenantID: "t1", Access: "rw", CreatedAt: created, ExpiresAt: &exp}
	if err := s.CreateToken(ctx, tok); err != nil {
		t.Fatal(err)
	}
	if err := s.CreateToken(ctx, tok); !errors.Is(err, ErrExists) {
		t.Fatalf("dup: %v", err)
	}
	got, err := s.GetToken(ctx, "j1")
	if err != nil {
		t.Fatal(err)
	}
	if got.DatabaseID != "a1" || got.TenantID != "t1" || got.Access != "rw" || !got.CreatedAt.Equal(created) ||
		got.ExpiresAt == nil || !got.ExpiresAt.Equal(exp) || got.RevokedAt != nil {
		t.Fatalf("got %+v", got)
	}
	now := created.Add(time.Minute)
	if err := s.RevokeToken(ctx, "j1", now); err != nil {
		t.Fatal(err)
	}
	got, _ = s.GetToken(ctx, "j1")
	if got.RevokedAt == nil || !got.RevokedAt.Equal(now) {
		t.Fatalf("revoked: %+v", got)
	}
	if _, err := s.GetToken(ctx, "zzz"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("got %v", err)
	}
	if err := s.RevokeToken(ctx, "zzz", now); !errors.Is(err, ErrNotFound) {
		t.Fatalf("got %v", err)
	}
}

func TestTokenNoExpiry(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	if err := s.CreateToken(ctx, Token{JTI: "j", DatabaseID: "a", Access: "ro", CreatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	got, _ := s.GetToken(ctx, "j")
	if got.ExpiresAt != nil {
		t.Fatalf("got %+v", got)
	}
}

func TestNewID(t *testing.T) {
	seen := map[string]bool{}
	for i := 0; i < 1000; i++ {
		id := NewID()
		if len(id) != 20 || !ValidID(id) || seen[id] {
			t.Fatalf("bad id %q", id)
		}
		seen[id] = true
	}
}

func TestConcurrentWrites(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	errs := make(chan error, 20)
	for i := 0; i < 20; i++ {
		go func() { errs <- s.CreateDatabase(ctx, Database{ID: NewID(), CreatedAt: time.Now()}) }()
	}
	for i := 0; i < 20; i++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
}

func TestBackupStateRoundTrip(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()

	got, err := s.GetBackupState(ctx, "absent")
	if err != nil || got != (BackupState{}) {
		t.Fatalf("absent = %+v, %v", got, err)
	}

	sum := int64(-42)
	at := time.UnixMilli(1700000000123)
	st := BackupState{
		DatabaseID: "db1", Chain: 2, TXID: 1<<63 + 5,
		WALSalt1: 0xffffffff, WALSalt2: 7, WALCksum1: 0x80000000, WALCksum2: 9, WALOffset: 4152,
		Sealed: true, CleanChecksum: &sum, LastSyncAt: &at, LastSnapshotAt: &at,
		LastError: "boom", LastErrorAt: &at, UpdatedAt: at,
	}
	if err := s.PutBackupState(ctx, st); err != nil {
		t.Fatal(err)
	}
	got, err = s.GetBackupState(ctx, "db1")
	if err != nil {
		t.Fatal(err)
	}
	if got.Chain != 2 || got.TXID != st.TXID || got.WALSalt1 != 0xffffffff || got.WALSalt2 != 7 ||
		got.WALCksum1 != 0x80000000 || got.WALCksum2 != 9 || got.WALOffset != 4152 || !got.Sealed ||
		got.CleanChecksum == nil || *got.CleanChecksum != sum || !got.LastSyncAt.Equal(at) ||
		!got.LastSnapshotAt.Equal(at) || got.LastError != "boom" || !got.LastErrorAt.Equal(at) || !got.UpdatedAt.Equal(at) {
		t.Fatalf("got %+v", got)
	}

	st.CleanChecksum, st.Sealed, st.LastError, st.LastErrorAt = nil, false, "", nil
	if err := s.PutBackupState(ctx, st); err != nil {
		t.Fatal(err)
	}
	got, _ = s.GetBackupState(ctx, "db1")
	if got.CleanChecksum != nil || got.Sealed || got.LastError != "" || got.LastErrorAt != nil {
		t.Fatalf("after update %+v", got)
	}

	if err := s.DeleteBackupState(ctx, "db1"); err != nil {
		t.Fatal(err)
	}
	got, err = s.GetBackupState(ctx, "db1")
	if err != nil || got != (BackupState{}) {
		t.Fatalf("after delete %+v, %v", got, err)
	}
}

func TestPurgedAtColumn(t *testing.T) {
	s := openTest(t)
	if _, err := s.w.Exec(`UPDATE databases SET purged_at = 1`); err != nil {
		t.Fatal(err)
	}
}

func TestUndeleteWindow(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	deleted := time.UnixMilli(1700000000000)
	mk := func(id string) {
		t.Helper()
		if err := s.CreateDatabase(ctx, Database{ID: id, TenantID: "t1", CreatedAt: deleted.Add(-time.Hour), MaxSizeBytes: 1024}); err != nil {
			t.Fatal(err)
		}
		if err := s.DeleteDatabase(ctx, id, deleted); err != nil {
			t.Fatal(err)
		}
	}

	mk("edge")
	d, err := s.UndeleteDatabase(ctx, "edge", deleted, deleted) // deleted_at == notBefore is inside the window
	if err != nil || d.ID != "edge" || d.DeletedAt != nil || d.TenantID != "t1" {
		t.Fatalf("undelete at edge: %+v, %v", d, err)
	}
	if _, err := s.GetDatabase(ctx, "edge"); err != nil {
		t.Fatalf("not live after undelete: %v", err)
	}
	if _, err := s.UndeleteDatabase(ctx, "edge", deleted, deleted); !errors.Is(err, ErrExists) {
		t.Fatalf("undelete of a live database: %v", err)
	}

	mk("late")
	if _, err := s.UndeleteDatabase(ctx, "late", deleted.Add(time.Millisecond), deleted); !errors.Is(err, ErrNotFound) {
		t.Fatalf("undelete after window: %v", err)
	}
	if _, err := s.UndeleteDatabase(ctx, "unknown", deleted, deleted); !errors.Is(err, ErrNotFound) {
		t.Fatalf("undelete of unknown id: %v", err)
	}
}

func TestPurgedCannotBeUndeleted(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	deleted := time.UnixMilli(1700000000000)
	for _, id := range []string{"p1", "p2", "live"} {
		if err := s.CreateDatabase(ctx, Database{ID: id, CreatedAt: deleted, MaxSizeBytes: 1024}); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{"p1", "p2"} {
		if err := s.DeleteDatabase(ctx, id, deleted); err != nil {
			t.Fatal(err)
		}
	}

	// Strictly older than the cutoff is purgeable; equal is still undeletable.
	if ids, err := s.ListPurgeable(ctx, deleted); err != nil || len(ids) != 0 {
		t.Fatalf("ListPurgeable at edge: %v, %v", ids, err)
	}
	ids, err := s.ListPurgeable(ctx, deleted.Add(time.Millisecond))
	if err != nil || len(ids) != 2 || ids[0] != "p1" || ids[1] != "p2" {
		t.Fatalf("ListPurgeable: %v, %v", ids, err)
	}
	if err := s.MarkPurged(ctx, "p1", deleted.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if ids, _ := s.ListPurgeable(ctx, deleted.Add(time.Hour)); len(ids) != 1 || ids[0] != "p2" {
		t.Fatalf("purged id still listed: %v", ids)
	}
	if _, err := s.UndeleteDatabase(ctx, "p1", deleted.Add(-time.Hour), deleted); !errors.Is(err, ErrNotFound) {
		t.Fatalf("undelete of purged: %v", err)
	}
	if err := s.MarkPurged(ctx, "live", deleted); !errors.Is(err, ErrNotFound) {
		t.Fatalf("MarkPurged of a live database: %v", err)
	}
	// A purged id stays taken.
	if err := s.CreateDatabase(ctx, Database{ID: "p1", CreatedAt: deleted}); !errors.Is(err, ErrExists) {
		t.Fatalf("create over purged id: %v", err)
	}
}

func TestUpdatedAtWrites(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	created := time.UnixMilli(1000)
	if err := s.CreateDatabase(ctx, Database{ID: "a", TenantID: "t", CreatedAt: created, MaxSizeBytes: 1}); err != nil {
		t.Fatal(err)
	}
	updatedAt := func() time.Time {
		t.Helper()
		d, err := s.GetDatabaseIncludingDeleted(ctx, "a")
		if err != nil {
			t.Fatal(err)
		}
		return d.UpdatedAt
	}
	if got := updatedAt(); !got.Equal(created) {
		t.Fatalf("after create: %v, want %v", got, created)
	}

	q := int64(5)
	at := time.UnixMilli(2000)
	d, err := s.UpdateLimits(ctx, "a", Limits{RowsReadQuota: &q}, at)
	if err != nil || !d.UpdatedAt.Equal(at) {
		t.Fatalf("UpdateLimits: %+v, %v", d, err)
	}
	if err := s.SetStorage(ctx, "a", 10, time.UnixMilli(9000)); err != nil {
		t.Fatal(err)
	}
	if got := updatedAt(); !got.Equal(at) {
		t.Fatalf("SetStorage changed updated_at: %v", got)
	}

	at = time.UnixMilli(3000)
	if err := s.DeleteDatabase(ctx, "a", at); err != nil {
		t.Fatal(err)
	}
	if got := updatedAt(); !got.Equal(at) {
		t.Fatalf("after delete: %v, want %v", got, at)
	}

	at = time.UnixMilli(4000)
	d, err = s.UndeleteDatabase(ctx, "a", time.UnixMilli(0), at)
	if err != nil || !d.UpdatedAt.Equal(at) {
		t.Fatalf("Undelete: %+v, %v", d, err)
	}
	if got := updatedAt(); !got.Equal(at) {
		t.Fatalf("after undelete: %v, want %v", got, at)
	}

	if err := s.DeleteDatabase(ctx, "a", time.UnixMilli(5000)); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkPurged(ctx, "a", time.UnixMilli(6000)); err != nil {
		t.Fatal(err)
	}
	if got := updatedAt(); !got.Equal(time.UnixMilli(5000)) {
		t.Fatalf("MarkPurged changed updated_at: %v", got)
	}
}

// Two row changes with the same now, or a clock step back, must still give
// strictly increasing updated_at, which manifest writers use as the version.
func TestUpdatedAtStrictlyIncreases(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	now := time.UnixMilli(2000)
	if err := s.CreateDatabase(ctx, Database{ID: "a", TenantID: "t", CreatedAt: now}); err != nil {
		t.Fatal(err)
	}
	stored := func() time.Time {
		t.Helper()
		d, err := s.GetDatabaseIncludingDeleted(ctx, "a")
		if err != nil {
			t.Fatal(err)
		}
		return d.UpdatedAt
	}
	prev := stored()
	step := func(name string, got time.Time) {
		t.Helper()
		if !got.After(prev) {
			t.Fatalf("%s: updated_at %v, want after %v", name, got, prev)
		}
		if s := stored(); !s.Equal(got) {
			t.Fatalf("%s: returned %v, stored %v", name, got, s)
		}
		prev = got
	}
	q := int64(5)
	d, err := s.UpdateLimits(ctx, "a", Limits{RowsReadQuota: &q}, now)
	if err != nil {
		t.Fatal(err)
	}
	step("UpdateLimits", d.UpdatedAt)
	if err := s.DeleteDatabase(ctx, "a", now); err != nil {
		t.Fatal(err)
	}
	step("DeleteDatabase", stored())
	d, err = s.UndeleteDatabase(ctx, "a", time.UnixMilli(0), now.Add(-time.Second))
	if err != nil {
		t.Fatal(err)
	}
	step("UndeleteDatabase", d.UpdatedAt)
	d, err = s.UpdateLimits(ctx, "a", Limits{RowsReadQuota: &q}, now)
	if err != nil {
		t.Fatal(err)
	}
	step("UpdateLimits again", d.UpdatedAt)
}

func TestApplyManifest(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	if err := s.CreateDatabase(ctx, Database{ID: "a", TenantID: "t", CreatedAt: time.UnixMilli(1000), MaxSizeBytes: 1}); err != nil {
		t.Fatal(err)
	}
	deleted := time.UnixMilli(3000)
	m := Database{ID: "a", MaxSizeBytes: 7, RowsReadQuota: 8, RowsWrittenQuota: 9, DeletedAt: &deleted, UpdatedAt: time.UnixMilli(3000)}

	older := m
	older.UpdatedAt = time.UnixMilli(1000) // equal to the row's updated_at
	if ok, err := s.ApplyManifest(ctx, older); err != nil || ok {
		t.Fatalf("equal updated_at applied: %v, %v", ok, err)
	}
	if d, _ := s.GetDatabaseIncludingDeleted(ctx, "a"); d.MaxSizeBytes != 1 || d.DeletedAt != nil {
		t.Fatalf("row changed: %+v", d)
	}

	if ok, err := s.ApplyManifest(ctx, m); err != nil || !ok {
		t.Fatalf("newer not applied: %v, %v", ok, err)
	}
	d, err := s.GetDatabaseIncludingDeleted(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	if d.MaxSizeBytes != 7 || d.RowsReadQuota != 8 || d.RowsWrittenQuota != 9 || d.DeletedAt == nil ||
		!d.DeletedAt.Equal(deleted) || !d.UpdatedAt.Equal(time.UnixMilli(3000)) || d.TenantID != "t" {
		t.Fatalf("row = %+v", d)
	}

	live := m
	live.DeletedAt = nil
	live.UpdatedAt = time.UnixMilli(4000)
	if ok, err := s.ApplyManifest(ctx, live); err != nil || !ok {
		t.Fatalf("undelete not applied: %v, %v", ok, err)
	}
	if d, _ := s.GetDatabase(ctx, "a"); d.DeletedAt != nil {
		t.Fatalf("still deleted: %+v", d)
	}

	if err := s.DeleteDatabase(ctx, "a", time.UnixMilli(5000)); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkPurged(ctx, "a", time.UnixMilli(6000)); err != nil {
		t.Fatal(err)
	}
	live.UpdatedAt = time.UnixMilli(9000)
	live.MaxSizeBytes = 99
	if ok, err := s.ApplyManifest(ctx, live); err != nil || ok {
		t.Fatalf("purged row applied: %v, %v", ok, err)
	}
	if d, _ := s.GetDatabaseIncludingDeleted(ctx, "a"); d.MaxSizeBytes == 99 || d.DeletedAt == nil {
		t.Fatalf("purged row changed: %+v", d)
	}
}

func pendingIDs(t *testing.T, s *Store) []string {
	t.Helper()
	ids, err := s.ListManifestPending(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return ids
}

func wantPending(t *testing.T, s *Store, want ...string) {
	t.Helper()
	got := pendingIDs(t, s)
	if len(got) != len(want) {
		t.Fatalf("pending = %v, want %v", got, want)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("pending = %v, want %v", got, want)
		}
	}
}

func clearCurrent(t *testing.T, s *Store, id string) {
	t.Helper()
	ctx := context.Background()
	d, err := s.GetDatabaseIncludingDeleted(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.ClearManifestPending(ctx, id, d.UpdatedAt); err != nil {
		t.Fatal(err)
	}
}

func TestRowChangesSetManifestPending(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	t0 := time.UnixMilli(1000)
	if err := s.CreateDatabase(ctx, Database{ID: "a", TenantID: "t", CreatedAt: t0, MaxSizeBytes: 1}); err != nil {
		t.Fatal(err)
	}
	wantPending(t, s, "a")
	clearCurrent(t, s, "a")
	wantPending(t, s)

	t1 := time.UnixMilli(2000)
	if err := s.DeleteDatabase(ctx, "a", t1); err != nil {
		t.Fatal(err)
	}
	wantPending(t, s, "a")
	clearCurrent(t, s, "a")

	if _, err := s.UndeleteDatabase(ctx, "a", t0, time.UnixMilli(3000)); err != nil {
		t.Fatal(err)
	}
	wantPending(t, s, "a")
	clearCurrent(t, s, "a")

	n := int64(5)
	if _, err := s.UpdateLimits(ctx, "a", Limits{MaxSizeBytes: &n}, time.UnixMilli(4000)); err != nil {
		t.Fatal(err)
	}
	wantPending(t, s, "a")
	clearCurrent(t, s, "a")

	if err := s.DeleteDatabase(ctx, "zz", t1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("delete unknown: %v", err)
	}
	wantPending(t, s)
}

func TestClearManifestPendingOnlyForWrittenVersion(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	t1, t2 := time.UnixMilli(1000), time.UnixMilli(2000)
	if err := s.CreateDatabase(ctx, Database{ID: "a", TenantID: "t", CreatedAt: t1, MaxSizeBytes: 1}); err != nil {
		t.Fatal(err)
	}
	n := int64(5)
	if _, err := s.UpdateLimits(ctx, "a", Limits{MaxSizeBytes: &n}, t2); err != nil {
		t.Fatal(err)
	}
	if err := s.ClearManifestPending(ctx, "a", t1); err != nil {
		t.Fatal(err)
	}
	wantPending(t, s, "a")
	if err := s.ClearManifestPending(ctx, "a", t2); err != nil {
		t.Fatal(err)
	}
	wantPending(t, s)

	if err := s.MarkManifestPending(ctx, "gone"); err != nil {
		t.Fatal(err)
	}
	if err := s.ClearManifestPending(ctx, "gone", time.Time{}); err != nil {
		t.Fatal(err)
	}
	wantPending(t, s)
}

func TestManifestPending(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	if p, err := s.ManifestPending(ctx, "a"); err != nil || p {
		t.Fatalf("unknown: %v, %v", p, err)
	}
	if err := s.CreateDatabase(ctx, Database{ID: "a", TenantID: "t", CreatedAt: time.UnixMilli(1000), MaxSizeBytes: 1}); err != nil {
		t.Fatal(err)
	}
	if p, err := s.ManifestPending(ctx, "a"); err != nil || !p {
		t.Fatalf("after create: %v, %v", p, err)
	}
	clearCurrent(t, s, "a")
	if p, err := s.ManifestPending(ctx, "a"); err != nil || p {
		t.Fatalf("after clear: %v, %v", p, err)
	}
}
