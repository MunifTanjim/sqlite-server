package meta

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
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

func TestCreateStoresOwnerGeneration(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	if err := s.CreateDatabase(ctx, Database{ID: "a1", TenantID: "t1", CreatedAt: time.Now(), OwnerGeneration: 3}); err != nil {
		t.Fatal(err)
	}
	if got, err := s.GetDatabase(ctx, "a1"); err != nil || got.OwnerGeneration != 3 {
		t.Fatalf("owner_generation %d, %v; want 3", got.OwnerGeneration, err)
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

// A released row is another node's: delete refuses it and changes nothing.
func TestDeleteRefusesReleased(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	if err := s.CreateDatabase(ctx, Database{ID: "a1", CreatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkTombstone(ctx, "a1", true, false); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteDatabase(ctx, "a1", time.Now()); !errors.Is(err, ErrReleased) {
		t.Fatalf("delete of a released row: %v, want ErrReleased", err)
	}
	d, err := s.GetDatabaseIncludingDeleted(ctx, "a1")
	if err != nil || d.DeletedAt != nil || d.State != StateReleased {
		t.Fatalf("row %+v, %v", d, err)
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
	_, gen, err := s.ManifestPending(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.ClearManifestPending(ctx, id, d.UpdatedAt, gen); err != nil {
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
	_, gen, err := s.ManifestPending(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.ClearManifestPending(ctx, "a", t1, gen); err != nil {
		t.Fatal(err)
	}
	wantPending(t, s, "a")
	if err := s.ClearManifestPending(ctx, "a", t2, gen); err != nil {
		t.Fatal(err)
	}
	wantPending(t, s)

	if err := s.MarkManifestPending(ctx, "gone"); err != nil {
		t.Fatal(err)
	}
	_, gen, err = s.ManifestPending(ctx, "gone")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.ClearManifestPending(ctx, "gone", time.Time{}, gen); err != nil {
		t.Fatal(err)
	}
	wantPending(t, s)
}

func TestManifestPending(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	if p, _, err := s.ManifestPending(ctx, "a"); err != nil || p {
		t.Fatalf("unknown: %v, %v", p, err)
	}
	if err := s.CreateDatabase(ctx, Database{ID: "a", TenantID: "t", CreatedAt: time.UnixMilli(1000), MaxSizeBytes: 1}); err != nil {
		t.Fatal(err)
	}
	if p, _, err := s.ManifestPending(ctx, "a"); err != nil || !p {
		t.Fatalf("after create: %v, %v", p, err)
	}
	clearCurrent(t, s, "a")
	if p, _, err := s.ManifestPending(ctx, "a"); err != nil || p {
		t.Fatalf("after clear: %v, %v", p, err)
	}
}

func mustCreate(t *testing.T, s *Store, id string, created int64) {
	t.Helper()
	if err := s.CreateDatabase(context.Background(), Database{ID: id, CreatedAt: time.UnixMilli(created)}); err != nil {
		t.Fatal(err)
	}
}

func TestSetStateRoundTrip(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	mustCreate(t, s, "a", 1000)
	d, err := s.GetDatabase(ctx, "a")
	if err != nil || d.State != StateActive {
		t.Fatalf("got %+v, %v", d, err)
	}
	for _, st := range []string{StateOffloaded, StateReleased, StateActive} {
		if err := s.SetState(ctx, "a", st); err != nil {
			t.Fatal(err)
		}
		d, err := s.GetDatabase(ctx, "a")
		if err != nil || d.State != st {
			t.Fatalf("state %s: got %+v, %v", st, d, err)
		}
	}
	if err := s.SetState(ctx, "a", "bogus"); err == nil {
		t.Fatal("invalid state accepted")
	}
	if err := s.SetState(ctx, "missing", StateOffloaded); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing id: %v", err)
	}
	if d, _ := s.GetDatabase(ctx, "a"); d.State != StateActive {
		t.Fatalf("state changed by failed call: %+v", d)
	}
}

func TestTouchLastUsed(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	mustCreate(t, s, "a", 1000)
	if err := s.TouchLastUsed(ctx, "a", time.UnixMilli(5000)); err != nil {
		t.Fatal(err)
	}
	d, _ := s.GetDatabase(ctx, "a")
	if d.LastUsedAt == nil || d.LastUsedAt.UnixMilli() != 5000 {
		t.Fatalf("got %+v", d.LastUsedAt)
	}
	if err := s.TouchLastUsed(ctx, "a", time.UnixMilli(3000)); err != nil {
		t.Fatal(err)
	}
	d, _ = s.GetDatabase(ctx, "a")
	if d.LastUsedAt.UnixMilli() != 5000 {
		t.Fatalf("moved backward: %v", d.LastUsedAt)
	}
	if err := s.TouchLastUsed(ctx, "missing", time.UnixMilli(1)); err != nil {
		t.Fatalf("missing id: %v", err)
	}
}

func TestTouchLastUsedMany(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	mustCreate(t, s, "a", 1000)
	mustCreate(t, s, "b", 1000)
	if err := s.TouchLastUsed(ctx, "b", time.UnixMilli(9000)); err != nil {
		t.Fatal(err)
	}
	// Prime the cache so staleness would show.
	s.GetDatabase(ctx, "a")
	err := s.TouchLastUsedMany(ctx, map[string]time.Time{
		"a":       time.UnixMilli(4000),
		"b":       time.UnixMilli(2000),
		"missing": time.UnixMilli(1),
	})
	if err != nil {
		t.Fatal(err)
	}
	a, _ := s.GetDatabase(ctx, "a")
	b, _ := s.GetDatabase(ctx, "b")
	if a.LastUsedAt == nil || a.LastUsedAt.UnixMilli() != 4000 {
		t.Fatalf("a: %v", a.LastUsedAt)
	}
	if b.LastUsedAt.UnixMilli() != 9000 {
		t.Fatalf("b moved backward: %v", b.LastUsedAt)
	}
	if err := s.TouchLastUsedMany(ctx, nil); err != nil {
		t.Fatal(err)
	}
}

func TestListOffloadCandidates(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	mustCreate(t, s, "never-used-old", 100)
	mustCreate(t, s, "used-mid", 50)
	mustCreate(t, s, "recent", 900)
	mustCreate(t, s, "offloaded", 10)
	mustCreate(t, s, "released", 10)
	mustCreate(t, s, "deleted", 10)
	if err := s.TouchLastUsed(ctx, "used-mid", time.UnixMilli(300)); err != nil {
		t.Fatal(err)
	}
	if err := s.TouchLastUsed(ctx, "recent", time.UnixMilli(950)); err != nil {
		t.Fatal(err)
	}
	s.SetState(ctx, "offloaded", StateOffloaded)
	s.SetState(ctx, "released", StateReleased)
	if err := s.DeleteDatabase(ctx, "deleted", time.UnixMilli(20)); err != nil {
		t.Fatal(err)
	}

	ids, err := s.ListOffloadCandidates(ctx, time.UnixMilli(500), 10)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"never-used-old", "used-mid"}; !slices.Equal(ids, want) {
		t.Fatalf("got %v, want %v", ids, want)
	}
	ids, _ = s.ListOffloadCandidates(ctx, time.UnixMilli(500), 1)
	if want := []string{"never-used-old"}; !slices.Equal(ids, want) {
		t.Fatalf("limit: got %v", ids)
	}
	if ids, _ := s.ListOffloadCandidates(ctx, time.UnixMilli(100), 10); len(ids) != 0 {
		t.Fatalf("edge: got %v", ids)
	}
}

func TestListPurgeableSkipsReleased(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	mustCreate(t, s, "r", 10)
	mustCreate(t, s, "p", 10)
	for _, id := range []string{"r", "p"} {
		if err := s.DeleteDatabase(ctx, id, time.UnixMilli(20)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.w.Exec(`UPDATE databases SET state = 'released' WHERE id = 'r'`); err != nil {
		t.Fatal(err)
	}
	ids, err := s.ListPurgeable(ctx, time.UnixMilli(1000))
	if err != nil || !slices.Equal(ids, []string{"p"}) {
		t.Fatalf("got %v, %v", ids, err)
	}
}

func TestMarkOffloaded(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	mustCreate(t, s, "a", 1000)
	// Prime the cache so staleness would show.
	if d, err := s.GetDatabase(ctx, "a"); err != nil || d.Offload != nil {
		t.Fatalf("got %+v, %v", d, err)
	}
	clearCurrent(t, s, "a")
	if err := s.MarkOffloaded(ctx, "a", OffloadPoint{TXID: 42, Checksum: -7}); err != nil {
		t.Fatal(err)
	}
	if p, _, err := s.ManifestPending(ctx, "a"); err != nil || !p {
		t.Fatalf("manifest pending after mark: %v, %v", p, err)
	}
	d, err := s.GetDatabase(ctx, "a")
	if err != nil || d.State != StateOffloaded || d.Offload == nil || *d.Offload != (OffloadPoint{TXID: 42, Checksum: -7}) {
		t.Fatalf("got %+v, %v", d, err)
	}
	// Only an active row is marked.
	if err := s.MarkOffloaded(ctx, "a", OffloadPoint{TXID: 43}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("offloaded row: %v", err)
	}
	mustCreate(t, s, "r", 1000)
	s.SetState(ctx, "r", StateReleased)
	if err := s.MarkOffloaded(ctx, "r", OffloadPoint{TXID: 1}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("released row: %v", err)
	}
	mustCreate(t, s, "del", 1000)
	if err := s.DeleteDatabase(ctx, "del", time.UnixMilli(2000)); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkOffloaded(ctx, "del", OffloadPoint{TXID: 1}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted row: %v", err)
	}
	if err := s.MarkOffloaded(ctx, "missing", OffloadPoint{TXID: 1}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing row: %v", err)
	}
	// The point survives a return to active, for the next cold start to read.
	if err := s.SetState(ctx, "a", StateActive); err != nil {
		t.Fatal(err)
	}
	all, err := s.ListAllDatabases(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if all[0].ID != "a" || all[0].Offload == nil || all[0].Offload.TXID != 42 {
		t.Fatalf("got %+v", all[0])
	}
}

func TestMarkRestored(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	mustCreate(t, s, "a", 1000)
	if err := s.MarkOffloaded(ctx, "a", OffloadPoint{TXID: 42, Checksum: -7}); err != nil {
		t.Fatal(err)
	}
	// Prime the cache so staleness would show.
	if d, err := s.GetDatabase(ctx, "a"); err != nil || d.State != StateOffloaded {
		t.Fatalf("got %+v, %v", d, err)
	}
	clearCurrent(t, s, "a")
	if err := s.MarkRestored(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	d, err := s.GetDatabase(ctx, "a")
	if err != nil || d.State != StateActive || d.Offload != nil {
		t.Fatalf("got %+v, %v", d, err)
	}
	if p, _, err := s.ManifestPending(ctx, "a"); err != nil || !p {
		t.Fatalf("manifest pending after restore: %v, %v", p, err)
	}
	// Only an offloaded row is restored.
	if err := s.MarkRestored(ctx, "a"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("active row: %v", err)
	}
	if err := s.MarkRestored(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing row: %v", err)
	}
	// A row deleted while offloaded comes back as a deleted active row,
	// like any deleted database with local files; a purged one does not.
	mustCreate(t, s, "del", 1000)
	if err := s.MarkOffloaded(ctx, "del", OffloadPoint{TXID: 1}); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteDatabase(ctx, "del", time.UnixMilli(2000)); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkRestored(ctx, "del"); err != nil {
		t.Fatalf("deleted row: %v", err)
	}
	if d, err := s.GetDatabaseIncludingDeleted(ctx, "del"); err != nil || d.State != StateActive || d.Offload != nil || d.DeletedAt == nil {
		t.Fatalf("deleted row after restore: %+v, %v", d, err)
	}
	mustCreate(t, s, "pur", 1000)
	if err := s.MarkOffloaded(ctx, "pur", OffloadPoint{TXID: 1}); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteDatabase(ctx, "pur", time.UnixMilli(2000)); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkPurged(ctx, "pur", time.UnixMilli(3000)); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkRestored(ctx, "pur"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("purged row: %v", err)
	}
}

func TestCountNodeDatabases(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	now := time.UnixMilli(1700000000000)
	for _, id := range []string{"active", "offloaded", "released", "del-offloaded", "del-active"} {
		if err := s.CreateDatabase(ctx, Database{ID: id, TenantID: "t", CreatedAt: now, MaxSizeBytes: 1}); err != nil {
			t.Fatal(err)
		}
	}
	for id, state := range map[string]string{"offloaded": StateOffloaded, "released": StateReleased, "del-offloaded": StateOffloaded} {
		if err := s.SetState(ctx, id, state); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{"del-offloaded", "del-active"} {
		if err := s.DeleteDatabase(ctx, id, now); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.CountNodeDatabases(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if want := (NodeCounts{Owned: 2, Offloaded: 1, Released: 1}); got != want {
		t.Fatalf("counts %+v, want %+v", got, want)
	}
}

func TestTokenChangesSetManifestPending(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	mustCreate(t, s, "a", 1000)
	clearCurrent(t, s, "a")
	wantPending(t, s)

	if err := s.CreateToken(ctx, Token{JTI: "j1", DatabaseID: "a", Access: "rw", CreatedAt: time.UnixMilli(2000)}); err != nil {
		t.Fatal(err)
	}
	wantPending(t, s, "a")
	clearCurrent(t, s, "a")

	if err := s.RevokeToken(ctx, "j1", time.UnixMilli(3000)); err != nil {
		t.Fatal(err)
	}
	wantPending(t, s, "a")
	clearCurrent(t, s, "a")

	if err := s.DeleteToken(ctx, "j1"); err != nil {
		t.Fatal(err)
	}
	wantPending(t, s, "a")
	clearCurrent(t, s, "a")

	if err := s.RevokeToken(ctx, "zzz", time.UnixMilli(3000)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("revoke unknown: %v", err)
	}
	if err := s.DeleteToken(ctx, "zzz"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("delete unknown: %v", err)
	}
	wantPending(t, s)
}

// A flag set after the writer read the generation must survive the clear,
// even when the database row itself did not change.
func TestClearManifestPendingKeepsLaterFlag(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	mustCreate(t, s, "a", 1000)
	_, gen, err := s.ManifestPending(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.CreateToken(ctx, Token{JTI: "j1", DatabaseID: "a", Access: "rw", CreatedAt: time.UnixMilli(2000)}); err != nil {
		t.Fatal(err)
	}
	if err := s.ClearManifestPending(ctx, "a", time.UnixMilli(1000), gen); err != nil {
		t.Fatal(err)
	}
	wantPending(t, s, "a")
	clearCurrent(t, s, "a")
	wantPending(t, s)
}

func TestDeleteToken(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	mustCreate(t, s, "a", 1000)
	if err := s.CreateToken(ctx, Token{JTI: "j1", DatabaseID: "a", Access: "rw", CreatedAt: time.UnixMilli(2000)}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetToken(ctx, "j1"); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteToken(ctx, "j1"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetToken(ctx, "j1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("get after delete: %v, want ErrNotFound", err)
	}
}

func TestListTokens(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	mustCreate(t, s, "a", 1000)
	mustCreate(t, s, "b", 1000)
	exp := time.UnixMilli(2500)
	for _, tk := range []Token{
		{JTI: "j2", DatabaseID: "a", Access: "ro", CreatedAt: time.UnixMilli(3000)},
		{JTI: "j1", DatabaseID: "a", Access: "rw", CreatedAt: time.UnixMilli(2000), ExpiresAt: &exp},
		{JTI: "j3", DatabaseID: "a", Access: "rw", CreatedAt: time.UnixMilli(3000)},
		{JTI: "jb", DatabaseID: "b", Access: "rw", CreatedAt: time.UnixMilli(2000)},
	} {
		if err := s.CreateToken(ctx, tk); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.RevokeToken(ctx, "j3", time.UnixMilli(4000)); err != nil {
		t.Fatal(err)
	}
	got, err := s.ListTokens(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	var jtis []string
	for _, tk := range got {
		jtis = append(jtis, tk.JTI)
	}
	if !slices.Equal(jtis, []string{"j1", "j2", "j3"}) {
		t.Fatalf("jtis %v, want expired and revoked included, in creation order", jtis)
	}
	if got[0].ExpiresAt == nil || !got[0].ExpiresAt.Equal(exp) || got[0].Access != "rw" || !got[0].CreatedAt.Equal(time.UnixMilli(2000)) {
		t.Fatalf("j1 %+v", got[0])
	}
	if got[2].RevokedAt == nil || !got[2].RevokedAt.Equal(time.UnixMilli(4000)) {
		t.Fatalf("j3 %+v", got[2])
	}
	if got, err := s.ListTokens(ctx, "none"); err != nil || len(got) != 0 {
		t.Fatalf("unknown db: %v, %v", got, err)
	}
}

func TestMarkReleased(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	mustCreate(t, s, "a", 1000)
	// Prime the cache so staleness would show.
	if _, err := s.GetDatabase(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	_, gen, err := s.ManifestPending(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	// A change after the generation was read refuses the mark.
	if err := s.CreateToken(ctx, Token{JTI: "j", DatabaseID: "a", Access: "rw", CreatedAt: time.UnixMilli(1)}); err != nil {
		t.Fatal(err)
	}
	p := &OffloadPoint{TXID: 42, Checksum: -7}
	if err := s.MarkReleased(ctx, "a", p, gen); !errors.Is(err, ErrChanged) {
		t.Fatalf("stale generation: %v", err)
	}
	if d, _ := s.GetDatabase(ctx, "a"); d.State != StateActive {
		t.Fatalf("row changed by a refused mark: %+v", d)
	}
	_, gen, _ = s.ManifestPending(ctx, "a")
	if err := s.MarkReleased(ctx, "a", p, gen); err != nil {
		t.Fatal(err)
	}
	d, err := s.GetDatabase(ctx, "a")
	if err != nil || d.State != StateReleased || d.Offload == nil || *d.Offload != *p {
		t.Fatalf("got %+v, %v", d, err)
	}
	// The release manifest is the row's manifest: the flag is cleared.
	if pending, _, err := s.ManifestPending(ctx, "a"); err != nil || pending {
		t.Fatalf("pending after mark: %v, %v", pending, err)
	}
	// Only a live active or offloaded row is marked.
	_, gen, _ = s.ManifestPending(ctx, "a")
	if err := s.MarkReleased(ctx, "a", p, gen); !errors.Is(err, ErrNotFound) {
		t.Fatalf("released row: %v", err)
	}
	mustCreate(t, s, "del", 1000)
	if err := s.DeleteDatabase(ctx, "del", time.UnixMilli(2000)); err != nil {
		t.Fatal(err)
	}
	_, gen, _ = s.ManifestPending(ctx, "del")
	if err := s.MarkReleased(ctx, "del", p, gen); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted row: %v", err)
	}
	// An offloaded row without a point, and a row without a backups row.
	mustCreate(t, s, "off", 1000)
	if err := s.SetState(ctx, "off", StateOffloaded); err != nil {
		t.Fatal(err)
	}
	if _, err := s.w.Exec(`DELETE FROM backups WHERE database_id = 'off'`); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkReleased(ctx, "off", nil, 0); err != nil {
		t.Fatal(err)
	}
	if d, _ := s.GetDatabase(ctx, "off"); d.State != StateReleased || d.Offload != nil {
		t.Fatalf("got %+v", d)
	}
}

func TestMarkTombstone(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	mustCreate(t, s, "a", 1000)
	if err := s.MarkOffloaded(ctx, "a", OffloadPoint{TXID: 4, Checksum: 2}); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkTombstone(ctx, "a", true, false); err != nil {
		t.Fatal(err)
	}
	d, err := s.GetDatabase(ctx, "a")
	if err != nil || d.State != StateReleased || !d.OwnedElsewhere || d.Offload != nil {
		t.Fatalf("got %+v, %v", d, err)
	}
	if err := s.MarkTombstone(ctx, "missing", true, false); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing: %v", err)
	}
	// A release by this node is not owned elsewhere.
	mustCreate(t, s, "b", 1000)
	_, gen, _ := s.ManifestPending(ctx, "b")
	if err := s.MarkReleased(ctx, "b", nil, gen); err != nil {
		t.Fatal(err)
	}
	if d, _ := s.GetDatabase(ctx, "b"); d.OwnedElsewhere {
		t.Fatalf("got %+v", d)
	}
	mustCreate(t, s, "c", 1000)
	if err := s.MarkTombstone(ctx, "c", false, false); err != nil {
		t.Fatal(err)
	}
	if d, _ := s.GetDatabase(ctx, "c"); d.State != StateReleased || d.OwnedElsewhere {
		t.Fatalf("got %+v", d)
	}
}

func TestRestoreAbsentTombstone(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	mustCreate(t, s, "a", 1000)
	if err := s.SetOwnerGeneration(ctx, "a", 1); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkTombstone(ctx, "a", true, true); err != nil {
		t.Fatal(err)
	}
	if d, _ := s.GetDatabase(ctx, "a"); d.TombstoneOfRelease {
		t.Fatalf("tombstone of an active row marked as of a release: %+v", d)
	}
	// The generation must be the one checked.
	if err := s.RestoreAbsentTombstone(ctx, "a", 2, StateActive, nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("other generation: %v, want ErrNotFound", err)
	}
	// A tombstone of an owned row never becomes released.
	if err := s.RestoreAbsentTombstone(ctx, "a", 1, StateReleased, nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("to released: %v, want ErrNotFound", err)
	}
	if err := s.RestoreAbsentTombstone(ctx, "a", 1, StateActive, nil); err != nil {
		t.Fatal(err)
	}
	d, err := s.GetDatabase(ctx, "a")
	if err != nil || d.State != StateActive || d.OwnedElsewhere || d.OwnerAbsent || d.Offload != nil {
		t.Fatalf("got %+v, %v", d, err)
	}
	if pending, _, _ := s.ManifestPending(ctx, "a"); !pending {
		t.Fatal("manifest not flagged")
	}

	mustCreate(t, s, "b", 1000)
	if err := s.MarkTombstone(ctx, "b", true, true); err != nil {
		t.Fatal(err)
	}
	p := &OffloadPoint{TXID: 7, Checksum: 3}
	if err := s.RestoreAbsentTombstone(ctx, "b", 0, StateOffloaded, p); err != nil {
		t.Fatal(err)
	}
	if d, _ := s.GetDatabase(ctx, "b"); d.State != StateOffloaded || d.OwnedElsewhere || d.OwnerAbsent || d.Offload == nil || *d.Offload != *p {
		t.Fatalf("got %+v", d)
	}

	// A tombstone of a released row becomes released again, never local.
	mustCreate(t, s, "r", 1000)
	_, gen, _ := s.ManifestPending(ctx, "r")
	if err := s.MarkReleased(ctx, "r", p, gen); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkTombstone(ctx, "r", true, true); err != nil {
		t.Fatal(err)
	}
	if d, _ := s.GetDatabase(ctx, "r"); !d.TombstoneOfRelease {
		t.Fatalf("tombstone of a released row not marked: %+v", d)
	}
	for _, st := range []string{StateActive, StateOffloaded} {
		if err := s.RestoreAbsentTombstone(ctx, "r", 0, st, nil); !errors.Is(err, ErrNotFound) {
			t.Fatalf("to %s: %v, want ErrNotFound", st, err)
		}
	}
	if err := s.RestoreAbsentTombstone(ctx, "r", 0, StateReleased, p); err != nil {
		t.Fatal(err)
	}
	if d, _ := s.GetDatabase(ctx, "r"); d.State != StateReleased || d.OwnedElsewhere || d.OwnerAbsent || d.TombstoneOfRelease || d.Offload == nil || *d.Offload != *p {
		t.Fatalf("got %+v", d)
	}
	if pending, _, _ := s.ManifestPending(ctx, "r"); pending {
		t.Fatal("manifest of a released row flagged")
	}

	// Only a tombstone for a gone record qualifies.
	mustCreate(t, s, "c", 1000)
	if err := s.MarkTombstone(ctx, "c", true, false); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"a", "c", "missing"} {
		if err := s.RestoreAbsentTombstone(ctx, id, 0, StateActive, nil); !errors.Is(err, ErrNotFound) {
			t.Fatalf("%s: %v, want ErrNotFound", id, err)
		}
	}
	if err := s.RestoreAbsentTombstone(ctx, "c", 0, "bogus", nil); err == nil {
		t.Fatal("restored to an invalid state")
	}
}

// A released row's flag is never listed: no manifest of it is written.
func TestListManifestPendingSkipsReleased(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	mustCreate(t, s, "a", 1000)
	mustCreate(t, s, "r", 1000)
	if err := s.SetState(ctx, "r", StateReleased); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkManifestPending(ctx, "r"); err != nil {
		t.Fatal(err)
	}
	wantPending(t, s, "a")
}

func TestAdopt(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	created := time.UnixMilli(1_000_000)
	deleted := time.UnixMilli(3_000_000)
	exp := time.UnixMilli(9_000_000)
	d := Database{
		ID: "a", TenantID: "t1", CreatedAt: created, UpdatedAt: time.UnixMilli(2_000_000), DeletedAt: &deleted,
		MaxSizeBytes: 4096, RowsReadQuota: 7, RowsWrittenQuota: 8, OwnerGeneration: 3,
		Offload: &OffloadPoint{TXID: 12, Checksum: -5},
	}
	toks := []Token{{JTI: "j1", Access: "rw", CreatedAt: created, ExpiresAt: &exp}, {JTI: "j2", Access: "ro", CreatedAt: created, RevokedAt: &deleted}}
	usage := []Usage{{Month: "2026-11", RowsRead: 10, RowsWritten: 2, QuotaRowsRead: 4, QuotaRowsWritten: 1, Active: true}}
	if err := s.Adopt(ctx, d, toks, usage); err != nil {
		t.Fatal(err)
	}
	got, err := s.GetDatabaseIncludingDeleted(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	if got.State != StateOffloaded || got.OwnerGeneration != 3 || got.Offload == nil || *got.Offload != *d.Offload ||
		got.DeletedAt == nil || !got.DeletedAt.Equal(deleted) || got.RowsWrittenQuota != 8 || got.MaxSizeBytes != 4096 || got.TenantID != "t1" {
		t.Fatalf("row %+v", got)
	}
	tk, err := s.GetToken(ctx, "j2")
	if err != nil || tk.DatabaseID != "a" || tk.Access != "ro" || tk.RevokedAt == nil {
		t.Fatalf("token %+v, %v", tk, err)
	}
	rows, err := s.ListUsageRows(ctx, "a")
	if err != nil || len(rows) != 1 || rows[0].RowsRead != 10 || rows[0].QuotaRowsWritten != 1 || !rows[0].Active || rows[0].TenantID != "t1" {
		t.Fatalf("usage %+v, %v", rows, err)
	}
	if pending, _, _ := s.ManifestPending(ctx, "a"); !pending {
		t.Fatal("manifest not flagged")
	}

	// Replacing a tombstone: the old tokens and usage go, the flag resets,
	// and a forced adopt stores no point.
	if err := s.MarkTombstone(ctx, "a", true, false); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetToken(ctx, "j1"); err != nil { // cached
		t.Fatal(err)
	}
	d.DeletedAt, d.Offload, d.OwnerGeneration = nil, nil, 5
	if err := s.Adopt(ctx, d, []Token{{JTI: "j3", Access: "rw", CreatedAt: created}}, nil); err != nil {
		t.Fatal(err)
	}
	got, err = s.GetDatabase(ctx, "a")
	if err != nil || got.State != StateOffloaded || got.OwnedElsewhere || got.Offload != nil || got.OwnerGeneration != 5 {
		t.Fatalf("row %+v, %v", got, err)
	}
	if _, err := s.GetToken(ctx, "j1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("old token still there: %v", err)
	}
	if toks, _ := s.ListTokens(ctx, "a"); len(toks) != 1 || toks[0].JTI != "j3" {
		t.Fatalf("tokens %+v", toks)
	}
	if rows, _ := s.ListUsageRows(ctx, "a"); len(rows) != 0 {
		t.Fatalf("usage %+v", rows)
	}
}

func TestSetOwnerGenerationAndListUnpurged(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	mustCreate(t, s, "a", 1000)
	mustCreate(t, s, "b", 1000)
	if err := s.SetOwnerGeneration(ctx, "a", 1); err != nil {
		t.Fatal(err)
	}
	if d, _ := s.GetDatabase(ctx, "a"); d.OwnerGeneration != 1 {
		t.Fatalf("generation %d", d.OwnerGeneration)
	}
	if err := s.SetOwnerGeneration(ctx, "missing", 1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing: %v", err)
	}
	if err := s.DeleteDatabase(ctx, "b", time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkPurged(ctx, "b", time.Now()); err != nil {
		t.Fatal(err)
	}
	mustCreate(t, s, "c", 1000)
	if err := s.MarkTombstone(ctx, "c", true, false); err != nil {
		t.Fatal(err)
	}
	ids, err := s.ListUnpurged(ctx)
	if err != nil || strings.Join(ids, ",") != "a,c" {
		t.Fatalf("ids %v, %v", ids, err)
	}
}

func TestMarkPurging(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	mustCreate(t, s, "a", 1000)
	if err := s.MarkPurging(ctx, "a", time.Now()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("live row: %v", err)
	}
	if err := s.DeleteDatabase(ctx, "a", time.Now()); err != nil {
		t.Fatal(err)
	}
	first := time.UnixMilli(5000)
	if err := s.MarkPurging(ctx, "a", first); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkPurging(ctx, "a", time.UnixMilli(9000)); err != nil {
		t.Fatal(err)
	}
	d, err := s.GetDatabaseIncludingDeleted(ctx, "a")
	if err != nil || d.PurgeStartedAt == nil || !d.PurgeStartedAt.Equal(first) {
		t.Fatalf("row %+v, %v", d, err)
	}
	// An adopt clears it.
	if err := s.Adopt(ctx, Database{ID: "a", CreatedAt: first, UpdatedAt: first, OwnerGeneration: 2}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if d, _ := s.GetDatabase(ctx, "a"); d.PurgeStartedAt != nil {
		t.Fatalf("row %+v", d)
	}
}

func TestMarkRecoveredOffloaded(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	mustCreate(t, s, "a", 1000)
	if err := s.MarkOffloaded(ctx, "a", OffloadPoint{TXID: 4, Checksum: 2}); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkRecoveredOffloaded(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if d, err := s.GetDatabase(ctx, "a"); err != nil || d.State != StateOffloaded || d.Offload != nil {
		t.Fatalf("got %+v, %v", d, err)
	}
	// A deleted row qualifies; released, purged and unknown rows do not.
	mustCreate(t, s, "del", 1000)
	s.DeleteDatabase(ctx, "del", time.UnixMilli(2000))
	if err := s.MarkRecoveredOffloaded(ctx, "del"); err != nil {
		t.Fatal(err)
	}
	mustCreate(t, s, "rel", 1000)
	s.MarkTombstone(ctx, "rel", true, false)
	mustCreate(t, s, "pur", 1000)
	s.DeleteDatabase(ctx, "pur", time.UnixMilli(2000))
	s.MarkPurged(ctx, "pur", time.UnixMilli(3000))
	for _, id := range []string{"rel", "pur", "missing"} {
		if err := s.MarkRecoveredOffloaded(ctx, id); !errors.Is(err, ErrNotFound) {
			t.Fatalf("%s: err = %v, want ErrNotFound", id, err)
		}
	}
	if d, _ := s.GetDatabaseIncludingDeleted(ctx, "rel"); d.State != StateReleased {
		t.Fatalf("rel = %+v", d)
	}
}

func TestMergeTokens(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	mustCreate(t, s, "a", 1000)
	mustCreate(t, s, "b", 1000)
	at := func(ms int64) *time.Time { v := time.UnixMilli(ms); return &v }
	for _, tok := range []Token{
		{JTI: "kept", DatabaseID: "a", Access: "rw", CreatedAt: time.UnixMilli(1)},
		{JTI: "revoked-here", DatabaseID: "a", Access: "rw", CreatedAt: time.UnixMilli(1), RevokedAt: at(5)},
		{JTI: "revoked-there", DatabaseID: "a", Access: "rw", CreatedAt: time.UnixMilli(1)},
		{JTI: "of-b", DatabaseID: "b", Access: "rw", CreatedAt: time.UnixMilli(1)},
	} {
		if err := s.CreateToken(ctx, tok); err != nil {
			t.Fatal(err)
		}
	}
	_, gen, _ := s.ManifestPending(ctx, "a")
	if err := s.ClearManifestPending(ctx, "a", time.UnixMilli(1000), gen); err != nil {
		t.Fatal(err)
	}
	err := s.MergeTokens(ctx, "a", []Token{
		{JTI: "revoked-here", Access: "rw", CreatedAt: time.UnixMilli(1)},
		{JTI: "revoked-there", Access: "rw", CreatedAt: time.UnixMilli(1), RevokedAt: at(7)},
		{JTI: "new", Access: "ro", CreatedAt: time.UnixMilli(2), ExpiresAt: at(9)},
		{JTI: "of-b", Access: "ro", CreatedAt: time.UnixMilli(2), RevokedAt: at(8)},
	})
	if err != nil {
		t.Fatal(err)
	}
	toks, err := s.ListTokens(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]Token{}
	for _, tok := range toks {
		got[tok.JTI] = tok
	}
	if len(got) != 4 || got["kept"].RevokedAt != nil || got["revoked-here"].RevokedAt == nil ||
		got["revoked-there"].RevokedAt == nil || got["revoked-there"].RevokedAt.UnixMilli() != 7 ||
		got["new"].Access != "ro" || got["new"].ExpiresAt == nil {
		t.Fatalf("tokens of a = %+v", toks)
	}
	if tok, err := s.GetToken(ctx, "of-b"); err != nil || tok.DatabaseID != "b" || tok.RevokedAt != nil {
		t.Fatalf("token of b = %+v, %v", tok, err)
	}
	if pending, _, _ := s.ManifestPending(ctx, "a"); pending {
		t.Fatal("MergeTokens flagged the manifest")
	}
}

func TestRemoveDatabase(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	mustCreate(t, s, "a", 1000)
	if err := s.CreateToken(ctx, Token{JTI: "j", DatabaseID: "a", Access: "rw", CreatedAt: time.UnixMilli(1)}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetToken(ctx, "j"); err != nil {
		t.Fatal(err)
	}
	if err := s.RemoveDatabase(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetDatabaseIncludingDeleted(ctx, "a"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("row: err = %v", err)
	}
	if _, err := s.GetToken(ctx, "j"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("token: err = %v", err)
	}
	if err := s.RemoveDatabase(ctx, "missing"); err != nil {
		t.Fatal(err)
	}
	// The id can be created again.
	mustCreate(t, s, "a", 1000)
}
