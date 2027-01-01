package meta

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func mustGet(t *testing.T, s *Store, id string) Database {
	t.Helper()
	d, err := s.GetDatabase(context.Background(), id)
	if err != nil {
		t.Fatalf("GetDatabase(%s): %v", id, err)
	}
	return d
}

func wantNotFound(t *testing.T, s *Store, id string) {
	t.Helper()
	if _, err := s.GetDatabase(context.Background(), id); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetDatabase(%s) err = %v, want ErrNotFound", id, err)
	}
}

func TestCacheInvalidation(t *testing.T) {
	ctx := context.Background()
	now := time.UnixMilli(1700000000000)
	seed := func(t *testing.T) *Store {
		s := openTest(t)
		if err := s.CreateDatabase(ctx, Database{ID: "d1", TenantID: "t", CreatedAt: now, MaxSizeBytes: 100}); err != nil {
			t.Fatal(err)
		}
		mustGet(t, s, "d1")
		return s
	}
	q := int64(77)

	t.Run("DeleteDatabase", func(t *testing.T) {
		s := seed(t)
		if err := s.DeleteDatabase(ctx, "d1", now.Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		wantNotFound(t, s, "d1")
	})
	t.Run("UndeleteDatabase", func(t *testing.T) {
		s := seed(t)
		if err := s.DeleteDatabase(ctx, "d1", now.Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		wantNotFound(t, s, "d1")
		if _, err := s.UndeleteDatabase(ctx, "d1", now, now.Add(2*time.Second)); err != nil {
			t.Fatal(err)
		}
		mustGet(t, s, "d1")
	})
	t.Run("UpdateLimits", func(t *testing.T) {
		s := seed(t)
		if _, err := s.UpdateLimits(ctx, "d1", Limits{RowsReadQuota: &q}, now.Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		if got := mustGet(t, s, "d1").RowsReadQuota; got != q {
			t.Fatalf("quota = %d, want %d", got, q)
		}
	})
	t.Run("MarkPurged", func(t *testing.T) {
		s := seed(t)
		if err := s.DeleteDatabase(ctx, "d1", now.Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		wantNotFound(t, s, "d1")
		if err := s.MarkPurged(ctx, "d1", now.Add(2*time.Second)); err != nil {
			t.Fatal(err)
		}
		wantNotFound(t, s, "d1")
		if _, err := s.UndeleteDatabase(ctx, "d1", now, now.Add(3*time.Second)); !errors.Is(err, ErrNotFound) {
			t.Fatalf("undelete err = %v, want ErrNotFound", err)
		}
	})
	t.Run("ApplyManifest", func(t *testing.T) {
		s := seed(t)
		d := Database{ID: "d1", MaxSizeBytes: 100, RowsReadQuota: q, UpdatedAt: now.Add(time.Hour)}
		if ok, err := s.ApplyManifest(ctx, d); err != nil || !ok {
			t.Fatalf("ApplyManifest = %v, %v", ok, err)
		}
		if got := mustGet(t, s, "d1").RowsReadQuota; got != q {
			t.Fatalf("quota = %d, want %d", got, q)
		}
	})
	t.Run("SetStorage", func(t *testing.T) {
		s := seed(t)
		if err := s.SetStorage(ctx, "d1", 4242, now.Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		if got := mustGet(t, s, "d1").StorageBytes; got != 4242 {
			t.Fatalf("storage = %d, want 4242", got)
		}
	})
	t.Run("SetStorages", func(t *testing.T) {
		s := seed(t)
		if _, err := s.SetStorages(ctx, []StorageSample{{DatabaseID: "d1", Bytes: 999, At: now.Add(time.Second)}}); err != nil {
			t.Fatal(err)
		}
		if got := mustGet(t, s, "d1").StorageBytes; got != 999 {
			t.Fatalf("storage = %d, want 999", got)
		}
	})
	t.Run("MarkRecoveredOffloaded", func(t *testing.T) {
		s := seed(t)
		if err := s.MarkRecoveredOffloaded(ctx, "d1"); err != nil {
			t.Fatal(err)
		}
		if d := mustGet(t, s, "d1"); d.State != StateOffloaded || d.Offload != nil {
			t.Fatalf("row = %+v", d)
		}
	})
	t.Run("MergeTokens", func(t *testing.T) {
		s := seed(t)
		if err := s.CreateToken(ctx, Token{JTI: "j1", DatabaseID: "d1", Access: "rw", CreatedAt: now}); err != nil {
			t.Fatal(err)
		}
		if tok, err := s.GetToken(ctx, "j1"); err != nil || tok.RevokedAt != nil {
			t.Fatalf("GetToken = %+v, %v", tok, err)
		}
		rev := now.Add(time.Second)
		if err := s.MergeTokens(ctx, "d1", []Token{{JTI: "j1", Access: "rw", CreatedAt: now, RevokedAt: &rev}}); err != nil {
			t.Fatal(err)
		}
		if tok, err := s.GetToken(ctx, "j1"); err != nil || tok.RevokedAt == nil {
			t.Fatalf("GetToken after merge = %+v, %v", tok, err)
		}
	})
	t.Run("CreateDatabase", func(t *testing.T) {
		s := openTest(t)
		wantNotFound(t, s, "c1")
		if err := s.CreateDatabase(ctx, Database{ID: "c1", TenantID: "t", CreatedAt: now}); err != nil {
			t.Fatal(err)
		}
		mustGet(t, s, "c1")
	})
	t.Run("RevokeToken", func(t *testing.T) {
		s := openTest(t)
		if err := s.CreateToken(ctx, Token{JTI: "j1", DatabaseID: "d1", TenantID: "t", Access: "rw", CreatedAt: now}); err != nil {
			t.Fatal(err)
		}
		if tok, err := s.GetToken(ctx, "j1"); err != nil || tok.RevokedAt != nil {
			t.Fatalf("GetToken = %+v, %v", tok, err)
		}
		if err := s.RevokeToken(ctx, "j1", now.Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		if tok, err := s.GetToken(ctx, "j1"); err != nil || tok.RevokedAt == nil {
			t.Fatalf("GetToken after revoke = %+v, %v", tok, err)
		}
	})
	t.Run("CreateToken", func(t *testing.T) {
		s := openTest(t)
		if _, err := s.GetToken(ctx, "j2"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("err = %v, want ErrNotFound", err)
		}
		if err := s.CreateToken(ctx, Token{JTI: "j2", DatabaseID: "d1", TenantID: "t", Access: "ro", CreatedAt: now}); err != nil {
			t.Fatal(err)
		}
		if _, err := s.GetToken(ctx, "j2"); err != nil {
			t.Fatal(err)
		}
	})
}

func TestCacheFillRace(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	now := time.UnixMilli(1700000000000)
	if err := s.CreateDatabase(ctx, Database{ID: "d1", TenantID: "t", CreatedAt: now}); err != nil {
		t.Fatal(err)
	}
	q := int64(55)
	prev := beforeCacheFill
	t.Cleanup(func() { beforeCacheFill = prev })
	beforeCacheFill = func() {
		beforeCacheFill = nil
		if _, err := s.UpdateLimits(ctx, "d1", Limits{RowsReadQuota: &q}, now.Add(time.Second)); err != nil {
			t.Error(err)
		}
	}
	if got := mustGet(t, s, "d1").RowsReadQuota; got == q {
		t.Fatal("first read should return the pre-update row")
	}
	if got := mustGet(t, s, "d1").RowsReadQuota; got != q {
		t.Fatalf("quota = %d, want %d: stale fill was cached", got, q)
	}
}

func TestCacheBounded(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	now := time.UnixMilli(1700000000000)
	n := cacheSize + 1
	for i := 0; i < n; i++ {
		if err := s.CreateDatabase(ctx, Database{ID: fmt.Sprintf("db%d", i), TenantID: "t", CreatedAt: now}); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < n; i++ {
		mustGet(t, s, fmt.Sprintf("db%d", i))
	}
	if got := s.dbs.c.Len(); got != cacheSize {
		t.Fatalf("Len = %d, want %d", got, cacheSize)
	}
}
