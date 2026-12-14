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
