package meta

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestConcurrentReadThenWriteTransactionsDoNotBusy(t *testing.T) {
	s := openTest(t)
	ctx := context.Background()
	now := time.UnixMilli(1700000000000)
	const n = 50
	ids := make([]string, n)
	for i := range ids {
		ids[i] = fmt.Sprintf("db-%d", i)
		if err := s.CreateDatabase(ctx, Database{ID: ids[i], TenantID: "t", CreatedAt: now}); err != nil {
			t.Fatal(err)
		}
		if err := s.DeleteDatabase(ctx, ids[i], now); err != nil {
			t.Fatal(err)
		}
	}
	// the shared id must be live for ApplyUsage
	if err := s.CreateDatabase(ctx, Database{ID: "shared", TenantID: "t", CreatedAt: now}); err != nil {
		t.Fatal(err)
	}
	delta := []UsageDelta{{DatabaseID: "shared", TenantID: "t", Month: "2026-12", RowsRead: 1, RowsWritten: 1}}

	var wg sync.WaitGroup
	errs := make(chan error, 32*20*4)
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				id := ids[(g*20+i)%n]
				_, err := s.UndeleteDatabase(ctx, id, now, now)
				errs <- err
				errs <- s.ApplyUsage(ctx, delta, now)
				errs <- s.PutBackupState(ctx, BackupState{DatabaseID: "shared"})
				errs <- s.DeleteDatabase(ctx, id, now)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil && (strings.Contains(err.Error(), "SQLITE_BUSY") || strings.Contains(err.Error(), "database is locked")) {
			t.Fatalf("busy: %v", err)
		}
	}
}

func TestReadsDoNotWaitForWriter(t *testing.T) {
	s := openTest(t)
	bg := context.Background()
	now := time.UnixMilli(1700000000000)
	if err := s.CreateDatabase(bg, Database{ID: "a", TenantID: "t", CreatedAt: now}); err != nil {
		t.Fatal(err)
	}
	tx, err := s.w.BeginTx(bg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec("UPDATE databases SET max_size_bytes = max_size_bytes WHERE id = ?", "a"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(bg, time.Second)
	defer cancel()
	if _, err := s.GetDatabase(ctx, "a"); err != nil {
		t.Fatalf("GetDatabase: %v", err)
	}
	if _, err := s.GetBackupState(ctx, "a"); err != nil {
		t.Fatalf("GetBackupState: %v", err)
	}
	if err := s.SnapshotTo(ctx, filepath.Join(t.TempDir(), "snap.db")); err != nil {
		t.Fatalf("SnapshotTo: %v", err)
	}
}
