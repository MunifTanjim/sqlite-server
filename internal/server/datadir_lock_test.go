package server

import (
	"strings"
	"testing"

	"github.com/MunifTanjim/sqlite-server/internal/config"
)

func TestLockDataDirIsExclusive(t *testing.T) {
	dir := t.TempDir()
	unlock, err := lockDataDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lockDataDir(dir); err == nil || !strings.Contains(err.Error(), "lock") {
		t.Fatalf("second lock: err = %v, want a lock error", err)
	}
	if err := unlock(); err != nil {
		t.Fatal(err)
	}
	unlock, err = lockDataDir(dir)
	if err != nil {
		t.Fatalf("lock after unlock: %v", err)
	}
	unlock()
}

func TestSecondServerOnSameDataDirFails(t *testing.T) {
	f := newFixture(t)
	cfg := f.s.cfg
	if _, err := New(cfg); err == nil || !strings.Contains(err.Error(), "lock") {
		t.Fatalf("second New: err = %v, want a lock error", err)
	}
	// The failed New must not have released the first server's lock.
	if _, err := lockDataDir(f.dataDir); err == nil {
		t.Fatal("first server's lock was released by the failed New")
	}
	if err := f.s.closeResources(); err != nil {
		t.Fatal(err)
	}
	s, err := New(cfg)
	if err != nil {
		t.Fatalf("New after close: %v", err)
	}
	s.closeResources()
}

func TestNewReleasesLockOnError(t *testing.T) {
	dir := t.TempDir()
	cfg := baseConfig(t, dir)
	cfg.KeyFile = dir + "/missing-key.pem"
	if _, err := New(cfg); err == nil {
		t.Fatal("New with a missing key succeeded")
	}
	unlock, err := lockDataDir(dir)
	if err != nil {
		t.Fatalf("lock held after failed New: %v", err)
	}
	unlock()
}

func TestNewRequiresNodeIDWithBackups(t *testing.T) {
	dir := t.TempDir()
	cfg := baseConfig(t, dir)
	cfg.BackupURL = "file://" + t.TempDir()
	if _, err := New(cfg); err == nil || !strings.Contains(err.Error(), "node-id") {
		t.Fatalf("err = %v, want a node-id error", err)
	}
}

func baseConfig(t *testing.T, dir string) config.Config {
	t.Helper()
	f := newFixture(t)
	cfg := f.s.cfg
	f.s.closeResources()
	cfg.DataDir = dir
	cfg.KeyFile = f.s.cfg.KeyFile
	return cfg
}
