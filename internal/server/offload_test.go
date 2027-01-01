package server

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/config"
	"github.com/MunifTanjim/sqlite-server/internal/dbmanager"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

func TestOffloadDisabledWithoutBackups(t *testing.T) {
	f := newFixtureWith(t, func(c *config.Config) { c.OffloadAfter = time.Hour })
	if f.s.tier.Enabled() {
		t.Fatal("offload enabled without backups")
	}
	f.createDB("abc")
	if code, m := f.adminReq("POST", "/v1/databases/abc/offload", ""); code != 409 || m["error"] != "backups are disabled" {
		t.Fatalf("offload: %d %v", code, m)
	}
}

// TestRestartCleansLeftoversAndKeepsLastUse covers a crash between marking a
// database offloaded and removing its files, and the last-use times written
// in batches: a restart deletes the files, and the times flushed at
// shutdown survive it.
func TestRestartCleansLeftoversAndKeepsLastUse(t *testing.T) {
	dir := t.TempDir()
	url := "file://" + t.TempDir()
	mod := func(c *config.Config) {
		c.DataDir = dir
		c.KeyFile = filepath.Join(dir, "token-key.pem")
		c.BackupURL = url
		c.NodeID = "n1"
		c.BackupSyncInterval = testSyncInterval
	}
	f := newFixtureWith(t, mod)
	f.createDB("off")
	f.createDB("act")
	for _, id := range []string{"off", "act"} {
		f.mustSQL(id, "CREATE TABLE t (v)", "INSERT INTO t VALUES (1)")
	}
	if err := f.s.closeResources(); err != nil {
		t.Fatal(err)
	}
	ms, err := meta.Open(filepath.Join(dir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"off", "act"} {
		d, err := ms.GetDatabase(context.Background(), id)
		if err != nil || d.LastUsedAt == nil {
			t.Fatalf("%s: last use %v, %v", id, d.LastUsedAt, err)
		}
	}
	if err := ms.MarkOffloaded(context.Background(), "off", meta.OffloadPoint{TXID: 1, Checksum: 1}); err != nil {
		t.Fatal(err)
	}
	ms.Close()
	restore := filepath.Join(dbmanager.DBDir(dir, "act"), "restore-00.db")
	if err := os.WriteFile(restore, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}

	f = newFixtureWith(t, mod)
	if _, err := os.Stat(dbmanager.DBDir(dir, "off")); !os.IsNotExist(err) {
		t.Fatalf("offloaded database directory: %v", err)
	}
	if _, err := os.Stat(restore); !os.IsNotExist(err) {
		t.Fatalf("restore leftover: %v", err)
	}
	if n := f.count("act"); n != 1 {
		t.Fatalf("active database rows = %d", n)
	}
}
