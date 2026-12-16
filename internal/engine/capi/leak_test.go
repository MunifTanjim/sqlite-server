package capi_test

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/engine/capi"
)

func rssBytes(t *testing.T) int64 {
	t.Helper()
	b, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		t.Skip("needs /proc/self/statm")
	}
	f := strings.Fields(string(b))
	pages, _ := strconv.ParseInt(f[1], 10, 64)
	return pages * int64(os.Getpagesize())
}

type discard struct{}

func (discard) Begin([]engine.Col) error { return nil }
func (discard) Row([]engine.Value) error { return nil }

// TestColumnStringsNotLeaked guards against leaking column name and decltype
// strings. The turso profile must free them; the leak figures below apply to
// it. The sqlite profile must not free them (SQLite owns them), and a wrong
// free there crashes the process instead of leaking. Unfixed under turso, each
// call leaks 10 strings (about 1 KB with allocator overhead), so 30k
// iterations grow RSS by tens of MB; the bound is 8 MB.
func TestColumnStringsNotLeaked(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("RSS check reads /proc")
	}
	eachProfile(t, testColumnStringsNotLeaked)
}

func testColumnStringsNotLeaked(t *testing.T, lib *capi.Lib) {
	db, err := capi.New(lib).Open(filepath.Join(t.TempDir(), "d.db"), engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	c, err := db.Connect()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.Execute(context.Background(), engine.Stmt{SQL: "CREATE TABLE t (a INTEGER, b TEXT, c REAL, d BLOB, e DATE)"}, nil); err != nil {
		t.Fatal(err)
	}
	const sql = "SELECT a, b, c, d, e FROM t"
	round := func(n int) {
		for range n {
			if _, err := c.Describe(context.Background(), sql); err != nil {
				t.Fatal(err)
			}
			if _, err := c.Execute(context.Background(), engine.Stmt{SQL: sql, WantRows: true}, discard{}); err != nil {
				t.Fatal(err)
			}
		}
	}
	round(5000)
	runtime.GC()
	before := rssBytes(t)
	round(30000)
	runtime.GC()
	grown := rssBytes(t) - before
	t.Logf("RSS grew %d bytes over 60k column-listing calls", grown)
	if grown > 8<<20 {
		t.Fatalf("RSS grew %d bytes, want < 8 MiB", grown)
	}
}
