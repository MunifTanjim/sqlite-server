package capi

import (
	"os"
	"path/filepath"
	"testing"
)

func TestWALCapUsesLargerOfLimitAndFileSize(t *testing.T) {
	dir := t.TempDir()
	data, wal := filepath.Join(dir, "data.db"), filepath.Join(dir, "data.db-wal")
	size := func(p string, n int64) {
		t.Helper()
		if err := os.Truncate(p, n); err != nil {
			t.Fatal(err)
		}
	}
	for _, p := range []string{data, wal} {
		if err := os.WriteFile(p, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	w := &walCap{path: wal, dataPath: data, factor: 4, minCap: 1 << 20, maxPages: 256}
	w.setPageSize(4096) // size limit 1 MiB

	size(wal, 4<<20)
	if w.over() {
		t.Error("WAL at 4 x size limit is over the cap")
	}
	size(wal, 4<<20+1)
	if !w.over() {
		t.Error("WAL past 4 x size limit is not over the cap")
	}
	size(data, 10<<20)
	size(wal, 40<<20)
	if w.over() {
		t.Error("WAL at 4 x data file is over the cap")
	}
	size(wal, 40<<20+1)
	if !w.over() {
		t.Error("WAL past 4 x data file is not over the cap")
	}
	if err := os.Remove(wal); err != nil {
		t.Fatal(err)
	}
	if w.over() {
		t.Error("missing WAL is over the cap")
	}
}
