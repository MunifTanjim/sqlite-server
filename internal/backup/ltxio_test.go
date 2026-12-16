package backup

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"
)

const testPageSize = 4096

func testPage(b byte) []byte { return bytes.Repeat([]byte{b}, testPageSize) }

func TestLTXKeyRoundTrip(t *testing.T) {
	key := LTXKey("a1", 0, 1, 2)
	if key != "dbs/a1/ltx/0/0000000000000001-0000000000000002.ltx" {
		t.Fatalf("key = %s", key)
	}
	level, min, max, ok := ParseLTXKey(key)
	if !ok || level != 0 || min != 1 || max != 2 {
		t.Fatalf("parse = %d %d %d %v", level, min, max, ok)
	}
	if _, _, _, ok := ParseLTXKey("dbs/a1/manifest.json"); ok {
		t.Fatal("parsed non-ltx key")
	}
}

func TestEncodeApplyLTX(t *testing.T) {
	ts := time.Date(2026, 1, 2, 3, 4, 5, 678_000_000, time.UTC)

	var snap bytes.Buffer
	err := EncodeLTX(&snap, LTXInfo{PageSize: testPageSize, Commit: 3, MinTXID: 1, MaxTXID: 1, Timestamp: ts},
		func(yield func(uint32, []byte) error) error {
			for i := uint32(1); i <= 3; i++ {
				if err := yield(i, testPage(byte(i))); err != nil {
					return err
				}
			}
			return nil
		})
	if err != nil {
		t.Fatal(err)
	}

	var inc bytes.Buffer
	err = EncodeLTX(&inc, LTXInfo{PageSize: testPageSize, Commit: 2, MinTXID: 2, MaxTXID: 2, Timestamp: ts.Add(time.Second),
		WALOffset: 32, WALSize: 4120, WALSalt1: 7, WALSalt2: 9},
		func(yield func(uint32, []byte) error) error { return yield(2, testPage(0xEE)) })
	if err != nil {
		t.Fatal(err)
	}

	info, err := ReadLTXInfo(bytes.NewReader(inc.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	want := LTXInfo{PageSize: testPageSize, Commit: 2, MinTXID: 2, MaxTXID: 2, Timestamp: ts.Add(time.Second),
		WALOffset: 32, WALSize: 4120, WALSalt1: 7, WALSalt2: 9}
	if !info.Timestamp.Equal(want.Timestamp) {
		t.Fatalf("timestamp = %v want %v", info.Timestamp, want.Timestamp)
	}
	info.Timestamp = want.Timestamp
	if info != want {
		t.Fatalf("info = %+v want %+v", info, want)
	}

	f, err := os.Create(filepath.Join(t.TempDir(), "data.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := ApplyLTX(f, &snap); err != nil {
		t.Fatal(err)
	}
	if _, err := ApplyLTX(f, &inc); err != nil {
		t.Fatal(err)
	}

	got, err := os.ReadFile(f.Name())
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2*testPageSize {
		t.Fatalf("size = %d", len(got))
	}
	if !bytes.Equal(got[:testPageSize], testPage(1)) || !bytes.Equal(got[testPageSize:], testPage(0xEE)) {
		t.Fatal("unexpected page contents")
	}
}
