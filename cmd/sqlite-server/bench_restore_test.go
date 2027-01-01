package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/MunifTanjim/sqlite-server/internal/backup"
	"github.com/MunifTanjim/sqlite-server/internal/engine/enginetest"
	"github.com/MunifTanjim/sqlite-server/internal/engine/enginetest/libpath"
)

func TestParseSize(t *testing.T) {
	for in, want := range map[string]int64{"1024": 1024, "64KiB": 64 << 10, "1MiB": 1 << 20, "2GiB": 2 << 30} {
		got, err := parseSize(in)
		if err != nil || got != want {
			t.Errorf("parseSize(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, in := range []string{"", "MiB", "-1MiB", "0", "1TiB", "x"} {
		if _, err := parseSize(in); err == nil {
			t.Errorf("parseSize(%q) succeeded", in)
		}
	}
}

func TestBenchRestoreCleansUp(t *testing.T) {
	lib := libpath.LibPath(t, "sqlite")
	bucket := t.TempDir()
	var out bytes.Buffer
	err := benchRestore(context.Background(), []string{
		"--backup-url", "file://" + bucket, "--sizes", "1MiB", "--runs", "1", "--engine-lib", lib,
	}, &out)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	var data []string
	for _, l := range lines {
		if strings.HasPrefix(l, "1MiB") {
			data = append(data, l)
		}
	}
	if len(data) != 1 {
		t.Fatalf("output has %d lines starting with 1MiB:\n%s", len(data), out.String())
	}
	var left []string
	filepath.WalkDir(filepath.Join(bucket, "bench"), func(p string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			left = append(left, p)
		}
		return nil
	})
	if len(left) != 0 {
		t.Fatalf("objects left under bench/: %v", left)
	}
}

type failingGetStore struct{ backup.Store }

func (failingGetStore) Get(context.Context, string) (io.ReadCloser, error) {
	return nil, errors.New("injected get failure")
}

func (failingGetStore) GetRange(context.Context, string, int64, int64) (io.ReadCloser, error) {
	return nil, errors.New("injected get failure")
}

func TestBenchRestoreCleansUpOnError(t *testing.T) {
	eng := enginetest.Engine(t)
	bucket := t.TempDir()
	root, err := backup.OpenStore(context.Background(), "file://"+bucket, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	err = runBench(context.Background(), failingGetStore{root}, eng, []benchSize{{"1MiB", 1 << 20}}, 1, 1, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "injected") {
		t.Fatalf("err = %v, want the injected failure", err)
	}
	objs, err := root.List(context.Background(), "bench/")
	if err != nil {
		t.Fatal(err)
	}
	if len(objs) != 0 {
		t.Fatalf("objects left under bench/: %v", objs)
	}
}

func TestBenchRestoreRejectsBadFlags(t *testing.T) {
	for _, args := range [][]string{
		{"--sizes", "1MiB"},
		{"--backup-url", "file:///x", "--sizes", "bogus"},
		{"--backup-url", "file:///x", "--runs", "0"},
		{"--backup-url", "file:///x", "--concurrency", "0"},
	} {
		if err := benchRestore(context.Background(), args, &bytes.Buffer{}); err == nil {
			t.Errorf("args %v accepted", args)
		}
	}
}
