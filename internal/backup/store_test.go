package backup

import (
	"bytes"
	"context"
	"errors"
	"io"
	"slices"
	"testing"
)

func TestFileStoreRoundTrip(t *testing.T) {
	ctx := context.Background()
	s, err := OpenStore(ctx, "file://"+t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	for _, k := range []string{"a/2", "a/1", "b/1"} {
		if err := s.Put(ctx, k, bytes.NewReader([]byte("hello "+k))); err != nil {
			t.Fatal(err)
		}
	}

	rc, err := s.Get(ctx, "a/1")
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(rc)
	rc.Close()
	if string(got) != "hello a/1" {
		t.Fatalf("Get = %q", got)
	}

	rc, err = s.GetRange(ctx, "a/1", 2, 3)
	if err != nil {
		t.Fatal(err)
	}
	got, _ = io.ReadAll(rc)
	rc.Close()
	if string(got) != "llo" {
		t.Fatalf("GetRange = %q", got)
	}

	infos, err := s.List(ctx, "a/")
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for _, i := range infos {
		keys = append(keys, i.Key)
		if i.Size != int64(len("hello "+i.Key)) {
			t.Fatalf("size of %s = %d", i.Key, i.Size)
		}
	}
	if !slices.Equal(keys, []string{"a/1", "a/2"}) {
		t.Fatalf("List = %v", keys)
	}

	if err := s.Delete(ctx, "a/1"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get(ctx, "a/1"); !errors.Is(err, ErrNotExist) {
		t.Fatalf("Get deleted: %v", err)
	}
	if _, err := s.GetRange(ctx, "a/1", 0, 1); !errors.Is(err, ErrNotExist) {
		t.Fatalf("GetRange deleted: %v", err)
	}

	if err := s.DeletePrefix(ctx, "a/"); err != nil {
		t.Fatal(err)
	}
	if err := s.DeletePrefix(ctx, "missing/"); err != nil {
		t.Fatalf("DeletePrefix missing: %v", err)
	}
	infos, err = s.List(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(infos) != 1 || infos[0].Key != "b/1" {
		t.Fatalf("List after DeletePrefix = %v", infos)
	}
}
