package backup

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	azblobblob "github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func openFileStore(t *testing.T, dir string) Store {
	t.Helper()
	st, err := OpenStore(context.Background(), "file://"+dir, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	return st
}

func TestOwnerKey(t *testing.T) {
	if got := OwnerKey("abc"); got != "dbs/abc/owner.json" {
		t.Fatalf("OwnerKey = %q", got)
	}
}

func TestOwnerCreateTwice(t *testing.T) {
	ctx := context.Background()
	st := openFileStore(t, t.TempDir())
	if _, _, err := ReadOwner(ctx, st, "abc"); !errors.Is(err, ErrNotExist) {
		t.Fatalf("ReadOwner before create: %v, want ErrNotExist", err)
	}
	o := Owner{Node: "node-a", Generation: 1, State: OwnerOwned}
	if err := CreateOwner(ctx, st, "abc", o); err != nil {
		t.Fatal(err)
	}
	if err := CreateOwner(ctx, st, "abc", Owner{Node: "node-b", Generation: 1, State: OwnerOwned}); !errors.Is(err, ErrExists) {
		t.Fatalf("second create: %v, want ErrExists", err)
	}
	got, v, err := ReadOwner(ctx, st, "abc")
	if err != nil {
		t.Fatal(err)
	}
	if got != o || v == "" {
		t.Fatalf("ReadOwner = %+v, %q; want %+v and a version", got, v, o)
	}
}

func TestOwnerCreateNeedsNode(t *testing.T) {
	st := openFileStore(t, t.TempDir())
	if err := CreateOwner(context.Background(), st, "abc", Owner{Generation: 1, State: OwnerOwned}); err == nil {
		t.Fatal("create without a node succeeded")
	}
}

func TestOwnerUpdate(t *testing.T) {
	ctx := context.Background()
	st := openFileStore(t, t.TempDir())
	if err := CreateOwner(ctx, st, "abc", Owner{Node: "node-a", Generation: 1, State: OwnerOwned}); err != nil {
		t.Fatal(err)
	}
	_, v1, err := ReadOwner(ctx, st, "abc")
	if err != nil {
		t.Fatal(err)
	}
	rel := Owner{Node: "node-a", Generation: 1, State: OwnerReleased}
	if err := UpdateOwner(ctx, st, "abc", rel, v1); err != nil {
		t.Fatal(err)
	}
	got, v2, err := ReadOwner(ctx, st, "abc")
	if err != nil {
		t.Fatal(err)
	}
	if got != rel || v2 == v1 {
		t.Fatalf("after update: %+v, version %q (was %q)", got, v2, v1)
	}

	// The first version is stale now.
	if err := UpdateOwner(ctx, st, "abc", Owner{Node: "node-b", Generation: 2, State: OwnerOwned}, v1); !errors.Is(err, ErrConflict) {
		t.Fatalf("update with stale version: %v, want ErrConflict", err)
	}
	if got, _, _ := ReadOwner(ctx, st, "abc"); got != rel {
		t.Fatalf("stale update changed the record: %+v", got)
	}
	adopt := Owner{Node: "node-b", Generation: 2, State: OwnerOwned}
	if err := UpdateOwner(ctx, st, "abc", adopt, v2); err != nil {
		t.Fatal(err)
	}
	if got, _, _ := ReadOwner(ctx, st, "abc"); got != adopt {
		t.Fatalf("after adopt: %+v", got)
	}
}

func TestOwnerUpdateMissing(t *testing.T) {
	st := openFileStore(t, t.TempDir())
	err := UpdateOwner(context.Background(), st, "abc", Owner{Node: "node-a", Generation: 1, State: OwnerOwned}, "deadbeef")
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("update of missing record: %v, want ErrConflict", err)
	}
}

func TestPutIfVersionEmptyVersion(t *testing.T) {
	ctx := context.Background()
	st := openFileStore(t, t.TempDir())
	if err := st.Put(ctx, "k", bytes.NewReader([]byte("x"))); err != nil {
		t.Fatal(err)
	}
	err := st.PutIfVersion(ctx, "k", bytes.NewReader([]byte("y")), "")
	if err == nil || errors.Is(err, ErrConflict) {
		t.Fatalf("empty version: %v, want a non-conflict error", err)
	}
}

func TestGetVersionedMatchesContent(t *testing.T) {
	ctx := context.Background()
	st := openFileStore(t, t.TempDir())
	if _, _, err := st.GetVersioned(ctx, "k"); !errors.Is(err, ErrNotExist) {
		t.Fatalf("missing key: %v, want ErrNotExist", err)
	}
	if err := st.Put(ctx, "k", bytes.NewReader([]byte("one"))); err != nil {
		t.Fatal(err)
	}
	rc, v, err := st.GetVersioned(ctx, "k")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(rc)
	rc.Close()
	if string(b) != "one" {
		t.Fatalf("content %q", b)
	}
	if err := st.PutIfVersion(ctx, "k", bytes.NewReader([]byte("two")), v); err != nil {
		t.Fatal(err)
	}
	if err := st.PutIfVersion(ctx, "k", bytes.NewReader([]byte("three")), v); !errors.Is(err, ErrConflict) {
		t.Fatalf("second put with the same version: %v, want ErrConflict", err)
	}
}

// Two stores on one directory stand in for two processes sharing a file://
// bucket: of several updates from the same version, exactly one wins.
func TestFileConditionalPutOneWinner(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	a, b := openFileStore(t, dir), openFileStore(t, dir)
	if err := CreateOwner(ctx, a, "abc", Owner{Node: "node-a", Generation: 1, State: OwnerOwned}); err != nil {
		t.Fatal(err)
	}
	_, v, err := ReadOwner(ctx, a, "abc")
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := range 8 {
		st := a
		if i%2 == 1 {
			st = b
		}
		wg.Add(1)
		go func(gen int64) {
			defer wg.Done()
			errs <- UpdateOwner(ctx, st, "abc", Owner{Node: "node-x", Generation: gen, State: OwnerOwned}, v)
		}(int64(i + 2))
	}
	wg.Wait()
	close(errs)
	wins := 0
	for err := range errs {
		switch {
		case err == nil:
			wins++
		case !errors.Is(err, ErrConflict):
			t.Fatalf("unexpected error: %v", err)
		}
	}
	if wins != 1 {
		t.Fatalf("%d updates won, want 1", wins)
	}
	assertNoLockFile(t, dir)
}

func lockPath(dir string) string { return filepath.Join(dir, "dbs", "abc", "owner.json.lock") }

func assertNoLockFile(t *testing.T, dir string) {
	t.Helper()
	if _, err := os.Stat(lockPath(dir)); !os.IsNotExist(err) {
		t.Fatalf("lock file left behind: %v", err)
	}
}

func TestFileConditionalPutRemovesLockOnConflict(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st := openFileStore(t, dir)
	if err := CreateOwner(ctx, st, "abc", Owner{Node: "node-a", Generation: 1, State: OwnerOwned}); err != nil {
		t.Fatal(err)
	}
	if err := UpdateOwner(ctx, st, "abc", Owner{Node: "node-a", Generation: 1, State: OwnerReleased}, "stale"); !errors.Is(err, ErrConflict) {
		t.Fatalf("got %v, want ErrConflict", err)
	}
	assertNoLockFile(t, dir)
	// The lock file is not listed as an LTX file.
	objs, err := st.List(ctx, DBRoot("abc")+"/ltx/")
	if err != nil || len(objs) != 0 {
		t.Fatalf("ltx listing %v, %v", objs, err)
	}
}

func TestFileConditionalPutWaitsForFreshLock(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st := openFileStore(t, dir)
	if err := CreateOwner(ctx, st, "abc", Owner{Node: "node-a", Generation: 1, State: OwnerOwned}); err != nil {
		t.Fatal(err)
	}
	_, v, err := ReadOwner(ctx, st, "abc")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(lockPath(dir), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	err = UpdateOwner(short, st, "abc", Owner{Node: "node-a", Generation: 1, State: OwnerReleased}, v)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("update under a held lock: %v, want deadline exceeded", err)
	}
	// Another holder's lock is left alone.
	if _, err := os.Stat(lockPath(dir)); err != nil {
		t.Fatalf("held lock removed: %v", err)
	}
}

func TestFileConditionalPutBreaksStaleLock(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st := openFileStore(t, dir)
	if err := CreateOwner(ctx, st, "abc", Owner{Node: "node-a", Generation: 1, State: OwnerOwned}); err != nil {
		t.Fatal(err)
	}
	_, v, err := ReadOwner(ctx, st, "abc")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(lockPath(dir), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-2 * staleLockAge)
	if err := os.Chtimes(lockPath(dir), old, old); err != nil {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := UpdateOwner(short, st, "abc", Owner{Node: "node-a", Generation: 1, State: OwnerReleased}, v); err != nil {
		t.Fatalf("update after a crashed holder: %v", err)
	}
	assertNoLockFile(t, dir)
}

// The cloud drivers' version and condition hooks are exercised with fake
// As functions; the real services are not reachable from tests.
func TestVersionFromReaderAs(t *testing.T) {
	etag := azcore.ETag(`"0x8D"`)
	cases := []struct {
		name string
		as   func(any) bool
		want string
	}{
		{"gcs", func(i any) bool {
			p, ok := i.(**storage.Reader)
			if ok {
				*p = &storage.Reader{Attrs: storage.ReaderObjectAttrs{Generation: 1712345678901234}}
			}
			return ok
		}, "1712345678901234"},
		{"s3", func(i any) bool {
			p, ok := i.(*s3.GetObjectOutput)
			if ok {
				*p = s3.GetObjectOutput{ETag: aws.String(`"abc123"`)}
			}
			return ok
		}, `"abc123"`},
		{"azure", func(i any) bool {
			p, ok := i.(*azblobblob.DownloadStreamResponse)
			if ok {
				p.ETag = &etag
			}
			return ok
		}, `"0x8D"`},
	}
	for _, c := range cases {
		got, err := versionFromReaderAs(c.as)
		if err != nil || got != c.want {
			t.Errorf("%s: %q, %v; want %q", c.name, got, err, c.want)
		}
	}
	if _, err := versionFromReaderAs(func(any) bool { return false }); err == nil {
		t.Error("unknown driver: no error")
	}
}

func TestApplyVersionCondition(t *testing.T) {
	t.Run("gcs", func(t *testing.T) {
		orig := (&storage.Client{}).Bucket("b").Object("k")
		obj := orig
		objp := &obj
		err := applyVersionCondition(func(i any) bool {
			p, ok := i.(***storage.ObjectHandle)
			if ok {
				*p = objp
			}
			return ok
		}, "42")
		if err != nil {
			t.Fatal(err)
		}
		if obj == orig {
			t.Fatal("object handle not replaced with a conditional one")
		}
		if err := applyVersionCondition(func(i any) bool {
			p, ok := i.(***storage.ObjectHandle)
			if ok {
				*p = objp
			}
			return ok
		}, "not-a-number"); err == nil {
			t.Fatal("bad generation accepted")
		}
	})
	t.Run("s3", func(t *testing.T) {
		in := &transfermanager.UploadObjectInput{}
		err := applyVersionCondition(func(i any) bool {
			p, ok := i.(**transfermanager.UploadObjectInput)
			if ok {
				*p = in
			}
			return ok
		}, `"abc"`)
		if err != nil || aws.ToString(in.IfMatch) != `"abc"` {
			t.Fatalf("IfMatch %v, %v", in.IfMatch, err)
		}
	})
	t.Run("azure", func(t *testing.T) {
		opts := &azblob.UploadStreamOptions{}
		err := applyVersionCondition(func(i any) bool {
			p, ok := i.(**azblob.UploadStreamOptions)
			if ok {
				*p = opts
			}
			return ok
		}, `"0x8D"`)
		if err != nil || opts.AccessConditions == nil || opts.AccessConditions.ModifiedAccessConditions == nil ||
			opts.AccessConditions.ModifiedAccessConditions.IfMatch == nil ||
			*opts.AccessConditions.ModifiedAccessConditions.IfMatch != azcore.ETag(`"0x8D"`) {
			t.Fatalf("access conditions %+v, %v", opts.AccessConditions, err)
		}
	})
	t.Run("unknown", func(t *testing.T) {
		if err := applyVersionCondition(func(any) bool { return false }, "1"); err == nil {
			t.Fatal("unknown driver: no error")
		}
	})
}
