package tier

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/backup"
	"github.com/MunifTanjim/sqlite-server/internal/backup/backuptest"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

// A bucket that answers every read with an error the driver codes NotFound
// but that is about the bucket (GCS 403, S3 NoSuchBucket, S3 301) must not
// be read as "the database was taken away": the manifest sweep, a first
// open, a cold start, a release, recover and the startup cleanup change no
// row and remove no local file. The node marker was verified before the
// bucket went bad, the worst case.
func TestBucketLevelErrorsChangeNothing(t *testing.T) {
	for name, open := range backuptest.BucketLevel() {
		t.Run(name, func(t *testing.T) {
			t.Cleanup(SetOwnerRecheckInterval(20 * time.Millisecond))
			f := releaseFixture(t)
			f.backups.SetOwnerCheck(f.tier.CheckOwner)
			f.owned("a", 1)
			f.owned("b", 1)
			if err := f.tier.Offload(f.ctx, "b"); err != nil {
				t.Fatal(err)
			}
			f.owned("c", 1)
			if err := f.meta.MarkManifestPending(f.ctx, "c"); err != nil {
				t.Fatal(err)
			}
			ids := []string{"a", "b", "c"}
			f.restartFence("a")
			rows := map[string]meta.Database{}
			for _, id := range ids {
				rows[id] = f.row(id)
			}
			bucket := f.bucket()

			bad := open(t)
			f.store.readsFrom.Store(&bad)

			// The manifest sweep checks the ownership of c.
			sctx, cancel := context.WithTimeout(f.ctx, time.Second)
			f.backups.SweepManifests(sctx, time.Hour)
			cancel()
			// The first open of a: reads work, writes stay fenced.
			h, err := f.mgr.Acquire(f.ctx, "a", openOpts)
			if err != nil {
				t.Fatalf("first open: %v", err)
			}
			if n := f.count(h); n != 1 {
				t.Fatalf("read %d rows", n)
			}
			h.Release()
			// The cold start of b is refused.
			ectx, cancel := context.WithTimeout(f.ctx, 5*time.Second)
			err = f.tier.Ensure(ectx, "b")
			cancel()
			if err == nil || errors.Is(err, ErrNotOnNode) {
				t.Fatalf("cold start: %v", err)
			}
			// The release of a changes nothing.
			if _, err := f.tier.Release(f.ctx, "a", nil); !errors.Is(err, ErrOwnerUnavailable) {
				t.Fatalf("release: %v, want ErrOwnerUnavailable", err)
			}
			// Background rechecks run meanwhile.
			time.Sleep(200 * time.Millisecond)
			if err := f.tier.CleanLeftovers(f.ctx); err != nil {
				t.Fatal(err)
			}
			// recover on a replacement host fails and leaves nothing.
			dir := filepath.Join(t.TempDir(), "new")
			if _, err := backup.Recover(f.ctx, backup.RecoverOptions{Store: f.store, NodeID: testNode, DataDir: dir, DeletedRetention: time.Hour}); err == nil {
				t.Fatal("recover succeeded against an unreadable bucket")
			}
			if _, err := os.Stat(filepath.Join(dir, "meta.db")); !os.IsNotExist(err) {
				t.Fatalf("recover left a meta.db: %v", err)
			}

			// No background recheck may run past this point.
			f.tier.Close()
			for _, id := range ids {
				d := f.row(id)
				if d.State != rows[id].State || d.OwnedElsewhere || d.OwnerAbsent || d.OwnerGeneration != rows[id].OwnerGeneration {
					t.Fatalf("%s: row %+v, was %+v", id, d, rows[id])
				}
				if !f.backups.Fenced(id) {
					t.Fatalf("%s: fence lifted", id)
				}
			}
			for _, id := range []string{"a", "c"} {
				if !f.hasDir(id) {
					t.Fatalf("%s: local files removed", id)
				}
			}
			if f.hasDir("b") {
				t.Fatal("b: files left by a refused cold start")
			}
			if after := f.bucket(); !equalObjects(bucket, after) {
				t.Fatalf("bucket changed:\n%v\nwas\n%v", keysOf(after), keysOf(bucket))
			}
		})
	}
}
