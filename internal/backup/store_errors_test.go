package backup_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/MunifTanjim/sqlite-server/internal/backup"
	"github.com/MunifTanjim/sqlite-server/internal/backup/backuptest"
)

func TestBucketLevelErrorsAreNotMissingObjects(t *testing.T) {
	for name, open := range backuptest.BucketLevel() {
		t.Run(name, func(t *testing.T) {
			st := open(t)
			ctx := context.Background()
			check := func(op string, err error) {
				t.Helper()
				if err == nil {
					t.Fatalf("%s: no error", op)
				}
				if errors.Is(err, backup.ErrNotExist) || errors.Is(err, backup.ErrConflict) || errors.Is(err, backup.ErrExists) {
					t.Fatalf("%s: %v, want a plain error", op, err)
				}
			}
			_, err := st.Get(ctx, "dbs/a/owner.json")
			check("get", err)
			_, _, err = st.GetVersioned(ctx, "dbs/a/owner.json")
			check("get versioned", err)
			_, err = st.GetRange(ctx, "dbs/a/x", 0, 10)
			check("get range", err)
			_, _, err = backup.ReadOwner(ctx, st, "a")
			check("read owner", err)
			_, err = backup.ReadManifest(ctx, st, "a")
			check("read manifest", err)
			_, _, err = backup.ReadNodeMarker(ctx, st, "n1")
			check("read node marker", err)
			check("put if version", st.PutIfVersion(ctx, "dbs/a/owner.json", bytes.NewReader([]byte("{}")), "1"))
		})
	}
}

// A genuine object-level 404 is still ErrNotExist.
func TestObjectLevelNotFoundIsMissing(t *testing.T) {
	for name, open := range map[string]func(t testing.TB) backup.Store{
		"gcs 404": func(t testing.TB) backup.Store { return backuptest.OpenGCS(t, http.StatusNotFound, "") },
		"s3 NoSuchKey": func(t testing.TB) backup.Store {
			return backuptest.OpenS3(t, http.StatusNotFound, backuptest.S3ErrorBody("NoSuchKey"))
		},
	} {
		t.Run(name, func(t *testing.T) {
			st := open(t)
			ctx := context.Background()
			if _, err := st.Get(ctx, "dbs/a/owner.json"); !errors.Is(err, backup.ErrNotExist) {
				t.Fatalf("get: %v, want ErrNotExist", err)
			}
			if _, _, err := backup.ReadOwner(ctx, st, "a"); !errors.Is(err, backup.ErrNotExist) {
				t.Fatalf("read owner: %v, want ErrNotExist", err)
			}
		})
	}
}
