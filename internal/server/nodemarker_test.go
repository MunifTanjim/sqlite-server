package server

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/MunifTanjim/sqlite-server/internal/backup"
	"github.com/MunifTanjim/sqlite-server/internal/config"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

// A node whose meta.db holds databases created with ownership records
// refuses to start on a bucket without its marker, and changes nothing.
func TestStartRefusesBucketWithoutNodeMarker(t *testing.T) {
	c := newCluster(t)
	n := c.start("n1", nil)
	if code, m := n.adminReq("POST", "/v1/databases", `{"id":"a","tenant_id":"t1"}`); code != 201 {
		t.Fatalf("create: %d %v", code, m)
	}
	n.mustSQL("a", "CREATE TABLE t (v)", "INSERT INTO t VALUES (1)")
	n.waitSynced("a")
	ctx := context.Background()
	st, err := backup.OpenStore(ctx, c.url, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if _, _, err := backup.ReadNodeMarker(ctx, st, "n1"); err != nil {
		t.Fatalf("first start left no marker: %v", err)
	}
	n.stop()

	if err := st.Delete(ctx, backup.NodeMarkerKey("n1")); err != nil {
		t.Fatal(err)
	}
	dataDir := n.dataDir
	cfg := fixtureConfig(t, func(cfg *config.Config) {
		n.mod(cfg)
		cfg.DataDir = dataDir
	})
	s, err := New(cfg)
	if err == nil {
		s.closeResources()
		t.Fatal("started on a bucket without the node marker")
	}
	if !errors.Is(err, backup.ErrNoNodeMarker) {
		t.Fatalf("start: %v, want ErrNoNodeMarker", err)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "dbs", "a", "data.db")); err != nil {
		t.Fatalf("local file gone: %v", err)
	}
	ms, err := meta.Open(filepath.Join(dataDir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	d, err := ms.GetDatabase(ctx, "a")
	ms.Close()
	if err != nil || d.State != meta.StateActive || d.OwnedElsewhere {
		t.Fatalf("row %+v (%v)", d, err)
	}
	if _, _, err := backup.ReadNodeMarker(ctx, st, "n1"); !errors.Is(err, backup.ErrNotExist) {
		t.Fatalf("refused start created the marker: %v", err)
	}
}
