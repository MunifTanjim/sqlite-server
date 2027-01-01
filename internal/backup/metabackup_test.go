package backup

import (
	"context"
	"errors"
	"testing"
)

func TestMetaBackupKeyIsNodeScoped(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	mb := &MetaBackup{Store: h.store, NodeID: "n7", Meta: h.meta, MetaPath: h.metaPath}
	if err := mb.Final(ctx); err != nil {
		t.Fatal(err)
	}
	if got := MetaKey("n7"); got != "nodes/n7/meta.db" {
		t.Fatalf("MetaKey = %q", got)
	}
	rc, err := h.store.Get(ctx, "nodes/n7/meta.db")
	if err != nil {
		t.Fatalf("meta backup not at nodes/n7/meta.db: %v", err)
	}
	rc.Close()
	if _, err := h.store.Get(ctx, "meta/meta.db"); !errors.Is(err, ErrNotExist) {
		t.Fatalf("legacy meta/meta.db: err = %v, want ErrNotExist", err)
	}
}
