package capi_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/engine/capi"
	"github.com/MunifTanjim/sqlite-server/internal/engine/enginetest"
)

// purego callbacks are a fixed, never-freed resource: libraries and
// connections must share one. The statements run long enough for the
// progress handler to fire on every connection at once, and only the writers
// with a small write limit may be stopped, so each call must reach its own
// connection.
func TestHookCallbacksCreatedOnce(t *testing.T) {
	path := enginetest.LibPath(t, "sqlite")
	var dbs []engine.DB
	for i := range 3 {
		lib, err := capi.Load(path, capi.ProfileSQLite)
		if err != nil {
			t.Fatal(err)
		}
		db, err := capi.New(lib).Open(filepath.Join(t.TempDir(), "d.db"), engine.OpenOptions{})
		if err != nil {
			t.Fatalf("lib %d: %v", i, err)
		}
		t.Cleanup(func() { _ = db.Close() })
		c, err := db.Connect()
		if err != nil {
			t.Fatal(err)
		}
		mustExec(t, c, "CREATE TABLE w(x)")
		_ = c.Close()
		dbs = append(dbs, db)
	}
	const (
		read  = "WITH RECURSIVE r(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM r LIMIT 200000) SELECT count(*) FROM r"
		write = "WITH RECURSIVE r(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM r LIMIT 200000) INSERT INTO w SELECT x FROM r"
	)
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for i := range 16 {
		writer := i%4 == 0
		wg.Go(func() {
			c, err := dbs[i%len(dbs)].Connect()
			if err != nil {
				errs <- err
				return
			}
			defer c.Close()
			s := engine.Stmt{SQL: read, WantRows: true, Limits: engine.RowLimits{Read: 1 << 40, Written: 1000}}
			if writer {
				s = engine.Stmt{SQL: write, Limits: engine.RowLimits{Written: 1000}}
			}
			_, err = c.Execute(context.Background(), s, &countSink{})
			var ee *engine.Error
			switch {
			case writer && (!errors.As(err, &ee) || ee.Code != "QUOTA_EXCEEDED"):
				errs <- fmt.Errorf("writer %d: err = %v, want QUOTA_EXCEEDED", i, err)
			case !writer && err != nil:
				errs <- fmt.Errorf("reader %d: %v", i, err)
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	if n := capi.CallbackCount(); n != 2 {
		t.Errorf("CallbackCount = %d, want 2", n)
	}
}
