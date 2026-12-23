package enginetest

import (
	"sync"
	"testing"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/engine/capi"
	"github.com/MunifTanjim/sqlite-server/internal/engine/enginetest/libpath"
)

// LibPath is libpath.LibPath.
func LibPath(t testing.TB, p string) string {
	t.Helper()
	return libpath.LibPath(t, p)
}

// FindLib is libpath.FindLib.
func FindLib(p string) string { return libpath.FindLib(p) }

var sqliteLib struct {
	once sync.Once
	lib  *capi.Lib
	err  error
}

// Engine returns the capi engine over the sqlite profile. The library is
// loaded once per process; a missing library skips the test as in LibPath.
func Engine(t testing.TB) engine.Engine {
	t.Helper()
	path := LibPath(t, "sqlite")
	sqliteLib.once.Do(func() {
		sqliteLib.lib, sqliteLib.err = capi.Load(path, capi.ProfileSQLite)
	})
	if sqliteLib.err != nil {
		t.Fatal(sqliteLib.err)
	}
	return capi.New(sqliteLib.lib)
}
