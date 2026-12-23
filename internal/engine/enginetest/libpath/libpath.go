// Package libpath finds the engine libraries for tests. It does not import
// the engine, so tests of packages the engine imports can use it.
package libpath

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// profileLib describes where tests find the library of a capi profile.
type profileLib struct {
	env     string // overrides the default path
	require string // set to 1 to fail instead of skip when missing
	name    string // file name without extension under lib/<goos>_<goarch>/
}

var profileLibs = map[string]profileLib{
	"sqlite": {env: "SQLITE_SERVER_ENGINE_LIB", require: "REQUIRE_ENGINE_LIB", name: "libsqlite_server_sqlite3"},
	"turso":  {env: "SQLITE_SERVER_TURSO_LIB", require: "REQUIRE_TURSO_LIB", name: "libturso_sqlite3"},
}

// LibPath returns the path of the library for capi profile p ("sqlite" or
// "turso"): the profile's environment variable ($SQLITE_SERVER_ENGINE_LIB or
// $SQLITE_SERVER_TURSO_LIB), else <module root>/lib/<goos>_<goarch>/. A missing
// library skips the test, or fails it when the profile's REQUIRE variable
// (REQUIRE_ENGINE_LIB or REQUIRE_TURSO_LIB) is 1.
func LibPath(t testing.TB, p string) string {
	t.Helper()
	pl, ok := profileLibs[p]
	if !ok {
		t.Fatalf("libpath: unknown profile %q", p)
	}
	path := libCandidate(pl)
	if _, err := os.Stat(path); err != nil {
		if os.Getenv(pl.require) == "1" {
			t.Fatalf("%s engine library missing: %v", p, err)
		}
		t.Skipf("%s engine library missing: %v", p, err)
	}
	return path
}

// FindLib returns the path of the library for the same lookup as LibPath, or
// "" when it does not exist.
func FindLib(p string) string {
	pl, ok := profileLibs[p]
	if !ok {
		panic(fmt.Sprintf("libpath: unknown profile %q", p))
	}
	path := libCandidate(pl)
	if _, err := os.Stat(path); err != nil {
		return ""
	}
	return path
}

func libCandidate(pl profileLib) string {
	if path := os.Getenv(pl.env); path != "" {
		return path
	}
	ext := "so"
	if runtime.GOOS == "darwin" {
		ext = "dylib"
	}
	_, file, _, _ := runtime.Caller(0)
	root := filepath.Join(filepath.Dir(file), "..", "..", "..", "..")
	return filepath.Join(root, "lib", runtime.GOOS+"_"+runtime.GOARCH, pl.name+"."+ext)
}
