package enginetest

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// LibPath returns the path of the turso_sqlite3 library for tests:
// $SQLITE_SERVER_ENGINE_LIB, else <module root>/lib/<goos>_<goarch>/. A
// missing library skips the test, or fails it when REQUIRE_ENGINE_LIB=1.
func LibPath(t testing.TB) string {
	t.Helper()
	path := libCandidate()
	if _, err := os.Stat(path); err != nil {
		if os.Getenv("REQUIRE_ENGINE_LIB") == "1" {
			t.Fatalf("engine library missing: %v", err)
		}
		t.Skipf("engine library missing: %v", err)
	}
	return path
}

// FindLib returns the path of the library for the same lookup as LibPath, or
// "" when it does not exist.
func FindLib() string {
	path := libCandidate()
	if _, err := os.Stat(path); err != nil {
		return ""
	}
	return path
}

func libCandidate() string {
	if path := os.Getenv("SQLITE_SERVER_ENGINE_LIB"); path != "" {
		return path
	}
	ext := "so"
	if runtime.GOOS == "darwin" {
		ext = "dylib"
	}
	_, file, _, _ := runtime.Caller(0)
	root := filepath.Join(filepath.Dir(file), "..", "..", "..")
	return filepath.Join(root, "lib", runtime.GOOS+"_"+runtime.GOARCH, "libturso_sqlite3."+ext)
}
