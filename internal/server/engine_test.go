package server

import (
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/config"
	"github.com/MunifTanjim/sqlite-server/internal/engine/enginetest"
)

const libc = "/usr/lib/x86_64-linux-gnu/libc.so.6"

func engineCfg(t *testing.T, engine, lib string) config.Config {
	t.Helper()
	dir := t.TempDir()
	return config.Config{
		Listen:           "127.0.0.1:0",
		AdminListen:      "127.0.0.1:0",
		DataDir:          dir,
		AdminToken:       strings.Repeat("a", 32),
		KeyFile:          filepath.Join(dir, "token-key.pem"),
		IdleTimeout:      time.Minute,
		StreamTimeout:    time.Minute,
		ShutdownTimeout:  time.Second,
		MaxRequestBytes:  10 << 20,
		MaxResponseBytes: 10 << 20,
		Engine:           engine,
		EngineLib:        lib,
	}
}

func TestEngineLibMissing(t *testing.T) {
	dir := t.TempDir()
	missing := filepath.Join(dir, "nope.so")
	text := filepath.Join(dir, "text.so")
	if err := os.WriteFile(text, []byte("not a library"), 0o600); err != nil {
		t.Fatal(err)
	}
	paths := map[string]string{"missing": missing, "text": text}
	if runtime.GOOS == "linux" && runtime.GOARCH == "amd64" {
		if _, err := os.Stat(libc); err == nil {
			cp := filepath.Join(dir, "libnosyms.so")
			src, err := os.Open(libc)
			if err != nil {
				t.Fatal(err)
			}
			defer src.Close()
			dst, err := os.Create(cp)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := io.Copy(dst, src); err != nil {
				t.Fatal(err)
			}
			if err := dst.Close(); err != nil {
				t.Fatal(err)
			}
			paths["libc"] = cp
		}
	}
	if _, ok := paths["libc"]; !ok {
		t.Logf("skipping the libc case: %s not usable here", libc)
	}
	for name, p := range paths {
		t.Run(name, func(t *testing.T) {
			s, err := New(engineCfg(t, "sqlite", p))
			if err == nil {
				s.closeResources()
				t.Fatal("want error")
			}
			if !strings.Contains(err.Error(), p) || !strings.Contains(err.Error(), `(build it with "make engine")`) {
				t.Errorf("err = %v, want path and make engine hint", err)
			}
		})
	}
}

// stockSQLitePaths lists common locations of a stock (non-Turso) libsqlite3.
var stockSQLitePaths = []string{
	"/usr/lib/x86_64-linux-gnu/libsqlite3.so.0",
	"/usr/lib/aarch64-linux-gnu/libsqlite3.so.0",
	"/usr/lib64/libsqlite3.so.0",
	"/usr/lib/libsqlite3.so.0",
	"/lib/x86_64-linux-gnu/libsqlite3.so.0",
	"/home/linuxbrew/.linuxbrew/lib/libsqlite3.so.0",
	"/usr/lib/libsqlite3.dylib",
	"/opt/homebrew/opt/sqlite/lib/libsqlite3.dylib",
}

func TestEngineLibMissingTurso(t *testing.T) {
	p := filepath.Join(t.TempDir(), "nope.so")
	s, err := New(engineCfg(t, "turso", p))
	if err == nil {
		s.closeResources()
		t.Fatal("want error")
	}
	if want := `server: load engine library ` + p; !strings.Contains(err.Error(), want) {
		t.Errorf("err = %v, want it to contain %q", err, want)
	}
	if want := `(build it with "ENGINE=turso make engine")`; !strings.Contains(err.Error(), want) {
		t.Errorf("err = %v, want it to contain %q", err, want)
	}
}

// The sqlite profile must refuse the Turso library rather than crash on the
// first open.
func TestEngineSQLiteRejectsTursoLib(t *testing.T) {
	p := enginetest.LibPath(t, "turso")
	s, err := New(engineCfg(t, "sqlite", p))
	if err == nil {
		s.closeResources()
		t.Fatal("want error")
	}
	if !strings.Contains(err.Error(), p) || !strings.Contains(err.Error(), `(build it with "make engine")`) {
		t.Errorf("err = %v, want path and make engine hint", err)
	}
}

func TestEngineLibStockSQLite(t *testing.T) {
	var p string
	for _, c := range stockSQLitePaths {
		if _, err := os.Stat(c); err == nil {
			p = c
			break
		}
	}
	if p == "" {
		t.Skip("no system libsqlite3 found")
	}
	s, err := New(engineCfg(t, "sqlite", p))
	if err == nil {
		s.closeResources()
		t.Fatal("want error")
	}
	for _, want := range []string{p, "make engine"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("err = %v, want it to contain %q", err, want)
		}
	}
}

func TestUnknownEngine(t *testing.T) {
	if s, err := New(engineCfg(t, "capi", "")); err == nil {
		s.closeResources()
		t.Fatal("want error")
	}
}

func TestEngineTurso(t *testing.T) {
	s, err := New(engineCfg(t, "turso", enginetest.LibPath(t, "turso")))
	if err != nil {
		t.Fatal(err)
	}
	s.closeResources()
}
