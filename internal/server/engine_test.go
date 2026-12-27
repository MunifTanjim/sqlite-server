package server

import (
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/config"
	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/engine/capi"
	"github.com/MunifTanjim/sqlite-server/internal/engine/enginetest"
)

const libc = "/usr/lib/x86_64-linux-gnu/libc.so.6"

func engineCfg(t *testing.T, engine, lib string) config.Config {
	t.Helper()
	dir := t.TempDir()
	keyFile := filepath.Join(dir, "token-key.pem")
	writeTestKey(t, keyFile)
	return config.Config{
		Listen:           "127.0.0.1:0",
		AdminListen:      "127.0.0.1:0",
		DataDir:          dir,
		AdminToken:       strings.Repeat("a", 32),
		KeyFile:          keyFile,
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
	// The loader's message differs by OS (macOS wraps the path in dlopen(...)).
	for _, want := range []string{`server: load engine library `, p} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("err = %v, want it to contain %q", err, want)
		}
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

func TestEngineTempDirMissing(t *testing.T) {
	cfg := engineCfg(t, "sqlite", "")
	cfg.EngineTempDir = filepath.Join(t.TempDir(), "nope")
	_, err := New(cfg)
	if err == nil || !strings.Contains(err.Error(), "--engine-temp-dir") {
		t.Fatalf("err = %v, want error naming --engine-temp-dir", err)
	}
}

func TestEngineTempDirNotADirectory(t *testing.T) {
	cfg := engineCfg(t, "sqlite", "")
	f := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(f, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	cfg.EngineTempDir = f
	if _, err := New(cfg); err == nil || !strings.Contains(err.Error(), "--engine-temp-dir") {
		t.Fatalf("err = %v, want error naming --engine-temp-dir", err)
	}
}

func TestEngineTempDirNotWritable(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	dir := filepath.Join(t.TempDir(), "ro")
	if err := os.Mkdir(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	cfg := engineCfg(t, "sqlite", "")
	cfg.EngineTempDir = dir
	if _, err := New(cfg); err == nil || !strings.Contains(err.Error(), "--engine-temp-dir") {
		t.Fatalf("err = %v, want error naming --engine-temp-dir", err)
	}
}

const tempDirQuery = `SELECT count(DISTINCT x) FROM (WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM r LIMIT 300000) SELECT randomblob(1000) AS x FROM r)`

type discardSink struct{}

func (discardSink) Begin([]engine.Col) error { return nil }
func (discardSink) Row([]engine.Value) error { return nil }

// TestEngineTempDirApplied checks that prepareEngineTempDir reaches the
// library's libc environment. The library reads it at its first open, so the
// check runs in a child process that sets it itself.
func TestEngineTempDirApplied(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("needs /proc")
	}
	for _, profile := range []string{"sqlite", "turso"} {
		t.Run(profile, func(t *testing.T) {
			if dir := os.Getenv("TEMPDIR_CHILD_DIR"); dir != "" {
				tempDirApplied(t, dir, os.Getenv("TEMPDIR_CHILD_PROFILE"))
				return
			}
			if enginetest.FindLib(profile) == "" {
				t.Skipf("%s library missing", profile)
			}
			dir := t.TempDir()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run", "^TestEngineTempDirApplied$/^"+profile+"$", "-test.v")
			cmd.Env = append(cleanEnv(), "TEMPDIR_CHILD_DIR="+dir, "TEMPDIR_CHILD_PROFILE="+profile)
			cmd.WaitDelay = 5 * time.Second
			out, err := cmd.CombinedOutput()
			t.Logf("child output:\n%s", out)
			if err != nil {
				t.Fatalf("child: %v", err)
			}
		})
	}
}

// cleanEnv is the environment without variables that would redirect temp
// files by themselves.
func cleanEnv() []string {
	var env []string
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "SQLITE_TMPDIR=") && !strings.HasPrefix(kv, "TMPDIR=") {
			env = append(env, kv)
		}
	}
	return env
}

func tempDirApplied(t *testing.T, dir, profile string) {
	if err := prepareEngineTempDir(dir, profile); err != nil {
		t.Fatal(err)
	}
	p := capi.Profile(profile)
	lib, err := capi.Load(enginetest.LibPath(t, profile), p)
	if err != nil {
		t.Fatal(err)
	}
	db, err := capi.New(lib).Open(filepath.Join(dir, "d.db"), engine.OpenOptions{MaxPageCount: 50})
	if err != nil {
		t.Fatal(err)
	}
	c, err := db.Connect()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := c.Execute(ctx, engine.Stmt{SQL: tempDirQuery, WantRows: true}, discardSink{})
		done <- err
	}()
	for {
		select {
		case err := <-done:
			t.Fatalf("statement ended (err = %v) without a temp file under %s", err, dir)
		case <-time.After(5 * time.Millisecond):
		}
		fds, _ := os.ReadDir("/proc/self/fd")
		for _, fd := range fds {
			target, err := os.Readlink("/proc/self/fd/" + fd.Name())
			if err == nil && strings.HasPrefix(target, dir+"/") && !strings.Contains(target, "d.db") {
				t.Logf("temp file: %s", target)
				cancel()
				<-done
				return
			}
		}
	}
}
