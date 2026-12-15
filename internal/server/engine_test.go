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
			s, err := New(engineCfg(t, "capi", p))
			if err == nil {
				s.closeResources()
				t.Fatal("want error")
			}
			if !strings.Contains(err.Error(), p) || !strings.Contains(err.Error(), "make engine") {
				t.Errorf("err = %v, want path and make engine hint", err)
			}
		})
	}
}

func TestUnknownEngine(t *testing.T) {
	if s, err := New(engineCfg(t, "sqlite", "")); err == nil {
		s.closeResources()
		t.Fatal("want error")
	}
}

func TestEngineTurso(t *testing.T) {
	s, err := New(engineCfg(t, "turso", "/nonexistent"))
	if err != nil {
		t.Fatal(err)
	}
	s.closeResources()
}
