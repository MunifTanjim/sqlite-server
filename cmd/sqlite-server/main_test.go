package main

import (
	"io"
	"os"
	"strings"
	"testing"
)

func TestVersionCommand(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stdout
	os.Stdout = w
	t.Cleanup(func() { os.Stdout = old })
	runErr := run([]string{"version"})
	os.Stdout = old
	w.Close()
	out, _ := io.ReadAll(r)
	if runErr != nil {
		t.Fatal(runErr)
	}
	if string(out) != "sqlite-server dev\n" {
		t.Fatalf("output = %q", out)
	}
}

func TestRecoverRejectsUnknownLogFormat(t *testing.T) {
	dir := t.TempDir()
	err := run([]string{"recover", "--node-id", "n1", "--backup-url", "file://" + dir, "--data-dir", dir + "/data", "--engine-lib", dir + "/missing", "--log-format", "xml"})
	if err == nil || !strings.Contains(err.Error(), "log-format") {
		t.Fatalf("err = %v, want a log-format error", err)
	}
}

func TestTokenKeyDoesNotOverwrite(t *testing.T) {
	path := t.TempDir() + "/token-key.pem"
	if err := run([]string{"token-key", "--key-file", path}); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"token-key", "--key-file", path}); err == nil {
		t.Fatal("token-key overwrote an existing key")
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Fatal("existing key changed")
	}
}
