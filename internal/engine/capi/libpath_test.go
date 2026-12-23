package capi

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// TestDefaultLibPathReleaseLayout runs a copy of the test binary from
// <root>/bin with the library at <root>/lib/<goos>_<goarch>/, and a working
// directory that holds no library.
func TestDefaultLibPathReleaseLayout(t *testing.T) {
	if os.Getenv("LIBPATH_CHILD") != "" {
		os.Stdout.WriteString("LIBPATH=" + DefaultLibPath(ProfileSQLite) + "\n")
		return
	}
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	platform := runtime.GOOS + "_" + runtime.GOARCH
	libDir := filepath.Join(root, "lib", platform)
	binDir := filepath.Join(root, "bin")
	for _, d := range []string{libDir, binDir, filepath.Join(root, "cwd")} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	lib := filepath.Join(libDir, ProfileSQLite.libName())
	if err := os.WriteFile(lib, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	exe := filepath.Join(binDir, "capi.test")
	data, err := os.ReadFile(os.Args[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(exe, data, 0o755); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(exe, "-test.run", "^TestDefaultLibPathReleaseLayout$")
	cmd.Dir = filepath.Join(root, "cwd")
	cmd.Env = append(os.Environ(), "LIBPATH_CHILD=1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("child: %v\n%s", err, out)
	}
	want := "LIBPATH=" + lib + "\n"
	if !strings.Contains(string(out), want) {
		t.Fatalf("child output %q does not contain %q", out, want)
	}
}
