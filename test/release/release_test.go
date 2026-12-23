//go:build release

// Package release tests the tarball built by scripts/release.sh.
package release

import (
	"archive/tar"
	"compress/gzip"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
)

func run(t *testing.T, dir string, name string, args ...string) string {
	t.Helper()
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	out, err := cmd.Output()
	if err != nil {
		var stderr []byte
		if ee, ok := err.(*exec.ExitError); ok {
			stderr = ee.Stderr
		}
		t.Fatalf("%s %v: %v\n%s", name, args, err, stderr)
	}
	return string(out)
}

func untar(t *testing.T, tarball, dest string) {
	t.Helper()
	f, err := os.Open(tarball)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	tr := tar.NewReader(gz)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		target := filepath.Join(dest, h.Name)
		if !strings.HasPrefix(target, dest+string(filepath.Separator)) {
			t.Fatalf("tar entry %q escapes the destination", h.Name)
		}
		switch h.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, 0o755); err != nil {
				t.Fatal(err)
			}
		case tar.TypeReg:
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				t.Fatal(err)
			}
			out, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY, os.FileMode(h.Mode)&0o777)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := io.Copy(out, tr); err != nil {
				t.Fatal(err)
			}
			out.Close()
		}
	}
}

func TestReleaseTarball(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	arch := runtime.GOARCH
	lib := filepath.Join(root, "lib", "linux_"+arch, "libsqlite_server_sqlite3.so")
	if _, err := os.Stat(lib); err != nil {
		if os.Getenv("REQUIRE_ENGINE_LIB") == "1" {
			t.Fatalf("engine library missing: %v", err)
		}
		t.Skipf("engine library missing: %v", err)
	}

	dist := t.TempDir()
	cmd := exec.Command(filepath.Join(root, "scripts", "release.sh"))
	cmd.Dir = root
	cmd.Env = append(os.Environ(), "DIST="+dist)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("release.sh: %v\n%s", err, out)
	}

	version := strings.TrimSpace(run(t, root, "git", "describe", "--tags", "--always", "--dirty"))
	tarball := filepath.Join(dist, "sqlite-server-"+version+"-linux-"+arch+".tar.gz")
	extract := t.TempDir()
	untar(t, tarball, extract)
	top := filepath.Join(extract, "sqlite-server-"+version)

	for _, p := range []string{
		"bin/sqlite-server",
		"lib/linux_" + arch + "/libsqlite_server_sqlite3.so",
		"LICENSE",
		"THIRD_PARTY_LICENSES",
	} {
		if _, err := os.Stat(filepath.Join(top, p)); err != nil {
			t.Errorf("missing %s: %v", p, err)
		}
	}

	if got := strings.TrimSpace(run(t, t.TempDir(), filepath.Join(top, "bin", "sqlite-server"), "version")); got != "sqlite-server "+version {
		t.Errorf("version output %q, want %q", got, "sqlite-server "+version)
	}

	notices, err := os.ReadFile(filepath.Join(top, "THIRD_PARTY_LICENSES"))
	if err != nil {
		t.Fatal(err)
	}
	text := string(notices)
	want := []string{"May you do good and not evil."}
	for _, f := range []string{"LICENSE", "LICENSE-libsql"} {
		b, err := os.ReadFile(filepath.Join(root, "third_party", "sqlite-row-counts", f))
		if err != nil {
			t.Fatal(err)
		}
		want = append(want, strings.TrimSpace(string(b)))
	}
	for _, w := range want {
		if !strings.Contains(text, w) {
			head := w
			if len(head) > 60 {
				head = head[:60]
			}
			t.Errorf("THIRD_PARTY_LICENSES lacks %q...", head)
		}
	}

	mainModule := strings.TrimSpace(run(t, root, "go", "list", "-m"))
	deps := run(t, root, "go", "list", "-deps", "-f", "{{with .Module}}{{.Path}}{{end}}", "./cmd/sqlite-server")
	seen := map[string]bool{}
	for _, m := range strings.Fields(deps) {
		if m != mainModule {
			seen[m] = true
		}
	}
	var mods []string
	for m := range seen {
		mods = append(mods, m)
	}
	sort.Strings(mods)
	if len(mods) == 0 {
		t.Fatal("no third-party modules found")
	}
	for _, m := range mods {
		if !strings.Contains(text, "\n"+m+" ") {
			t.Errorf("THIRD_PARTY_LICENSES has no section for %s", m)
		}
	}
}
