package capi_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/engine/capi"
	"github.com/MunifTanjim/sqlite-server/internal/engine/enginetest"
)

const tempDirQuery = `SELECT count(DISTINCT x) FROM (WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM r LIMIT 300000) SELECT randomblob(1000) AS x FROM r)`

// TestEngineTempDirUsed checks that the engine spills to SQLITE_TMPDIR. The
// library reads the variable once, at its first open, so the check runs in a
// child process started with it set.
func TestEngineTempDirUsed(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("needs /proc")
	}
	const profile = "sqlite"
	if os.Getenv("TEMPDIR_CHILD") == "1" {
		tempDirChild(t, profile)
		return
	}
	if enginetest.FindLib(profile) == "" {
		t.Skipf("%s library missing", profile)
	}
	tmp := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run", "^TestEngineTempDirUsed$", "-test.v")
	cmd.Env = append(os.Environ(), "SQLITE_TMPDIR="+tmp, "TEMPDIR_CHILD=1")
	cmd.WaitDelay = 5 * time.Second
	out, err := cmd.CombinedOutput()
	t.Logf("child output:\n%s", out)
	if err != nil {
		t.Fatalf("child: %v", err)
	}
}

func tempDirChild(t *testing.T, profile string) {
	tmp := os.Getenv("SQLITE_TMPDIR")
	lib, err := capi.Load(enginetest.LibPath(t, profile), capi.Profile(profile))
	if err != nil {
		t.Fatal(err)
	}
	db, err := capi.New(lib).Open(filepath.Join(t.TempDir(), "d.db"), engine.OpenOptions{MaxPageCount: 50})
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
		_, err := c.Execute(ctx, engine.Stmt{SQL: tempDirQuery, WantRows: true}, &countSink{})
		done <- err
	}()
	for {
		select {
		case err := <-done:
			t.Fatalf("statement ended (err = %v) without a file under %s", err, tmp)
		case <-time.After(5 * time.Millisecond):
		}
		fds, _ := os.ReadDir("/proc/self/fd")
		for _, fd := range fds {
			target, err := os.Readlink(filepath.Join("/proc/self/fd", fd.Name()))
			if err == nil && strings.HasPrefix(target, tmp+"/") {
				t.Logf("temp file: %s", target)
				cancel()
				<-done
				return
			}
		}
	}
}
