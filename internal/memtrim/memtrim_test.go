package memtrim

import (
	"context"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/ebitengine/purego"
)

func TestTrimOnlyAfterNotify(t *testing.T) {
	var calls atomic.Int32
	tr := newTrimmer(10*time.Millisecond, func() { calls.Add(1) })
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); tr.Run(ctx) }()

	time.Sleep(50 * time.Millisecond)
	if n := calls.Load(); n != 0 {
		t.Fatalf("trims without Notify = %d, want 0", n)
	}
	tr.Notify()
	tr.Notify()
	tr.Notify()
	deadline := time.Now().Add(2 * time.Second)
	for calls.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)
	if n := calls.Load(); n != 1 {
		t.Fatalf("trims after three Notify calls = %d, want 1", n)
	}
	cancel()
	<-done
}

func TestNilTrimIsNoop(t *testing.T) {
	tr := newTrimmer(time.Millisecond, nil)
	tr.Notify()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	tr.Run(ctx)
	var nilTr *Trimmer
	nilTr.Notify()
}

func rssAnonKB(t *testing.T) int {
	t.Helper()
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		t.Skip("no /proc/self/status")
	}
	for _, l := range strings.Split(string(b), "\n") {
		if f := strings.Fields(l); len(f) >= 2 && f[0] == "RssAnon:" {
			n, _ := strconv.Atoi(f[1])
			return n
		}
	}
	t.Skip("no RssAnon")
	return 0
}

// Memory malloc'd and freed on other threads stays resident until the trim.
func TestTrimReturnsFreedMemory(t *testing.T) {
	tr := New(time.Hour)
	if tr.trim == nil {
		t.Skip("malloc_trim not available")
	}
	libc, err := purego.Dlopen("libc.so.6", purego.RTLD_NOW|purego.RTLD_GLOBAL)
	if err != nil {
		t.Skip(err)
	}
	var malloc func(uintptr) uintptr
	var free func(uintptr)
	purego.RegisterLibFunc(&malloc, libc, "malloc")
	purego.RegisterLibFunc(&free, libc, "free")

	const threads, blocks, size = 8, 8192, 4096 // 256 MiB in total
	start := make(chan struct{})
	var allocated, freed sync.WaitGroup
	allocated.Add(threads)
	freed.Add(threads)
	pins := make([]uintptr, threads)
	for i := range threads {
		go func() {
			runtime.LockOSThread()
			defer runtime.UnlockOSThread()
			<-start
			ps := make([]uintptr, blocks)
			for j := range ps {
				ps[j] = malloc(size)
				b := unsafe.Slice((*byte)(unsafe.Pointer(ps[j])), size)
				for k := 0; k < size; k += 512 {
					b[k] = 1
				}
			}
			// A live block above the freed ones stops free from shrinking
			// the arena's top, as a still-open database would.
			pins[i] = malloc(64)
			allocated.Done()
			for _, p := range ps {
				free(p)
			}
			freed.Done()
		}()
	}
	before := rssAnonKB(t)
	close(start)
	allocated.Wait()
	freed.Wait()
	held := rssAnonKB(t) - before
	if held < 128<<10 {
		t.Skipf("freed memory already returned without a trim (held %d KiB)", held)
	}
	tr.trim()
	after := rssAnonKB(t) - before
	for _, p := range pins {
		free(p)
	}
	t.Logf("held %d KiB, after trim %d KiB", held, after)
	if after > held/2 {
		t.Fatalf("resident after trim = %d KiB of %d KiB held, want under half", after, held)
	}
}
