// Package memtrim returns memory freed by the engine to the OS.
//
// The engine allocates through the C allocator from many OS threads. glibc
// spreads those allocations over many arenas and gives memory back only from
// the top of each, so after databases close the process keeps its peak size.
// malloc_trim releases the free pages of every arena.
package memtrim

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/ebitengine/purego"
)

// Trimmer calls malloc_trim at most once per interval, and only after Notify.
// Without glibc's malloc_trim it does nothing.
type Trimmer struct {
	interval time.Duration
	trim     func()
	pending  atomic.Bool
}

// New resolves malloc_trim from the C library.
func New(interval time.Duration) *Trimmer {
	var trim func()
	if h, err := purego.Dlopen("libc.so.6", purego.RTLD_NOW|purego.RTLD_GLOBAL); err == nil {
		if _, err := purego.Dlsym(h, "malloc_trim"); err == nil {
			var mallocTrim func(uintptr) int32
			purego.RegisterLibFunc(&mallocTrim, h, "malloc_trim")
			trim = func() { mallocTrim(0) }
		}
	}
	return newTrimmer(interval, trim)
}

func newTrimmer(interval time.Duration, trim func()) *Trimmer {
	return &Trimmer{interval: interval, trim: trim}
}

// Notify records that memory was freed. Safe on a nil Trimmer.
func (t *Trimmer) Notify() {
	if t != nil {
		t.pending.Store(true)
	}
}

// Pending reports whether a Notify is waiting for the next trim.
func (t *Trimmer) Pending() bool { return t.pending.Load() }

// Run trims on each tick after a Notify, until ctx is done.
func (t *Trimmer) Run(ctx context.Context) {
	if t.trim == nil {
		<-ctx.Done()
		return
	}
	tk := time.NewTicker(t.interval)
	defer tk.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tk.C:
			if t.pending.Swap(false) {
				t.trim()
			}
		}
	}
}
