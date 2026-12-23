package capi

import (
	"sync"
	"sync/atomic"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/ebitengine/purego"
)

// progressInterval is the number of VM instructions between two calls of the
// progress handler.
const progressInterval = 100000

var (
	hooksOnce     sync.Once
	progressCB    uintptr
	callbackCount atomic.Int32

	hooks      sync.Map // uintptr -> *conn
	nextHookID atomic.Uintptr
)

// hookCallbacks returns the C callbacks shared by every connection. purego
// callbacks are limited in number per process and never freed, so they are
// created once; each connection is found through its user-data id.
func hookCallbacks() (progress uintptr) {
	hooksOnce.Do(func() {
		progressCB = purego.NewCallback(onProgress)
		callbackCount.Add(1)
	})
	return progressCB
}

// registerHooks returns the id that callbacks pass back to find c. The id,
// not a Go pointer, is given to C as user data.
func registerHooks(c *conn) uintptr {
	id := nextHookID.Add(1)
	hooks.Store(id, c)
	return id
}

func unregisterHooks(id uintptr) { hooks.Delete(id) }

func lookupHooks(id uintptr) *conn {
	v, ok := hooks.Load(id)
	if !ok {
		return nil
	}
	return v.(*conn)
}

// onProgress runs synchronously inside sqlite3_step (or sqlite3_prepare) on
// the goroutine that called it, so it may use the connection's statement
// state without locking. A non-zero result stops the statement with
// SQLITE_INTERRUPT. Only sqlite-profile connections register, so the
// counters are read as the patch's 64-bit halves.
func onProgress(ud uintptr) uintptr {
	c := lookupHooks(ud)
	if c == nil || c.cur == 0 {
		return 0
	}
	switch {
	case c.limits.Read > 0 && c.counter(c.cur, stmtStatusRowsRead, stmtStatusRowsReadHi) > c.limits.Read:
		c.quotaStop = engine.ReadQuotaMessage
	case c.limits.Written > 0 && c.counter(c.cur, stmtStatusRowsWritten, stmtStatusRowsWrittenHi) > c.limits.Written:
		c.quotaStop = engine.WriteQuotaMessage
	default:
		return 0
	}
	return 1
}
