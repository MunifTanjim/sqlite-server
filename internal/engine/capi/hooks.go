package capi

import (
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/policy"
	"github.com/ebitengine/purego"
)

// progressInterval is the number of VM instructions between two calls of the
// progress handler.
const progressInterval = 100000

var (
	hooksOnce     sync.Once
	progressCB    uintptr
	authorizerCB  uintptr
	callbackCount atomic.Int32

	hooks      sync.Map // uintptr -> *conn
	nextHookID atomic.Uintptr
)

// hookCallbacks returns the C callbacks shared by every connection. purego
// callbacks are limited in number per process and never freed, so they are
// created once; each connection is found through its user-data id.
func hookCallbacks() (progress, authorizer uintptr) {
	hooksOnce.Do(func() {
		progressCB = purego.NewCallback(onProgress)
		authorizerCB = purego.NewCallback(onAuthorize)
		callbackCount.Add(2)
	})
	return progressCB, authorizerCB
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

// sqlite3_set_authorizer action codes and results.
const (
	authOK                = 0
	authDeny              = 1
	authCreateTempIndex   = 3
	authCreateTempTable   = 4
	authCreateTempTrigger = 5
	authCreateTempView    = 6
	authPragma            = 19
	authRead              = 20
	authAttach            = 24
	authDetach            = 25
	authCreateVTable      = 29
	authDropVTable        = 30
	authFunction          = 31

	// maxAuthNameBytes bounds the names the authorizer reads. A longer name
	// matches no allowlist entry and is denied.
	maxAuthNameBytes = 256
)

const pragmaFuncPrefix = "pragma_"

// onAuthorize runs inside sqlite3_prepare (and the re-prepare in
// sqlite3_step) for every table, column and function reference, so it
// returns early for the actions it never denies and reads strings only when
// a decision needs them. It denies, in client access modes, what the SQL
// policy blocks.
func onAuthorize(ud uintptr, action int32, a1, a2, a3, a4 uintptr) int32 {
	switch action {
	case authRead:
		if !cStringHasPrefixFold(a1, pragmaFuncPrefix) {
			return authOK
		}
	case authFunction:
		if !cStringEqualFold(a2, "load_extension") {
			return authOK
		}
	case authCreateVTable, authDropVTable:
		// A virtual table in the temp schema has no CREATE_TEMP_* code; a3
		// is the schema name.
		if !cStringEqualFold(a3, "temp") {
			return authOK
		}
	case authCreateTempIndex, authCreateTempTable, authCreateTempTrigger, authCreateTempView,
		authAttach, authDetach, authPragma:
	default:
		return authOK
	}
	c := lookupHooks(ud)
	// c is nil only after Close unregistered the connection, when no client
	// statement can be prepared on it.
	if c == nil || c.access == engine.AccessServer {
		return authOK
	}
	switch action {
	case authRead:
		if policy.PragmaFuncAllowed(cStringPrefix(a1, maxAuthNameBytes)[len(pragmaFuncPrefix):]) {
			return authOK
		}
	case authPragma:
		if policy.PragmaAllowed(cStringPrefix(a1, maxAuthNameBytes), a2 != 0, c.access == engine.AccessReadOnly) {
			return authOK
		}
	}
	c.authDenied = true
	return authDeny
}

// cStringHasPrefixFold reports whether the NUL-terminated string at p starts
// with prefix, an ASCII lowercase string, ignoring ASCII case. It reads at
// most len(prefix) bytes. A NULL p is the empty string.
func cStringHasPrefixFold(p uintptr, prefix string) bool {
	if p == 0 {
		return prefix == ""
	}
	ptr := *(*unsafe.Pointer)(unsafe.Pointer(&p))
	for i := 0; i < len(prefix); i++ {
		b := *(*byte)(unsafe.Add(ptr, i))
		if 'A' <= b && b <= 'Z' {
			b += 'a' - 'A'
		}
		if b != prefix[i] {
			return false
		}
	}
	return true
}

// cStringEqualFold is cStringHasPrefixFold for the whole string.
func cStringEqualFold(p uintptr, s string) bool {
	if !cStringHasPrefixFold(p, s) {
		return false
	}
	if p == 0 {
		return true
	}
	return *(*byte)(unsafe.Add(*(*unsafe.Pointer)(unsafe.Pointer(&p)), len(s))) == 0
}
