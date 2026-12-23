package server

import (
	"context"
	"sync"
	"time"
)

// defaultSlotWait is how long a request waits for a database slot.
const defaultSlotWait = 5 * time.Second

// dbLimiter caps the requests in flight per key: a database id, or a tenant
// key for the per-tenant cap. The engine cannot interrupt a running
// statement, so this bounds how many goroutines and connections one database
// or tenant can tie up with long statements.
type dbLimiter struct {
	max int
	mu  sync.Mutex
	dbs map[string]*dbSlots
}

type dbSlots struct {
	sem  chan struct{}
	refs int // holders and waiters
}

func newDBLimiter(max int) *dbLimiter {
	return &dbLimiter{max: max, dbs: map[string]*dbSlots{}}
}

// acquire waits up to wait, or until ctx is done, for a slot of key id.
// On success the returned func releases the slot; it is safe to call twice.
func (l *dbLimiter) acquire(ctx context.Context, id string, wait time.Duration) (func(), bool) {
	l.mu.Lock()
	d := l.dbs[id]
	if d == nil {
		d = &dbSlots{sem: make(chan struct{}, l.max)}
		l.dbs[id] = d
	}
	d.refs++
	l.mu.Unlock()

	select {
	case d.sem <- struct{}{}:
		return sync.OnceFunc(func() {
			<-d.sem
			l.unref(id, d)
		}), true
	default:
	}
	t := time.NewTimer(wait)
	defer t.Stop()
	select {
	case d.sem <- struct{}{}:
		return sync.OnceFunc(func() {
			<-d.sem
			l.unref(id, d)
		}), true
	case <-t.C:
	case <-ctx.Done():
	}
	l.unref(id, d)
	return nil, false
}

func (l *dbLimiter) unref(id string, d *dbSlots) {
	l.mu.Lock()
	if d.refs--; d.refs == 0 {
		delete(l.dbs, id)
	}
	l.mu.Unlock()
}
