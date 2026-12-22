package meta

import (
	"sync"

	"github.com/MunifTanjim/sqlite-server/internal/lru"
)

const cacheSize = 10000

// beforeCacheFill is called after a cache miss was read and before the row is
// cached. Tests set it; it is nil in production.
var beforeCacheFill func()

// rowCache caches rows by key. A writer calls remove after its change is
// committed, which also rejects fills whose query began before the removal.
type rowCache[V any] struct {
	c   *lru.Cache[string, V]
	mu  sync.Mutex
	gen uint64
}

func newRowCache[V any](size int) rowCache[V] {
	return rowCache[V]{c: lru.New[string, V](size)}
}

func (r *rowCache[V]) get(k string) (V, bool) { return r.c.Get(k) }

// begin returns the generation to read before querying and pass to fill.
func (r *rowCache[V]) begin() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.gen
}

// fill caches v unless a remove happened since begin returned gen.
func (r *rowCache[V]) fill(k string, v V, gen uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if gen == r.gen {
		r.c.Add(k, v)
	}
}

func (r *rowCache[V]) remove(keys ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gen++
	for _, k := range keys {
		r.c.Remove(k)
	}
}
