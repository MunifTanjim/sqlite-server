// Package dbmanager opens databases lazily and closes them when idle.
package dbmanager

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

var (
	ErrClosed   = errors.New("database manager closed")
	ErrReleased = errors.New("database handle released")
	// ErrUnavailable is returned by Acquire while Exclusive holds the id.
	ErrUnavailable = errors.New("database temporarily unavailable")
)

const (
	defaultIdleTimeout = 60 * time.Second
	defaultMaxOpen     = 10000
	// connPoolSize is the most idle connections kept per open database.
	// total_changes() is cumulative per connection and is not reset on reuse.
	connPoolSize = 8
)

// closeConcurrency bounds the databases Close closes at once. A variable so
// tests can change it.
var closeConcurrency = 32

// poolIdleTimeout is how long an unreferenced database keeps its last idle
// connection. A variable so tests can shorten it.
var poolIdleTimeout = 5 * time.Second

type Options struct {
	// IdleTimeout is how long an unreferenced database stays open. Default 60s.
	IdleTimeout time.Duration
	// MaxOpen is a soft limit on open databases. When reached, the least
	// recently used unreferenced database is closed to make room. Referenced
	// databases are never closed, so the limit can be exceeded if all open
	// databases are in use. Default 10000.
	MaxOpen int
	// Prepare, if set, is called before each open, outside the manager
	// lock, with the opening Acquire's context; an error fails the opening
	// Acquire, and the Acquires waiting on it, without touching the files.
	// Exclusive holds the id closed, so a state Prepare reads that changes
	// only under Exclusive cannot change between the check and the open.
	Prepare func(ctx context.Context, id string) error
	// OnOpen, if set, is called once after each successful open, outside the
	// manager lock, before the opening Acquire returns. Other Acquires of the
	// same id wait for it.
	OnOpen func(id string, db engine.DB)
	// BeforeClose, if set, is called once for each database before its engine
	// handle closes, outside the manager lock. No Handle references the
	// database at that point. A new Acquire of the same id waits for it.
	BeforeClose func(id string, db engine.DB)
	// OnClose, if set, is called once for each database after its engine
	// handle closes. It runs outside the manager lock, so it may call
	// Manager methods. A new Acquire of the same id waits for it to return.
	OnClose func(id string)
	// CanIdleClose, if set, is asked before the janitor closes an expired
	// idle database; false defers the close to a later tick. It runs outside
	// the manager lock. Eviction at MaxOpen and Close do not consult it.
	CanIdleClose func(id string) bool
	// OnUse, if set, is called outside the manager lock when Acquire (not
	// AcquireInternal) opens a database, and after a database closes if
	// Acquire returned a handle to it since it opened. Internal opens and
	// closes alone do not call it.
	OnUse func(id string)
}

type entry struct {
	id       string
	db       engine.DB
	refs     int
	lastUsed time.Time
	removed  bool          // close as soon as refs reaches 0; not reusable
	closing  bool          // detached; engine close in progress or done
	elem     *list.Element // in Manager.idle iff ready and refs == 0 and not removed
	ready    chan struct{} // closed when the open attempt finishes
	err      error         // open error, valid after ready is closed
	closed   chan struct{} // closed after the entry's db has been closed
	// used is set when Acquire, not AcquireInternal, returns a handle to
	// this open of the database. Guarded by Manager.mu.
	used bool

	poolMu     sync.Mutex
	pool       []engine.Conn // idle connections, all in autocommit
	poolClosed bool          // set before the db closes; no more pooling
	// draining counts connections taken out of the pool to be closed and not
	// yet closed; finish waits for it before the db closes.
	draining sync.WaitGroup

	// trimTimer empties the pool once the entry has been unreferenced for
	// poolIdleTimeout. Guarded by Manager.mu.
	trimTimer *time.Timer

	// idleConns is the manager-wide count of pooled connections.
	idleConns *atomic.Int64
}

func (e *entry) takeIdle() engine.Conn {
	e.poolMu.Lock()
	defer e.poolMu.Unlock()
	n := len(e.pool)
	if n == 0 {
		return nil
	}
	c := e.pool[n-1]
	e.pool[n-1] = nil
	e.pool = e.pool[:n-1]
	e.idleConns.Add(-1)
	return c
}

// putIdle pools c and reports whether it did.
func (e *entry) putIdle(c engine.Conn) bool {
	e.poolMu.Lock()
	defer e.poolMu.Unlock()
	if e.poolClosed || len(e.pool) >= connPoolSize {
		return false
	}
	e.pool = append(e.pool, c)
	e.idleConns.Add(1)
	return true
}

// shrinkPool keeps at most one idle connection, releases its memory, and
// returns the rest for the caller to close. ReleaseMemory runs under poolMu so
// no Connect can take the connection while it runs.
func (e *entry) shrinkPool() []engine.Conn {
	e.poolMu.Lock()
	defer e.poolMu.Unlock()
	out := e.cutPoolLocked(min(1, len(e.pool)))
	if len(e.pool) == 1 {
		if r, ok := e.pool[0].(engine.MemoryReleaser); ok {
			r.ReleaseMemory()
		}
	}
	return out
}

// closePool stops pooling and returns every idle connection for the caller
// to close.
func (e *entry) closePool() []engine.Conn {
	e.poolMu.Lock()
	defer e.poolMu.Unlock()
	e.poolClosed = true
	return e.cutPoolLocked(0)
}

// cutPoolLocked removes the idle connections after the first n. The caller
// must pass them to closeConns.
func (e *entry) cutPoolLocked(n int) []engine.Conn {
	out := slices.Clone(e.pool[n:])
	clear(e.pool[n:])
	e.pool = e.pool[:n]
	e.idleConns.Add(-int64(len(out)))
	// Nothing is pooled after closePool, so no Add races finish's Wait.
	if len(out) > 0 {
		e.draining.Add(len(out))
	}
	return out
}

func (e *entry) closeConns(cs []engine.Conn) {
	for _, c := range cs {
		func() {
			defer e.draining.Done()
			if err := c.Close(); err != nil {
				slog.Error("close pooled connection", "id", e.id, "error", err)
			}
		}()
	}
}

// pooledConn is a connection from Handle.Connect. Close returns the
// underlying connection to its database's pool when it is in autocommit.
// After Close or Discard it behaves as a closed connection.
type pooledConn struct {
	conn engine.Conn // nil after Close or Discard
	e    *entry
}

func errConnClosed() error {
	return &engine.Error{Code: "SQLITE_MISUSE", Message: "connection is closed"}
}

func (c *pooledConn) Execute(ctx context.Context, s engine.Stmt, sink engine.RowSink) (engine.ExecResult, error) {
	if c.conn == nil {
		return engine.ExecResult{}, errConnClosed()
	}
	return c.conn.Execute(ctx, s, sink)
}

func (c *pooledConn) ExecuteSequence(ctx context.Context, sql string, check engine.SequenceCheck) (engine.ExecResult, error) {
	if c.conn == nil {
		return engine.ExecResult{}, errConnClosed()
	}
	return c.conn.ExecuteSequence(ctx, sql, check)
}

func (c *pooledConn) Describe(ctx context.Context, sql string) (engine.DescribeResult, error) {
	if c.conn == nil {
		return engine.DescribeResult{}, errConnClosed()
	}
	return c.conn.Describe(ctx, sql)
}

func (c *pooledConn) IsAutocommit() bool {
	return c.conn == nil || c.conn.IsAutocommit()
}

func (c *pooledConn) SetBusyTimeout(d time.Duration) {
	if c.conn != nil {
		c.conn.SetBusyTimeout(d)
	}
}

func (c *pooledConn) SetAccess(m engine.AccessMode) {
	if a, ok := c.conn.(engine.AccessSetter); ok {
		a.SetAccess(m)
	}
}

func (c *pooledConn) Close() error {
	conn := c.conn
	if conn == nil {
		return nil
	}
	c.conn = nil
	if conn.IsAutocommit() && resettable(conn) && c.e.putIdle(conn) {
		return nil
	}
	return conn.Close()
}

// resettable reports whether conn may be pooled: it has no reset step or its
// reset succeeded.
func resettable(conn engine.Conn) bool {
	r, ok := conn.(engine.Resetter)
	return !ok || r.ResetForReuse()
}

func (c *pooledConn) Discard() error {
	conn := c.conn
	if conn == nil {
		return nil
	}
	c.conn = nil
	return conn.Close()
}

// Manager holds open databases. All open/close decisions happen under mu, and
// a DB is closed only when no Handle references it, so engine.DB.Connect is
// never called on a closed DB.
type Manager struct {
	eng          engine.Engine
	dataDir      string
	idleTO       time.Duration
	maxOpen      int
	onClose      func(id string)
	onOpen       func(id string, db engine.DB)
	onUse        func(id string)
	prepare      func(ctx context.Context, id string) error
	beforeClose  func(id string, db engine.DB)
	canIdleClose func(id string) bool
	poolIdleTO   time.Duration

	mu      sync.Mutex
	entries map[string]*entry
	blocked map[string]bool // ids held by Exclusive; Acquire fails for them
	idle    *list.List      // unreferenced entries; front is most recently used
	closed  bool

	stop chan struct{}
	done chan struct{}

	opens, closes, evictions, connsOpened atomic.Uint64
	idleConns                             atomic.Int64
}

// Stats are the manager's counters since New, and its current sizes.
type Stats struct {
	Opens, Closes, Evictions, ConnsOpened uint64
	// Open is OpenCount; IdleConns is the pooled connections of all databases.
	Open, IdleConns int
}

func (m *Manager) Stats() Stats {
	s := m.Counters()
	s.Open = m.OpenCount()
	return s
}

// Counters is Stats without Open. It reads atomics only and takes no lock.
func (m *Manager) Counters() Stats {
	return Stats{
		Opens:       m.opens.Load(),
		Closes:      m.closes.Load(),
		Evictions:   m.evictions.Load(),
		ConnsOpened: m.connsOpened.Load(),
		IdleConns:   int(m.idleConns.Load()),
	}
}

func New(e engine.Engine, dataDir string, o Options) *Manager {
	if o.IdleTimeout <= 0 {
		o.IdleTimeout = defaultIdleTimeout
	}
	if o.MaxOpen <= 0 {
		o.MaxOpen = defaultMaxOpen
	}
	m := &Manager{
		eng:          e,
		dataDir:      dataDir,
		idleTO:       o.IdleTimeout,
		maxOpen:      o.MaxOpen,
		onClose:      o.OnClose,
		onOpen:       o.OnOpen,
		onUse:        o.OnUse,
		prepare:      o.Prepare,
		beforeClose:  o.BeforeClose,
		canIdleClose: o.CanIdleClose,
		poolIdleTO:   poolIdleTimeout,
		entries:      map[string]*entry{},
		blocked:      map[string]bool{},
		idle:         list.New(),
		stop:         make(chan struct{}),
		done:         make(chan struct{}),
	}
	go m.janitor()
	return m
}

// Handle is a reference to an open database. Release it when done.
type Handle struct {
	m *Manager
	e *entry

	mu       sync.RWMutex
	released bool
}

// Acquire returns a handle to database id, opening it if needed. If the
// database is already open, it is reused and opts is ignored (options derive
// from the same metadata record, so they are expected to match).
func (m *Manager) Acquire(ctx context.Context, id string, opts engine.OpenOptions) (*Handle, error) {
	return m.acquire(ctx, id, opts, false)
}

// AcquireInternal is Acquire for the server's own use of a database, as an
// offload's: it does not count as a use for OnUse.
func (m *Manager) AcquireInternal(ctx context.Context, id string, opts engine.OpenOptions) (*Handle, error) {
	return m.acquire(ctx, id, opts, true)
}

func (m *Manager) acquire(ctx context.Context, id string, opts engine.OpenOptions, internal bool) (*Handle, error) {
	if !meta.ValidID(id) {
		return nil, meta.ErrInvalidID
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		m.mu.Lock()
		if m.closed {
			m.mu.Unlock()
			return nil, ErrClosed
		}
		if m.blocked[id] {
			m.mu.Unlock()
			return nil, ErrUnavailable
		}
		e := m.entries[id]
		if e == nil {
			return m.openNew(ctx, id, opts, internal) // returns with mu released
		}
		if e.removed {
			closed := e.closed
			m.mu.Unlock()
			select {
			case <-closed:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		e.refs++
		if !internal {
			e.used = true
		}
		m.unlistIdle(e)
		ready := e.ready
		m.mu.Unlock()

		select {
		case <-ready:
		case <-ctx.Done():
			m.release(e)
			return nil, ctx.Err()
		}
		if e.err != nil {
			m.release(e)
			return nil, e.err
		}
		return &Handle{m: m, e: e}, nil
	}
}

// openNew is called with m.mu held and releases it.
func (m *Manager) openNew(ctx context.Context, id string, opts engine.OpenOptions, internal bool) (*Handle, error) {
	e := &entry{
		id:        id,
		used:      !internal,
		refs:      1,
		ready:     make(chan struct{}),
		closed:    make(chan struct{}),
		idleConns: &m.idleConns,
	}
	m.entries[id] = e
	evicted := m.evictLocked(len(m.entries) - m.maxOpen)
	m.mu.Unlock()
	m.finishAll(evicted)

	var db engine.DB
	var err error
	if m.prepare != nil {
		err = m.prepare(ctx, id)
	}
	if err == nil {
		db, err = m.open(id, opts)
	}
	if err == nil {
		m.opens.Add(1)
	}
	if err == nil && m.onOpen != nil {
		// Runs before ready is closed, so concurrent Acquires of this id and
		// the final release (hence BeforeClose) are ordered after it.
		m.onOpen(id, db)
	}

	m.mu.Lock()
	e.err = err
	e.db = db
	if err != nil {
		delete(m.entries, id)
		close(e.closed)
	}
	close(e.ready)
	m.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if !internal && m.onUse != nil {
		m.onUse(id)
	}
	return &Handle{m: m, e: e}, nil
}

// DBDir returns the directory that holds database id under dataDir.
func DBDir(dataDir, id string) string { return filepath.Join(dataDir, "dbs", id) }

func (m *Manager) open(id string, opts engine.OpenOptions) (engine.DB, error) {
	dir := DBDir(m.dataDir, id)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("create database directory: %w", err)
	}
	return m.eng.Open(filepath.Join(dir, "data.db"), opts)
}

// pendingClose is an entry detached for closing. The entry stays in the map
// (marked removed) until the engine close finishes, so no one reopens the
// same path meanwhile.
type pendingClose struct {
	e  *entry
	db engine.DB
}

// detachLocked marks an unreferenced, ready entry as closing. The caller must
// call finish on the result after releasing m.mu.
func (m *Manager) detachLocked(e *entry) pendingClose {
	m.unlistIdle(e)
	if e.trimTimer != nil {
		e.trimTimer.Stop()
	}
	e.removed = true
	e.closing = true
	db := e.db
	e.db = nil
	return pendingClose{e: e, db: db}
}

// finish closes the engine DB outside the lock, then forgets the entry.
func (m *Manager) finish(p pendingClose) {
	if p.db != nil {
		p.e.closeConns(p.e.closePool())
		p.e.draining.Wait()
		if m.beforeClose != nil {
			m.beforeClose(p.e.id, p.db)
		}
		if err := p.db.Close(); err != nil {
			slog.Error("close database", "id", p.e.id, "error", err)
		}
		m.closes.Add(1)
		if m.onClose != nil {
			m.onClose(p.e.id)
		}
		m.mu.Lock()
		used := p.e.used
		m.mu.Unlock()
		if used && m.onUse != nil {
			m.onUse(p.e.id)
		}
	}
	m.mu.Lock()
	if m.entries[p.e.id] == p.e {
		delete(m.entries, p.e.id)
	}
	m.mu.Unlock()
	close(p.e.closed)
}

func (m *Manager) finishAll(ps []pendingClose) {
	for _, p := range ps {
		m.finish(p)
	}
}

// finishParallel finishes ps with up to closeConcurrency at once, so slow
// BeforeClose hooks (final backup syncs) at shutdown overlap.
func (m *Manager) finishParallel(ps []pendingClose) {
	sem := make(chan struct{}, closeConcurrency)
	var wg sync.WaitGroup
	for _, p := range ps {
		sem <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			m.finish(p)
		}()
	}
	wg.Wait()
}

// evictLocked detaches up to n least recently used unreferenced databases.
func (m *Manager) evictLocked(n int) []pendingClose {
	var out []pendingClose
	for ; n > 0; n-- {
		back := m.idle.Back()
		if back == nil {
			break
		}
		out = append(out, m.detachLocked(back.Value.(*entry)))
	}
	m.evictions.Add(uint64(len(out)))
	return out
}

func (m *Manager) unlistIdle(e *entry) {
	if e.elem != nil {
		m.idle.Remove(e.elem)
		e.elem = nil
	}
}

func (m *Manager) release(e *entry) {
	m.mu.Lock()
	e.refs--
	if e.refs > 0 || e.err != nil || e.closing {
		m.mu.Unlock()
		return
	}
	select {
	case <-e.ready:
	default:
		// Another goroutine is still opening; it holds its own reference,
		// so refs cannot be 0 here.
		m.mu.Unlock()
		return
	}
	if e.removed {
		p := m.detachLocked(e)
		m.mu.Unlock()
		m.finish(p)
		return
	}
	e.lastUsed = time.Now()
	e.elem = m.idle.PushFront(e)
	if e.trimTimer == nil {
		e.trimTimer = time.AfterFunc(m.poolIdleTO, func() { m.trimPool(e) })
	} else {
		e.trimTimer.Reset(m.poolIdleTO)
	}
	m.mu.Unlock()
	e.closeConns(e.shrinkPool())
}

// trimPool closes every idle connection of e if it has stayed unreferenced
// for poolIdleTO. A firing that raced a later release or Acquire sees refs > 0
// or a recent lastUsed and does nothing.
func (m *Manager) trimPool(e *entry) {
	m.mu.Lock()
	if e.closing || e.removed || e.refs > 0 || time.Since(e.lastUsed) < m.poolIdleTO {
		m.mu.Unlock()
		return
	}
	// The connections are counted in draining before the entry can be
	// detached, so finish waits for them.
	e.poolMu.Lock()
	cs := e.cutPoolLocked(0)
	e.poolMu.Unlock()
	m.mu.Unlock()
	e.closeConns(cs)
}

// Connect opens a connection. It fails if the handle was released.
func (h *Handle) Connect() (engine.Conn, error) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.released {
		return nil, ErrReleased
	}
	if c := h.e.takeIdle(); c != nil {
		return &pooledConn{conn: c, e: h.e}, nil
	}
	c, err := h.e.db.Connect()
	if err != nil {
		return nil, err
	}
	h.m.connsOpened.Add(1)
	return &pooledConn{conn: c, e: h.e}, nil
}

// Release drops the handle's reference. It is safe to call more than once.
// Connections obtained from the handle must be closed before Release.
func (h *Handle) Release() {
	h.mu.Lock()
	if h.released {
		h.mu.Unlock()
		return
	}
	h.released = true
	h.mu.Unlock()
	h.m.release(h.e)
}

// Remove closes the database once its last handle is released; a later
// Acquire opens it again. It does not delete any files.
func (m *Manager) Remove(id string) error {
	if !meta.ValidID(id) {
		return meta.ErrInvalidID
	}
	m.mu.Lock()
	e := m.entries[id]
	if e == nil || e.closing {
		m.mu.Unlock()
		return nil
	}
	e.removed = true
	if e.refs > 0 {
		m.mu.Unlock()
		return nil
	}
	p := m.detachLocked(e)
	m.mu.Unlock()
	m.finish(p)
	return nil
}

// Exclusive closes database id, keeps it closed while fn runs, then lets it
// be opened again. Acquire of id returns ErrUnavailable until Exclusive
// returns. Exclusive waits for outstanding handles to be released and for the
// close (including BeforeClose and OnClose) to finish; if ctx ends first, it
// lifts the block and returns ctx.Err() without running fn. A concurrent
// Exclusive on the same id returns ErrUnavailable.
func (m *Manager) Exclusive(ctx context.Context, id string, fn func() error) error {
	return m.ExclusiveDraining(ctx, id, nil, fn)
}

// drainInterval is how often ExclusiveDraining repeats drain while waiting.
const drainInterval = 20 * time.Millisecond

// ExclusiveDraining is Exclusive that also calls drain once the id is blocked,
// and again every drainInterval until the database has closed. drain should
// end whatever keeps handles open (for example, client streams); a request
// that acquired its handle before the block can still create one after the
// first call.
func (m *Manager) ExclusiveDraining(ctx context.Context, id string, drain func(), fn func() error) error {
	if !meta.ValidID(id) {
		return meta.ErrInvalidID
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return ErrClosed
	}
	if m.blocked[id] {
		m.mu.Unlock()
		return ErrUnavailable
	}
	m.blocked[id] = true
	unblock := func() {
		m.mu.Lock()
		delete(m.blocked, id)
		m.mu.Unlock()
	}
	var closed chan struct{}
	var pending *pendingClose
	if e := m.entries[id]; e != nil {
		closed = e.closed
		if !e.closing {
			e.removed = true
			if e.refs == 0 {
				p := m.detachLocked(e)
				pending = &p
			}
		}
	}
	m.mu.Unlock()
	if pending != nil {
		m.finish(*pending)
	}
	if closed != nil {
		var tick <-chan time.Time
		if drain != nil {
			t := time.NewTicker(drainInterval)
			defer t.Stop()
			tick = t.C
			drain()
		}
	wait:
		for {
			select {
			case <-closed:
				break wait
			case <-ctx.Done():
				unblock()
				return ctx.Err()
			case <-tick:
				drain()
			}
		}
	}
	defer unblock()
	m.mu.Lock()
	closedMgr := m.closed
	m.mu.Unlock()
	if closedMgr {
		return ErrClosed
	}
	return fn()
}

// OpenCount returns the number of databases currently open or opening.
func (m *Manager) OpenCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, e := range m.entries {
		if !e.removed || e.db != nil {
			n++
		}
	}
	return n
}

// OpenIDs returns the ids of databases that are open and not marked for removal or closing.
func (m *Manager) OpenIDs() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	ids := make([]string, 0, len(m.entries))
	for id, e := range m.entries {
		if e.db != nil && !e.removed {
			ids = append(ids, id)
		}
	}
	return ids
}

// ClientOpen reports whether database id is open and Acquire (not
// AcquireInternal) returned a handle to it since it opened.
func (m *Manager) ClientOpen(id string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	e := m.entries[id]
	return e != nil && !e.removed && e.used
}

// Close stops the janitor and closes all unreferenced databases. Databases
// with outstanding handles close when their last handle is released.
func (m *Manager) Close() error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		<-m.done
		return nil
	}
	m.closed = true
	close(m.stop)
	var pending []pendingClose
	var inflight []chan struct{}
	for _, e := range m.entries {
		switch {
		case e.closing:
			inflight = append(inflight, e.closed)
		case e.refs == 0:
			pending = append(pending, m.detachLocked(e))
		default:
			e.removed = true
		}
	}
	m.mu.Unlock()
	m.finishParallel(pending)
	for _, c := range inflight {
		<-c
	}
	<-m.done
	return nil
}

func (m *Manager) janitor() {
	defer close(m.done)
	interval := m.idleTO / 4
	if interval < 5*time.Millisecond {
		interval = 5 * time.Millisecond
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-m.stop:
			return
		case now := <-t.C:
			m.closeExpired(now)
		}
	}
}

// closeExpired closes the idle databases unused for idleTO that canIdleClose
// approves. The ones it declines stay open and are asked again next tick.
func (m *Manager) closeExpired(now time.Time) {
	type candidate struct {
		e        *entry
		lastUsed time.Time
	}
	var cands []candidate
	m.mu.Lock()
	for el := m.idle.Back(); el != nil; el = el.Prev() {
		e := el.Value.(*entry)
		if now.Sub(e.lastUsed) < m.idleTO {
			break
		}
		cands = append(cands, candidate{e, e.lastUsed})
	}
	m.mu.Unlock()
	if len(cands) == 0 {
		return
	}
	approved := make([]bool, len(cands))
	for i, c := range cands {
		approved[i] = m.canIdleClose == nil || m.canIdleClose(c.e.id)
	}
	var pending []pendingClose
	m.mu.Lock()
	for i, c := range cands {
		e := c.e
		// The entry may have been used, evicted or closed while unlocked.
		if approved[i] && !e.removed && e.refs == 0 && e.elem != nil && e.lastUsed.Equal(c.lastUsed) {
			pending = append(pending, m.detachLocked(e))
		}
	}
	m.mu.Unlock()
	m.finishParallel(pending)
}
