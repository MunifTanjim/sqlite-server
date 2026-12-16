// Package metering counts rows read and written per database and month,
// flushes the counts to the metadata store and a sink, and checks quotas.
package metering

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

type Record struct {
	DatabaseID       string    `json:"database_id"`
	TenantID         string    `json:"tenant_id"`
	Month            string    `json:"month"`
	RowsReadDelta    uint64    `json:"rows_read_delta"` // since the previous flush
	RowsWrittenDelta uint64    `json:"rows_written_delta"`
	RowsRead         uint64    `json:"rows_read"` // month totals after this flush
	RowsWritten      uint64    `json:"rows_written"`
	Active           bool      `json:"active"`
	StorageBytes     int64     `json:"storage_bytes"`
	Time             time.Time `json:"time"`
}

type Sink interface {
	Publish(ctx context.Context, recs []Record) error
}

type Options struct {
	FlushInterval time.Duration // default 30s
	Now           func() time.Time
	Logger        *slog.Logger
}

type Status struct{ ReadBlocked, WriteBlocked bool }

// publishTimeout bounds the sink reads and publish of one flush; tests shorten it.
var publishTimeout = 10 * time.Second

// commitTimeout bounds the local usage commit of one flush.
const commitTimeout = 2 * time.Second

// store is the subset of *meta.Store the meter uses.
type store interface {
	GetDatabase(ctx context.Context, id string) (meta.Database, error)
	GetUsage(ctx context.Context, id, month string) (meta.Usage, error)
	ApplyUsage(ctx context.Context, deltas []meta.UsageDelta, now time.Time) error
}

type key struct{ db, month string }

type counts struct {
	read, written uint64
	active        bool
}

func (c *counts) add(o counts) {
	c.read += o.read
	c.written += o.written
	c.active = c.active || o.active
}

// entry is the cached quota state for one (db, month).
type entry struct {
	readQuota, writeQuota int64
	flushedRead           uint64 // quota_rows_read in the store
	flushedWritten        uint64 // quota_rows_written in the store
}

// Meter locking:
//   - flushMu serializes Flush, including the sink publish.
//   - commitMu covers the pending swap, the store commit and the cache update
//     in Flush, and the store reads in cache loads and Snapshot. While it is
//     held by a reader, no batch is in flight, so the store holds exactly the
//     counts that are not in pending.
//   - mu guards the maps and closed. It is never held across a store or sink call.
//
// Lock order: flushMu, commitMu, mu.
type Meter struct {
	st   store
	sink Sink
	opts Options

	flushMu  sync.Mutex
	commitMu sync.Mutex

	mu       sync.Mutex
	pending  map[key]counts
	inflight map[key]counts               // batch between swap and commit result
	cache    map[string]map[string]*entry // db -> month -> entry
	tenants  map[string]string
	gen      map[string]uint64 // bumped by Invalidate
	closed   bool
}

// New returns a meter backed by store. sink may be nil.
func New(store *meta.Store, sink Sink, o Options) *Meter {
	return newMeter(store, sink, o)
}

func newMeter(st store, sink Sink, o Options) *Meter {
	if o.FlushInterval <= 0 {
		o.FlushInterval = 30 * time.Second
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	return &Meter{
		st: st, sink: sink, opts: o,
		pending: map[key]counts{},
		cache:   map[string]map[string]*entry{},
		tenants: map[string]string{},
		gen:     map[string]uint64{},
	}
}

func (m *Meter) month() string { return m.opts.Now().UTC().Format("2006-01") }

func (m *Meter) Record(dbID string, rowsRead, rowsWritten uint64) {
	m.add(dbID, counts{read: rowsRead, written: rowsWritten})
}

func (m *Meter) MarkActive(dbID string) {
	m.add(dbID, counts{active: true})
}

// SetStorage marks the database pending for the current month so the next
// flush emits a record for it, even with no row counts. The record's
// StorageBytes comes from the store, so the caller stores the size first.
func (m *Meter) SetStorage(dbID string, _ int64) {
	m.add(dbID, counts{})
}

func (m *Meter) add(dbID string, d counts) {
	k := key{dbID, m.month()}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return
	}
	c := m.pending[k]
	c.add(d)
	m.pending[k] = c
}

// Status reports whether the database is over its read or write quota for the
// current month. Limits and flushed usage are loaded on first use per (db, month).
func (m *Meter) Status(ctx context.Context, dbID string) (Status, error) {
	k := key{dbID, m.month()}
	m.mu.Lock()
	if e := m.cache[k.db][k.month]; e != nil {
		st := m.statusLocked(k, e)
		m.mu.Unlock()
		return st, nil
	}
	m.mu.Unlock()
	return m.loadStatus(ctx, k)
}

func (m *Meter) loadStatus(ctx context.Context, k key) (Status, error) {
	m.commitMu.Lock()
	defer m.commitMu.Unlock()
	for {
		m.mu.Lock()
		if e := m.cache[k.db][k.month]; e != nil {
			st := m.statusLocked(k, e)
			m.mu.Unlock()
			return st, nil
		}
		g := m.gen[k.db]
		m.mu.Unlock()

		d, err := m.st.GetDatabase(ctx, k.db)
		if errors.Is(err, meta.ErrNotFound) {
			return Status{}, nil
		}
		if err != nil {
			return Status{}, err
		}
		u, err := m.st.GetUsage(ctx, k.db, k.month)
		if err != nil {
			return Status{}, err
		}

		m.mu.Lock()
		if m.gen[k.db] != g { // invalidated during the load; the read may be stale
			m.mu.Unlock()
			continue
		}
		e := &entry{
			readQuota: d.RowsReadQuota, writeQuota: d.RowsWrittenQuota,
			flushedRead: u.QuotaRowsRead, flushedWritten: u.QuotaRowsWritten,
		}
		// Only the current month is checked; drop entries for other months.
		m.cache[k.db] = map[string]*entry{k.month: e}
		m.tenants[k.db] = d.TenantID
		st := m.statusLocked(k, e)
		m.mu.Unlock()
		return st, nil
	}
}

func (m *Meter) statusLocked(k key, e *entry) Status {
	p, f := m.pending[k], m.inflight[k]
	r := e.flushedRead + p.read + f.read
	w := e.flushedWritten + p.written + f.written
	return Status{
		ReadBlocked:  e.readQuota > 0 && r >= uint64(e.readQuota),
		WriteBlocked: e.writeQuota > 0 && w >= uint64(e.writeQuota),
	}
}

// Invalidate drops cached limits and usage for the database; the next Status reloads.
func (m *Meter) Invalidate(dbID string) {
	m.mu.Lock()
	delete(m.cache, dbID)
	m.gen[dbID]++
	m.mu.Unlock()
}

// Snapshot returns the stored usage plus unflushed counts for (db, month).
func (m *Meter) Snapshot(ctx context.Context, dbID, month string) (meta.Usage, error) {
	m.commitMu.Lock()
	defer m.commitMu.Unlock()
	u, err := m.st.GetUsage(ctx, dbID, month)
	if err != nil {
		return meta.Usage{}, err
	}
	m.mu.Lock()
	p := m.pending[key{dbID, month}]
	m.mu.Unlock()
	u.RowsRead += p.read
	u.RowsWritten += p.written
	u.QuotaRowsRead += p.read
	u.QuotaRowsWritten += p.written
	u.Active = u.Active || p.active
	return u, nil
}

// Flush writes pending counts to the store and then publishes them to the sink.
// On a store error the counts are kept for the next flush. Sink errors are logged.
func (m *Meter) Flush(ctx context.Context) error {
	m.flushMu.Lock()
	defer m.flushMu.Unlock()

	deltas, err := m.commit(ctx)
	if err != nil || len(deltas) == 0 || m.sink == nil {
		return err
	}

	// The store has committed the batch. Cancelling ctx now (shutdown, an
	// admin client leaving) must not drop it from the sink, so the reads and
	// the publish ignore ctx's cancellation and are bounded by publishTimeout.
	// A deadline on ctx still applies: the caller's time budget is not
	// something to outlast.
	pctx, cancel := boundedCtx(ctx, publishTimeout)
	defer cancel()
	now := m.opts.Now().UTC()
	recs := make([]Record, 0, len(deltas))
	for _, d := range deltas {
		u, err := m.st.GetUsage(pctx, d.DatabaseID, d.Month)
		if err != nil {
			m.opts.Logger.Error("metering: read usage for sink", "db", d.DatabaseID, "month", d.Month, "err", err)
			continue
		}
		recs = append(recs, Record{
			DatabaseID: d.DatabaseID, TenantID: d.TenantID, Month: d.Month,
			RowsReadDelta: d.RowsRead, RowsWrittenDelta: d.RowsWritten,
			RowsRead: u.RowsRead, RowsWritten: u.RowsWritten,
			Active: u.Active, StorageBytes: u.StorageBytes, Time: now,
		})
	}
	if len(recs) == 0 {
		return nil
	}
	if err := m.sink.Publish(pctx, recs); err != nil {
		m.opts.Logger.Error("metering: publish usage", "records", len(recs), "err", err)
	}
	return nil
}

// boundedCtx returns a context that ignores ctx's cancellation, is bounded by
// timeout, and still honours ctx's deadline.
func boundedCtx(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	dl := time.Now().Add(timeout)
	if d, ok := ctx.Deadline(); ok && d.Before(dl) {
		dl = d
	}
	return context.WithDeadline(context.WithoutCancel(ctx), dl)
}

// commit swaps out pending, writes it to the store, and updates the cache.
// It returns the committed deltas.
func (m *Meter) commit(ctx context.Context) ([]meta.UsageDelta, error) {
	m.commitMu.Lock()
	defer m.commitMu.Unlock()

	m.mu.Lock()
	batch := m.pending
	if len(batch) == 0 {
		m.mu.Unlock()
		return nil, nil
	}
	m.pending = map[key]counts{}
	m.inflight = batch
	tenants := map[string]string{}
	var unknown []string
	for k := range batch {
		if t, ok := m.tenants[k.db]; ok {
			tenants[k.db] = t
		} else if _, seen := tenants[k.db]; !seen {
			tenants[k.db] = ""
			unknown = append(unknown, k.db)
		}
	}
	m.mu.Unlock()

	// The store is the local meta database. It must commit even when ctx has
	// expired (a hung object store can use up the shutdown deadline first),
	// so it ignores ctx and has its own bound.
	sctx, scancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
	defer scancel()
	found := map[string]string{}
	var err error
	for _, id := range unknown {
		var d meta.Database
		d, err = m.st.GetDatabase(sctx, id)
		if errors.Is(err, meta.ErrNotFound) {
			err = nil // deleted or never existed: empty tenant
			continue
		}
		if err != nil {
			break
		}
		tenants[id] = d.TenantID
		found[id] = d.TenantID
	}

	deltas := make([]meta.UsageDelta, 0, len(batch))
	if err == nil {
		for k, c := range batch {
			deltas = append(deltas, meta.UsageDelta{
				DatabaseID: k.db, TenantID: tenants[k.db], Month: k.month,
				RowsRead: c.read, RowsWritten: c.written, Active: c.active,
			})
		}
		slices.SortFunc(deltas, func(a, b meta.UsageDelta) int {
			return cmp.Or(cmp.Compare(a.DatabaseID, b.DatabaseID), cmp.Compare(a.Month, b.Month))
		})
		err = m.st.ApplyUsage(sctx, deltas, m.opts.Now())
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	m.inflight = nil
	if err != nil {
		for k, c := range batch {
			p := m.pending[k]
			p.add(c)
			m.pending[k] = p
		}
		return nil, err
	}
	for k, c := range batch {
		if e := m.cache[k.db][k.month]; e != nil {
			e.flushedRead += c.read
			e.flushedWritten += c.written
		}
	}
	for id, t := range found {
		m.tenants[id] = t
	}
	return deltas, nil
}

// Run flushes every FlushInterval until ctx is done. It does not flush on exit; Close does.
func (m *Meter) Run(ctx context.Context) {
	t := time.NewTicker(m.opts.FlushInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := m.Flush(ctx); err != nil {
				m.opts.Logger.Error("metering: flush", "err", err)
			}
		}
	}
}

// Close drops later Record and MarkActive calls and flushes. A second Close returns nil.
func (m *Meter) Close(ctx context.Context) error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	m.mu.Unlock()
	return m.Flush(ctx)
}
