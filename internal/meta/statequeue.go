package meta

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"
)

// ErrClosed is returned by backup-state saves once Close has begun.
var ErrClosed = errors.New("meta: store closed")

// maxStateBatch is the most saves one transaction writes.
const maxStateBatch = 256

// putStateHook, when set by tests, runs for each state inside the batch
// transaction before its upsert (not before a delete); an error fails that
// state.
var putStateHook func(BackupState) error

type stateItem struct {
	b    BackupState
	seq  uint64
	done chan error // buffered; receives the result once
	// promote, once closed, moves the item from the routine lane to the
	// urgent one if it is still queued.
	promote <-chan struct{}
	// del deletes the state of b.DatabaseID instead of writing b.
	del bool

	// Guarded by stateQueue.mu.
	taken, cancelled bool

	delivered bool // touched only by the worker
}

// stateQueue writes backup states on the writer connection in shared
// transactions, urgent saves first.
type stateQueue struct {
	w *sql.DB

	mu              sync.Mutex
	urgent, routine []*stateItem
	seq             uint64
	closed          bool
	// inflight is the batch being written.
	inflight []*stateItem
	// progress is closed and replaced after each batch is written.
	progress chan struct{}

	wake    chan struct{} // buffered 1
	stopped chan struct{}

	stateTxns atomic.Int64 // committed transactions, for tests
}

func newStateQueue(w *sql.DB) *stateQueue {
	q := &stateQueue{w: w, wake: make(chan struct{}, 1), stopped: make(chan struct{}), progress: make(chan struct{})}
	go q.run()
	return q
}

// put queues b and waits until it is committed or fails, or ctx ends. When
// ctx ends before the worker takes b, b is not written.
func (q *stateQueue) put(ctx context.Context, b BackupState, urgent bool) error {
	return q.enqueue(ctx, &stateItem{b: b}, urgent)
}

// del queues a delete of id's state on the urgent lane and waits like put.
// Going through the queue orders it after any save for id the worker has
// already taken.
func (q *stateQueue) del(ctx context.Context, id string) error {
	return q.enqueue(ctx, &stateItem{b: BackupState{DatabaseID: id}, del: true}, true)
}

// putPromotable is a routine put that becomes urgent once promote is closed.
func (q *stateQueue) putPromotable(ctx context.Context, b BackupState, promote <-chan struct{}) error {
	return q.enqueue(ctx, &stateItem{b: b, promote: promote}, false)
}

func (q *stateQueue) enqueue(ctx context.Context, it *stateItem, urgent bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	it.done = make(chan error, 1)
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return ErrClosed
	}
	q.seq++
	it.seq = q.seq
	if urgent {
		q.urgent = append(q.urgent, it)
	} else {
		q.routine = append(q.routine, it)
	}
	q.mu.Unlock()
	q.signal()

	select {
	case err := <-it.done:
		return err
	case <-ctx.Done():
		q.mu.Lock()
		if !it.taken {
			it.cancelled = true
		}
		q.mu.Unlock()
		return ctx.Err()
	}
}

func (q *stateQueue) signal() {
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// close rejects new saves, waits for the worker to write the queued ones,
// and stops it.
func (q *stateQueue) close() {
	q.mu.Lock()
	q.closed = true
	q.mu.Unlock()
	q.signal()
	<-q.stopped
}

func (q *stateQueue) run() {
	defer close(q.stopped)
	for {
		batch := q.take()
		if batch == nil {
			return
		}
		q.write(batch)
		q.mu.Lock()
		q.inflight = nil
		close(q.progress)
		q.progress = make(chan struct{})
		q.mu.Unlock()
	}
}

// flush waits until every item queued or being written when it is called,
// other than cancelled queued ones, has been written or has failed, or ctx
// ends.
func (q *stateQueue) flush(ctx context.Context) error {
	q.mu.Lock()
	last := q.seq
	for q.pendingUpTo(last) {
		progress := q.progress
		q.mu.Unlock()
		select {
		case <-progress:
		case <-q.stopped:
		case <-ctx.Done():
			return ctx.Err()
		}
		q.mu.Lock()
	}
	q.mu.Unlock()
	return nil
}

// pendingUpTo reports whether an item with seq <= last is queued, and not
// cancelled, or being written.
func (q *stateQueue) pendingUpTo(last uint64) bool {
	for _, lane := range [][]*stateItem{q.inflight, q.urgent, q.routine} {
		for _, it := range lane {
			if it.seq <= last && (it.taken || !it.cancelled) {
				return true
			}
		}
	}
	return false
}

// take blocks until it can return a batch of uncancelled items: urgent items
// first, then the routine and urgent items with the same database ids, then
// other routine items up to maxStateBatch. It returns nil once the queue is closed
// and empty.
func (q *stateQueue) take() []*stateItem {
	q.mu.Lock()
	defer q.mu.Unlock()
	for {
		q.promoteClosed()
		var batch []*stateItem
		q.urgent = takeFrom(q.urgent, &batch)
		q.routine = takeSameIDs(q.routine, &batch)
		q.urgent = takeSameIDs(q.urgent, &batch)
		q.routine = takeFrom(q.routine, &batch)
		if len(batch) > 0 {
			q.inflight = batch
			return batch
		}
		if q.closed {
			return nil
		}
		q.mu.Unlock()
		<-q.wake
		q.mu.Lock()
	}
}

// promoteClosed moves the routine items whose promote channel is closed to
// the urgent lane. Both lanes stay in seq order.
func (q *stateQueue) promoteClosed() {
	var moved []*stateItem
	rest := q.routine[:0]
	for _, it := range q.routine {
		if it.promote != nil && isClosed(it.promote) {
			moved = append(moved, it)
			continue
		}
		rest = append(rest, it)
	}
	if len(moved) == 0 {
		return
	}
	clear(q.routine[len(rest):])
	q.routine = rest
	merged := make([]*stateItem, 0, len(q.urgent)+len(moved))
	u := q.urgent
	for len(u) > 0 && len(moved) > 0 {
		if u[0].seq < moved[0].seq {
			merged, u = append(merged, u[0]), u[1:]
		} else {
			merged, moved = append(merged, moved[0]), moved[1:]
		}
	}
	merged = append(merged, u...)
	q.urgent = append(merged, moved...)
}

func isClosed(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

// takeFrom moves items from the front of lane into batch until batch is full,
// dropping cancelled ones, and returns the rest of lane.
func takeFrom(lane []*stateItem, batch *[]*stateItem) []*stateItem {
	i := 0
	for ; i < len(lane) && len(*batch) < maxStateBatch; i++ {
		it := lane[i]
		lane[i] = nil
		if it.cancelled {
			continue
		}
		it.taken = true
		*batch = append(*batch, it)
	}
	rest := lane[i:]
	if len(rest) == 0 {
		return nil
	}
	return rest
}

// takeSameIDs moves the items of lane whose database id is already in batch
// into it, even past maxStateBatch, so that every queued save for an id is
// coalesced in one batch instead of an older one overwriting a newer one in
// a later batch. It returns the rest of lane.
func takeSameIDs(lane []*stateItem, batch *[]*stateItem) []*stateItem {
	if len(lane) == 0 || len(*batch) == 0 {
		return lane
	}
	ids := make(map[string]struct{}, len(*batch))
	for _, it := range *batch {
		ids[it.b.DatabaseID] = struct{}{}
	}
	rest := lane[:0]
	for _, it := range lane {
		if _, ok := ids[it.b.DatabaseID]; !ok {
			rest = append(rest, it)
			continue
		}
		if !it.cancelled {
			it.taken = true
			*batch = append(*batch, it)
		}
	}
	clear(lane[len(rest):])
	if len(rest) == 0 {
		return nil
	}
	return rest
}

// stateGroup is the state written for one database id and every caller
// waiting on it.
type stateGroup struct {
	b       BackupState
	del     bool
	seq     uint64
	callers []*stateItem
}

// write coalesces batch by database id, the last queued put or delete
// winning, and
// commits it in one transaction. If that fails it writes each id in its own
// transaction so one bad state does not fail the others. A panic fails
// every caller in batch not yet answered; the worker keeps running.
func (q *stateQueue) write(batch []*stateItem) {
	defer func() {
		p := recover()
		if p == nil {
			return
		}
		slog.Error("meta: backup-state write panicked", "panic", p, "stack", string(debug.Stack()))
		err := fmt.Errorf("meta: backup-state write panicked: %v", p)
		for _, it := range batch {
			if !it.delivered {
				it.delivered = true
				it.done <- err
			}
		}
	}()
	var groups []*stateGroup
	byID := make(map[string]*stateGroup, len(batch))
	for _, it := range batch {
		g := byID[it.b.DatabaseID]
		if g == nil {
			g = &stateGroup{}
			byID[it.b.DatabaseID] = g
			groups = append(groups, g)
		}
		if it.seq > g.seq {
			g.b, g.del, g.seq = it.b, it.del, it.seq
		}
		g.callers = append(g.callers, it)
	}
	err := q.commit(groups)
	if err == nil || len(groups) == 1 {
		for _, g := range groups {
			g.deliver(err)
		}
		return
	}
	for _, g := range groups {
		g.deliver(q.commit([]*stateGroup{g}))
	}
}

func (g *stateGroup) deliver(err error) {
	for _, it := range g.callers {
		it.delivered = true
		it.done <- err
	}
}

// commit writes groups in one transaction. It uses context.Background so
// that one caller's cancellation does not abort the others' writes.
func (q *stateQueue) commit(groups []*stateGroup) error {
	ctx := context.Background()
	tx, err := q.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, g := range groups {
		if g.del {
			if _, err := tx.ExecContext(ctx, `DELETE FROM backups WHERE database_id = ?`, g.b.DatabaseID); err != nil {
				return err
			}
			continue
		}
		if putStateHook != nil {
			if err := putStateHook(g.b); err != nil {
				return err
			}
		}
		if err := putBackupStateTx(ctx, tx, g.b); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	q.stateTxns.Add(1)
	return nil
}

// QueuedBackupStates returns the number of backup-state saves and deletes
// waiting to be written, not counting cancelled ones or the batch being
// written.
func (s *Store) QueuedBackupStates() int {
	q := s.states
	q.mu.Lock()
	defer q.mu.Unlock()
	n := 0
	for _, lane := range [][]*stateItem{q.urgent, q.routine} {
		for _, it := range lane {
			if !it.cancelled {
				n++
			}
		}
	}
	return n
}
