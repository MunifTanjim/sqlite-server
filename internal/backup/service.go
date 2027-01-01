package backup

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

// Options configures a Service.
type Options struct {
	Store  Store
	Meta   *meta.Store
	Engine engine.Engine
	// DataDir holds databases at DataDir/dbs/<id>/data.db.
	DataDir string
	// NodeID names this node in the bucket: its marker (see
	// StartNodeMarker) is at NodeMarkerKey(NodeID). Without it there is no
	// marker and no background bucket probe.
	NodeID string
	// SyncInterval defaults to 1s, SnapshotInterval to 24h, Retention to 168h.
	SyncInterval, SnapshotInterval, Retention time.Duration
	// Now defaults to time.Now.
	Now func() time.Time
	// OnSync, if set, is called after each sync with its duration and
	// result; a routine sync cut short by Stop is not reported. Final syncs
	// are always reported, including ones whose deadline passed during Stop.
	OnSync func(d time.Duration, err error)
	// OnSnapshotFailure, if set, is called for each failed periodic
	// snapshot upload of a running replicator.
	OnSnapshotFailure func()
}

// Status is the backup status of one database.
type Status struct {
	Enabled, Replicating                    bool
	Chain                                   int64
	TXID                                    uint64
	LastSyncAt, LastSnapshotAt, LastErrorAt *time.Time
	LastError                               string
}

// Service runs one replicator per open database. Start and Stop are the
// database manager's OnOpen and BeforeClose hooks.
type Service struct {
	o Options

	mu   sync.Mutex
	reps map[string]*runner
	// dead holds the runners whose loop exited without Stop, until Stop or
	// a new Start for the id. Their databases are open without backups.
	dead     map[string]*runner
	deadline time.Time

	// raw is the store as given; o.Store wraps it in a fencedStore.
	raw Store
	// fenced holds the ids whose backups this node must not write; see Fence.
	// Guarded by fenceMu, its own lock so the per-statement check does not
	// contend with mu. fenceMu may be taken while holding mu, never the
	// reverse.
	fenceMu sync.RWMutex
	fenced  map[string]bool
	// ownerCheck is set by SetOwnerCheck. Guarded by mu.
	ownerCheck func(ctx context.Context, id string) error

	// locks serializes manifest writes and Purge per database id.
	locks idLocks

	// pendingManifests is the number of manifests the last sweep left
	// pending.
	pendingManifests atomic.Int64

	// closing is set by Close; no maintenance is queued after it.
	closing bool
	// Close-time maintenance queue; see maintqueue.go. Guarded by mu except
	// the WaitGroup and Once.
	maint       map[string]*maintJob
	maintFailed map[string]time.Time
	maintQ      chan *maintJob
	maintCtx    context.Context
	maintStop   context.CancelFunc
	maintOnce   sync.Once
	maintWG     sync.WaitGroup

	// Node marker; see node.go. markerMu serializes checks and guards
	// markerOwned, markerStarted and markerWrong.
	markerMu      sync.Mutex
	markerOK      atomic.Bool
	markerOwned   bool
	markerStarted bool
	// markerWrong is the ErrWrongBucket a check found; every later check
	// returns it without reading the bucket.
	markerWrong error
	// instance and startedAt are what this process writes to the marker.
	instance  string
	startedAt time.Time

	// The bucket probe; see probeLoop. probeKicks counts the runners it
	// kicked, for tests.
	probeStop  chan struct{}
	probeDone  chan struct{}
	probeKicks atomic.Int64
	closeOnce  sync.Once
}

// runner is a replicator and its sync loop.
type runner struct {
	rep    *walReplicator
	cancel context.CancelFunc // cancels the loop's in-flight sync
	stop   chan struct{}      // closed to end the loop
	done   chan struct{}      // closed when the loop has returned
	// onPanic is run once, by fail, after a panic in the loop or in the
	// replicator's snapshot goroutine.
	onPanic func()
	// failed is closed by fail to end the loop.
	failed chan struct{}
	// kick, buffered, makes the loop sync at once, skipping its back-off.
	kick     chan struct{}
	failOnce sync.Once
	// stoppedAt is when the loop exited without Stop; nil while it runs or
	// after a normal stop.
	stoppedAt atomic.Pointer[time.Time]
	// failing is set while the last sync failed for a reason other than a
	// fence; the bucket probe kicks such runners when the bucket answers.
	failing atomic.Bool
	// probeKicked is set when the probe kicked the runner and cleared by a
	// successful sync; see kickIfBucketAnswers.
	probeKicked atomic.Bool
}

// unsyncedAge is the replicator's unsynced age while the loop runs. Once the
// loop has exited without Stop, nothing will ship new writes, so it is the
// time since the earlier of the exit and the last clean sync.
func (ru *runner) unsyncedAge() time.Duration {
	at := ru.stoppedAt.Load()
	if at == nil {
		return ru.rep.unsyncedAge()
	}
	from := *at
	if snap := ru.rep.snap.Load(); snap != nil && !snap.cleanAt.IsZero() && snap.cleanAt.Before(from) {
		from = snap.cleanAt
	}
	return time.Since(from)
}

func NewService(o Options) *Service {
	if o.SyncInterval <= 0 {
		o.SyncInterval = time.Second
	}
	if o.SnapshotInterval <= 0 {
		o.SnapshotInterval = 24 * time.Hour
	}
	if o.Retention <= 0 {
		o.Retention = 168 * time.Hour
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	s := &Service{
		o: o, raw: o.Store, reps: map[string]*runner{}, dead: map[string]*runner{},
		instance: newInstanceID(), startedAt: o.Now(),
	}
	if o.Store != nil {
		// Replicators, maintenance, snapshots and manifests all write
		// through o.Store, so a fence covers them all.
		s.o.Store = fencedStore{Store: o.Store, s: s}
	}
	if o.Store != nil && o.NodeID != "" {
		s.probeStop, s.probeDone = make(chan struct{}), make(chan struct{})
		go s.probeLoop()
	}
	return s
}

// Store returns the backup store, without the fence: ownership records of
// released databases are written through it.
func (s *Service) Store() Store { return s.raw }

func (s *Service) dbPath(id string) string {
	return filepath.Join(s.o.DataDir, "dbs", id, "data.db")
}

// Start begins replicating database id. It does not block: the replicator
// opens its connections and decides how to resume in its own goroutine.
func (s *Service) Start(id string, db engine.DB) {
	s.mu.Lock()
	old := s.reps[id]
	s.mu.Unlock()
	if old != nil {
		slog.Error("backup: replicator already running; stopping it", "id", id)
		s.Stop(id)
	}
	// The new replicator's own maintenance must not overlap a close-time pass.
	s.cancelMaintenance(id)
	ctx, cancel := context.WithCancel(context.Background())
	rep := newWALReplicator(id, db, s.dbPath(id), s.o)
	ru := &runner{
		rep:    rep,
		cancel: cancel,
		stop:   make(chan struct{}),
		done:   make(chan struct{}),
		failed: make(chan struct{}),
		kick:   make(chan struct{}, 1),
	}
	rep.onFail = ru.fail
	// A panicked replicator is dropped, so Status stops reporting it as
	// replicating, and its connections are closed. Stop then has nothing
	// to do.
	ru.onPanic = func() {
		now := time.Now()
		ru.stoppedAt.Store(&now)
		s.mu.Lock()
		if s.reps[id] == ru {
			delete(s.reps, id)
			s.dead[id] = ru
		}
		s.mu.Unlock()
		ru.rep.mu.Lock()
		ru.rep.closed = true
		ru.rep.closeConns()
		if ru.rep.snapCancel != nil {
			ru.rep.snapCancel()
		}
		ru.rep.mu.Unlock()
	}
	s.mu.Lock()
	s.reps[id] = ru
	delete(s.dead, id)
	s.mu.Unlock()
	go ru.loop(ctx, s.o.SyncInterval)
}

func (ru *runner) loop(ctx context.Context, interval time.Duration) {
	defer close(ru.done)
	defer func() {
		if p := recover(); p != nil {
			slog.Error("backup: replicator panicked; replication stopped", "id", ru.rep.id, "panic", p, "stack", string(debug.Stack()))
			ru.fail()
		}
	}()
	t := time.NewTicker(interval)
	defer t.Stop()
	var backoff time.Duration
	var notBefore time.Time
	timeout := passTimeout(interval)
	attempt := func() {
		if time.Now().Before(notBefore) {
			return
		}
		// A store call that hangs (a connection that stops without a
		// reset) fails here and takes the retry path, instead of keeping
		// the database's writes refused.
		sctx, scancel := context.WithTimeout(ctx, max(timeout, snapshotAllowance(ru.rep.dbPath)))
		err := ru.rep.Sync(sctx)
		scancel()
		ru.failing.Store(err != nil && ctx.Err() == nil && !errors.Is(err, ErrFenced))
		if err == nil {
			ru.probeKicked.Store(false)
			backoff = 0
			// Maintenance must not hold up Stop's final sync, so it is
			// cancelled as soon as the runner is told to stop.
			mctx, mcancel := context.WithTimeout(ctx, timeout)
			go func() {
				select {
				case <-ru.stop:
					mcancel()
				case <-mctx.Done():
				}
			}()
			ru.rep.maintain(mctx, false)
			if errors.Is(mctx.Err(), context.DeadlineExceeded) {
				slog.Warn("backup: maintenance timed out; retried later", "id", ru.rep.id, "timeout", timeout)
			}
			mcancel()
			return
		}
		if ctx.Err() != nil {
			return
		}
		backoff = nextBackoff(backoff)
		notBefore = time.Now().Add(backoff)
		slog.Warn("backup: sync failed", "id", ru.rep.id, "error", err, "retry_in", backoff)
		ru.rep.recordError(ctx, err)
		ru.rep.checkOutage(ctx)
	}
	attempt()
	for {
		select {
		case <-ru.stop:
			return
		case <-ru.failed:
			return
		case <-t.C:
			attempt()
		case <-ru.kick:
			backoff, notBefore = 0, time.Time{}
			attempt()
		}
	}
}

// minPassTimeout is the least time one sync or maintenance pass of the
// loop may take; see passTimeout. A variable so tests can shorten it.
var minPassTimeout = 30 * time.Second

// passTimeout bounds one sync or maintenance pass of a loop syncing every
// interval: 10 intervals, at least minPassTimeout.
func passTimeout(interval time.Duration) time.Duration {
	return max(10*interval, minPassTimeout)
}

// minSnapshotRate is the slowest upload rate a sync's timeout allows for a
// full snapshot of the database.
const minSnapshotRate = 8 << 20 // bytes per second

// snapshotAllowance is the time a sync that starts a new chain needs to
// upload a snapshot of the database file at path at minSnapshotRate. A sync
// after an unclean stop uploads one, and a timeout shorter than the upload
// would cut it off on every retry.
func snapshotAllowance(path string) time.Duration {
	fi, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return time.Duration(fi.Size()/minSnapshotRate) * time.Second
}

// fail marks the replicator dead after a panic outside the loop, as a panic
// in the loop does, and ends the loop.
func (ru *runner) fail() {
	ru.failOnce.Do(func() {
		ru.onPanic()
		close(ru.failed)
	})
}

// Stop ends replication of id: it makes a final sync, truncates the WAL and
// records a clean stop, then queues compaction and retention to run in the
// background unless a shutdown deadline is set. It returns when the final
// sync is done or its deadline passes. A panic is logged, never propagated.
func (s *Service) Stop(id string) {
	defer func() {
		if p := recover(); p != nil {
			slog.Error("backup: stop panicked", "id", id, "panic", p, "stack", string(debug.Stack()))
		}
	}()
	s.mu.Lock()
	ru := s.reps[id]
	delete(s.reps, id)
	delete(s.dead, id)
	deadline := s.deadline
	s.mu.Unlock()
	if ru != nil {
		s.stopRunner(ru, deadline)
	}
}

func (s *Service) stopRunner(ru *runner, deadline time.Time) {
	end := time.Now().Add(finalSyncTimeout)
	if !deadline.IsZero() && deadline.Before(end) {
		end = deadline
	}
	ctx, cancel := context.WithDeadline(context.Background(), end)
	defer cancel()
	// A routine save the loop is waiting on moves to the urgent lane, so
	// the loop does not hold up the final sync behind the routine backlog.
	ru.rep.markStopping()
	close(ru.stop)
	select {
	case <-ru.done:
	case <-ctx.Done():
		ru.cancel()
		<-ru.done
	}
	ru.cancel()
	if err := ru.rep.Close(ctx); err != nil {
		slog.Warn("backup: final sync incomplete; the next start may take a new snapshot", "id", ru.rep.id, "error", err)
		ru.rep.recordError(context.WithoutCancel(ctx), err)
		return
	}
	// At shutdown the deadline is shared by every database's final sync;
	// maintenance waits for the next start.
	if deadline.IsZero() && ctx.Err() == nil {
		s.queueMaintenance(ru.rep.id, ru.rep)
	}
}

// SetDeadline caps the final sync of later Stop calls at t, and makes them
// skip maintenance. The server sets it when shutdown starts.
func (s *Service) SetDeadline(t time.Time) {
	s.mu.Lock()
	s.deadline = t
	s.mu.Unlock()
}

// Close stops every replicator still running, as Stop does, and cancels
// close-time maintenance.
func (s *Service) Close() error {
	s.mu.Lock()
	s.closing = true
	ids := make([]string, 0, len(s.reps))
	for id, ru := range s.reps {
		ids = append(ids, id)
		// Promote every runner's queued saves before any final sync
		// queues its own.
		ru.rep.markStopping()
	}
	s.mu.Unlock()
	var wg sync.WaitGroup
	for _, id := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.Stop(id)
		}()
	}
	wg.Wait()
	s.closeMaintenance()
	s.closeOnce.Do(func() {
		if s.probeStop != nil {
			close(s.probeStop)
			<-s.probeDone
		}
	})
	return nil
}

// Status returns the backup status of id.
func (s *Service) Status(ctx context.Context, id string) (Status, error) {
	st, err := s.o.Meta.GetBackupState(ctx, id)
	if err != nil {
		return Status{}, err
	}
	out := Status{
		Enabled:        true,
		Chain:          st.Chain,
		TXID:           st.TXID,
		LastSyncAt:     st.LastSyncAt,
		LastSnapshotAt: st.LastSnapshotAt,
		LastError:      st.LastError,
		LastErrorAt:    st.LastErrorAt,
	}
	s.mu.Lock()
	ru := s.reps[id]
	s.mu.Unlock()
	if ru != nil {
		out.Replicating = true
		ru.rep.errMu.Lock()
		if ru.rep.lastErrAt != nil && (out.LastErrorAt == nil || ru.rep.lastErrAt.After(*out.LastErrorAt)) {
			out.LastError, out.LastErrorAt = ru.rep.lastErr, ru.rep.lastErrAt
		}
		ru.rep.errMu.Unlock()
	}
	return out, nil
}

// CaughtUp reports whether database id can close without discarding
// unshipped WAL frames. It is true when the last sync found nothing to ship
// and the WAL has not changed since, or when the last sync failed (waiting
// would not help), or when id has no replicator.
func (s *Service) CaughtUp(id string) bool {
	s.mu.Lock()
	ru := s.reps[id]
	s.mu.Unlock()
	return ru == nil || ru.rep.caughtUp()
}

// UnsyncedAge reports how long database id may have held WAL frames that
// are not shipped, as of the last sync or WAL check, erring high; 0 when
// every frame is shipped or id has no replicator. After the replicator
// stopped without Stop, it is the time since the earlier of that stop and
// the last clean sync, until Stop or a new Start.
func (s *Service) UnsyncedAge(id string) time.Duration {
	return s.UnsyncedAgeFunc(id)()
}

// OldestUnsyncedAge returns the largest UnsyncedAge over ids, taking the
// service lock once.
func (s *Service) OldestUnsyncedAge(ids []string) time.Duration {
	var oldest time.Duration
	for _, age := range s.unsyncedAgeFuncs(ids) {
		oldest = max(oldest, age())
	}
	return oldest
}

// AnyLagging reports whether any of ids is fenced or has an UnsyncedAge of
// maxUnsynced or more, taking each service lock once.
func (s *Service) AnyLagging(ids []string, maxUnsynced time.Duration) bool {
	s.fenceMu.RLock()
	for _, id := range ids {
		if s.fenced[id] {
			s.fenceMu.RUnlock()
			return true
		}
	}
	s.fenceMu.RUnlock()
	if maxUnsynced <= 0 {
		// An id without a replicator has an UnsyncedAge of 0.
		return len(ids) > 0
	}
	for _, age := range s.unsyncedAgeFuncs(ids) {
		if age() >= maxUnsynced {
			return true
		}
	}
	return false
}

// unsyncedAgeFuncs is UnsyncedAgeFunc for each of ids that has a
// replicator, under one acquisition of the service lock.
func (s *Service) unsyncedAgeFuncs(ids []string) []func() time.Duration {
	fns := make([]func() time.Duration, 0, len(ids))
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range ids {
		ru := s.reps[id]
		if ru == nil {
			ru = s.dead[id]
		}
		if ru != nil {
			fns = append(fns, ru.unsyncedAge)
		}
	}
	return fns
}

// UnsyncedAgeFunc resolves database id's replicator once and returns a func
// reporting UnsyncedAge without taking the service lock. The func is valid
// while the caller holds a dbmanager handle for the database: the replicator
// lives as long as the database is open. If id has no replicator (never
// started, or stopped by Stop), the func always returns 0.
func (s *Service) UnsyncedAgeFunc(id string) func() time.Duration {
	s.mu.Lock()
	ru := s.reps[id]
	if ru == nil {
		ru = s.dead[id]
	}
	s.mu.Unlock()
	if ru == nil {
		return func() time.Duration { return 0 }
	}
	return ru.unsyncedAge
}
