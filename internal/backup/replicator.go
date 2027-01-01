package backup

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc64"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

// Tunables, variables so tests can change them.
var (
	// checkpointThreshold is the number of WAL frames above which a sync is
	// followed by a checkpoint.
	checkpointThreshold int64 = 1000
	// outageWALLimit is the WAL size past which, while uploads fail, the
	// replicator checkpoints without shipping and breaks the chain.
	outageWALLimit int64 = 512 << 20
	// outageMinDuration is how long syncs must have failed, without a
	// success, before the outage limit applies.
	outageMinDuration = time.Minute
	// retryMin and retryMax bound the back-off after a failed sync.
	retryMin = time.Second
	retryMax = time.Minute
	// finalSyncTimeout bounds the final sync in Stop.
	finalSyncTimeout = 10 * time.Second
	// cleanSaveTimeout bounds the save that records the clean stop. It is
	// separate from the final sync's limit so the upload and checkpoint
	// cannot use it up.
	cleanSaveTimeout = 5 * time.Second
	// maintRetry is how long after a failed maintenance pass the next one
	// runs; after a successful pass it is an hour.
	maintRetry = 5 * time.Minute
	// closeMaintenanceTimeout caps the compaction and retention pass queued by Stop,
	// which runs after the final sync.
	closeMaintenanceTimeout = time.Minute
	// barrierTimeout bounds the upload made while writers are blocked.
	barrierTimeout = 2 * time.Second
	// writerBusyTimeout is how long the barrier waits for the write lock;
	// writerBusyTimeoutBehind when the WAL holds more than four times
	// checkpointThreshold frames, so sustained writers starve it less.
	writerBusyTimeout       = time.Second
	writerBusyTimeoutBehind = 5 * time.Second
	// readerBusyTimeout is R's busy timeout, the engine default.
	readerBusyTimeout = 5 * time.Second
)

// nextBackoff returns the back-off after cur: double it, within retryMin and
// retryMax.
func nextBackoff(cur time.Duration) time.Duration {
	return min(max(cur*2, retryMin), retryMax)
}

// Replicator ships the changes of one open database to the store.
type Replicator interface {
	// Sync uploads the commits made since the last sync, checkpoints when
	// the WAL is large and takes a snapshot when one is due.
	Sync(ctx context.Context) error
	// Close makes a final sync, checkpoints and, if everything was shipped,
	// records a clean stop. It closes the replicator's connections.
	Close(ctx context.Context) error
}

var errClosed = errors.New("backup: replicator closed")

var crcTable = crc64.MakeTable(crc64.ISO)

// walReplicator implements Replicator with two connections on the database:
// R holds a read transaction between syncs, so SQLite cannot restart the WAL
// past frames that were not shipped; W takes BEGIN IMMEDIATE as a write
// barrier around checkpoints. The replicator is the only checkpointer.
type walReplicator struct {
	id               string
	db               engine.DB
	dbPath, walPath  string
	store            Store
	meta             *meta.Store
	now              func() time.Time
	snapshotInterval time.Duration
	syncInterval     time.Duration
	retention        time.Duration
	onSync           func(time.Duration, error)
	onSnapshotFail   func()

	// nextMaint is when compaction and retention are next due: an hour
	// after a successful pass, maintRetry after a failed one. Only the
	// service loop and, after it has ended, Stop touch it.
	nextMaint time.Time

	mu     sync.Mutex // serializes Sync, Close and error handling
	r, w   engine.Conn
	inRead bool // R holds a read transaction
	inited bool
	closed bool

	// stopping is closed when the service starts stopping the replicator;
	// routine saves still queued then move to the urgent lane.
	stopping     chan struct{}
	stoppingOnce sync.Once

	// putState writes the state through the meta store's routine or urgent
	// lane; tests replace it to record which.
	putState func(ctx context.Context, b meta.BackupState, urgent bool) error

	// st is the last persisted state; only its error fields and Sealed are
	// written without an upload.
	st meta.BackupState
	// pos is the shipped WAL position. It equals st's position, except
	// after a sealed WAL restart with no commit yet, where it is the new
	// WAL's header (an equivalent position).
	pos WALPos
	// sealed means every frame of pos's WAL up to pos was shipped and
	// checkpointed, so the next WAL generation continues the chain.
	sealed    bool
	needChain bool
	// checkStored means the chain was resumed from saved state and the
	// store has not yet been checked for files above it.
	checkStored bool
	broken      bool // the chain was broken by the outage limit
	// idle describes the WAL as of the last sync that found nothing to
	// ship; while it matches, syncs skip reading the WAL.
	idle     walFingerprint
	pageSize uint32
	lastTS   time.Time

	lastSnapTXID uint64
	// snapshotting is set while a periodic snapshot uploads in the
	// background. Meanwhile syncs only ship: no checkpoint runs and R's read
	// transaction is kept, so the database file and the WAL frames up to the
	// snapshot's position stay as they were.
	snapshotting bool
	// snapCancel cancels the upload; snapDone is closed when it has
	// finished and its outcome is recorded.
	snapCancel context.CancelFunc
	snapDone   chan struct{}
	// onFail, set by the service, marks the replicator dead after a panic
	// outside the runner loop.
	onFail func()
	// snapNotBefore delays the next periodic snapshot after a failure by
	// snapBackoff, which doubles from retryMin to retryMax.
	snapNotBefore time.Time
	snapBackoff   time.Duration
	// failingSince is when syncs started failing, for any reason; zero
	// after a successful sync.
	failingSince time.Time
	// cleanAt is the start of the last sync that left no committed WAL
	// frame unshipped, or when the replicator was created if none has.
	cleanAt time.Time
	// unsyncedSince is cleanAt while a sync leaves frames unshipped, zero
	// otherwise. Frames found by a sync may have been committed at any time
	// after cleanAt, so counting from it errs high.
	unsyncedSince time.Time
	// shipped records how the current sync's shipWAL calls ended.
	shipped shipOutcome

	errMu     sync.Mutex // guards lastErr and lastErrAt, read by Status
	lastErr   string
	lastErrAt *time.Time

	checkpoints atomic.Int64 // sealed checkpoints, for tests

	// snap is the outcome of the last Sync, read by Service.CaughtUp.
	snap atomic.Pointer[syncSnapshot]
	// walCheck caches unsyncedAge's WAL check of a stale snap.
	walCheck atomic.Pointer[walCheckResult]
}

// walCheckResult is a WAL check of one published state.
type walCheckResult struct {
	snap   *syncSnapshot
	at     time.Time
	frames bool
}

func newWALReplicator(id string, db engine.DB, dbPath string, o Options) *walReplicator {
	r := &walReplicator{
		id:               id,
		db:               db,
		dbPath:           dbPath,
		walPath:          dbPath + "-wal",
		store:            o.Store,
		meta:             o.Meta,
		now:              o.Now,
		snapshotInterval: o.SnapshotInterval,
		syncInterval:     o.SyncInterval,
		retention:        o.Retention,
		onSync:           o.OnSync,
		onSnapshotFail:   o.OnSnapshotFailure,
		st:               meta.BackupState{DatabaseID: id},
		cleanAt:          time.Now(),
		stopping:         make(chan struct{}),
	}
	// Until the first sync ends, nothing is known to be shipped.
	r.snap.Store(&syncSnapshot{publishedAt: r.cleanAt, cleanAt: r.cleanAt})
	r.putState = func(ctx context.Context, b meta.BackupState, urgent bool) error {
		if urgent {
			return r.meta.PutBackupStateUrgent(ctx, b)
		}
		return r.meta.PutBackupStatePromotable(ctx, b, r.stopping)
	}
	return r
}

// markStopping closes stopping, once.
func (r *walReplicator) markStopping() {
	r.stoppingOnce.Do(func() { close(r.stopping) })
}

func (r *walReplicator) Sync(ctx context.Context) error {
	start := time.Now()
	err := r.syncLocked(ctx)
	if !errors.Is(err, errClosed) && (err == nil || ctx.Err() == nil) {
		r.reportSync(start, err)
	}
	return err
}

func (r *walReplicator) reportSync(start time.Time, err error) {
	if r.onSync != nil {
		r.onSync(time.Since(start), err)
	}
}

func (r *walReplicator) syncLocked(ctx context.Context) (err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return errClosed
	}
	start := time.Now()
	r.shipped = shipNotRun
	defer func() {
		if err == nil {
			r.failingSince = time.Time{}
		} else if r.failingSince.IsZero() {
			r.failingSince = time.Now()
		}
		clean := !r.unshipped()
		if clean {
			r.cleanAt, r.unsyncedSince = start, time.Time{}
		} else {
			r.unsyncedSince = r.cleanAt
		}
		r.snap.Store(&syncSnapshot{
			synced: true, failed: err != nil, needChain: r.needChain, idle: r.idle,
			publishedAt: time.Now(), cleanAt: r.cleanAt, unsyncedSince: r.unsyncedSince,
			clean: clean, pos: r.pos,
		})
	}()
	if err := r.init(ctx); err != nil {
		return err
	}
	if err := r.ship(ctx); err != nil {
		return err
	}
	if err := r.maybeCheckpoint(ctx); err != nil {
		return err
	}
	return r.maybeSnapshot(ctx)
}

// Close runs the final sync. A clean stop is recorded only when everything
// was shipped, the WAL was truncated and no other connection wrote meanwhile.
func (r *walReplicator) Close(ctx context.Context) error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	// An in-flight snapshot is cancelled, not waited for: the final sync
	// shares the shutdown deadline, and the snapshot is retried after the
	// next open. Its goroutine records the outcome under mu, so it is
	// awaited with mu released.
	cancel, done := r.snapCancel, r.snapDone
	r.mu.Unlock()
	if done != nil {
		cancel()
		<-done
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	defer r.closeConns()
	start := time.Now()
	err := ctx.Err()
	if err == nil {
		err = r.init(ctx)
	}
	if err == nil {
		err = r.finalSync(ctx)
	}
	r.reportSync(start, err)
	return err
}

func (r *walReplicator) closeConns() {
	if r.r != nil {
		r.r.Close()
		r.r = nil
	}
	if r.w != nil {
		r.w.Close()
		r.w = nil
	}
	r.inRead = false
}

// init opens the connections and decides how replication continues.
func (r *walReplicator) init(ctx context.Context) error {
	if r.inited {
		return r.ensureConns(ctx)
	}
	if err := r.ensureConns(ctx); err != nil {
		return err
	}
	st, err := r.meta.GetBackupState(ctx, r.id)
	if err != nil {
		return err
	}
	st.DatabaseID = r.id
	r.st = st
	r.pos = posOf(st)
	r.sealed = st.Sealed
	for _, t := range []*time.Time{st.LastSyncAt, st.LastSnapshotAt} {
		if t != nil && t.After(r.lastTS) {
			r.lastTS = *t
		}
	}

	switch {
	case st.Chain == 0:
		r.needChain = true
	case st.CleanChecksum != nil:
		// The clean stop truncated the WAL, so any frame in it now was
		// written after the stop, on top of the checksummed file.
		sum, err := fileCRC64(r.dbPath)
		if err != nil {
			return err
		}
		if sum == *st.CleanChecksum {
			r.pos, r.sealed = WALPos{}, false
		} else {
			slog.Info("backup: database changed since the clean stop; starting a new chain", "id", r.id)
			r.needChain = true
		}
	case r.pos == (WALPos{}):
		r.needChain = true
	default:
		ok, err := r.verifyPos()
		if err != nil {
			return err
		}
		if !ok {
			slog.Info("backup: WAL does not continue from the stored position; starting a new chain", "id", r.id)
			r.needChain = true
		}
	}
	r.checkStored = !r.needChain
	r.inited = true
	return nil
}

// ensureConns opens R and W if needed and puts R in a read transaction.
func (r *walReplicator) ensureConns(ctx context.Context) error {
	if r.r == nil {
		c, err := r.db.Connect()
		if err != nil {
			return err
		}
		exemptFromWALCap(c)
		r.r = c
	}
	if r.w == nil {
		c, err := r.db.Connect()
		if err != nil {
			return err
		}
		exemptFromWALCap(c)
		c.SetBusyTimeout(writerBusyTimeout)
		r.w = c
	}
	return r.beginRead(ctx)
}

func posOf(st meta.BackupState) WALPos {
	return WALPos{Salt1: st.WALSalt1, Salt2: st.WALSalt2, Cksum1: st.WALCksum1, Cksum2: st.WALCksum2, Offset: st.WALOffset}
}

func setPos(st *meta.BackupState, p WALPos) {
	st.WALSalt1, st.WALSalt2, st.WALCksum1, st.WALCksum2, st.WALOffset = p.Salt1, p.Salt2, p.Cksum1, p.Cksum2, p.Offset
}

// acceptsReset reports whether a WAL whose header has salt1 s1 continues
// the chain from a sealed position: it must be the next generation of the
// sealed WAL (SQLite increments salt1 on each restart), so no other
// generation, with frames never shipped, came in between.
func (r *walReplicator) acceptsReset(s1 uint32) bool {
	return r.sealed && r.pos != (WALPos{}) && s1 == r.pos.Salt1+1
}

// verifyPos reports whether the current WAL still continues from pos.
func (r *walReplicator) verifyPos() (bool, error) {
	if r.pos == (WALPos{}) {
		return true, nil
	}
	f, size, h, ok, err := readWALHeader(r.walPath)
	if err != nil || !ok {
		// A missing or empty WAL while a position is held means the WAL
		// was checkpointed and removed by someone else.
		return false, err
	}
	defer f.Close()
	if h.salt1 != r.pos.Salt1 || h.salt2 != r.pos.Salt2 {
		return r.acceptsReset(h.salt1), nil
	}
	if size < r.pos.Offset {
		return false, nil
	}
	if r.pos.Offset == walHeaderSize {
		return h.cksum1 == r.pos.Cksum1 && h.cksum2 == r.pos.Cksum2, nil
	}
	frameSize := int64(walFrameHeaderSize) + int64(h.pageSize)
	off := r.pos.Offset - frameSize
	if off < walHeaderSize || (off-walHeaderSize)%frameSize != 0 {
		return false, nil
	}
	var fh [walFrameHeaderSize]byte
	if _, err := f.ReadAt(fh[:], off); err != nil {
		return false, err
	}
	return binary.BigEndian.Uint32(fh[4:]) != 0 &&
		binary.BigEndian.Uint32(fh[8:]) == h.salt1 &&
		binary.BigEndian.Uint32(fh[12:]) == h.salt2 &&
		binary.BigEndian.Uint32(fh[16:]) == r.pos.Cksum1 &&
		binary.BigEndian.Uint32(fh[20:]) == r.pos.Cksum2, nil
}

// ship uploads the commits after pos as one level-0 file, or starts a new
// chain when the WAL no longer continues from pos.
func (r *walReplicator) ship(ctx context.Context) error {
	if r.checkStored && !r.needChain {
		// The saved state may be older than the store, as after the meta
		// database was restored from an earlier copy. Resuming would then
		// overwrite newer files of the chain.
		maxStored, err := r.maxStoredTXID(ctx)
		if err != nil {
			return err
		}
		if maxStored > r.st.TXID {
			slog.Warn("backup: store has files above the saved state; starting a new chain", "id", r.id, "txid", r.st.TXID, "stored_txid", maxStored)
			r.needChain = true
		}
	}
	r.checkStored = false
	if err := r.shipWAL(ctx); err != nil {
		return err
	}
	if r.needChain {
		if r.snapshotting {
			// newChain restarts R's read, which the upload relies on; the
			// snapshot fails its WAL check anyway if the WAL restarted.
			return nil
		}
		return r.newChain(ctx)
	}
	return nil
}

// syncSnapshot is the state at the end of a Sync that CaughtUp and
// UnsyncedAge need. The replicator publishes one without synced when it is
// created.
type syncSnapshot struct {
	synced    bool
	failed    bool
	needChain bool
	idle      walFingerprint

	publishedAt   time.Time
	cleanAt       time.Time
	unsyncedSince time.Time
	// clean means the sync left no committed frame unshipped past pos, the
	// shipped position after any checkpoint in the sync.
	clean bool
	pos   WALPos
}

// shipOutcome is how shipWAL ended during one sync.
type shipOutcome uint8

const (
	shipNotRun shipOutcome = iota
	shipOK                 // every commit read was shipped, or the WAL was unchanged
	shipFailed             // commits were read and not shipped
)

// unshipped reports whether, at the end of a sync, the WAL may hold committed
// frames past the shipped position. Frames committed while the sync ran are
// seen by the next one.
func (r *walReplicator) unshipped() bool {
	if r.needChain {
		return true
	}
	switch r.shipped {
	case shipOK:
		return false
	case shipFailed:
		return true
	}
	// The sync failed before shipping: the WAL is unshipped unless it is
	// unchanged since a sync that found nothing to ship.
	fi, err := os.Stat(r.walPath)
	if errors.Is(err, fs.ErrNotExist) {
		return r.pos != (WALPos{})
	}
	return err != nil || !r.idle.matches(fingerprintOf(fi, r.pos))
}

// unsyncedAge is how long the WAL may have held unshipped frames, erring
// high: the time since the start of the last sync that found none.
//
// While the published state is fresh (less than two sync intervals old: one
// interval plus a margin of one more for the sync's own duration) it is
// returned as is, without a syscall. Once stale, as when the next sync is
// held up by a retry back-off, maintenance or a slow store call, a clean
// state is checked against the WAL file, at most once per walCheckTTL: no
// frame past the shipped position means 0, otherwise, or when unknown, the
// time since the last clean sync.
func (r *walReplicator) unsyncedAge() time.Duration {
	snap := r.snap.Load()
	if snap == nil {
		return 0
	}
	if !snap.unsyncedSince.IsZero() {
		return time.Since(snap.unsyncedSince)
	}
	if time.Since(snap.publishedAt) < 2*r.syncInterval {
		return 0
	}
	if snap.clean && !r.framesPast(snap) {
		return 0
	}
	return time.Since(snap.cleanAt)
}

// framesPast is walFramesCheck for snap's position, reused for walCheckTTL
// while snap is the published state, so statements gated on the age do not
// each read the WAL while syncs stall. A cached "no frames" result can hide a
// new write for up to walCheckTTL; once seen, its age still counts from
// snap.cleanAt, so it is not reported low after that.
func (r *walReplicator) framesPast(snap *syncSnapshot) bool {
	if c := r.walCheck.Load(); c != nil && c.snap == snap && time.Since(c.at) < walCheckTTL {
		return c.frames
	}
	c := &walCheckResult{snap: snap, at: time.Now(), frames: walFramesCheck(r.walPath, snap.pos)}
	r.walCheck.Store(c)
	return c.frames
}

// caughtUp reports whether closing the database now loses no unshipped WAL
// frames, or whether the last sync failed, so waiting would not help.
func (r *walReplicator) caughtUp() bool {
	snap := r.snap.Load()
	if snap == nil || !snap.synced {
		return false
	}
	if snap.failed {
		return true
	}
	if snap.needChain {
		return false
	}
	fi, err := os.Stat(r.walPath)
	if errors.Is(err, fs.ErrNotExist) {
		return true
	}
	if err != nil {
		return false
	}
	return snap.idle.matches(fingerprintOf(fi, snap.idle.pos))
}

// walFingerprint identifies the WAL file's state at a shipped position.
type walFingerprint struct {
	size  int64
	mtime time.Time
	ino   uint64
	pos   WALPos
	ok    bool
}

func fingerprintOf(fi os.FileInfo, pos WALPos) walFingerprint {
	fp := walFingerprint{size: fi.Size(), mtime: fi.ModTime(), pos: pos}
	if st, ok := fi.Sys().(*syscall.Stat_t); ok {
		fp.ino = st.Ino
	}
	return fp
}

func (fp walFingerprint) matches(o walFingerprint) bool {
	return fp.ok && fp.pos == o.pos && fp.size == o.size && fp.ino == o.ino && fp.mtime.Equal(o.mtime)
}

// shipWAL uploads the commits after pos. It sets needChain, without
// uploading, when the WAL does not continue from pos.
//
// When the WAL file is unchanged since a sync that found nothing to ship at
// pos, it returns without reading the WAL. SQLite restarts the WAL without
// truncating it, so the size alone does not show a change; the mtime does,
// but only when it was older than the timestamp granularity when recorded.
func (r *walReplicator) shipWAL(ctx context.Context) (err error) {
	if r.needChain {
		return nil
	}
	// When this call sets needChain it records shipOK; unshipped checks
	// needChain first, so the sync still counts as leaving frames unshipped.
	defer func() {
		if err != nil {
			r.shipped = shipFailed
		} else if r.shipped != shipFailed {
			r.shipped = shipOK
		}
	}()
	// A fingerprint is trusted only if the WAL mtime is older than this
	// cutoff when recorded. This assumes file mtime granularity of 1 s or
	// finer (true for ext4/xfs, not FAT/exFAT) and no backward wall-clock
	// step of more than 1 s between recording and checking. Even if a
	// change is missed, the walEnd != r.pos check under the checkpoint
	// barrier prevents sealing over a skipped frame.
	cutoff := time.Now().Add(-time.Second)
	fi, statErr := os.Stat(r.walPath)
	var cur walFingerprint
	if statErr == nil {
		cur = fingerprintOf(fi, r.pos)
		if r.idle.matches(cur) {
			return nil
		}
	}
	r.idle = walFingerprint{}
	ok, err := r.verifyPos()
	if err != nil {
		return err
	}
	if !ok {
		slog.Warn("backup: WAL no longer continues from the shipped position; starting a new chain", "id", r.id)
		r.needChain = true
		return nil
	}
	batch, err := ReadWAL(r.walPath, r.pos)
	if errors.Is(err, ErrWALTruncated) {
		slog.Warn("backup: WAL is shorter than the shipped position; starting a new chain", "id", r.id)
		r.needChain = true
		return nil
	}
	if err != nil {
		return err
	}
	if batch.Reset && !r.acceptsReset(batch.Start.Salt1) {
		slog.Warn("backup: WAL restarted with unshipped frames; starting a new chain", "id", r.id)
		r.needChain = true
		return nil
	}
	if batch.PageSize != 0 {
		r.pageSize = batch.PageSize
	}
	if batch.Commit == 0 {
		if batch.Reset {
			// Sealed: nothing before the restart is unshipped, and the new
			// WAL has no commit yet. Its header is an equivalent position.
			r.pos, r.sealed = batch.End, false
		}
		if statErr == nil {
			cur.pos = r.pos
			cur.ok = cur.mtime.Before(cutoff)
			r.idle = cur
		}
		return nil
	}

	txid := r.st.TXID + 1
	ts := r.timestamp()
	info := LTXInfo{
		PageSize:  batch.PageSize,
		Commit:    batch.Commit,
		MinTXID:   txid,
		MaxTXID:   txid,
		Timestamp: ts,
		WALOffset: batch.Start.Offset,
		WALSize:   batch.End.Offset - batch.Start.Offset,
		WALSalt1:  batch.End.Salt1,
		WALSalt2:  batch.End.Salt2,
	}
	// Pages are streamed from the WAL file: R's read transaction keeps the
	// WAL from restarting over them, and ReadPages checks that it did not.
	// The upload is create-only: a stored file at this txid, as written by
	// another node or by an earlier sync whose state was never saved, is
	// never overwritten.
	err = r.putLTX(ctx, LTXKey(r.id, 0, txid, txid), info, true, func(yield func(uint32, []byte) error) error {
		return ReadPages(r.walPath, batch, yield)
	})
	if errors.Is(err, ErrExists) {
		slog.Warn("backup: level-0 file already stored; starting a new chain", "id", r.id, "txid", txid)
		r.needChain = true
		return nil
	}
	if err != nil {
		return fmt.Errorf("upload level-0 file: %w", err)
	}

	next := r.st
	next.TXID = txid
	setPos(&next, batch.End)
	next.Sealed = false
	next.CleanChecksum = nil
	next.LastSyncAt = &ts
	if err := r.save(ctx, next); err != nil {
		return err
	}
	r.pos, r.sealed = batch.End, false
	return nil
}

// newChain uploads a snapshot at the next txid, read under a fresh read
// transaction on R at the current end of the WAL. R's read mark is at or
// before that end, so no checkpoint can copy later frames into the database
// file during the read.
func (r *walReplicator) newChain(ctx context.Context) error {
	if err := r.restartRead(ctx); err != nil {
		return err
	}
	end, err := walEnd(r.walPath)
	if err != nil {
		return err
	}
	// A file uploaded by a sync whose state was never saved (a crash or a
	// failed save) may hold a later txid. The new chain starts above every
	// stored file, so no file of the old chain looks like its continuation.
	// The snapshot is create-only; a file stored at its key after the list,
	// as by another node, makes it list again and retry once.
	var txid uint64
	var pageSize uint32
	ts := r.timestamp()
	for attempt := 0; ; attempt++ {
		maxStored, err := r.maxStoredTXID(ctx)
		if err != nil {
			return err
		}
		txid = max(r.st.TXID, maxStored) + 1
		pageSize, err = r.putSnapshot(ctx, end, txid, ts, true)
		if errors.Is(err, ErrExists) && attempt == 0 {
			slog.Warn("backup: snapshot already stored; retrying above it", "id", r.id, "txid", txid)
			continue
		}
		if err != nil {
			return err
		}
		break
	}
	r.pageSize = pageSize
	next := r.st
	next.Chain++
	next.TXID = txid
	setPos(&next, end)
	next.Sealed = false
	next.CleanChecksum = nil
	next.LastSyncAt = &ts
	next.LastSnapshotAt = &ts
	if err := r.save(ctx, next); err != nil {
		return err
	}
	r.pos, r.sealed = end, false
	r.needChain, r.broken = false, false
	r.lastSnapTXID = txid
	slog.Info("backup: chain started", "id", r.id, "chain", next.Chain, "txid", txid)
	return nil
}

// maybeSnapshot starts a periodic snapshot at the shipped position when one
// is due. It uploads in the background, so syncs keep shipping commits made
// meanwhile; see snapshotting.
func (r *walReplicator) maybeSnapshot(ctx context.Context) error {
	if r.snapshotting || r.needChain || r.snapshotInterval <= 0 || r.st.Chain == 0 || r.st.TXID == r.lastSnapTXID {
		return nil
	}
	if last := r.st.LastSnapshotAt; last != nil && r.now().Sub(*last) < r.snapshotInterval {
		return nil
	}
	if time.Now().Before(r.snapNotBefore) {
		return nil
	}
	// No checkpoint runs and R keeps its read transaction until the upload
	// ends, so the database file and the WAL frames up to pos stay as they
	// are. A WAL restart over a fully backfilled WAL needs no checkpoint;
	// putSnapshot's header check fails the snapshot if one happens.
	if err := r.beginRead(ctx); err != nil {
		return err
	}
	upTo, txid, ts := r.pos, r.st.TXID, r.timestamp()
	sctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan struct{})
	r.snapshotting, r.snapCancel, r.snapDone = true, cancel, done
	go func() {
		defer close(done)
		defer cancel()
		defer r.recoverSnapshot()
		pageSize, err := r.uploadSnapshot(sctx, upTo, txid, ts)
		r.finishSnapshot(sctx, txid, ts, pageSize, err)
	}()
	return nil
}

// recoverSnapshot ends the snapshot goroutine after a panic while recording
// the outcome, as the runner loop does after one in a sync: the panic is
// logged and the replicator is marked dead through onFail. r.mu is not held
// here: finishSnapshot releases it on every path.
func (r *walReplicator) recoverSnapshot() {
	p := recover()
	if p == nil {
		return
	}
	slog.Error("backup: snapshot goroutine panicked; replication stopped", "id", r.id, "panic", p, "stack", string(debug.Stack()))
	r.mu.Lock()
	r.snapshotting, r.snapCancel, r.snapDone = false, nil, nil
	r.mu.Unlock()
	if r.onFail != nil {
		r.onFail()
	}
}

// uploadSnapshot runs putSnapshot without r.mu. A panic fails the snapshot.
func (r *walReplicator) uploadSnapshot(ctx context.Context, upTo WALPos, txid uint64, ts time.Time) (pageSize uint32, err error) {
	defer func() {
		if p := recover(); p != nil {
			slog.Error("backup: snapshot upload panicked", "id", r.id, "panic", p, "stack", string(debug.Stack()))
			err = fmt.Errorf("backup: snapshot upload panicked: %v", p)
		}
	}()
	return r.putSnapshot(ctx, upTo, txid, ts, false)
}

// finishSnapshot records the outcome of a background snapshot and ends
// snapshotting. A failed snapshot is retried by a later sync after a
// back-off; the chain does not depend on it.
//
// Once the replicator is closed or dead, nothing is saved: a dead
// replicator's state is stale and must not overwrite the state of the
// database reopened after it.
func (r *walReplicator) finishSnapshot(ctx context.Context, txid uint64, ts time.Time, pageSize uint32, err error) {
	if beforeSnapshotRecord != nil {
		beforeSnapshotRecord(r)
	}
	closed, retryIn, err := r.recordSnapshot(ctx, txid, ts, pageSize, err)
	if err == nil {
		return
	}
	if closed {
		if ctx.Err() == nil {
			slog.Warn("backup: snapshot failed after the replicator stopped", "id", r.id, "txid", txid, "error", err)
		}
		return
	}
	slog.Warn("backup: snapshot failed", "id", r.id, "txid", txid, "error", err, "retry_in", retryIn)
	if r.onSnapshotFail != nil {
		r.onSnapshotFail()
	}
	r.recordError(context.WithoutCancel(ctx), err)
}

// recordSnapshot is the part of finishSnapshot under r.mu.
func (r *walReplicator) recordSnapshot(ctx context.Context, txid uint64, ts time.Time, pageSize uint32, err error) (closed bool, retryIn time.Duration, _ error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.snapshotting, r.snapCancel, r.snapDone = false, nil, nil
	if r.closed {
		return true, 0, err
	}
	if err == nil {
		if r.pageSize == 0 {
			r.pageSize = pageSize
		}
		next := r.st
		next.LastSnapshotAt = &ts
		if err = r.save(context.WithoutCancel(ctx), next); err == nil {
			r.lastSnapTXID = txid
			r.snapBackoff, r.snapNotBefore = 0, time.Time{}
			return false, 0, nil
		}
	}
	r.snapBackoff = nextBackoff(r.snapBackoff)
	r.snapNotBefore = time.Now().Add(r.snapBackoff)
	return false, r.snapBackoff, err
}

// putSnapshot uploads the database as of upTo as the level-9 file 1..maxTXID,
// with PutIfNotExist when create is set. The caller must hold R's read
// transaction with its mark at or before upTo, and must not checkpoint
// during the call.
func (r *walReplicator) putSnapshot(ctx context.Context, upTo WALPos, maxTXID uint64, ts time.Time, create bool) (uint32, error) {
	pageSize, commit, err := snapshotDims(r.dbPath, r.walPath, upTo)
	if err != nil {
		return 0, err
	}
	info := LTXInfo{PageSize: pageSize, Commit: commit, MinTXID: 1, MaxTXID: maxTXID, Timestamp: ts}
	err = r.putLTX(ctx, LTXKey(r.id, SnapshotLevel, 1, maxTXID), info, create, func(yield func(uint32, []byte) error) error {
		if err := readSnapshotAs(r.dbPath, r.walPath, upTo, pageSize, commit, yield); err != nil {
			return err
		}
		if upTo == (WALPos{}) {
			return nil
		}
		// A WAL restart rewrites the header before any frame, so unchanged
		// salts after the read prove no frame read was overwritten.
		f, _, h, ok, err := readWALHeader(r.walPath)
		if err != nil {
			return err
		}
		if ok {
			f.Close()
		}
		if !ok || h.salt1 != upTo.Salt1 || h.salt2 != upTo.Salt2 {
			return errors.New("backup: WAL restarted during the snapshot")
		}
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("upload snapshot: %w", err)
	}
	return pageSize, nil
}

// maxStoredTXID returns the highest txid of any LTX file stored for the
// database, at any level.
func (r *walReplicator) maxStoredTXID(ctx context.Context) (uint64, error) {
	return maxStoredTXID(ctx, r.store, r.id)
}

func maxStoredTXID(ctx context.Context, st Store, id string) (uint64, error) {
	objs, err := st.List(ctx, DBRoot(id)+"/ltx/")
	if err != nil {
		return 0, fmt.Errorf("list backup files: %w", err)
	}
	var maxTXID uint64
	for _, o := range objs {
		if _, _, hi, ok := ParseLTXKey(o.Key); ok && hi > maxTXID {
			maxTXID = hi
		}
	}
	return maxTXID, nil
}

var errUploadEnded = errors.New("backup: upload ended")

// putLTX streams an LTX file to the store, with PutIfNotExist when create is
// set. An encoding error aborts the Put, so no partial file is stored.
func (r *walReplicator) putLTX(ctx context.Context, key string, info LTXInfo, create bool, pages func(yield func(uint32, []byte) error) error) error {
	return putLTX(ctx, r.store, r.id, key, info, create, pages)
}

func putLTX(ctx context.Context, st Store, id, key string, info LTXInfo, create bool, pages func(yield func(uint32, []byte) error) error) error {
	pr, pw := io.Pipe()
	// Deferred so a panic in Put also unblocks the encoder.
	defer pr.CloseWithError(errUploadEnded)
	encErr := make(chan error, 1)
	go func() {
		var err error
		defer func() {
			if p := recover(); p != nil {
				err = fmt.Errorf("backup: encoding %s panicked: %v", key, p)
				slog.Error("backup: encoder panicked", "id", id, "key", key, "panic", p, "stack", string(debug.Stack()))
			}
			pw.CloseWithError(err)
			encErr <- err
		}()
		err = EncodeLTX(pw, info, pages)
	}()
	put := st.Put
	if create {
		put = st.PutIfNotExist
	}
	err := put(ctx, key, pr)
	pr.CloseWithError(errUploadEnded)
	e := <-encErr
	if e != nil && !errors.Is(e, errUploadEnded) {
		// The encoder failed first; a Put error is its consequence.
		return e
	}
	return err
}

func (r *walReplicator) frames(p WALPos) int64 {
	if p.Offset <= walHeaderSize || r.pageSize == 0 {
		return 0
	}
	return (p.Offset - walHeaderSize) / (walFrameHeaderSize + int64(r.pageSize))
}

func exemptFromWALCap(c engine.Conn) {
	if w, ok := c.(engine.WALCapConn); ok {
		w.ExemptFromWALCap()
	}
}

// walOverCap reports whether the engine refuses writes because the WAL file
// is over its cap.
func (r *walReplicator) walOverCap() bool {
	w, ok := r.r.(engine.WALCapConn)
	return ok && w.WALOverCap()
}

func (r *walReplicator) maybeCheckpoint(ctx context.Context) error {
	if r.snapshotting {
		// Past the WAL cap, writes fail with SQLITE_FULL until the
		// snapshot ends and a checkpoint runs.
		return nil
	}
	if r.frames(r.pos) <= checkpointThreshold && !r.walOverCap() {
		return nil
	}
	if !r.walOverCap() {
		_, err := r.checkpoint(ctx, barrierTimeout, nil)
		return err
	}
	var dv int64
	sealed, err := r.checkpoint(ctx, barrierTimeout, func() error {
		if err := r.endRead(ctx); err != nil {
			return err
		}
		var err error
		dv, err = r.dataVersion(ctx)
		return err
	})
	if err != nil || !sealed {
		return err
	}
	return r.shrinkWAL(ctx, dv)
}

// checkpoint runs a PASSIVE checkpoint behind the write barrier, after
// shipping the whole WAL, and seals the position when every frame was
// backfilled. It leaves R in a new read transaction. It returns false,
// without error, when the barrier is busy or the checkpoint is partial.
// sealed, if set, runs after a seal while the barrier is still held.
func (r *walReplicator) checkpoint(ctx context.Context, shipTimeout time.Duration, sealed func() error) (bool, error) {
	wait := writerBusyTimeout
	if r.frames(r.pos) > 4*checkpointThreshold {
		wait = writerBusyTimeoutBehind
	}
	r.w.SetBusyTimeout(wait)
	if err := r.exec(ctx, r.w, "BEGIN IMMEDIATE"); err != nil {
		if isBusy(err) {
			return false, nil
		}
		return false, err
	}
	defer func() {
		if err := r.exec(context.WithoutCancel(ctx), r.w, "ROLLBACK"); err != nil {
			// Closing the connection rolls back; W is reopened next sync.
			slog.Error("backup: release write barrier", "id", r.id, "error", err)
			r.w.Close()
			r.w = nil
		}
	}()

	sctx, cancel := context.WithTimeout(ctx, shipTimeout)
	err := r.shipWAL(sctx)
	cancel()
	if err != nil || r.needChain {
		return false, err
	}
	end, err := walEnd(r.walPath)
	if err != nil {
		return false, err
	}
	if end != r.pos {
		slog.Warn("backup: WAL end differs from the shipped position behind the barrier", "id", r.id)
		return false, nil
	}

	if err := r.endRead(ctx); err != nil {
		return false, err
	}
	busy, log, done, ckErr := r.walCheckpoint(ctx, r.r, "PASSIVE")
	// Begin reading again before the barrier is released, so R never
	// leaves a window in which the WAL could restart unseen.
	if err := r.beginRead(ctx); err != nil {
		return false, errors.Join(ckErr, err)
	}
	if ckErr != nil {
		return false, ckErr
	}
	if busy != 0 || log != done || log != r.frames(r.pos) {
		return false, nil
	}
	r.checkpoints.Add(1)
	if !r.st.Sealed || posOf(r.st) != r.pos {
		next := r.st
		setPos(&next, r.pos)
		next.Sealed = true
		if err := r.save(ctx, next); err != nil {
			return false, err
		}
	}
	r.sealed = true
	if sealed != nil {
		if err := sealed(); err != nil {
			return false, err
		}
	}
	return true, nil
}

// shrinkWAL truncates the sealed WAL, which a PASSIVE checkpoint leaves at
// its full size. checkpoint has released the barrier and, through its sealed
// callback, ended R's read and read data_version as dv. If a reader blocks the
// truncation the WAL is left and the next sync retries. If another connection
// committed after the barrier, its frames may be gone unshipped, so the chain
// ends and a new one starts.
func (r *walReplicator) shrinkWAL(ctx context.Context, dv int64) error {
	if beforeShrinkTruncate != nil {
		beforeShrinkTruncate()
	}
	r.r.SetBusyTimeout(writerBusyTimeout)
	busy, _, _, ckErr := r.walCheckpoint(ctx, r.r, "TRUNCATE")
	r.r.SetBusyTimeout(readerBusyTimeout)
	// A busy TRUNCATE still backfills what it can, so data_version is
	// checked either way.
	var after int64
	var dvErr error
	if ckErr == nil {
		after, dvErr = r.dataVersion(ctx)
	}
	if err := r.beginRead(ctx); err != nil {
		return errors.Join(ckErr, dvErr, err)
	}
	if ckErr != nil || dvErr != nil {
		return errors.Join(ckErr, dvErr)
	}
	if after != dv {
		next := r.st
		next.Sealed = false
		if err := r.save(context.WithoutCancel(ctx), next); err != nil {
			slog.Error("backup: unseal after WAL truncation", "id", r.id, "error", err)
		}
		r.sealed = false
		return errors.New("backup: database written while shrinking the WAL")
	}
	if busy != 0 {
		return nil
	}
	// Everything is shipped and backfilled and the WAL is empty: the next
	// frames continue from the database file, as after a clean stop.
	if fi, err := os.Stat(r.walPath); err == nil && fi.Size() == 0 {
		r.pos, r.sealed = WALPos{}, false
	}
	return nil
}

// finalSync ships everything, checkpoints, truncates the WAL and records the
// database file's checksum as a clean stop.
func (r *walReplicator) finalSync(ctx context.Context) error {
	if err := r.ship(ctx); err != nil {
		return err
	}
	// data_version is read behind the barrier, so any commit by another
	// connection before the truncation below changes it.
	var before int64
	sealed, err := r.checkpoint(ctx, finalSyncTimeout, func() error {
		if err := r.endRead(ctx); err != nil {
			return err
		}
		var err error
		before, err = r.dataVersion(ctx)
		return err
	})
	if err != nil {
		return err
	}
	if !sealed {
		return errors.New("backup: final checkpoint did not complete")
	}
	if err := r.endRead(ctx); err != nil {
		return err
	}
	sum, err := r.truncateWAL(ctx, before)
	if err != nil {
		// Frames written after the barrier may have been checkpointed
		// without shipping, so the next WAL must not continue the chain.
		next := r.st
		next.Sealed = false
		if serr := r.save(context.WithoutCancel(ctx), next); serr != nil {
			slog.Error("backup: unseal after failed truncation", "id", r.id, "error", serr)
		}
		r.sealed = false
		return err
	}
	next := r.st
	setPos(&next, r.pos)
	next.Sealed = true
	next.CleanChecksum = &sum
	if beforeCleanSave != nil {
		beforeCleanSave()
	}
	sctx, cancel := cleanSaveContext(ctx)
	defer cancel()
	return r.save(sctx, next)
}

// beforeSnapshotRecord, when set, is called by the snapshot goroutine before
// it records the outcome. It is nil in production.
var beforeSnapshotRecord func(*walReplicator)

// beforeShrinkTruncate, when set, is called by shrinkWAL after the barrier is
// released and before the TRUNCATE checkpoint.
var beforeShrinkTruncate func()

// beforeCleanSave, when set, is called just before finalSync's clean-stop
// save. It is nil in production; tests use it to end the caller's context.
var beforeCleanSave func()

// cleanSaveContext returns a context for the clean-stop save that outlives
// ctx and has its own time limit.
func cleanSaveContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), cleanSaveTimeout)
}

// truncateWAL runs a TRUNCATE checkpoint and returns the checksum of the
// database file. It fails unless the WAL was emptied and data_version is
// still dv, so no other connection committed since dv was read.
func (r *walReplicator) truncateWAL(ctx context.Context, dv int64) (int64, error) {
	busy, _, _, err := r.walCheckpoint(ctx, r.r, "TRUNCATE")
	if err != nil {
		return 0, err
	}
	if busy != 0 {
		return 0, errors.New("backup: WAL truncation was blocked")
	}
	if st, err := os.Stat(r.walPath); err == nil && st.Size() != 0 {
		return 0, errors.New("backup: WAL was not truncated")
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return 0, err
	}
	after, err := r.dataVersion(ctx)
	if err != nil {
		return 0, err
	}
	if after != dv {
		return 0, errors.New("backup: database written during the final sync")
	}
	sum, err := fileCRC64(r.dbPath)
	if err != nil {
		return 0, err
	}
	return sum, ctx.Err()
}

// recordError stores err as the last error.
func (r *walReplicator) recordError(ctx context.Context, err error) {
	at := r.now()
	r.errMu.Lock()
	r.lastErr, r.lastErrAt = err.Error(), &at
	r.errMu.Unlock()
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.inited {
		return
	}
	next := r.st
	next.LastError, next.LastErrorAt = err.Error(), &at
	if serr := r.save(ctx, next); serr != nil {
		slog.Error("backup: save error state", "id", r.id, "error", serr)
	}
}

// checkOutage breaks the chain when syncs have failed for at least
// outageMinDuration, whether the store or anything else fails, and the
// unshipped WAL exceeds outageWALLimit: it checkpoints without shipping so
// the WAL can restart. Local data is kept; the backup resumes with a new
// chain.
func (r *walReplicator) checkOutage(ctx context.Context) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.inited || r.closed || r.snapshotting || r.failingSince.IsZero() || time.Since(r.failingSince) < outageMinDuration {
		return
	}
	unshipped, err := r.unshippedBytes()
	if err != nil || unshipped <= outageWALLimit {
		return
	}
	// Unseal first: frames are about to be checkpointed without shipping,
	// so a WAL restart must not be taken as a continuation.
	if r.st.Sealed {
		next := r.st
		next.Sealed = false
		if err := r.saveUrgent(ctx, next); err != nil {
			slog.Error("backup: save state before breaking the chain", "id", r.id, "error", err)
			return
		}
	}
	r.sealed = false
	if !r.broken {
		slog.Error("backup: sync failing and WAL exceeds the limit; checkpointing without shipping, backup chain broken",
			"id", r.id, "unshipped_bytes", unshipped, "limit", outageWALLimit, "failing_since", r.failingSince)
	}
	r.needChain, r.broken = true, true
	if err := r.endRead(ctx); err != nil {
		slog.Error("backup: end read transaction", "id", r.id, "error", err)
		return
	}
	if _, _, _, err := r.walCheckpoint(ctx, r.r, "PASSIVE"); err != nil {
		slog.Error("backup: outage checkpoint", "id", r.id, "error", err)
	}
	if err := r.beginRead(ctx); err != nil {
		slog.Error("backup: begin read transaction", "id", r.id, "error", err)
	}
}

// unshippedBytes returns the size of the committed WAL content after pos;
// all of it when the WAL does not continue from pos.
func (r *walReplicator) unshippedBytes() (int64, error) {
	end, err := walEnd(r.walPath)
	if err != nil {
		return 0, err
	}
	if !r.needChain && end.Salt1 == r.pos.Salt1 && end.Salt2 == r.pos.Salt2 && end.Offset >= r.pos.Offset {
		return end.Offset - r.pos.Offset, nil
	}
	return end.Offset, nil
}

// save persists next on the routine lane, or the urgent one once Close has
// started: a closing replicator's saves should not wait behind routine ones.
func (r *walReplicator) save(ctx context.Context, next meta.BackupState) error {
	return r.saveLane(ctx, next, r.closed)
}

// saveUrgent persists next on the urgent lane.
func (r *walReplicator) saveUrgent(ctx context.Context, next meta.BackupState) error {
	return r.saveLane(ctx, next, true)
}

func (r *walReplicator) saveLane(ctx context.Context, next meta.BackupState, urgent bool) error {
	next.DatabaseID = r.id
	next.UpdatedAt = r.now()
	if err := r.putState(ctx, next, urgent); err != nil {
		return fmt.Errorf("save backup state: %w", err)
	}
	r.st = next
	return nil
}

// timestamp returns max(now, previous timestamp).
func (r *walReplicator) timestamp() time.Time {
	ts := r.now()
	if ts.Before(r.lastTS) {
		ts = r.lastTS
	}
	r.lastTS = ts
	return ts
}

func (r *walReplicator) exec(ctx context.Context, c engine.Conn, sql string) error {
	_, err := c.Execute(ctx, engine.Stmt{SQL: sql}, nil)
	return err
}

func (r *walReplicator) beginRead(ctx context.Context) error {
	if r.inRead {
		return nil
	}
	if err := r.exec(ctx, r.r, "BEGIN"); err != nil {
		return err
	}
	var s intSink
	if _, err := r.r.Execute(ctx, engine.Stmt{SQL: "SELECT count(*) FROM sqlite_schema", WantRows: true}, &s); err != nil {
		_ = r.exec(context.WithoutCancel(ctx), r.r, "ROLLBACK")
		return err
	}
	r.inRead = true
	return nil
}

func (r *walReplicator) endRead(ctx context.Context) error {
	if !r.inRead {
		return nil
	}
	if err := r.exec(ctx, r.r, "COMMIT"); err != nil {
		return err
	}
	r.inRead = false
	return nil
}

func (r *walReplicator) restartRead(ctx context.Context) error {
	if err := r.endRead(ctx); err != nil {
		return err
	}
	return r.beginRead(ctx)
}

func (r *walReplicator) walCheckpoint(ctx context.Context, c engine.Conn, mode string) (busy, log, done int64, err error) {
	var s intSink
	if _, err := c.Execute(ctx, engine.Stmt{SQL: "PRAGMA wal_checkpoint(" + mode + ")", WantRows: true}, &s); err != nil {
		return 0, 0, 0, err
	}
	if len(s.row) != 3 {
		return 0, 0, 0, fmt.Errorf("backup: wal_checkpoint returned %d columns", len(s.row))
	}
	return s.row[0], s.row[1], s.row[2], nil
}

func (r *walReplicator) dataVersion(ctx context.Context) (int64, error) {
	var s intSink
	if _, err := r.r.Execute(ctx, engine.Stmt{SQL: "PRAGMA data_version", WantRows: true}, &s); err != nil {
		return 0, err
	}
	if len(s.row) != 1 {
		return 0, errors.New("backup: data_version returned no row")
	}
	return s.row[0], nil
}

// intSink keeps the integer columns of the first row.
type intSink struct {
	row  []int64
	seen bool
}

func (s *intSink) Begin([]engine.Col) error { return nil }
func (s *intSink) Row(vals []engine.Value) error {
	if s.seen {
		return nil
	}
	s.seen = true
	for _, v := range vals {
		s.row = append(s.row, v.Int)
	}
	return nil
}

func isBusy(err error) bool {
	var e *engine.Error
	return errors.As(err, &e) && (e.Code == "SQLITE_BUSY" || e.Code == "SQLITE_LOCKED")
}

// walEnd returns the position just past the last commit frame of the WAL,
// the header position when it has no commit, or the zero position when
// there is no valid WAL.
func walEnd(path string) (WALPos, error) {
	f, size, h, ok, err := readWALHeader(path)
	if err != nil || !ok {
		return WALPos{}, err
	}
	defer f.Close()
	end := h.pos()
	if size <= walHeaderSize {
		return end, nil
	}
	r := bufio.NewReaderSize(io.NewSectionReader(f, walHeaderSize, size-walHeaderSize), int(min(1<<16, size-walHeaderSize)))
	err = scanFrames(r, h, walHeaderSize, h.cksum1, h.cksum2, 0, func(fr walFrame) error {
		if fr.commit != 0 {
			end = WALPos{
				Salt1: h.salt1, Salt2: h.salt2,
				Cksum1: fr.cksum1, Cksum2: fr.cksum2,
				Offset: fr.offset + walFrameHeaderSize + int64(h.pageSize),
			}
		}
		return nil
	})
	return end, err
}

// snapshotDims returns the page size and page count of the database as of
// upTo: the commit frame ending at upTo, or the database header when upTo
// holds no frame.
func snapshotDims(dbPath, walPath string, upTo WALPos) (pageSize, commit uint32, err error) {
	if upTo.Offset > walHeaderSize {
		f, _, h, ok, err := readWALHeader(walPath)
		if err != nil {
			return 0, 0, err
		}
		if !ok {
			return 0, 0, errors.New("backup: WAL has no valid header")
		}
		defer f.Close()
		var fh [walFrameHeaderSize]byte
		if _, err := f.ReadAt(fh[:], upTo.Offset-walFrameHeaderSize-int64(h.pageSize)); err != nil {
			return 0, 0, err
		}
		commit = binary.BigEndian.Uint32(fh[4:])
		if commit == 0 {
			return 0, 0, errors.New("backup: snapshot position is not a commit frame")
		}
		return h.pageSize, commit, nil
	}
	db, err := os.Open(dbPath)
	if err != nil {
		return 0, 0, err
	}
	defer db.Close()
	st, err := db.Stat()
	if err != nil {
		return 0, 0, err
	}
	var hb [sqliteHeaderSize]byte
	if _, err := db.ReadAt(hb[:], 0); err != nil {
		return 0, 0, fmt.Errorf("backup: read database header: %w", err)
	}
	pageSize = uint32(binary.BigEndian.Uint16(hb[16:]))
	if pageSize == 1 {
		pageSize = 65536
	}
	if pageSize == 0 {
		return 0, 0, errors.New("backup: database has no page size")
	}
	commit = binary.BigEndian.Uint32(hb[28:])
	if commit == 0 {
		commit = uint32(st.Size() / int64(pageSize))
	}
	return pageSize, commit, nil
}

func fileCRC64(path string) (int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	h := crc64.New(crcTable)
	if _, err := io.Copy(h, f); err != nil {
		return 0, err
	}
	return int64(h.Sum64()), nil
}

// maintain compacts and applies retention. Unless force is set, it runs at
// most once per hour, or maintRetry after a failure. Failures are logged and
// reported.
//
// It is skipped, staying due, while a periodic snapshot uploads: compaction
// must not merge level-0 files across the snapshot's MaxTXID before the
// snapshot is listed. Snapshots start only in a sync, which the runner loop
// does not run during maintain, so one cannot start during the pass.
func (r *walReplicator) maintain(ctx context.Context, force bool) (failed bool) {
	r.mu.Lock()
	snapshotting := r.snapshotting
	r.mu.Unlock()
	if snapshotting {
		return false
	}
	now := r.now()
	if !force && now.Before(r.nextMaint) {
		return false
	}
	if err := compactHour(ctx, r.store, r.id, now); err != nil {
		failed = true
		if ctx.Err() == nil {
			slog.Warn("backup: compaction failed", "id", r.id, "error", err)
		}
	}
	if err := applyRetention(ctx, r.store, r.id, now, r.retention); err != nil {
		failed = true
		if ctx.Err() == nil {
			slog.Warn("backup: retention failed", "id", r.id, "error", err)
		}
	}
	if failed {
		r.nextMaint = now.Add(maintRetry)
	} else {
		r.nextMaint = now.Add(time.Hour)
	}
	return failed
}

// walCheckTTL is how long unsyncedAge reuses a WAL check of one published
// state.
const walCheckTTL = 100 * time.Millisecond

// walFramesCheck is walHasFramesPast; tests replace it to count calls.
var walFramesCheck = walHasFramesPast

// walHasFramesPast reports whether the WAL may hold frames written after
// pos, erring towards true. Frames are appended in order, so a frame written
// after pos in the same WAL generation starts at pos.Offset and carries the
// header's salts; a WAL restart changes the header's salts. Unlike a size
// and mtime fingerprint, this cannot miss an in-place rewrite within one
// mtime tick. Leftover frames of a rolled-back or unfinished transaction
// also count as written.
func walHasFramesPast(path string, pos WALPos) bool {
	f, err := os.Open(path)
	if err != nil {
		return true
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return true
	}
	size := fi.Size()
	var hb [walHeaderSize]byte
	if size < walHeaderSize {
		// No header: nothing was written since a truncation, which is
		// only a match for the zero position.
		return pos != (WALPos{}) || size != 0
	}
	if _, err := f.ReadAt(hb[:], 0); err != nil {
		return true
	}
	h, ok := parseWALHeader(hb[:])
	if !ok || pos == (WALPos{}) || h.salt1 != pos.Salt1 || h.salt2 != pos.Salt2 || size < pos.Offset {
		return true
	}
	if size < pos.Offset+walFrameHeaderSize {
		return size != pos.Offset
	}
	var fh [walFrameHeaderSize]byte
	if _, err := f.ReadAt(fh[:], pos.Offset); err != nil {
		return true
	}
	if binary.BigEndian.Uint32(fh[8:]) == h.salt1 && binary.BigEndian.Uint32(fh[12:]) == h.salt2 {
		return true
	}
	// A restart between the two reads could have put a newer generation's
	// frame at pos.Offset; it rewrites the header first, so check it again.
	if _, err := f.ReadAt(hb[:], 0); err != nil {
		return true
	}
	h2, ok := parseWALHeader(hb[:])
	return !ok || h2.salt1 != h.salt1 || h2.salt2 != h.salt2
}
