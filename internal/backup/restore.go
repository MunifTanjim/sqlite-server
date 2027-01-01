package backup

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc64"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/superfly/ltx"
	"golang.org/x/sync/errgroup"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

var (
	// ErrNoBackup means the database has no snapshot in the store.
	ErrNoBackup = errors.New("backup: no backup")
	// ErrNoBackupAtTime means every snapshot is newer than the requested time.
	ErrNoBackupAtTime = errors.New("backup: no backup at or before the requested time")
)

// RestoreResult describes the state a restore produced: the last applied
// file's TXID and header timestamp, and the checksum of the restored file.
type RestoreResult struct {
	TXID      uint64
	Timestamp time.Time
	// PostApplyChecksum is the CRC-64 (ISO) of the restored file, the value
	// backup state records as CleanChecksum.
	PostApplyChecksum int64
}

// RestoreOptions tunes RestoreDBWith.
type RestoreOptions struct {
	// SkipIntegrityCheck skips PRAGMA integrity_check. The LTX checksums
	// are verified either way.
	SkipIntegrityCheck bool
	// Concurrency is the number of range requests in flight; 0 means 1.
	Concurrency int
	// OnPhase, when set, is called with the duration of each phase as it
	// ends: "download" (planning and fetching), "verify" (integrity check
	// and checksums) and "swap" (replacing data.db).
	OnPhase func(phase string, d time.Duration)
}

func (o RestoreOptions) phase(name string, start time.Time) {
	if o.OnPhase != nil {
		o.OnPhase(name, time.Since(start))
	}
}

// restorePartSize is the size of one range request. Smaller objects are
// fetched with a single Get.
const restorePartSize = 8 << 20

type restoreStep struct {
	key  string
	size int64
	info LTXInfo
}

// planRestore chooses the snapshot and the files after it. A nil at means
// the newest state.
func planRestore(ctx context.Context, st Store, id string, at *time.Time) ([]restoreStep, error) {
	files, err := listLTX(ctx, st, id)
	if err != nil {
		return nil, fmt.Errorf("list backup: %w", err)
	}
	within := func(info LTXInfo) bool { return at == nil || !info.Timestamp.After(*at) }

	var snaps, l1, l0 []ltxFile
	for _, f := range files {
		switch {
		case f.level == SnapshotLevel && f.min == 1:
			snaps = append(snaps, f)
		case f.level == 1:
			l1 = append(l1, f)
		case f.level == 0:
			l0 = append(l0, f)
		}
	}
	if len(snaps) == 0 {
		return nil, ErrNoBackup
	}

	var snap *restoreStep
	for _, f := range snaps {
		info, err := readInfo(ctx, st, f.key)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", f.key, err)
		}
		if !within(info) {
			continue
		}
		if snap == nil || info.Timestamp.After(snap.info.Timestamp) ||
			(info.Timestamp.Equal(snap.info.Timestamp) && info.MaxTXID > snap.info.MaxTXID) {
			snap = &restoreStep{key: f.key, size: f.size, info: info}
		}
	}
	if snap == nil {
		return nil, ErrNoBackupAtTime
	}
	steps := []restoreStep{*snap}
	next := snap.info.MaxTXID + 1

	for {
		// Level 1 first: the largest file starting at next, within at.
		took := false
		i := sort.Search(len(l1), func(i int) bool { return l1[i].min >= next })
		var cands []ltxFile
		for ; i < len(l1) && l1[i].min == next; i++ {
			cands = append(cands, l1[i])
		}
		for j := len(cands) - 1; j >= 0; j-- {
			info, err := readInfo(ctx, st, cands[j].key)
			if err != nil {
				return nil, fmt.Errorf("read %s: %w", cands[j].key, err)
			}
			if within(info) {
				steps = append(steps, restoreStep{key: cands[j].key, size: cands[j].size, info: info})
				next = info.MaxTXID + 1
				took = true
				break
			}
		}
		if took {
			continue
		}

		// Level 0: the contiguous run starting at next. Timestamps rise
		// with TXID, so the files within at form a prefix of the run.
		start := sort.Search(len(l0), func(i int) bool { return l0[i].min >= next })
		end := start
		for exp := next; end < len(l0) && l0[end].min == exp; end++ {
			exp = l0[end].max + 1
		}
		run := l0[start:end]
		if len(run) == 0 {
			break
		}
		infos := map[int]LTXInfo{}
		var searchErr error
		k := sort.Search(len(run), func(i int) bool {
			info, err := readInfo(ctx, st, run[i].key)
			if err != nil {
				searchErr = fmt.Errorf("read %s: %w", run[i].key, err)
				return true
			}
			infos[i] = info
			return !within(info)
		})
		if searchErr != nil {
			return nil, searchErr
		}
		for i := 0; i < k; i++ {
			info, ok := infos[i]
			if !ok {
				info, err = readInfo(ctx, st, run[i].key)
				if err != nil {
					return nil, fmt.Errorf("read %s: %w", run[i].key, err)
				}
			}
			steps = append(steps, restoreStep{key: run[i].key, size: run[i].size, info: info})
		}
		if k == 0 {
			break
		}
		next = run[k-1].max + 1
		if k < len(run) {
			break
		}
	}
	return steps, nil
}

// RestoreDB rebuilds database id under dataDir from its backup in st, as of
// at (the newest state when nil). It writes a staging file, checks its
// integrity with eng, then replaces data.db. The caller must keep the
// database closed.
func RestoreDB(ctx context.Context, st Store, eng engine.Engine, dataDir, id string, at *time.Time) (RestoreResult, error) {
	return RestoreDBWith(ctx, st, eng, dataDir, id, at, RestoreOptions{})
}

// RestoreDBWith is RestoreDB with options. Objects of restorePartSize or
// more are downloaded in parts, o.Concurrency at a time.
func RestoreDBWith(ctx context.Context, st Store, eng engine.Engine, dataDir, id string, at *time.Time, o RestoreOptions) (RestoreResult, error) {
	sr, err := stageRestore(ctx, st, eng, dataDir, id, at, o)
	if err != nil {
		return RestoreResult{}, err
	}
	start := time.Now()
	if err := sr.swap(); err != nil {
		return RestoreResult{}, err
	}
	o.phase("swap", start)
	return sr.result, nil
}

// stagedRestore is a restored file, checked and ready to replace data.db.
type stagedRestore struct {
	dir, staging string
	result       RestoreResult
}

// stageRestore writes the backup of id as of at to a staging file next to
// data.db and verifies it.
func stageRestore(ctx context.Context, st Store, eng engine.Engine, dataDir, id string, at *time.Time, o RestoreOptions) (*stagedRestore, error) {
	start := time.Now()
	steps, err := planRestore(ctx, st, id, at)
	if err != nil {
		return nil, err
	}
	dir := filepath.Join(dataDir, "dbs", id)
	if err := mkdirAllSync(dir); err != nil {
		return nil, err
	}
	var rnd [8]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		return nil, err
	}
	sr := &stagedRestore{dir: dir, staging: filepath.Join(dir, "restore-"+hex.EncodeToString(rnd[:])+".db")}
	ok := false
	defer func() {
		if !ok {
			sr.discard()
		}
	}()

	post, err := downloadRestore(ctx, st, steps, sr.staging, max(o.Concurrency, 1))
	if err != nil {
		return nil, err
	}
	o.phase("download", start)
	start = time.Now()
	if !o.SkipIntegrityCheck {
		if err := checkIntegrity(ctx, eng, sr.staging); err != nil {
			return nil, err
		}
		// Opening and closing the staging file may leave WAL files; the
		// swap takes only the main file.
		for _, sfx := range []string{"-wal", "-shm"} {
			if err := os.Remove(sr.staging + sfx); err != nil && !errors.Is(err, os.ErrNotExist) {
				return nil, err
			}
		}
	}
	sum, err := checkStaged(sr.staging, steps[0].info.PageSize, post)
	if err != nil {
		return nil, err
	}
	o.phase("verify", start)
	last := steps[len(steps)-1].info
	sr.result = RestoreResult{TXID: last.MaxTXID, Timestamp: last.Timestamp, PostApplyChecksum: sum}
	ok = true
	return sr, nil
}

func (sr *stagedRestore) discard() { removeDBFiles(sr.staging) }

// swap replaces data.db with the staging file. On failure before the rename
// the staging file is removed.
func (sr *stagedRestore) swap() error {
	target := filepath.Join(sr.dir, "data.db")
	for _, sfx := range []string{"-wal", "-shm"} {
		if err := os.Remove(target + sfx); err != nil && !errors.Is(err, os.ErrNotExist) {
			sr.discard()
			return err
		}
	}
	// Make the removals durable first: if only the rename survived a crash,
	// SQLite would replay the old WAL onto the restored file.
	if err := SyncDir(sr.dir); err != nil {
		sr.discard()
		return err
	}
	if err := os.Rename(sr.staging, target); err != nil {
		sr.discard()
		return err
	}
	return SyncDir(sr.dir)
}

func removeDBFiles(path string) {
	for _, sfx := range []string{"", "-wal", "-shm"} {
		_ = os.Remove(path + sfx)
	}
}

// downloadRestore applies steps in order to a new file at path and returns
// the post-apply checksum the last file records (zero when it tracks none).
func downloadRestore(ctx context.Context, st Store, steps []restoreStep, path string, concurrency int) (ltx.Checksum, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	var post ltx.Checksum
	for _, s := range steps {
		if s.info.PageSize != steps[0].info.PageSize {
			return 0, fmt.Errorf("restore: %s has page size %d, snapshot has %d", s.key, s.info.PageSize, steps[0].info.PageSize)
		}
		info, err := applyStep(ctx, st, s, f, path+"-ltx", concurrency)
		if err != nil {
			return 0, err
		}
		if info.PageSize != steps[0].info.PageSize {
			return 0, fmt.Errorf("restore: %s has page size %d, snapshot has %d", s.key, info.PageSize, steps[0].info.PageSize)
		}
		post = info.PostApplyChecksum
	}
	if err := f.Sync(); err != nil {
		return 0, err
	}
	return post, f.Close()
}

// applyStep applies the LTX object of s to dst. An object of restorePartSize
// or more is first downloaded in parts into a temporary file at tmpPath,
// which is removed before applyStep returns.
func applyStep(ctx context.Context, st Store, s restoreStep, dst *os.File, tmpPath string, concurrency int) (LTXInfo, error) {
	var r io.Reader
	if s.size < restorePartSize {
		rc, err := st.Get(ctx, s.key)
		if err != nil {
			return LTXInfo{}, fmt.Errorf("get %s: %w", s.key, err)
		}
		defer rc.Close()
		r = rc
	} else {
		tmp, err := os.OpenFile(tmpPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			return LTXInfo{}, err
		}
		defer func() {
			tmp.Close()
			_ = os.Remove(tmpPath)
		}()
		if err := downloadParts(ctx, st, s.key, s.size, tmp, concurrency); err != nil {
			return LTXInfo{}, fmt.Errorf("get %s: %w", s.key, err)
		}
		r = bufio.NewReaderSize(io.NewSectionReader(tmp, 0, s.size), 1<<20)
	}
	info, err := ApplyLTX(dst, r)
	if err != nil {
		return LTXInfo{}, fmt.Errorf("apply %s: %w", s.key, err)
	}
	return info, nil
}

// downloadParts writes the object key of size bytes into dst with range
// requests of restorePartSize, concurrency at a time. The first error
// cancels the requests in flight.
func downloadParts(ctx context.Context, st Store, key string, size int64, dst *os.File, concurrency int) error {
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(concurrency)
	for off := int64(0); off < size && gctx.Err() == nil; off += restorePartSize {
		n := min(restorePartSize, size-off)
		g.Go(func() error {
			rc, err := st.GetRange(gctx, key, off, n)
			if err != nil {
				return err
			}
			defer rc.Close()
			if _, err := io.CopyN(io.NewOffsetWriter(dst, off), rc, n); err != nil {
				if errors.Is(err, io.EOF) {
					err = io.ErrUnexpectedEOF
				}
				return fmt.Errorf("read range at %d: %w", off, err)
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return err
	}
	return ctx.Err()
}

// checkStaged returns the CRC-64 of the file at path. When post is set, the
// file's LTX checksum must equal it.
func checkStaged(path string, pageSize uint32, post ltx.Checksum) (int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	h := crc64.New(crcTable)
	r := bufio.NewReaderSize(f, 1<<20)
	if post == 0 {
		if _, err := io.Copy(h, r); err != nil {
			return 0, err
		}
		return int64(h.Sum64()), nil
	}
	got, err := ltx.ChecksumReader(io.TeeReader(r, h), int(pageSize))
	if err != nil {
		return 0, err
	}
	if got != post {
		return 0, fmt.Errorf("restore: %w: restored file has checksum %s, last file records %s", ltx.ErrChecksumMismatch, got, post)
	}
	return int64(h.Sum64()), nil
}

type integritySink struct{ rows []string }

func (s *integritySink) Begin([]engine.Col) error { return nil }
func (s *integritySink) Row(r []engine.Value) error {
	if len(r) > 0 {
		s.rows = append(s.rows, r[0].Text)
	}
	return nil
}

func checkIntegrity(ctx context.Context, eng engine.Engine, path string) (err error) {
	db, err := eng.Open(path, engine.OpenOptions{})
	if err != nil {
		return fmt.Errorf("open restored database: %w", err)
	}
	defer func() {
		if cerr := db.Close(); err == nil && cerr != nil {
			err = cerr
		}
	}()
	c, err := db.Connect()
	if err != nil {
		return err
	}
	defer c.Close()
	var sink integritySink
	if _, err := c.Execute(ctx, engine.Stmt{SQL: "PRAGMA integrity_check", WantRows: true}, &sink); err != nil {
		return fmt.Errorf("integrity check: %w", err)
	}
	if len(sink.rows) != 1 || sink.rows[0] != "ok" {
		return fmt.Errorf("restored database failed integrity check: %v", sink.rows)
	}
	return nil
}

// mkdirAllSync creates dir and fsyncs the parent of each directory it created.
func mkdirAllSync(dir string) error {
	var created []string
	for d := dir; ; d = filepath.Dir(d) {
		if _, err := os.Stat(d); err == nil {
			break
		}
		created = append(created, d)
		if filepath.Dir(d) == d {
			break
		}
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	for _, d := range created {
		if err := SyncDir(filepath.Dir(d)); err != nil {
			return err
		}
	}
	return nil
}

// writeFileAtomic writes the contents of r to path durably: it writes and
// fsyncs tmp, renames it over path and fsyncs path's directory. On failure
// tmp is removed and path is left as it was, unless only the directory sync
// failed.
func writeFileAtomic(path, tmp string, r io.Reader) error {
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = io.Copy(f, r)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		os.Remove(tmp)
		return err
	}
	return SyncDir(filepath.Dir(path))
}

// RemoveDir deletes dir and makes the removal durable.
func RemoveDir(dir string) error {
	if err := os.RemoveAll(dir); err != nil {
		return err
	}
	return SyncDir(filepath.Dir(dir))
}

// SyncDir fsyncs directory dir so entries created or removed in it are
// durable.
func SyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// Restore replaces database id's local file with its backup as of at (the
// newest state when nil) and starts a new backup chain with a snapshot of the
// restored file, so the restored state is the latest backup when Restore
// returns. The caller must hold Manager.Exclusive so the database stays
// closed.
func (s *Service) Restore(ctx context.Context, id string, at *time.Time) (RestoreResult, error) {
	sr, err := stageRestore(ctx, s.o.Store, s.o.Engine, s.o.DataDir, id, at, RestoreOptions{})
	if err != nil {
		return RestoreResult{}, err
	}
	// The snapshot is uploaded before the swap, so a failed upload leaves
	// the local file as it was.
	next, err := s.snapshotRestored(ctx, id, sr.staging)
	if err != nil {
		sr.discard()
		return RestoreResult{}, err
	}
	if err := sr.swap(); err != nil {
		// Without the swap the snapshot is not the latest state of the
		// local file; a leftover would win the next restore.
		key := LTXKey(id, SnapshotLevel, 1, next.TXID)
		if derr := s.o.Store.Delete(context.WithoutCancel(ctx), key); derr != nil {
			slog.Error("backup: delete snapshot after failed restore swap", "id", id, "key", key, "error", derr)
		}
		return RestoreResult{}, err
	}
	if err := s.o.Meta.MarkManifestPending(context.WithoutCancel(ctx), id); err != nil {
		slog.Error("backup: mark manifest pending after restore", "id", id, "error", err)
	}
	// The file is replaced; a cancelled or expired ctx must not leave the
	// old state behind.
	if err := saveRestoredState(context.WithoutCancel(ctx), s.o.Meta, next); err != nil {
		// The old state's checksum and position do not match the restored
		// file, and the stored-TXID check starts a new chain at the next
		// open, so the restore itself stands.
		slog.Error("backup: restored; backup state not saved, next open starts a new chain", "id", id, "error", err)
		return sr.result, nil
	}
	// Forced: if setting the flag failed above, an unforced write would
	// find no flag and upload nothing.
	if err := s.writeManifestLocked(ctx, id, true); err != nil {
		slog.Error("backup: write manifest after restore; the sweeper retries", "id", id, "error", err)
	}
	slog.Info("backup: chain started by restore", "id", id, "chain", next.Chain, "txid", next.TXID)
	return sr.result, nil
}

// putRestoredState saves the state a restore produced. A variable so tests
// can make it fail.
var putRestoredState = func(ctx context.Context, ms *meta.Store, st meta.BackupState) error {
	return ms.PutBackupStateUrgent(ctx, st)
}

// restoreStateAttempts is the number of tries to save the state, restoreStateRetryDelay apart.
const (
	restoreStateAttempts   = 3
	restoreStateRetryDelay = 100 * time.Millisecond
)

func saveRestoredState(ctx context.Context, ms *meta.Store, st meta.BackupState) error {
	return Retry(restoreStateAttempts, restoreStateRetryDelay, func() error {
		return putRestoredState(ctx, ms, st)
	})
}

// Retry calls fn until it succeeds, at most attempts times, delay apart, and
// returns fn's last error.
func Retry(attempts int, delay time.Duration, fn func() error) error {
	var err error
	for i := 0; i < attempts; i++ {
		if i > 0 {
			time.Sleep(delay)
		}
		if err = fn(); err == nil {
			return nil
		}
	}
	return err
}

// snapshotRestored uploads the file at path as the snapshot that starts a
// new chain, above every stored txid, and returns the state to save once the
// file is data.db. The state records the file's checksum as a clean stop, so
// the next open resumes the new chain without another snapshot.
func (s *Service) snapshotRestored(ctx context.Context, id, path string) (meta.BackupState, error) {
	st, err := s.o.Meta.GetBackupState(ctx, id)
	if err != nil {
		return st, fmt.Errorf("read backup state: %w", err)
	}
	maxStored, err := maxStoredTXID(ctx, s.o.Store, id)
	if err != nil {
		return st, err
	}
	txid := max(st.TXID, maxStored) + 1
	now := s.o.Now()
	// Strictly after the last sync and snapshot, so a restore as of either
	// time picks the chain they belong to.
	ts := now
	for _, t := range []*time.Time{st.LastSyncAt, st.LastSnapshotAt} {
		if t != nil && t.Add(time.Millisecond).After(ts) {
			ts = t.Add(time.Millisecond)
		}
	}
	pageSize, commit, err := snapshotDims(path, path+"-wal", WALPos{})
	if err != nil {
		return st, err
	}
	info := LTXInfo{PageSize: pageSize, Commit: commit, MinTXID: 1, MaxTXID: txid, Timestamp: ts}
	err = putLTX(ctx, s.o.Store, id, LTXKey(id, SnapshotLevel, 1, txid), info, false, func(yield func(uint32, []byte) error) error {
		return readSnapshotAs(path, path+"-wal", WALPos{}, pageSize, commit, yield)
	})
	if err != nil {
		return st, fmt.Errorf("upload snapshot of the restored database: %w", err)
	}
	sum, err := fileCRC64(path)
	if err != nil {
		return st, err
	}
	next := st
	next.DatabaseID = id
	next.Chain++
	next.TXID = txid
	setPos(&next, WALPos{})
	next.Sealed = false
	next.CleanChecksum = &sum
	next.LastSyncAt = &ts
	next.LastSnapshotAt = &ts
	next.UpdatedAt = now
	return next, nil
}

// ResetBackupState starts a new chain for id after its file was replaced by a
// restore: the next open takes a snapshot.
func ResetBackupState(ctx context.Context, ms *meta.Store, id string, now time.Time) error {
	st, err := ms.GetBackupState(ctx, id)
	if err != nil {
		return fmt.Errorf("restored, but reading backup state failed: %w", err)
	}
	st.DatabaseID = id
	st.Chain++
	st.WALSalt1, st.WALSalt2, st.WALCksum1, st.WALCksum2, st.WALOffset = 0, 0, 0, 0, 0
	st.Sealed = false
	st.CleanChecksum = nil
	st.UpdatedAt = now
	if err := ms.PutBackupStateUrgent(ctx, st); err != nil {
		return fmt.Errorf("restored, but resetting backup state failed: %w", err)
	}
	return nil
}

// SeedRestoredState records that database id's file was just restored from
// its backup at txid and has the given CRC-64, so the next open continues the
// stored chain from txid without a snapshot: the state is a clean stop at
// txid with WAL position zero. The caller must keep the database closed.
//
// The restored file is the stored state at txid, so the snapshot interval
// restarts now: without that, a database idle for longer than the interval
// would upload a full snapshot on its first sync. A new commit ships as a
// level-0 file at txid+1; level-0 puts are create-only, so if the store
// already holds a file there the replicator starts a new chain instead.
func SeedRestoredState(ctx context.Context, ms *meta.Store, id string, txid uint64, checksum int64, now time.Time) error {
	st, err := ms.GetBackupState(ctx, id)
	if err != nil {
		return fmt.Errorf("read backup state: %w", err)
	}
	st.DatabaseID = id
	if st.Chain == 0 {
		st.Chain = 1
	}
	st.TXID = txid
	setPos(&st, WALPos{})
	st.Sealed = false
	st.CleanChecksum = &checksum
	if st.LastSnapshotAt == nil || st.LastSnapshotAt.Before(now) {
		st.LastSnapshotAt = &now
	}
	st.UpdatedAt = now
	return saveRestoredState(ctx, ms, st)
}
