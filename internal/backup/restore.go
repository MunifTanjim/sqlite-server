package backup

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"time"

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
// file's TXID and header timestamp.
type RestoreResult struct {
	TXID      uint64
	Timestamp time.Time
}

type restoreStep struct {
	key  string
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
			snap = &restoreStep{key: f.key, info: info}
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
				steps = append(steps, restoreStep{cands[j].key, info})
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
			steps = append(steps, restoreStep{run[i].key, info})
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
	sr, err := stageRestore(ctx, st, eng, dataDir, id, at)
	if err != nil {
		return RestoreResult{}, err
	}
	if err := sr.swap(); err != nil {
		return RestoreResult{}, err
	}
	return sr.result, nil
}

// stagedRestore is a restored file, checked and ready to replace data.db.
type stagedRestore struct {
	dir, staging string
	result       RestoreResult
}

// stageRestore writes the backup of id as of at to a staging file next to
// data.db and checks its integrity.
func stageRestore(ctx context.Context, st Store, eng engine.Engine, dataDir, id string, at *time.Time) (*stagedRestore, error) {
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

	if err := downloadRestore(ctx, st, steps, sr.staging); err != nil {
		return nil, err
	}
	if err := checkIntegrity(ctx, eng, sr.staging); err != nil {
		return nil, err
	}
	// Opening and closing the staging file may leave WAL files; the swap
	// takes only the main file.
	for _, sfx := range []string{"-wal", "-shm"} {
		if err := os.Remove(sr.staging + sfx); err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	}
	last := steps[len(steps)-1].info
	sr.result = RestoreResult{TXID: last.MaxTXID, Timestamp: last.Timestamp}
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
	if err := syncDir(sr.dir); err != nil {
		sr.discard()
		return err
	}
	if err := os.Rename(sr.staging, target); err != nil {
		sr.discard()
		return err
	}
	return syncDir(sr.dir)
}

func removeDBFiles(path string) {
	for _, sfx := range []string{"", "-wal", "-shm"} {
		_ = os.Remove(path + sfx)
	}
}

func downloadRestore(ctx context.Context, st Store, steps []restoreStep, path string) error {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	for _, s := range steps {
		if s.info.PageSize != steps[0].info.PageSize {
			return fmt.Errorf("restore: %s has page size %d, snapshot has %d", s.key, s.info.PageSize, steps[0].info.PageSize)
		}
		rc, err := st.Get(ctx, s.key)
		if err != nil {
			return fmt.Errorf("get %s: %w", s.key, err)
		}
		info, err := ApplyLTX(f, rc)
		rc.Close()
		if err != nil {
			return fmt.Errorf("apply %s: %w", s.key, err)
		}
		if info.PageSize != steps[0].info.PageSize {
			return fmt.Errorf("restore: %s has page size %d, snapshot has %d", s.key, info.PageSize, steps[0].info.PageSize)
		}
	}
	if err := f.Sync(); err != nil {
		return err
	}
	return f.Close()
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
		if err := syncDir(filepath.Dir(d)); err != nil {
			return err
		}
	}
	return nil
}

func syncDir(dir string) error {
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
	sr, err := stageRestore(ctx, s.o.Store, s.o.Engine, s.o.DataDir, id, at)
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

func saveRestoredState(ctx context.Context, ms *meta.Store, st meta.BackupState) (err error) {
	for i := 0; i < restoreStateAttempts; i++ {
		if i > 0 {
			time.Sleep(restoreStateRetryDelay)
		}
		if err = putRestoredState(ctx, ms, st); err == nil {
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
	err = putLTX(ctx, s.o.Store, id, LTXKey(id, SnapshotLevel, 1, txid), info, func(yield func(uint32, []byte) error) error {
		ps, c, err := ReadSnapshot(path, path+"-wal", WALPos{}, yield)
		if err != nil {
			return err
		}
		if ps != pageSize || c != commit {
			return fmt.Errorf("backup: snapshot is %d pages of %d bytes, expected %d of %d", c, ps, commit, pageSize)
		}
		return nil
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
