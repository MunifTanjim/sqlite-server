package backup

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"hash/crc64"
	"io"
	"log/slog"
	"os"
	"time"

	"github.com/superfly/ltx"

	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

// ErrNotClean means a closed database cannot be snapshotted as its backup's
// latest state: its last stop did not record a clean final sync, so changes
// may be missing from the backup, or the file changed since.
var ErrNotClean = errors.New("backup: database did not stop cleanly")

// FileChecksum returns the CRC-64 (ISO) of the file at path, the form backup
// state records as CleanChecksum.
func FileChecksum(path string) (int64, error) { return fileCRC64(path) }

// SnapshotClosed writes a level-9 snapshot of closed database id at its
// current TXID, reads it back from the store, and returns that TXID and the
// CRC-64 of the database the stored snapshot holds. The checksum equals the
// local file's, or SnapshotClosed fails.
//
// The database must be closed and its replicator stopped. After a clean stop
// the snapshot is a plain put at the stopped TXID, so the chain continues
// from it. A database that was never replicated gets a new chain instead,
// above every stored TXID. Any other database fails with ErrNotClean, as
// does one with WAL frames or whose file changed since its clean stop.
// Close-time maintenance for id is cancelled first.
func (s *Service) SnapshotClosed(ctx context.Context, id string) (txid uint64, checksum int64, err error) {
	if !meta.ValidID(id) {
		return 0, 0, meta.ErrInvalidID
	}
	s.mu.Lock()
	_, active := s.reps[id]
	_, dead := s.dead[id]
	s.mu.Unlock()
	if active || dead {
		return 0, 0, fmt.Errorf("backup: cannot snapshot %s while it is replicating", id)
	}
	s.cancelMaintenance(id)
	unlock, err := s.locks.lock(ctx, id)
	if err != nil {
		return 0, 0, fmt.Errorf("backup: snapshot %s: %w", id, err)
	}
	defer unlock()
	// The clean-stop save may still be queued.
	if err := s.o.Meta.FlushBackupStates(ctx); err != nil {
		return 0, 0, fmt.Errorf("flush backup states: %w", err)
	}
	st, err := s.o.Meta.GetBackupState(ctx, id)
	if err != nil {
		return 0, 0, fmt.Errorf("read backup state: %w", err)
	}
	path := s.dbPath(id)
	walPath := path + "-wal"
	if fi, err := os.Stat(walPath); err == nil && fi.Size() > 0 {
		return 0, 0, fmt.Errorf("%w: the WAL holds frames", ErrNotClean)
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return 0, 0, err
	}
	sum, err := fileCRC64(path)
	if err != nil {
		return 0, 0, err
	}
	newChain := false
	switch {
	case st.Chain > 0 && st.CleanChecksum != nil:
		if *st.CleanChecksum != sum {
			return 0, 0, fmt.Errorf("%w: the file changed since its clean stop", ErrNotClean)
		}
		txid = st.TXID
	case st.Chain == 0:
		newChain = true
	default:
		return 0, 0, ErrNotClean
	}
	now := s.o.Now()
	// Strictly after the last sync and snapshot, so a restore as of either
	// time picks the files they belong to.
	ts := now
	for _, t := range []*time.Time{st.LastSyncAt, st.LastSnapshotAt} {
		if t != nil && t.Add(time.Millisecond).After(ts) {
			ts = t.Add(time.Millisecond)
		}
	}
	pageSize, commit, err := snapshotDims(path, walPath, WALPos{})
	if err != nil {
		return 0, 0, err
	}
	put := func(txid uint64, create bool) error {
		info := LTXInfo{PageSize: pageSize, Commit: commit, MinTXID: 1, MaxTXID: txid, Timestamp: ts}
		return putLTX(ctx, s.o.Store, id, LTXKey(id, SnapshotLevel, 1, txid), info, create, func(yield func(uint32, []byte) error) error {
			ps, c, err := ReadSnapshot(path, walPath, WALPos{}, yield)
			if err != nil {
				return err
			}
			if ps != pageSize || c != commit {
				return fmt.Errorf("backup: snapshot is %d pages of %d bytes, expected %d of %d", c, ps, commit, pageSize)
			}
			return nil
		})
	}
	if newChain {
		// Create-only above every stored file, as a replicator's new chain.
		for attempt := 0; ; attempt++ {
			maxStored, err := maxStoredTXID(ctx, s.o.Store, id)
			if err != nil {
				return 0, 0, err
			}
			txid = max(st.TXID, maxStored) + 1
			err = put(txid, true)
			if errors.Is(err, ErrExists) && attempt == 0 {
				continue
			}
			if err != nil {
				return 0, 0, fmt.Errorf("upload snapshot: %w", err)
			}
			break
		}
	} else if err := put(txid, false); err != nil {
		return 0, 0, fmt.Errorf("upload snapshot: %w", err)
	}
	key := LTXKey(id, SnapshotLevel, 1, txid)
	stored, err := storedSnapshotChecksum(ctx, s.o.Store, key, txid, commit, pageSize)
	if err != nil {
		return 0, 0, fmt.Errorf("verify snapshot %s: %w", key, err)
	}
	if stored != sum {
		return 0, 0, fmt.Errorf("verify snapshot %s: stored snapshot has checksum %d, local file %d", key, stored, sum)
	}
	next := st
	next.DatabaseID = id
	next.LastSnapshotAt = &ts
	next.UpdatedAt = now
	if newChain {
		next.Chain++
		next.TXID = txid
		setPos(&next, WALPos{})
		next.Sealed = false
		next.CleanChecksum = &sum
		next.LastSyncAt = &ts
	}
	if err := s.o.Meta.PutBackupStateUrgent(ctx, next); err != nil {
		return 0, 0, fmt.Errorf("save backup state: %w", err)
	}
	if newChain {
		slog.Info("backup: chain started from a closed database", "id", id, "chain", next.Chain, "txid", txid)
	}
	return txid, stored, nil
}

// storedSnapshotChecksum reads the snapshot at key from st, checks its header
// and its LTX file checksum, and returns the CRC-64 of the database it
// holds. The lock page, never stored, counts as zeros, as in the file.
func storedSnapshotChecksum(ctx context.Context, st Store, key string, txid uint64, commit, pageSize uint32) (int64, error) {
	rc, err := st.Get(ctx, key)
	if err != nil {
		return 0, err
	}
	defer rc.Close()
	dec := ltx.NewDecoder(bufio.NewReaderSize(rc, 1<<20))
	dec.SetRetainPageIndex(false)
	if err := dec.DecodeHeader(); err != nil {
		return 0, fmt.Errorf("decode ltx header: %w", err)
	}
	hdr := dec.Header()
	if hdr.PageSize != pageSize || hdr.Commit != commit || uint64(hdr.MinTXID) != 1 || uint64(hdr.MaxTXID) != txid {
		return 0, fmt.Errorf("header is %d pages of %d bytes at %d..%d, expected %d of %d at 1..%d",
			hdr.Commit, hdr.PageSize, hdr.MinTXID, hdr.MaxTXID, commit, pageSize, txid)
	}
	h := crc64.New(crcTable)
	buf := make([]byte, pageSize)
	zero := make([]byte, pageSize)
	next := uint32(1)
	for {
		var ph ltx.PageHeader
		if err := dec.DecodePage(&ph, buf); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return 0, fmt.Errorf("decode ltx page: %w", err)
		}
		if ph.Pgno < next || ph.Pgno > commit {
			return 0, fmt.Errorf("page %d out of order", ph.Pgno)
		}
		for ; next < ph.Pgno; next++ {
			if next != lockPgno(pageSize) {
				return 0, fmt.Errorf("page %d missing", next)
			}
			h.Write(zero)
		}
		h.Write(buf)
		next++
	}
	for ; next <= commit; next++ {
		if next != lockPgno(pageSize) {
			return 0, fmt.Errorf("page %d missing", next)
		}
		h.Write(zero)
	}
	if err := dec.Close(); err != nil {
		return 0, fmt.Errorf("verify ltx: %w", err)
	}
	return int64(h.Sum64()), nil
}

// WriteOffloadManifest writes the manifest of id's current row with offload
// point p, before the row is marked offloaded. It holds the id lock, like
// WriteManifestOf, and leaves the pending flag as it is. It returns
// ErrReleased, writing nothing, for a released row.
func (s *Service) WriteOffloadManifest(ctx context.Context, id string, p meta.OffloadPoint) error {
	lctx, cancel := context.WithTimeout(ctx, manifestTimeout)
	unlock, err := s.locks.lock(lctx, id)
	cancel()
	if err != nil {
		return fmt.Errorf("wait for manifest lock: %w", err)
	}
	defer unlock()
	d, err := manifestRow(ctx, s.o.Meta, id)
	if err != nil {
		return err
	}
	if d == nil || d.PurgedAt != nil {
		return meta.ErrNotFound
	}
	if d.State == meta.StateReleased {
		return ErrReleased
	}
	m, err := manifestFor(ctx, s.o.Meta, *d, false)
	if err != nil {
		return err
	}
	m.OffloadTXID = p.TXID
	sum := p.Checksum
	m.OffloadChecksum = &sum
	return putManifest(ctx, s.o.Store, m)
}
