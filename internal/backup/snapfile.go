package backup

import (
	"context"
	"fmt"
	"time"
)

// PutSnapshotFile uploads the closed database file at dbPath, with no WAL,
// as the level-9 snapshot at TXID 1 of database id in st. It writes no
// manifest or backup state; RestoreDB can read it back. Benchmarks use it
// to build a restorable backup without a Service.
func PutSnapshotFile(ctx context.Context, st Store, id, dbPath string) error {
	pageSize, commit, err := snapshotDims(dbPath, "", WALPos{})
	if err != nil {
		return err
	}
	info := LTXInfo{PageSize: pageSize, Commit: commit, MinTXID: 1, MaxTXID: 1, Timestamp: time.Now()}
	err = putLTX(ctx, st, id, LTXKey(id, SnapshotLevel, 1, 1), info, true, func(yield func(uint32, []byte) error) error {
		return readSnapshotAs(dbPath, "", WALPos{}, pageSize, commit, yield)
	})
	if err != nil {
		return fmt.Errorf("upload snapshot: %w", err)
	}
	return nil
}
