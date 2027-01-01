package backup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"time"

	"github.com/superfly/ltx"
	"gocloud.dev/gcerrors"
)

// ltxFile is a stored LTX file.
type ltxFile struct {
	key      string
	level    int
	min, max uint64
	size     int64
}

// listLTX returns the LTX files of database id, sorted by level, then TXID.
func listLTX(ctx context.Context, s Store, id string) ([]ltxFile, error) {
	objs, err := s.List(ctx, DBRoot(id)+"/ltx/")
	if err != nil {
		return nil, err
	}
	var files []ltxFile
	for _, o := range objs {
		level, min, max, ok := ParseLTXKey(o.Key)
		if !ok {
			continue
		}
		files = append(files, ltxFile{key: o.Key, level: level, min: min, max: max, size: o.Size})
	}
	sort.Slice(files, func(i, j int) bool {
		a, b := files[i], files[j]
		if a.level != b.level {
			return a.level < b.level
		}
		if a.min != b.min {
			return a.min < b.min
		}
		return a.max < b.max
	})
	return files, nil
}

func readInfo(ctx context.Context, s Store, key string) (LTXInfo, error) {
	rc, err := s.GetRange(ctx, key, 0, ltx.HeaderSize)
	if err != nil {
		return LTXInfo{}, err
	}
	defer rc.Close()
	return ReadLTXInfo(rc)
}

type timedFile struct {
	ltxFile
	ts time.Time
}

// compactHour merges level-0 files of completed UTC hours that level 1 does
// not cover yet into one level-1 file per run. A run lies within one hour,
// has contiguous TXIDs and never spans a snapshot's MaxTXID, so a restore
// cannot apply files of an older chain over a newer snapshot.
func compactHour(ctx context.Context, s Store, id string, now time.Time) error {
	files, err := listLTX(ctx, s, id)
	if err != nil {
		return err
	}
	var l0 []ltxFile
	var l1 []ltxFile
	var snaps []uint64
	for _, f := range files {
		switch f.level {
		case 0:
			l0 = append(l0, f)
		case 1:
			l1 = append(l1, f)
		case SnapshotLevel:
			snaps = append(snaps, f.max)
		}
	}
	sort.Slice(snaps, func(i, j int) bool { return snaps[i] < snaps[j] })

	covered := func(f ltxFile) bool {
		for _, c := range l1 {
			if c.min <= f.max && f.min <= c.max {
				return true
			}
		}
		return false
	}
	// segment is the number of snapshots strictly below the file's range.
	segment := func(f ltxFile) int {
		return sort.Search(len(snaps), func(i int) bool { return snaps[i] >= f.min })
	}

	curHour := now.UTC().Truncate(time.Hour)
	var runs [][]timedFile
	var run []timedFile
	flush := func() {
		if len(run) > 0 {
			runs = append(runs, run)
			run = nil
		}
	}
	for _, f := range l0 {
		if covered(f) {
			flush()
			continue
		}
		info, err := readInfo(ctx, s, f.key)
		if err != nil {
			return fmt.Errorf("read header of %s: %w", f.key, err)
		}
		tf := timedFile{ltxFile: f, ts: info.Timestamp}
		if len(run) > 0 {
			prev := run[len(run)-1]
			if f.min != prev.max+1 ||
				!tf.ts.UTC().Truncate(time.Hour).Equal(prev.ts.UTC().Truncate(time.Hour)) ||
				segment(f) != segment(prev.ltxFile) {
				flush()
			}
		}
		run = append(run, tf)
	}
	flush()

	for _, run := range runs {
		if !run[0].ts.UTC().Truncate(time.Hour).Before(curHour) {
			continue
		}
		if err := compactRun(ctx, s, id, run); err != nil {
			return err
		}
	}
	return nil
}

func compactRun(ctx context.Context, s Store, id string, run []timedFile) (err error) {
	var readers []io.Reader
	for _, f := range run {
		rc, err := s.Get(ctx, f.key)
		if err != nil {
			return fmt.Errorf("get %s: %w", f.key, err)
		}
		defer rc.Close()
		readers = append(readers, rc)
	}
	pr, pw := io.Pipe()
	done := make(chan struct{})
	// Registered after the readers' Close, so it runs first: the compactor
	// is unblocked and has returned before its readers are closed.
	defer func() {
		pr.CloseWithError(errUploadEnded)
		<-done
	}()
	go func() {
		defer close(done)
		comp, err := ltx.NewCompactor(pw, readers)
		if err == nil {
			comp.HeaderFlags = ltx.HeaderFlagNoChecksum
			err = comp.Compact(ctx)
		}
		pw.CloseWithError(err)
	}()
	key := LTXKey(id, 1, run[0].min, run[len(run)-1].max)
	if err := s.Put(ctx, key, pr); err != nil {
		return fmt.Errorf("compact into %s: %w", key, err)
	}
	return nil
}

// applyRetention deletes files older than the retention window. S is the
// newest snapshot at least retention old; every file with MaxTXID <= S's,
// except S itself, is deleted. Without such a snapshot nothing is deleted.
func applyRetention(ctx context.Context, s Store, id string, now time.Time, retention time.Duration) error {
	files, err := listLTX(ctx, s, id)
	if err != nil {
		return err
	}
	cutoff := now.Add(-retention)
	var best *ltxFile
	var bestTS time.Time
	for i, f := range files {
		if f.level != SnapshotLevel {
			continue
		}
		info, err := readInfo(ctx, s, f.key)
		if err != nil {
			return fmt.Errorf("read header of %s: %w", f.key, err)
		}
		if info.Timestamp.After(cutoff) {
			continue
		}
		if best == nil || info.Timestamp.After(bestTS) || (info.Timestamp.Equal(bestTS) && f.max > best.max) {
			best, bestTS = &files[i], info.Timestamp
		}
	}
	if best == nil {
		return nil
	}
	var errs []error
	for _, f := range files {
		if f.max > best.max || f.key == best.key {
			continue
		}
		if err := s.Delete(ctx, f.key); err != nil && !errors.Is(err, ErrNotExist) && gcerrors.Code(err) != gcerrors.NotFound {
			errs = append(errs, fmt.Errorf("delete %s: %w", f.key, err))
		}
	}
	return errors.Join(errs...)
}
