package metering

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

const (
	defaultSampleInterval = 5 * time.Minute
	startupSamplesPerSec  = 200
)

// DatabaseSize returns the combined size of the database file and its WAL and
// shared-memory files. Missing files count as 0.
func DatabaseSize(dataDir, id string) (int64, error) {
	if !meta.ValidID(id) {
		return 0, meta.ErrInvalidID
	}
	base := filepath.Join(dataDir, "dbs", id, "data.db")
	var total int64
	for _, suffix := range []string{"", "-wal", "-shm"} {
		fi, err := os.Stat(base + suffix)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return 0, err
		}
		total += fi.Size()
	}
	return total, nil
}

// Sampler records each database's on-disk size in the store and the meter.
type Sampler struct {
	Store    *meta.Store
	Meter    *Meter
	DataDir  string
	Interval time.Duration // default 5m
	Now      func() time.Time
	Logger   *slog.Logger
}

func (s *Sampler) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

func (s *Sampler) logger() *slog.Logger {
	if s.Logger != nil {
		return s.Logger
	}
	return slog.Default()
}

// SampleOne stores the current size of database id and queues it for the next usage record.
func (s *Sampler) SampleOne(ctx context.Context, id string) error {
	n, err := DatabaseSize(s.DataDir, id)
	if err != nil {
		return err
	}
	if err := s.Store.SetStorage(ctx, id, n, s.now()); err != nil {
		return err
	}
	s.Meter.SetStorage(id, n)
	return nil
}

// Run samples every non-deleted database once (at most 200 per second), then
// samples the databases returned by openIDs every Interval, until ctx is done.
func (s *Sampler) Run(ctx context.Context, openIDs func() []string) {
	interval := s.Interval
	if interval <= 0 {
		interval = defaultSampleInterval
	}

	dbs, err := s.Store.ListDatabases(ctx, "")
	if err != nil {
		s.logger().Error("metering: list databases for storage sampling", "err", err)
	}
	pace := time.NewTicker(time.Second / startupSamplesPerSec)
	defer pace.Stop()
	for _, d := range dbs {
		select {
		case <-ctx.Done():
			return
		case <-pace.C:
		}
		s.sample(ctx, d.ID)
	}

	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			for _, id := range openIDs() {
				if ctx.Err() != nil {
					return
				}
				s.sample(ctx, id)
			}
		}
	}
}

func (s *Sampler) sample(ctx context.Context, id string) {
	if err := s.SampleOne(ctx, id); err != nil && ctx.Err() == nil {
		s.logger().Error("metering: sample storage", "db", id, "err", err)
	}
}
