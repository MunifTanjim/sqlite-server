package metering

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

const (
	defaultSampleInterval = 5 * time.Minute
	startupSamplesPerSec  = 200
)

// DatabaseSize returns the size of the database file plus its WAL. The
// shared-memory file is not counted. A missing file counts as 0.
func DatabaseSize(dataDir, id string) (int64, error) {
	if !meta.ValidID(id) {
		return 0, meta.ErrInvalidID
	}
	base := filepath.Join(dataDir, "dbs", id, "data.db")
	var total int64
	for _, p := range []string{base, base + "-wal"} {
		fi, err := os.Stat(p)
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

	mu          sync.Mutex
	pending     map[string]meta.StorageSample
	setStorages func(context.Context, []meta.StorageSample) ([]string, error) // test seam; defaults to Store.SetStorages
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

// QueueOne measures database id now and keeps the sample until the next Flush.
// A later sample for the same id replaces an earlier one.
func (s *Sampler) QueueOne(id string) error {
	n, err := DatabaseSize(s.DataDir, id)
	if err != nil {
		return err
	}
	sm := meta.StorageSample{DatabaseID: id, Bytes: n, At: s.now()}
	s.mu.Lock()
	if s.pending == nil {
		s.pending = map[string]meta.StorageSample{}
	}
	s.pending[id] = sm
	s.mu.Unlock()
	return nil
}

// Flush writes the queued samples in one transaction and then queues each for
// the next usage record. On error the samples are kept, except those replaced
// by a newer QueueOne in the meantime.
func (s *Sampler) Flush(ctx context.Context) error {
	s.mu.Lock()
	batch := s.pending
	s.pending = nil
	s.mu.Unlock()
	if len(batch) == 0 {
		return nil
	}
	samples := make([]meta.StorageSample, 0, len(batch))
	for _, sm := range batch {
		samples = append(samples, sm)
	}
	write := s.setStorages
	if write == nil {
		write = s.Store.SetStorages
	}
	updated, err := write(ctx, samples)
	if err != nil {
		s.mu.Lock()
		if s.pending == nil {
			s.pending = make(map[string]meta.StorageSample, len(batch))
		}
		for id, sm := range batch {
			if _, newer := s.pending[id]; !newer {
				s.pending[id] = sm
			}
		}
		s.mu.Unlock()
		return err
	}
	for _, id := range updated {
		s.Meter.SetStorage(id, batch[id].Bytes)
	}
	return nil
}

// Run samples every non-deleted active database once (at most 200 per second), then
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
		// An offloaded or released database has no local file; its last
		// sample stands.
		if d.State != meta.StateActive {
			continue
		}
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
