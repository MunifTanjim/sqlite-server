package backup

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

// probeInterval is how often the bucket probe runs. A variable so tests can
// shorten it.
var probeInterval = 2 * time.Second

// probeTimeout bounds one probe.
const probeTimeout = 5 * time.Second

// probeLoop runs until Close. Every probeInterval it retries the node
// marker check while StartNodeMarker's check has not passed (unless a check
// found ErrWrongBucket), and, while any
// replicator's last sync failed, reads the node marker: once the bucket
// answers, it kicks every failing replicator, as Unfence does, so writes
// refused during an outage resume within about probeInterval of the bucket
// coming back instead of after each replicator's back-off (up to
// retryMax). One read per probeInterval per node, not per database.
func (s *Service) probeLoop() {
	defer close(s.probeDone)
	t := time.NewTicker(probeInterval)
	defer t.Stop()
	var missingLogged bool
	bucketUp := true
	for {
		select {
		case <-s.probeStop:
			return
		case <-t.C:
		}
		if s.markerPending() {
			ctx, cancel := context.WithTimeout(context.Background(), probeTimeout)
			err := s.checkNodeMarker(ctx)
			cancel()
			switch {
			case err == nil:
				slog.Info("backup: node marker checked", "node", s.o.NodeID)
			case errors.Is(err, ErrWrongBucket):
				// markerPending is false from now on: no more checks.
				slog.Error("backup: absent ownership records are never acted on; fix --backup-url or --node-id and restart the server", "error", err)
			case errors.Is(err, ErrNoNodeMarker):
				if !missingLogged {
					missingLogged = true
					slog.Error("backup: absent ownership records are never acted on until this is fixed and the server restarted", "error", err)
				}
			}
		}
		bucketUp = s.kickIfBucketAnswers(bucketUp)
	}
}

// kickIfBucketAnswers reads the node marker while any replicator is
// failing and reports whether the bucket answered (wasUp when nothing is
// failing). When it answers, it kicks the failing replicators: all of them
// when the previous probe got no answer (the bucket is back), otherwise
// only those it has not kicked since their last successful sync, so a
// failure the bucket's reads do not show (writes refused, say) still backs
// off as usual instead of retrying every probeInterval.
func (s *Service) kickIfBucketAnswers(wasUp bool) bool {
	failing := s.failingRunners()
	if len(failing) == 0 {
		return wasUp
	}
	ctx, cancel := context.WithTimeout(context.Background(), probeTimeout)
	defer cancel()
	rc, err := s.raw.Get(ctx, NodeMarkerKey(s.o.NodeID))
	if err == nil {
		rc.Close()
	} else if !errors.Is(err, ErrNotExist) {
		return false
	}
	var kicked int
	for _, ru := range failing {
		if wasUp && ru.probeKicked.Load() {
			continue
		}
		ru.probeKicked.Store(true)
		select {
		case ru.kick <- struct{}{}:
			kicked++
		default:
		}
	}
	if kicked > 0 {
		s.probeKicks.Add(int64(kicked))
		slog.Info("backup: bucket answers; retrying failed syncs now", "databases", kicked)
	}
	return true
}

// failingRunners returns the running replicators whose last sync failed.
func (s *Service) failingRunners() []*runner {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*runner
	for _, ru := range s.reps {
		if ru.failing.Load() {
			out = append(out, ru)
		}
	}
	return out
}
