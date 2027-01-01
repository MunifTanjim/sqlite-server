package backup

import (
	"context"
	"log/slog"
	"time"
)

// Close-time maintenance runs on a few workers after Stop returns, so a
// database closes, and can reopen, as soon as its final sync is done.
const (
	maintWorkers   = 4
	maintQueueSize = 4096
)

// maintJob is one database's close-time compaction and retention pass.
type maintJob struct {
	id      string
	rep     *walReplicator
	ctx     context.Context
	cancel  context.CancelFunc
	running bool          // set by the worker under Service.mu
	done    chan struct{} // closed when the worker is finished with the job
}

// queueMaintenance queues a maintenance pass for id unless one is queued or
// running, the last close-time pass failed within maintRetry, or the queue
// is full; a skipped pass runs on the replicator's schedule after the next
// open.
func (s *Service) queueMaintenance(id string, rep *walReplicator) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.maint[id] != nil || s.fenced[id] {
		return
	}
	if at, ok := s.maintFailed[id]; ok && s.o.Now().Sub(at) < maintRetry {
		return
	}
	s.maintOnce.Do(s.startMaintWorkersLocked)
	ctx, cancel := context.WithCancel(s.maintCtx)
	j := &maintJob{id: id, rep: rep, ctx: ctx, cancel: cancel, done: make(chan struct{})}
	select {
	case s.maintQ <- j:
		s.maint[id] = j
	default:
		cancel()
		slog.Warn("backup: maintenance queue full; skipping close-time maintenance", "id", id)
	}
}

func (s *Service) startMaintWorkersLocked() {
	s.maintCtx, s.maintStop = context.WithCancel(context.Background())
	s.maintQ = make(chan *maintJob, maintQueueSize)
	s.maint = map[string]*maintJob{}
	s.maintFailed = map[string]time.Time{}
	for range maintWorkers {
		s.maintWG.Add(1)
		go s.maintWorker()
	}
}

func (s *Service) maintWorker() {
	defer s.maintWG.Done()
	for j := range s.maintQ {
		s.runMaintenance(j)
	}
}

func (s *Service) runMaintenance(j *maintJob) {
	defer close(j.done)
	defer j.cancel()
	s.mu.Lock()
	if s.maint[j.id] != j || j.ctx.Err() != nil {
		s.mu.Unlock()
		return
	}
	j.running = true
	s.mu.Unlock()
	ctx, cancel := context.WithTimeout(j.ctx, closeMaintenanceTimeout)
	failed := j.rep.maintain(ctx, true)
	cancel()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.maint[j.id] == j {
		delete(s.maint, j.id)
	}
	switch {
	case !failed:
		delete(s.maintFailed, j.id)
	case j.ctx.Err() == nil:
		s.maintFailed[j.id] = s.o.Now()
	}
}

// cancelMaintenance cancels id's queued or running maintenance and waits for
// a running pass to stop, so the caller can touch id's backups alone.
func (s *Service) cancelMaintenance(id string) {
	s.mu.Lock()
	j := s.maint[id]
	if j == nil {
		s.mu.Unlock()
		return
	}
	delete(s.maint, id)
	j.cancel()
	running := j.running
	s.mu.Unlock()
	if running {
		<-j.done
	}
}

// closeMaintenance stops queueing, cancels every pass and waits for the
// workers to exit.
func (s *Service) closeMaintenance() {
	s.mu.Lock()
	started := s.maintQ != nil
	if started && s.maintStop != nil {
		s.maintStop()
		close(s.maintQ)
		s.maintStop = nil
	}
	s.mu.Unlock()
	if started {
		s.maintWG.Wait()
	}
}
