package backup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
)

// ErrFenced is returned for a write to the backup of a database this node
// released or found owned by another node: that backup belongs to the node
// that owns the database now.
var ErrFenced = errors.New("backup: database backup belongs to another node")

// Fence stops every write of this node to the backup of database id: the
// service's store then refuses puts and deletes under dbs/<id>/, and queued
// or running close-time maintenance of id is cancelled. Release fences the
// id once the row is released; callers fence a tombstone, and every
// released row at startup. Ownership records are written through Store,
// which is not fenced.
func (s *Service) Fence(id string) {
	s.fenceMu.Lock()
	if s.fenced == nil {
		s.fenced = map[string]bool{}
	}
	s.fenced[id] = true
	s.fenceMu.Unlock()
	// After the fence is set: a pass queued before it is cancelled here,
	// and queueMaintenance sees the fence from now on.
	s.cancelMaintenance(id)
}

// Unfence lifts Fence. It is called only when owner.json, read in this
// process, gives a row that is not released to this node: by Release under
// Exclusive, by the ownership check, and by an adopt once its row commits.
// Unfence also wakes the replicator of id, so shipping resumes at once
// instead of after its retry back-off. Callers that decide from reads of
// the row use UnfenceIf.
func (s *Service) Unfence(id string) {
	s.fenceMu.Lock()
	delete(s.fenced, id)
	s.fenceMu.Unlock()
	s.mu.Lock()
	ru := s.reps[id]
	s.mu.Unlock()
	if ru != nil {
		select {
		case ru.kick <- struct{}{}:
		default:
		}
	}
}

// Locked runs fn holding the per-id lock that manifest writes, Purge and
// Release's change of the row to released hold. A fence decision made
// under it cannot interleave with that change. The wait for the lock is
// bounded by manifestTimeout.
func (s *Service) Locked(ctx context.Context, id string, fn func() error) error {
	lctx, cancel := context.WithTimeout(ctx, manifestTimeout)
	unlock, err := s.locks.lock(lctx, id)
	cancel()
	if err != nil {
		return fmt.Errorf("wait for id lock: %w", err)
	}
	defer unlock()
	return fn()
}

// UnfenceIf lifts the fence of id when ok, run under Locked, reports true.
// ok should read the row again: a release that marked it released before
// the lock was taken has fenced it, and the fence must stay.
func (s *Service) UnfenceIf(ctx context.Context, id string, ok func() (bool, error)) (bool, error) {
	var lifted bool
	err := s.Locked(ctx, id, func() error {
		yes, err := ok()
		if err != nil || !yes {
			return err
		}
		s.Unfence(id)
		lifted = true
		return nil
	})
	return lifted, err
}

// FenceAtStart fences every database in the meta database that is not
// purged. It runs at startup, before any replicator or background loop, so
// fences do not depend on anything else succeeding. Released databases stay
// fenced for good. Each other database stays fenced until a check of its
// ownership record in this process confirms that this node owns it, and
// Unfence lifts the fence (see tier.Tierer.Prepare): a node started again
// after its databases were adopted elsewhere must not upload before it
// knows.
func (s *Service) FenceAtStart(ctx context.Context) error {
	ids, err := s.o.Meta.ListUnpurged(ctx)
	if err != nil {
		return fmt.Errorf("backup: list databases: %w", err)
	}
	for _, id := range ids {
		s.Fence(id)
	}
	return nil
}

// SetOwnerCheck sets the function a manifest write of a fenced database
// calls first, so a database fenced at startup and never opened can still
// have its manifest written once its ownership is confirmed. fn must not
// write a manifest of id itself. Set it before any manifest write.
func (s *Service) SetOwnerCheck(fn func(ctx context.Context, id string) error) {
	s.mu.Lock()
	s.ownerCheck = fn
	s.mu.Unlock()
}

// checkOwner runs the owner check set by SetOwnerCheck for a fenced id. Its
// error is not returned: the write that follows is refused while the id
// stays fenced.
func (s *Service) checkOwner(ctx context.Context, id string) {
	s.mu.Lock()
	fn := s.ownerCheck
	s.mu.Unlock()
	if fn != nil && s.Fenced(id) {
		_ = fn(ctx, id)
	}
}

// Fenced reports whether id is fenced.
func (s *Service) Fenced(id string) bool {
	s.fenceMu.RLock()
	defer s.fenceMu.RUnlock()
	return s.fenced[id]
}

// fencedStore is the store the service writes through. It refuses writes
// and deletes under the prefix of a fenced database.
type fencedStore struct {
	Store
	s *Service
}

// check returns ErrFenced when key, or prefix, is under a fenced database.
func (f fencedStore) check(key string) error {
	rest, ok := strings.CutPrefix(key, "dbs/")
	if !ok {
		return nil
	}
	id, _, _ := strings.Cut(rest, "/")
	if id != "" && f.s.Fenced(id) {
		return ErrFenced
	}
	return nil
}

func (f fencedStore) Put(ctx context.Context, key string, r io.Reader) error {
	if err := f.check(key); err != nil {
		return err
	}
	return f.Store.Put(ctx, key, r)
}

func (f fencedStore) PutIfNotExist(ctx context.Context, key string, r io.Reader) error {
	if err := f.check(key); err != nil {
		return err
	}
	return f.Store.PutIfNotExist(ctx, key, r)
}

func (f fencedStore) PutIfVersion(ctx context.Context, key string, r io.Reader, version string) error {
	if err := f.check(key); err != nil {
		return err
	}
	return f.Store.PutIfVersion(ctx, key, r, version)
}

func (f fencedStore) Delete(ctx context.Context, key string) error {
	if err := f.check(key); err != nil {
		return err
	}
	return f.Store.Delete(ctx, key)
}

func (f fencedStore) DeletePrefix(ctx context.Context, prefix string) error {
	if err := f.check(prefix); err != nil {
		return err
	}
	return f.Store.DeletePrefix(ctx, prefix)
}
