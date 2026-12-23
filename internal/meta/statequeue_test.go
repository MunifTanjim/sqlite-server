package meta

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// setStateHook installs putStateHook. Call it before opening the store so the
// restore runs after the store's Close.
func setStateHook(t *testing.T, fn func(BackupState) error) {
	t.Helper()
	prev := putStateHook
	putStateHook = fn
	t.Cleanup(func() { putStateHook = prev })
}

// blocker holds the worker inside the hook while it writes the id "block".
type blocker struct {
	entered, release chan struct{}
	once             sync.Once
}

func newBlocker() *blocker {
	return &blocker{entered: make(chan struct{}), release: make(chan struct{})}
}

func (bl *blocker) hook(b BackupState) error {
	if b.DatabaseID == "block" {
		close(bl.entered)
		<-bl.release
	}
	return nil
}

func (bl *blocker) unblock() { bl.once.Do(func() { close(bl.release) }) }

// start queues the "block" save and waits until the worker holds it. The
// returned channel receives that save's result.
func (bl *blocker) start(t *testing.T, s *Store) <-chan error {
	t.Helper()
	t.Cleanup(bl.unblock)
	res := make(chan error, 1)
	go func() { res <- s.PutBackupState(context.Background(), BackupState{DatabaseID: "block"}) }()
	select {
	case <-bl.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not take the blocking save")
	}
	return res
}

func queued(s *Store) int {
	q := s.states
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.urgent) + len(q.routine)
}

func waitQueued(t *testing.T, s *Store, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for queued(s) < n {
		if time.Now().After(deadline) {
			t.Fatalf("queued = %d, want %d", queued(s), n)
		}
		time.Sleep(time.Millisecond)
	}
}

func wantTXID(t *testing.T, s *Store, id string, want uint64) {
	t.Helper()
	b, err := s.GetBackupState(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	if b.TXID != want {
		t.Fatalf("%s: txid = %d, want %d", id, b.TXID, want)
	}
}

func wantAbsent(t *testing.T, s *Store, id string) {
	t.Helper()
	b, err := s.GetBackupState(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	if b.DatabaseID != "" {
		t.Fatalf("%s: stored %+v", id, b)
	}
}

func TestStateQueueBatches(t *testing.T) {
	bl := newBlocker()
	setStateHook(t, bl.hook)
	s := openTest(t)
	blockRes := bl.start(t, s)
	before := s.states.stateTxns.Load()

	const n = 300
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		go func() {
			errs <- s.PutBackupState(context.Background(), BackupState{DatabaseID: fmt.Sprintf("d%03d", i), TXID: uint64(i + 1)})
		}()
	}
	waitQueued(t, s, n)
	bl.unblock()
	if err := <-blockRes; err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < n; i++ {
		wantTXID(t, s, fmt.Sprintf("d%03d", i), uint64(i+1))
	}
	if d := s.states.stateTxns.Load() - before; d > 3 {
		t.Fatalf("transactions = %d, want <= 3", d)
	}
}

func TestStateQueueUrgentFirst(t *testing.T) {
	bl := newBlocker()
	var mu sync.Mutex
	var seen []string
	setStateHook(t, func(b BackupState) error {
		if err := bl.hook(b); err != nil {
			return err
		}
		mu.Lock()
		seen = append(seen, b.DatabaseID)
		mu.Unlock()
		return nil
	})
	s := openTest(t)
	blockRes := bl.start(t, s)

	const n = 300
	errs := make(chan error, n+1)
	for i := 0; i < n; i++ {
		go func() {
			errs <- s.PutBackupState(context.Background(), BackupState{DatabaseID: fmt.Sprintf("r%03d", i)})
		}()
	}
	waitQueued(t, s, n)
	go func() { errs <- s.PutBackupStateUrgent(context.Background(), BackupState{DatabaseID: "u"}) }()
	waitQueued(t, s, n+1)
	bl.unblock()
	if err := <-blockRes; err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n+1; i++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	idx := -1
	for i, id := range seen {
		if id == "u" {
			idx = i
		}
	}
	// seen[0] is "block"; the next batch holds up to maxStateBatch items.
	if idx < 1 || idx > maxStateBatch {
		t.Fatalf("u at index %d of %d", idx, len(seen))
	}
}

func TestStateQueueCoalesces(t *testing.T) {
	bl := newBlocker()
	var mu sync.Mutex
	seenA := 0
	setStateHook(t, func(b BackupState) error {
		if err := bl.hook(b); err != nil {
			return err
		}
		if b.DatabaseID == "a" {
			mu.Lock()
			seenA++
			mu.Unlock()
		}
		return nil
	})
	s := openTest(t)
	blockRes := bl.start(t, s)

	errs := make(chan error, 2)
	go func() { errs <- s.PutBackupState(context.Background(), BackupState{DatabaseID: "a", TXID: 1}) }()
	waitQueued(t, s, 1)
	go func() { errs <- s.PutBackupState(context.Background(), BackupState{DatabaseID: "a", TXID: 2}) }()
	waitQueued(t, s, 2)
	bl.unblock()
	if err := <-blockRes; err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	wantTXID(t, s, "a", 2)
	mu.Lock()
	defer mu.Unlock()
	if seenA != 1 {
		t.Fatalf("hook saw a %d times, want 1", seenA)
	}
}

func TestStateQueueBatchFailureRetriesEach(t *testing.T) {
	bl := newBlocker()
	errBad := errors.New("bad state")
	setStateHook(t, func(b BackupState) error {
		if err := bl.hook(b); err != nil {
			return err
		}
		if b.DatabaseID == "bad" {
			return errBad
		}
		return nil
	})
	s := openTest(t)
	blockRes := bl.start(t, s)

	ids := []string{"a", "bad", "b"}
	errs := make([]chan error, len(ids))
	for i, id := range ids {
		errs[i] = make(chan error, 1)
		go func() { errs[i] <- s.PutBackupState(context.Background(), BackupState{DatabaseID: id, TXID: 9}) }()
		waitQueued(t, s, i+1)
	}
	bl.unblock()
	if err := <-blockRes; err != nil {
		t.Fatal(err)
	}
	if err := <-errs[0]; err != nil {
		t.Fatalf("a: %v", err)
	}
	if err := <-errs[1]; !errors.Is(err, errBad) {
		t.Fatalf("bad: got %v", err)
	}
	if err := <-errs[2]; err != nil {
		t.Fatalf("b: %v", err)
	}
	wantTXID(t, s, "a", 9)
	wantTXID(t, s, "b", 9)
	wantAbsent(t, s, "bad")
}

func TestStateQueueCancelBeforeTaken(t *testing.T) {
	bl := newBlocker()
	setStateHook(t, bl.hook)
	s := openTest(t)

	done, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.PutBackupState(done, BackupState{DatabaseID: "x"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled ctx: got %v", err)
	}
	wantAbsent(t, s, "x")

	blockRes := bl.start(t, s)
	ctx, cancel := context.WithCancel(context.Background())
	res := make(chan error, 1)
	go func() { res <- s.PutBackupState(ctx, BackupState{DatabaseID: "a"}) }()
	waitQueued(t, s, 1)
	cancel()
	if err := <-res; !errors.Is(err, context.Canceled) {
		t.Fatalf("a: got %v", err)
	}
	bl.unblock()
	if err := <-blockRes; err != nil {
		t.Fatal(err)
	}
	// A later save is written after the worker has passed "a".
	if err := s.PutBackupState(context.Background(), BackupState{DatabaseID: "z"}); err != nil {
		t.Fatal(err)
	}
	wantAbsent(t, s, "a")
}

func TestStateQueueCancelAfterTaken(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	setStateHook(t, func(b BackupState) error {
		if b.DatabaseID == "a" && b.TXID == 1 {
			once.Do(func() { close(entered) })
			<-release
		}
		return nil
	})
	s := openTest(t)

	ctx, cancel := context.WithCancel(context.Background())
	res := make(chan error, 1)
	go func() { res <- s.PutBackupState(ctx, BackupState{DatabaseID: "a", TXID: 1}) }()
	<-entered
	cancel()
	if err := <-res; !errors.Is(err, context.Canceled) {
		t.Fatalf("a: got %v", err)
	}
	close(release)
	// The taken save may still commit, but a later save for a wins.
	if err := s.PutBackupState(context.Background(), BackupState{DatabaseID: "a", TXID: 2}); err != nil {
		t.Fatal(err)
	}
	wantTXID(t, s, "a", 2)
}

// Cancelling the newest of two queued saves for an id writes the older one,
// and its caller gets nil.
func TestStateQueueCancelNewestDuplicate(t *testing.T) {
	bl := newBlocker()
	setStateHook(t, bl.hook)
	s := openTest(t)
	blockRes := bl.start(t, s)

	older := make(chan error, 1)
	go func() { older <- s.PutBackupState(context.Background(), BackupState{DatabaseID: "a", TXID: 1}) }()
	waitQueued(t, s, 1)
	ctx, cancel := context.WithCancel(context.Background())
	newer := make(chan error, 1)
	go func() { newer <- s.PutBackupState(ctx, BackupState{DatabaseID: "a", TXID: 2}) }()
	waitQueued(t, s, 2)
	cancel()
	if err := <-newer; !errors.Is(err, context.Canceled) {
		t.Fatalf("newer: got %v", err)
	}
	bl.unblock()
	if err := <-blockRes; err != nil {
		t.Fatal(err)
	}
	if err := <-older; err != nil {
		t.Fatalf("older: %v", err)
	}
	wantTXID(t, s, "a", 1)
}

func TestStateQueueCloseDrains(t *testing.T) {
	bl := newBlocker()
	setStateHook(t, bl.hook)
	path := filepath.Join(t.TempDir(), "meta.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	blockRes := bl.start(t, s)

	const n = 10
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		go func() {
			errs <- s.PutBackupState(context.Background(), BackupState{DatabaseID: fmt.Sprintf("c%d", i), TXID: uint64(i + 1)})
		}()
	}
	waitQueued(t, s, n)
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		s.states.mu.Lock()
		c := s.states.closed
		s.states.mu.Unlock()
		if c {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("Close did not begin")
		}
		time.Sleep(time.Millisecond)
	}
	if err := s.PutBackupState(context.Background(), BackupState{DatabaseID: "late"}); !errors.Is(err, ErrClosed) {
		t.Fatalf("routine after Close: got %v", err)
	}
	if err := s.PutBackupStateUrgent(context.Background(), BackupState{DatabaseID: "late"}); !errors.Is(err, ErrClosed) {
		t.Fatalf("urgent after Close: got %v", err)
	}
	bl.unblock()
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	if err := <-blockRes; err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}

	s2, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	for i := 0; i < n; i++ {
		wantTXID(t, s2, fmt.Sprintf("c%d", i), uint64(i+1))
	}
	wantAbsent(t, s2, "late")
}

func TestStateQueueUrgentTakesOlderRoutineSameID(t *testing.T) {
	bl := newBlocker()
	setStateHook(t, bl.hook)
	s := openTest(t)
	blockRes := bl.start(t, s)

	const n = 300
	errs := make(chan error, n+1)
	for i := 0; i < n-1; i++ {
		go func() {
			errs <- s.PutBackupState(context.Background(), BackupState{DatabaseID: fmt.Sprintf("r%03d", i)})
		}()
	}
	waitQueued(t, s, n-1)
	go func() { errs <- s.PutBackupState(context.Background(), BackupState{DatabaseID: "x", TXID: 1}) }()
	waitQueued(t, s, n)
	go func() { errs <- s.PutBackupStateUrgent(context.Background(), BackupState{DatabaseID: "x", TXID: 2}) }()
	waitQueued(t, s, n+1)
	bl.unblock()
	if err := <-blockRes; err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n+1; i++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	wantTXID(t, s, "x", 2)
}

func TestStateQueueLaterRoutineBeatsEarlierUrgent(t *testing.T) {
	bl := newBlocker()
	setStateHook(t, bl.hook)
	s := openTest(t)
	blockRes := bl.start(t, s)

	errs := make(chan error, 2)
	go func() { errs <- s.PutBackupStateUrgent(context.Background(), BackupState{DatabaseID: "y", TXID: 1}) }()
	waitQueued(t, s, 1)
	go func() { errs <- s.PutBackupState(context.Background(), BackupState{DatabaseID: "y", TXID: 2}) }()
	waitQueued(t, s, 2)
	bl.unblock()
	if err := <-blockRes; err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	wantTXID(t, s, "y", 2)
}

// An urgent save for x left past the batch cap must not overwrite a later
// routine save for x that an earlier batch took with x's first urgent save.
func TestStateQueueUrgentBacklogKeepsSameIDOrder(t *testing.T) {
	bl := newBlocker()
	setStateHook(t, bl.hook)
	s := openTest(t)
	blockRes := bl.start(t, s)

	const n = 300
	errs := make(chan error, n+3)
	go func() { errs <- s.PutBackupStateUrgent(context.Background(), BackupState{DatabaseID: "x", TXID: 1}) }()
	waitQueued(t, s, 1)
	for i := 0; i < n; i++ {
		go func() {
			errs <- s.PutBackupStateUrgent(context.Background(), BackupState{DatabaseID: fmt.Sprintf("u%03d", i)})
		}()
	}
	waitQueued(t, s, n+1)
	go func() { errs <- s.PutBackupStateUrgent(context.Background(), BackupState{DatabaseID: "x", TXID: 2}) }()
	waitQueued(t, s, n+2)
	go func() { errs <- s.PutBackupState(context.Background(), BackupState{DatabaseID: "x", TXID: 3}) }()
	waitQueued(t, s, n+3)
	bl.unblock()
	if err := <-blockRes; err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n+3; i++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	wantTXID(t, s, "x", 3)
}

// recordOrder installs a hook that records the order of written ids, after
// the blocker's "block".
func recordOrder(t *testing.T, bl *blocker) func() []string {
	var mu sync.Mutex
	var seen []string
	setStateHook(t, func(b BackupState) error {
		if err := bl.hook(b); err != nil {
			return err
		}
		mu.Lock()
		seen = append(seen, b.DatabaseID)
		mu.Unlock()
		return nil
	})
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), seen...)
	}
}

func indexOf(ids []string, id string) int {
	for i, v := range ids {
		if v == id {
			return i
		}
	}
	return -1
}

// queueRoutine queues n routine saves r000.. and waits until they are queued
// behind the blocker. The returned channel receives their results.
func queueRoutine(t *testing.T, s *Store, n int) <-chan error {
	t.Helper()
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		go func() {
			errs <- s.PutBackupState(context.Background(), BackupState{DatabaseID: fmt.Sprintf("r%03d", i)})
		}()
	}
	waitQueued(t, s, n)
	return errs
}

func drain(t *testing.T, errs <-chan error, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
}

func TestStateQueuePromoted(t *testing.T) {
	bl := newBlocker()
	order := recordOrder(t, bl)
	s := openTest(t)
	blockRes := bl.start(t, s)

	const n = 300
	errs := queueRoutine(t, s, n)
	promote := make(chan struct{})
	res := make(chan error, 1)
	go func() {
		res <- s.PutBackupStatePromotable(context.Background(), BackupState{DatabaseID: "p", TXID: 7}, promote)
	}()
	waitQueued(t, s, n+1)
	close(promote)
	bl.unblock()
	if err := <-blockRes; err != nil {
		t.Fatal(err)
	}
	if err := <-res; err != nil {
		t.Fatal(err)
	}
	drain(t, errs, n)
	// seen[0] is "block"; the next batch holds up to maxStateBatch items.
	if idx := indexOf(order(), "p"); idx < 1 || idx > maxStateBatch {
		t.Fatalf("p at index %d", idx)
	}
	wantTXID(t, s, "p", 7)
}

func TestStateQueuePromoteAfterTaken(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var mu sync.Mutex
	seenP := 0
	setStateHook(t, func(b BackupState) error {
		if b.DatabaseID == "p" {
			mu.Lock()
			seenP++
			mu.Unlock()
			close(entered)
			<-release
		}
		return nil
	})
	s := openTest(t)

	promote := make(chan struct{})
	res := make(chan error, 1)
	go func() {
		res <- s.PutBackupStatePromotable(context.Background(), BackupState{DatabaseID: "p", TXID: 1}, promote)
	}()
	<-entered
	close(promote)
	close(release)
	if err := <-res; err != nil {
		t.Fatal(err)
	}
	if err := s.PutBackupState(context.Background(), BackupState{DatabaseID: "z"}); err != nil {
		t.Fatal(err)
	}
	wantTXID(t, s, "p", 1)
	mu.Lock()
	defer mu.Unlock()
	if seenP != 1 {
		t.Fatalf("p written %d times, want 1", seenP)
	}
}

func TestStateQueuePromotableNil(t *testing.T) {
	bl := newBlocker()
	order := recordOrder(t, bl)
	s := openTest(t)
	blockRes := bl.start(t, s)

	const n = 300
	errs := queueRoutine(t, s, n)
	res := make(chan error, 1)
	go func() {
		res <- s.PutBackupStatePromotable(context.Background(), BackupState{DatabaseID: "p", TXID: 7}, nil)
	}()
	waitQueued(t, s, n+1)
	bl.unblock()
	if err := <-blockRes; err != nil {
		t.Fatal(err)
	}
	if err := <-res; err != nil {
		t.Fatal(err)
	}
	drain(t, errs, n)
	if idx := indexOf(order(), "p"); idx != n+1 {
		t.Fatalf("p at index %d, want %d (after the routine backlog)", idx, n+1)
	}
	wantTXID(t, s, "p", 7)
}

// A delete queued while the worker holds a put for the same id is written
// after it.
func TestStateQueueDeleteAfterTakenPut(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	setStateHook(t, func(b BackupState) error {
		if b.DatabaseID == "a" {
			once.Do(func() { close(entered) })
			<-release
		}
		return nil
	})
	s := openTest(t)
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)

	putRes := make(chan error, 1)
	go func() { putRes <- s.PutBackupState(context.Background(), BackupState{DatabaseID: "a", TXID: 1}) }()
	<-entered
	delRes := make(chan error, 1)
	go func() { delRes <- s.DeleteBackupState(context.Background(), "a") }()
	waitQueued(t, s, 1)
	unblock()
	if err := <-putRes; err != nil {
		t.Fatalf("put: %v", err)
	}
	if err := <-delRes; err != nil {
		t.Fatalf("delete: %v", err)
	}
	wantAbsent(t, s, "a")
}

// Within a batch the last queued put or delete for an id decides.
func TestStateQueueDeleteCoalesces(t *testing.T) {
	bl := newBlocker()
	setStateHook(t, bl.hook)
	s := openTest(t)
	if err := s.PutBackupState(context.Background(), BackupState{DatabaseID: "a", TXID: 1}); err != nil {
		t.Fatal(err)
	}
	blockRes := bl.start(t, s)

	errs := make(chan error, 4)
	steps := []func() error{
		func() error { return s.PutBackupState(context.Background(), BackupState{DatabaseID: "a", TXID: 2}) },
		func() error { return s.DeleteBackupState(context.Background(), "a") },
		func() error { return s.DeleteBackupState(context.Background(), "b") },
		func() error { return s.PutBackupState(context.Background(), BackupState{DatabaseID: "b", TXID: 3}) },
	}
	for i, step := range steps {
		go func() { errs <- step() }()
		waitQueued(t, s, i+1)
	}
	bl.unblock()
	if err := <-blockRes; err != nil {
		t.Fatal(err)
	}
	drain(t, errs, len(steps))
	wantAbsent(t, s, "a")
	wantTXID(t, s, "b", 3)
}

// A panic while writing a batch fails every caller in it and leaves the
// worker running.
func TestStateQueueWritePanic(t *testing.T) {
	bl := newBlocker()
	setStateHook(t, func(b BackupState) error {
		if err := bl.hook(b); err != nil {
			return err
		}
		if b.DatabaseID == "boom" {
			panic("injected")
		}
		return nil
	})
	s := openTest(t)
	blockRes := bl.start(t, s)

	ids := []string{"a", "boom"}
	errs := make([]chan error, len(ids))
	for i, id := range ids {
		errs[i] = make(chan error, 1)
		go func() { errs[i] <- s.PutBackupState(context.Background(), BackupState{DatabaseID: id, TXID: 1}) }()
		waitQueued(t, s, i+1)
	}
	bl.unblock()
	if err := <-blockRes; err != nil {
		t.Fatal(err)
	}
	for i, id := range ids {
		if err := <-errs[i]; err == nil {
			t.Fatalf("%s: got nil error", id)
		}
	}
	if err := s.PutBackupState(context.Background(), BackupState{DatabaseID: "c", TXID: 2}); err != nil {
		t.Fatal(err)
	}
	wantTXID(t, s, "c", 2)
	wantAbsent(t, s, "boom")
}

func flushAsync(s *Store, ctx context.Context) <-chan error {
	res := make(chan error, 1)
	go func() { res <- s.FlushBackupStates(ctx) }()
	return res
}

func wantFlushPending(t *testing.T, res <-chan error) {
	t.Helper()
	select {
	case err := <-res:
		t.Fatalf("flush returned %v before the writes were done", err)
	case <-time.After(50 * time.Millisecond):
	}
}

// Flush waits for a save the worker took after its caller gave up.
func TestStateQueueFlushWaitsForTakenSave(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	setStateHook(t, func(b BackupState) error {
		if b.DatabaseID == "a" {
			once.Do(func() { close(entered) })
			<-release
		}
		return nil
	})
	s := openTest(t)
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)

	ctx, cancel := context.WithCancel(context.Background())
	putRes := make(chan error, 1)
	go func() { putRes <- s.PutBackupState(ctx, BackupState{DatabaseID: "a", TXID: 1}) }()
	<-entered
	cancel()
	if err := <-putRes; !errors.Is(err, context.Canceled) {
		t.Fatalf("a: got %v", err)
	}
	res := flushAsync(s, context.Background())
	wantFlushPending(t, res)
	unblock()
	if err := <-res; err != nil {
		t.Fatal(err)
	}
	wantTXID(t, s, "a", 1)
}

func TestStateQueueFlushWaitsForQueued(t *testing.T) {
	bl := newBlocker()
	setStateHook(t, bl.hook)
	s := openTest(t)
	blockRes := bl.start(t, s)

	putRes := make(chan error, 1)
	go func() { putRes <- s.PutBackupState(context.Background(), BackupState{DatabaseID: "q", TXID: 4}) }()
	waitQueued(t, s, 1)
	res := flushAsync(s, context.Background())
	wantFlushPending(t, res)
	bl.unblock()
	if err := <-res; err != nil {
		t.Fatal(err)
	}
	wantTXID(t, s, "q", 4)
	if err := <-blockRes; err != nil {
		t.Fatal(err)
	}
	if err := <-putRes; err != nil {
		t.Fatal(err)
	}
}

func TestStateQueueFlushContext(t *testing.T) {
	bl := newBlocker()
	setStateHook(t, bl.hook)
	s := openTest(t)
	bl.start(t, s)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := s.FlushBackupStates(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
}

func TestStateQueueFlushIdle(t *testing.T) {
	s := openTest(t)
	if err := s.FlushBackupStates(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestQueuedBackupStates(t *testing.T) {
	bl := newBlocker()
	setStateHook(t, bl.hook)
	s := openTest(t)
	blockRes := bl.start(t, s)
	errs := queueRoutine(t, s, 3)
	ctx, cancel := context.WithCancel(context.Background())
	res := make(chan error, 1)
	go func() { res <- s.PutBackupState(ctx, BackupState{DatabaseID: "x"}) }()
	waitQueued(t, s, 4)
	if n := s.QueuedBackupStates(); n != 4 {
		t.Fatalf("queued = %d, want 4", n)
	}
	cancel()
	<-res
	if n := s.QueuedBackupStates(); n != 3 {
		t.Fatalf("queued after a cancel = %d, want 3", n)
	}
	bl.unblock()
	if err := <-blockRes; err != nil {
		t.Fatal(err)
	}
	drain(t, errs, 3)
	if n := s.QueuedBackupStates(); n != 0 {
		t.Fatalf("queued after the writes = %d, want 0", n)
	}
}
