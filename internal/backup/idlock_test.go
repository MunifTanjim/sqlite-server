package backup

import (
	"context"
	"testing"
	"time"
)

func TestIDLocksSerializeSameID(t *testing.T) {
	var l idLocks
	ctx := context.Background()
	lock := func(id string) func() {
		unlock, err := l.lock(ctx, id)
		if err != nil {
			t.Error(err)
			return func() {}
		}
		return unlock
	}
	unlockA := lock("a")

	got := make(chan func())
	go func() { got <- lock("a") }()
	select {
	case <-got:
		t.Fatal("second lock of a acquired while the first is held")
	case <-time.After(50 * time.Millisecond):
	}

	unlockB := lock("b")
	unlockB()

	unlockA()
	var unlockA2 func()
	select {
	case unlockA2 = <-got:
	case <-time.After(5 * time.Second):
		t.Fatal("second lock of a not acquired after unlock")
	}
	unlockA2()

	l.mu.Lock()
	n := len(l.m)
	l.mu.Unlock()
	if n != 0 {
		t.Fatalf("%d locks left in the map, want 0", n)
	}
}

func TestIDLockUnlockIdempotent(t *testing.T) {
	var l idLocks
	ctx := context.Background()
	unlock1, err := l.lock(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	unlock1()
	done := make(chan struct{})
	go func() { unlock1(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("second unlock blocked")
	}

	unlock2, err := l.lock(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	unlock1()
	tctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	if unlock3, err := l.lock(tctx, "a"); err == nil {
		unlock3()
		t.Fatal("a stale unlock released another holder's lock")
	}
	unlock2()
	l.mu.Lock()
	n := len(l.m)
	l.mu.Unlock()
	if n != 0 {
		t.Fatalf("%d locks left in the map, want 0", n)
	}
}
