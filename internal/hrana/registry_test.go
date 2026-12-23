package hrana

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/engine/enginetest"
)

var testSecret = []byte("0123456789abcdef0123456789abcdef")

func newReg(t *testing.T, idle time.Duration) *Registry {
	r, err := NewRegistry(RegistryOptions{Secret: testSecret, IdleTimeout: idle})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Close)
	return r
}

func counter() (*int32, func()) {
	var n int32
	return &n, func() { atomic.AddInt32(&n, 1) }
}

func TestRegistryBatonRotation(t *testing.T) {
	r := newReg(t, time.Minute)
	n, rel := counter()
	l := mustBegin(t, r, "db1", newTestStream(t, StreamOptions{}), rel)
	b1 := l.End(true)
	if b1 == nil {
		t.Fatal("want baton")
	}
	l2, err := r.Take("db1", *b1)
	if err != nil {
		t.Fatal(err)
	}
	b2 := l2.End(true)
	if b2 == nil || *b2 == *b1 {
		t.Fatalf("want fresh baton, got %v", b2)
	}
	if _, err := r.Take("db1", *b1); err != ErrStreamNotFound {
		t.Fatalf("old baton: %v", err)
	}
	if _, err := r.Take("db2", *b2); err != ErrStreamNotFound {
		t.Fatalf("other db: %v", err)
	}
	if atomic.LoadInt32(n) != 0 {
		t.Fatal("released early")
	}
	l3, err := r.Take("db1", *b2)
	if err != nil {
		t.Fatal(err)
	}
	if l3.End(false) != nil {
		t.Fatal("want nil baton")
	}
	if atomic.LoadInt32(n) != 1 {
		t.Fatalf("release count %d", *n)
	}
	if _, err := r.Take("db1", *b2); err != ErrStreamNotFound {
		t.Fatalf("closed: %v", err)
	}
}

func TestRegistryForgedBaton(t *testing.T) {
	r := newReg(t, time.Minute)
	b := *mustBegin(t, r, "db1", newTestStream(t, StreamOptions{}), nil).End(true)
	raw := []byte(b)
	for i := range raw {
		c := append([]byte(nil), raw...)
		if c[i] == 'A' {
			c[i] = 'B'
		} else {
			c[i] = 'A'
		}
		if _, err := r.Take("db1", string(c)); err != ErrStreamNotFound {
			t.Fatalf("flip at %d: %v", i, err)
		}
	}
	for _, bad := range []string{"", "!!!", "AAAA"} {
		if _, err := r.Take("db1", bad); err != ErrStreamNotFound {
			t.Fatalf("%q: %v", bad, err)
		}
	}
	other, err := NewRegistry(RegistryOptions{Secret: []byte("another-secret-another-secret-00")})
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if _, err := other.Take("db1", b); err != ErrStreamNotFound {
		t.Fatalf("other secret: %v", err)
	}
}

func TestRegistryConcurrentTake(t *testing.T) {
	r := newReg(t, time.Minute)
	b := *mustBegin(t, r, "db1", newTestStream(t, StreamOptions{}), nil).End(true)
	var wg sync.WaitGroup
	var ok, busy int32
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			switch _, err := r.Take("db1", b); err {
			case nil:
				atomic.AddInt32(&ok, 1)
			case ErrStreamBusy:
				atomic.AddInt32(&busy, 1)
			default:
				t.Errorf("unexpected %v", err)
			}
		}()
	}
	wg.Wait()
	if ok != 1 || busy != 7 {
		t.Fatalf("ok=%d busy=%d", ok, busy)
	}
}

func TestRegistryEndWithoutKeepCloses(t *testing.T) {
	r := newReg(t, time.Minute)
	n, rel := counter()
	l := mustBegin(t, r, "db1", newTestStream(t, StreamOptions{}), rel)
	if l.End(false) != nil {
		t.Fatal("want nil baton")
	}
	if *n != 1 {
		t.Fatalf("release count %d", *n)
	}
}

func TestRegistryAbandonedTransaction(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data.db")
	db, err := enginetest.Engine(t).Open(path, engine.OpenOptions{BusyTimeout: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	connect := func() *Stream {
		c, err := db.Connect()
		if err != nil {
			t.Fatal(err)
		}
		s, err := NewStream(c, StreamOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	setup := connect()
	mustOK(t, setup.Handle(context.Background(), execReq("CREATE TABLE t(x)")))
	setup.Close()

	r := newReg(t, 100*time.Millisecond)
	n, rel := counter()
	s1 := connect()
	l := mustBegin(t, r, "db1", s1, rel)
	ctx := context.Background()
	mustOK(t, s1.Handle(ctx, execReq("BEGIN")))
	mustOK(t, s1.Handle(ctx, execReq("INSERT INTO t VALUES (1)")))
	if l.End(true) == nil {
		t.Fatal("want baton")
	}

	s2 := connect()
	defer s2.Close()
	if res := s2.Handle(ctx, execReq("INSERT INTO t VALUES (2)")); res.Type != "error" {
		t.Fatal("expected busy while transaction is open")
	}

	deadline := time.Now().Add(5 * time.Second)
	for atomic.LoadInt32(n) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if atomic.LoadInt32(n) != 1 {
		t.Fatalf("release count %d", atomic.LoadInt32(n))
	}
	mustOK(t, s2.Handle(ctx, execReq("INSERT INTO t VALUES (2)")))
	if got := count(t, s2, "SELECT count(*) FROM t WHERE x = 1"); got != "0" {
		t.Fatalf("first insert survived: %s", got)
	}
}

func TestRegistryJanitorSkipsTaken(t *testing.T) {
	r := newReg(t, 50*time.Millisecond)
	n, rel := counter()
	l := mustBegin(t, r, "db1", newTestStream(t, StreamOptions{}), rel)
	time.Sleep(300 * time.Millisecond)
	if atomic.LoadInt32(n) != 0 {
		t.Fatal("taken stream was closed")
	}
	if l.End(true) == nil {
		t.Fatal("want baton")
	}
}

func TestRegistryCloseDB(t *testing.T) {
	r := newReg(t, time.Minute)
	n1, rel1 := counter()
	n2, rel2 := counter()
	n3, rel3 := counter()
	b1 := *mustBegin(t, r, "db1", newTestStream(t, StreamOptions{}), rel1).End(true)
	b2 := *mustBegin(t, r, "db2", newTestStream(t, StreamOptions{}), rel2).End(true)
	taken := mustBegin(t, r, "db1", newTestStream(t, StreamOptions{}), rel3)
	r.CloseDB("db1")
	if *n1 != 1 || *n2 != 0 || atomic.LoadInt32(n3) != 0 {
		t.Fatalf("counts %d %d %d", *n1, *n2, *n3)
	}
	if _, err := r.Take("db1", b1); err != ErrStreamNotFound {
		t.Fatalf("db1: %v", err)
	}
	if _, err := r.Take("db2", b2); err != nil {
		t.Fatalf("db2: %v", err)
	}
	if taken.End(true) != nil {
		t.Fatal("doomed stream must not return a baton")
	}
	if atomic.LoadInt32(n3) != 1 {
		t.Fatal("taken stream not closed on End")
	}
}

func TestRegistryClose(t *testing.T) {
	r, err := NewRegistry(RegistryOptions{Secret: testSecret})
	if err != nil {
		t.Fatal(err)
	}
	n1, rel1 := counter()
	n2, rel2 := counter()
	mustBegin(t, r, "db1", newTestStream(t, StreamOptions{}), rel1).End(true)
	taken := mustBegin(t, r, "db1", newTestStream(t, StreamOptions{}), rel2)
	r.Close()
	r.Close()
	if *n1 != 1 || *n2 != 0 {
		t.Fatalf("counts %d %d", *n1, *n2)
	}
	if taken.End(true) != nil || *n2 != 1 {
		t.Fatal("taken stream must close on End")
	}
}

func TestRegistryRejectsWeakSecret(t *testing.T) {
	for _, sec := range [][]byte{nil, {}, make([]byte, 16), make([]byte, 31)} {
		if r, err := NewRegistry(RegistryOptions{Secret: sec}); err == nil {
			r.Close()
			t.Fatalf("secret of %d bytes accepted", len(sec))
		}
	}
}

func TestLeaseRotateKeepsTakenAndEndReturnsSameBaton(t *testing.T) {
	r, err := NewRegistry(RegistryOptions{Secret: []byte(strings.Repeat("s", 32))})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	l := mustBegin(t, r, "db", newTestStream(t, StreamOptions{}), nil)
	b := l.Rotate()
	if l.Rotate() != b {
		t.Fatal("Rotate not idempotent")
	}
	if _, err := r.Take("db", b); err != ErrStreamBusy {
		t.Fatalf("want busy, got %v", err)
	}
	end := l.End(true)
	if end == nil || *end != b {
		t.Fatal("End must return the rotated baton")
	}
	l2, err := r.Take("db", b)
	if err != nil {
		t.Fatal(err)
	}
	l2.End(false)
}

func mustBegin(t *testing.T, r *Registry, dbID string, s *Stream, release func()) *Lease {
	t.Helper()
	l, err := r.Begin(dbID, "d:"+dbID, s, release)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func TestRegistryStreamLimits(t *testing.T) {
	r, err := NewRegistry(RegistryOptions{Secret: testSecret, IdleTimeout: time.Minute, MaxStreamsPerDB: 2, MaxStreams: 3})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Close)
	n, rel := counter()
	b1 := *mustBegin(t, r, "db1", newTestStream(t, StreamOptions{}), rel).End(true)
	mustBegin(t, r, "db1", newTestStream(t, StreamOptions{}), rel).End(true)

	over := newTestStream(t, StreamOptions{})
	if _, err := r.Begin("db1", "d:db1", over, rel); err != ErrTooManyStreams {
		t.Fatalf("per-db limit: %v", err)
	}
	if got := atomic.LoadInt32(n); got != 1 {
		t.Fatalf("rejected stream released %d times, want 1", got)
	}
	if _, err := over.conn.Execute(context.Background(), engine.Stmt{SQL: "SELECT 1"}, nil); err == nil {
		t.Fatal("rejected stream's connection is still open")
	}

	mustBegin(t, r, "db2", newTestStream(t, StreamOptions{}), rel).End(true)
	if _, err := r.Begin("db3", "d:db3", newTestStream(t, StreamOptions{}), rel); err != ErrTooManyStreams {
		t.Fatalf("global limit: %v", err)
	}
	if got := atomic.LoadInt32(n); got != 2 {
		t.Fatalf("released %d, want 2", got)
	}

	l, err := r.Take("db1", b1)
	if err != nil {
		t.Fatal(err)
	}
	l.End(false)
	mustBegin(t, r, "db1", newTestStream(t, StreamOptions{}), rel).End(true)
	r.CloseDB("db1")
	mustBegin(t, r, "db1", newTestStream(t, StreamOptions{}), rel).End(true)
	mustBegin(t, r, "db1", newTestStream(t, StreamOptions{}), rel).End(true)
}

func TestRegistryTenantLimit(t *testing.T) {
	r, err := NewRegistry(RegistryOptions{Secret: testSecret, IdleTimeout: time.Minute, MaxStreamsPerDB: 10, MaxStreamsPerTenant: 3})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Close)
	begin := func(db, tenant string) (*Lease, error) {
		return r.Begin(db, tenant, newTestStream(t, StreamOptions{}), nil)
	}
	var batons []string
	for _, db := range []string{"a1", "a2", "a2"} {
		l, err := begin(db, "t:a")
		if err != nil {
			t.Fatal(err)
		}
		batons = append(batons, *l.End(true))
	}
	if _, err := begin("a1", "t:a"); err != ErrTooManyStreams {
		t.Fatalf("tenant limit: %v", err)
	}
	if _, err := begin("b1", "t:b"); err != nil {
		t.Fatalf("other tenant: %v", err)
	}
	l, err := r.Take("a2", batons[1])
	if err != nil {
		t.Fatal(err)
	}
	l.End(false)
	l, err = begin("a1", "t:a")
	if err != nil {
		t.Fatalf("after close: %v", err)
	}
	l.End(true)
	r.CloseDB("a1")
	for i := range 2 {
		if _, err := begin("a1", "t:a"); err != nil {
			t.Fatalf("after CloseDB, stream %d: %v", i, err)
		}
	}
	if _, err := begin("a1", "t:a"); err != ErrTooManyStreams {
		t.Fatalf("after CloseDB, over the cap: %v", err)
	}
}

func newAgeReg(t *testing.T, o RegistryOptions) *Registry {
	t.Helper()
	o.Secret = testSecret
	o.IdleTimeout = 10 * time.Second
	r, err := NewRegistry(o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Close)
	return r
}

func TestRegistryMaxTxnAge(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data.db")
	db, err := enginetest.Engine(t).Open(path, engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	connect := func(o StreamOptions) *Stream {
		c, err := db.Connect()
		if err != nil {
			t.Fatal(err)
		}
		s, err := NewStream(c, o)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	ctx := context.Background()
	rw := connect(StreamOptions{})
	defer rw.Close()
	mustOK(t, rw.Handle(ctx, execReq("CREATE TABLE t(x)")))

	r := newAgeReg(t, RegistryOptions{MaxTxnAge: 100 * time.Millisecond})
	n, rel := counter()
	ro := connect(StreamOptions{ReadOnly: true})
	l := mustBegin(t, r, "db1", ro, rel)
	mustOK(t, ro.Handle(ctx, execReq("BEGIN")))
	count(t, ro, "SELECT count(*) FROM t")
	b := l.End(true)
	if b == nil {
		t.Fatal("want baton")
	}
	for i := 0; i < 100; i++ {
		mustOK(t, rw.Handle(ctx, execReq("INSERT INTO t VALUES (?)", intV("1"))))
	}

	time.Sleep(400 * time.Millisecond)
	if _, err := r.Take("db1", *b); err != ErrStreamNotFound {
		t.Fatalf("Take: %v", err)
	}
	if got := atomic.LoadInt32(n); got != 1 {
		t.Fatalf("release count %d", got)
	}
	var cp rowsSink
	setAccess(rw.conn, engine.AccessServer)
	if _, err := rw.conn.Execute(ctx, engine.Stmt{SQL: "PRAGMA wal_checkpoint(TRUNCATE)", WantRows: true}, &cp); err != nil {
		t.Fatal(err)
	}
	if busy := cp.rows[0][0].Int; busy != 0 {
		t.Fatalf("checkpoint busy = %d", busy)
	}
	fi, err := os.Stat(path + "-wal")
	if err != nil {
		t.Fatal(err)
	}
	if fi.Size() != 0 {
		t.Fatalf("WAL size %d after checkpoint", fi.Size())
	}
}

func TestRegistryTxnAgeNotWithinRequest(t *testing.T) {
	r := newAgeReg(t, RegistryOptions{MaxTxnAge: 100 * time.Millisecond})
	n, rel := counter()
	s := newTestStream(t, StreamOptions{})
	l := mustBegin(t, r, "db1", s, rel)
	mustOK(t, s.Handle(context.Background(), execReq("BEGIN")))
	time.Sleep(300 * time.Millisecond)
	b := l.End(true)
	if b == nil {
		t.Fatal("want baton")
	}
	l2, err := r.Take("db1", *b)
	if err != nil {
		t.Fatalf("Take: %v", err)
	}
	if !l2.Stream().InTransaction() || atomic.LoadInt32(n) != 0 {
		t.Fatal("transaction lost")
	}
	l2.End(false)
}

func TestRegistryTxnAgeResetsOnCommit(t *testing.T) {
	r := newAgeReg(t, RegistryOptions{MaxTxnAge: 100 * time.Millisecond})
	s := newTestStream(t, StreamOptions{})
	ctx := context.Background()
	l := mustBegin(t, r, "db1", s, nil)
	mustOK(t, s.Handle(ctx, execReq("BEGIN")))
	b := l.End(true)
	l, err := r.Take("db1", *b)
	if err != nil {
		t.Fatal(err)
	}
	mustOK(t, s.Handle(ctx, execReq("COMMIT")))
	b = l.End(true)
	time.Sleep(300 * time.Millisecond)
	l, err = r.Take("db1", *b)
	if err != nil {
		t.Fatalf("Take after commit: %v", err)
	}
	l.End(false)
}

func TestRegistryMaxStreamAge(t *testing.T) {
	r := newAgeReg(t, RegistryOptions{MaxStreamAge: 200 * time.Millisecond})

	start := time.Now()
	n1, rel1 := counter()
	s1 := newTestStream(t, StreamOptions{})
	l := mustBegin(t, r, "db1", s1, rel1)
	mustOK(t, storeSQL(s1, 1, "SELECT 1"))
	b := l.End(true)

	n2, rel2 := counter()
	held := mustBegin(t, r, "db1", newTestStream(t, StreamOptions{}), rel2)

	for {
		time.Sleep(50 * time.Millisecond)
		l, err := r.Take("db1", *b)
		if err == ErrStreamNotFound {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if time.Since(start) > 2*time.Second {
			t.Fatal("stream outlived its maximum age")
		}
		b = l.End(true)
	}
	if el := time.Since(start); el < 200*time.Millisecond {
		t.Fatalf("closed after %v", el)
	}
	if atomic.LoadInt32(n1) != 1 {
		t.Fatalf("release count %d", atomic.LoadInt32(n1))
	}

	if atomic.LoadInt32(n2) != 0 {
		t.Fatal("taken stream closed for age")
	}
	if held.End(true) != nil {
		t.Fatal("End past the maximum age returned a baton")
	}
	if atomic.LoadInt32(n2) != 1 {
		t.Fatalf("release count %d", atomic.LoadInt32(n2))
	}
}

type rowsSink struct{ rows [][]engine.Value }

func (s *rowsSink) Begin([]engine.Col) error { return nil }
func (s *rowsSink) Row(row []engine.Value) error {
	s.rows = append(s.rows, append([]engine.Value(nil), row...))
	return nil
}

func TestRegistryTakeClosesAged(t *testing.T) {
	for _, tc := range []struct {
		name string
		o    RegistryOptions
		sql  string
	}{
		{"stream", RegistryOptions{MaxStreamAge: 100 * time.Millisecond}, "SELECT 1"},
		{"txn", RegistryOptions{MaxTxnAge: 100 * time.Millisecond}, "BEGIN"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.o.noJanitor = true
			r := newAgeReg(t, tc.o)
			n, rel := counter()
			s := newTestStream(t, StreamOptions{})
			l := mustBegin(t, r, "db1", s, rel)
			mustOK(t, s.Handle(context.Background(), execReq(tc.sql)))
			b := l.End(true)
			if b == nil {
				t.Fatal("want baton")
			}
			time.Sleep(150 * time.Millisecond)
			if atomic.LoadInt32(n) != 0 {
				t.Fatal("closed without a janitor")
			}
			if _, err := r.Take("db1", *b); err != ErrStreamNotFound {
				t.Fatalf("Take: %v", err)
			}
			if atomic.LoadInt32(n) != 1 {
				t.Fatalf("release count %d", atomic.LoadInt32(n))
			}
		})
	}
}

func TestRegistryEndClosesAged(t *testing.T) {
	r := newAgeReg(t, RegistryOptions{MaxTxnAge: 100 * time.Millisecond, noJanitor: true})
	n, rel := counter()
	s := newTestStream(t, StreamOptions{})
	ctx := context.Background()
	l := mustBegin(t, r, "db1", s, rel)
	mustOK(t, s.Handle(ctx, execReq("BEGIN")))
	b := l.End(true)
	l, err := r.Take("db1", *b)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(150 * time.Millisecond)
	if l.End(true) != nil {
		t.Fatal("End past the transaction age returned a baton")
	}
	if atomic.LoadInt32(n) != 1 {
		t.Fatalf("release count %d", atomic.LoadInt32(n))
	}
}

func storedSQLReg(t *testing.T, o RegistryOptions) *Registry {
	t.Helper()
	o.Secret = testSecret
	if o.IdleTimeout == 0 {
		o.IdleTimeout = time.Minute
	}
	r, err := NewRegistry(o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Close)
	return r
}

func wantStoredSQLRefused(t *testing.T, res StreamResult, budget string) {
	t.Helper()
	wantErrCode(t, res, "PROTOCOL_ERROR")
	if !strings.Contains(res.Error.Message, budget) {
		t.Fatalf("message %q does not name %q", res.Error.Message, budget)
	}
}

func TestRegistryStoredSQLTenantBudget(t *testing.T) {
	r := storedSQLReg(t, RegistryOptions{MaxStoredSQLBytesPerTenant: 10, MaxStoredSQLBytes: 100})
	a1 := newTestStream(t, StreamOptions{})
	a2 := newTestStream(t, StreamOptions{})
	b1 := newTestStream(t, StreamOptions{})
	l1 := mustBeginTenant(t, r, "a1", "t:a", a1)
	l2 := mustBeginTenant(t, r, "a2", "t:a", a2)
	mustBeginTenant(t, r, "b1", "t:b", b1)

	mustOK(t, storeSQL(a1, 1, "12345"))
	mustOK(t, storeSQL(a2, 1, "12345"))
	wantStoredSQLRefused(t, storeSQL(a1, 2, "x"), "per tenant")
	mustOK(t, storeSQL(b1, 1, "1234567890"))

	closeSQL(t, a1, 1)
	mustOK(t, storeSQL(a1, 2, "12345"))
	wantStoredSQLRefused(t, storeSQL(a1, 3, "x"), "per tenant")

	l2.End(false)
	mustOK(t, storeSQL(a1, 3, "12345"))
	wantStoredSQLRefused(t, storeSQL(a1, 4, "x"), "per tenant")
	l1.End(true)
}

func TestRegistryStoredSQLServerBudget(t *testing.T) {
	r := storedSQLReg(t, RegistryOptions{MaxStoredSQLBytesPerTenant: 100, MaxStoredSQLBytes: 10})
	a := newTestStream(t, StreamOptions{})
	b := newTestStream(t, StreamOptions{})
	mustBeginTenant(t, r, "a1", "t:a", a)
	lb := mustBeginTenant(t, r, "b1", "d:b1", b)
	mustOK(t, storeSQL(a, 1, "123456"))
	wantStoredSQLRefused(t, storeSQL(b, 1, "12345"), "server")
	mustOK(t, storeSQL(b, 1, "1234"))
	lb.End(false)
	mustOK(t, storeSQL(a, 2, "1234"))
}

func TestRegistryStoredSQLReleasedOnExpiry(t *testing.T) {
	r := storedSQLReg(t, RegistryOptions{MaxStoredSQLBytesPerTenant: 10, MaxStoredSQLBytes: 10, MaxStreamAge: 100 * time.Millisecond})
	n, rel := counter()
	s := newTestStream(t, StreamOptions{})
	l, err := r.Begin("a1", "t:a", s, rel)
	if err != nil {
		t.Fatal(err)
	}
	mustOK(t, storeSQL(s, 1, "1234567890"))
	l.End(true)
	deadline := time.Now().Add(2 * time.Second)
	for atomic.LoadInt32(n) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("janitor did not close the aged stream")
		}
		time.Sleep(10 * time.Millisecond)
	}
	s2 := newTestStream(t, StreamOptions{})
	mustBeginTenant(t, r, "a1", "t:a", s2)
	mustOK(t, storeSQL(s2, 1, "1234567890"))
}

func TestRegistryStoredSQLReleasedOnClose(t *testing.T) {
	r := storedSQLReg(t, RegistryOptions{MaxStoredSQLBytesPerTenant: 10, MaxStoredSQLBytes: 10})
	s := newTestStream(t, StreamOptions{})
	l := mustBeginTenant(t, r, "a1", "t:a", s)
	mustOK(t, storeSQL(s, 1, "1234567890"))
	l.End(true)
	r.Close()
	if total, tenant := r.storedSQLUsage("t:a"); total != 0 || tenant != 0 {
		t.Fatalf("after Close: %d bytes stored, %d for the tenant", total, tenant)
	}
}

func mustBeginTenant(t *testing.T, r *Registry, dbID, tenant string, s *Stream) *Lease {
	t.Helper()
	l, err := r.Begin(dbID, tenant, s, nil)
	if err != nil {
		t.Fatal(err)
	}
	return l
}
