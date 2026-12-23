package hrana

import (
	"context"
	"errors"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/engine/capi"
	"github.com/MunifTanjim/sqlite-server/internal/engine/enginetest"
	"github.com/MunifTanjim/sqlite-server/internal/metering"
)

type fakeMeter struct {
	mu            sync.Mutex
	status        metering.Status
	statusErr     error
	read, written uint64
	records       int
}

func (m *fakeMeter) Status(context.Context, string) (metering.Status, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.status, m.statusErr
}

func (m *fakeMeter) Record(_ string, r, w uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.read += r
	m.written += w
	m.records++
}

func (m *fakeMeter) set(s metering.Status) {
	m.mu.Lock()
	m.status = s
	m.mu.Unlock()
}

func (m *fakeMeter) counts() (uint64, uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.read, m.written
}

func newQuotaStream(t *testing.T, m Meter) *Stream {
	t.Helper()
	return newQuotaStreamOn(t, m, capi.ProfileTurso)
}

func newQuotaStreamOn(t *testing.T, m Meter, p capi.Profile) *Stream {
	t.Helper()
	lib, err := capi.Load(enginetest.LibPath(t, string(p)), p)
	if err != nil {
		t.Fatal(err)
	}
	db, err := capi.New(lib).Open(filepath.Join(t.TempDir(), "q.db"), engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	conn, err := db.Connect()
	if err != nil {
		t.Fatal(err)
	}
	o := StreamOptions{DBID: "db1"}
	if m != nil {
		o.Meter = m
	}
	s, err := NewStream(conn, o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func wantQuota(t *testing.T, r StreamResult, msg string) {
	t.Helper()
	wantErrCode(t, r, "QUOTA_EXCEEDED")
	if r.Error.Message != msg {
		t.Fatalf("message = %q, want %q", r.Error.Message, msg)
	}
}

func TestQuotaRecordsPerStatementKind(t *testing.T) {
	m := &fakeMeter{}
	s := newQuotaStream(t, m)
	ctx := context.Background()
	mustOK(t, s.Handle(ctx, execReq("CREATE TABLE t(x)")))

	_, base := m.counts()
	mustOK(t, s.Handle(ctx, execReq("INSERT INTO t VALUES (1),(2),(3)")))
	if _, w := m.counts(); w-base != 3 {
		t.Fatalf("execute wrote %d, want 3", w-base)
	}

	_, base = m.counts()
	mustOK(t, s.Handle(ctx, batchReq(step("INSERT INTO t VALUES (4)", nil), step("INSERT INTO t VALUES (5)", nil))))
	if _, w := m.counts(); w-base != 2 {
		t.Fatalf("batch wrote %d, want 2", w-base)
	}

	_, base = m.counts()
	err := s.Cursor(ctx, Batch{Steps: []BatchStep{step("INSERT INTO t VALUES (6),(7)", nil)}}, func(CursorEntry) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if _, w := m.counts(); w-base != 2 {
		t.Fatalf("cursor wrote %d, want 2", w-base)
	}

	_, base = m.counts()
	sql := "INSERT INTO t VALUES (8); INSERT INTO t VALUES (9)"
	mustOK(t, s.Handle(ctx, StreamRequest{Type: "sequence", SQL: &sql}))
	if _, w := m.counts(); w-base != 2 {
		t.Fatalf("sequence wrote %d, want 2", w-base)
	}

	r0, _ := m.counts()
	mustOK(t, s.Handle(ctx, execReq("SELECT * FROM t")))
	if r, _ := m.counts(); r == r0 {
		t.Fatal("select recorded no rows read")
	}
}

func TestQuotaRecordsOnFailure(t *testing.T) {
	m := &fakeMeter{}
	s := newQuotaStream(t, m)
	ctx := context.Background()
	mustOK(t, s.Handle(ctx, execReq("CREATE TABLE u(x UNIQUE)")))
	mustOK(t, s.Handle(ctx, execReq("INSERT INTO u VALUES (1)")))
	n := m.records
	wantErrCode(t, s.Handle(ctx, execReq("INSERT INTO u VALUES (2),(1)")), "SQLITE_CONSTRAINT")
	if m.records != n+1 {
		t.Fatalf("failed statement was not recorded")
	}
}

func TestQuotaWriteBlockedMidTransaction(t *testing.T) {
	m := &fakeMeter{}
	s := newQuotaStream(t, m)
	ctx := context.Background()
	mustOK(t, s.Handle(ctx, execReq("CREATE TABLE t(x)")))
	mustOK(t, s.Handle(ctx, execReq("BEGIN")))
	mustOK(t, s.Handle(ctx, execReq("INSERT INTO t VALUES (1)")))
	m.set(metering.Status{WriteBlocked: true})
	wantQuota(t, s.Handle(ctx, execReq("INSERT INTO t VALUES (2)")), engine.WriteQuotaMessage)
	mustOK(t, s.Handle(ctx, execReq("SELECT * FROM t")))
	mustOK(t, s.Handle(ctx, execReq("COMMIT")))
	if !s.conn.IsAutocommit() {
		t.Fatal("still in a transaction")
	}
	if got := count(t, s, "SELECT count(*) FROM t"); got != "1" {
		t.Fatalf("count = %s, want 1", got)
	}
}

func TestQuotaReadBlockedAllowsRollback(t *testing.T) {
	m := &fakeMeter{}
	s := newQuotaStream(t, m)
	ctx := context.Background()
	mustOK(t, s.Handle(ctx, execReq("BEGIN")))
	m.set(metering.Status{ReadBlocked: true})
	wantQuota(t, s.Handle(ctx, execReq("SELECT 1")), engine.ReadQuotaMessage)
	wantQuota(t, s.Handle(ctx, execReq("INSERT INTO nope VALUES (1)")), engine.ReadQuotaMessage)
	mustOK(t, s.Handle(ctx, execReq("/* c */ rollback")))
	if !s.conn.IsAutocommit() {
		t.Fatal("rollback did not leave the transaction")
	}
}

func TestQuotaBlockedStatementsAreNotRecorded(t *testing.T) {
	m := &fakeMeter{status: metering.Status{ReadBlocked: true}}
	s := newQuotaStream(t, m)
	wantQuota(t, s.Handle(context.Background(), execReq("SELECT 1")), engine.ReadQuotaMessage)
	if m.records != 0 {
		t.Fatalf("records = %d, want 0", m.records)
	}
}

func TestQuotaBatchAndCursorBlocked(t *testing.T) {
	m := &fakeMeter{}
	s := newQuotaStream(t, m)
	ctx := context.Background()
	mustOK(t, s.Handle(ctx, execReq("CREATE TABLE t(x)")))
	m.set(metering.Status{WriteBlocked: true})
	res := mustOK(t, s.Handle(ctx, batchReq(step("INSERT INTO t VALUES (1)", nil), step("SELECT 1", nil)))).Result.(BatchResult)
	if res.StepErrors[0] == nil || res.StepErrors[0].Code != "QUOTA_EXCEEDED" || res.StepResults[1] == nil {
		t.Fatalf("batch: %+v", res)
	}
	var types []string
	var code string
	err := s.Cursor(ctx, Batch{Steps: []BatchStep{step("INSERT INTO t VALUES (1)", nil), step("SELECT 1", nil)}}, func(e CursorEntry) error {
		types = append(types, e.Type)
		if e.Error != nil {
			code = e.Error.Code
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if code != "QUOTA_EXCEEDED" || types[0] != "step_error" {
		t.Fatalf("cursor entries %v code %q", types, code)
	}
}

func seqReq(sql string) StreamRequest { return StreamRequest{Type: "sequence", SQL: &sql} }

func TestQuotaSequenceReadBlocked(t *testing.T) {
	m := &fakeMeter{status: metering.Status{ReadBlocked: true}}
	s := newQuotaStream(t, m)
	wantQuota(t, s.Handle(context.Background(), seqReq("SELECT 1; SELECT 2")), engine.ReadQuotaMessage)
	if m.records != 0 {
		t.Fatalf("records = %d, want 0", m.records)
	}
}

// COMMIT, END and ROLLBACK always run, including inside a sequence.
func TestQuotaSequenceReadBlockedAllowsTxEnd(t *testing.T) {
	for _, end := range []string{"ROLLBACK", "COMMIT", "END"} {
		t.Run(end, func(t *testing.T) {
			m := &fakeMeter{}
			s := newQuotaStream(t, m)
			ctx := context.Background()
			mustOK(t, s.Handle(ctx, execReq("BEGIN")))
			m.set(metering.Status{ReadBlocked: true})
			mustOK(t, s.Handle(ctx, seqReq(end)))
			if !s.conn.IsAutocommit() {
				t.Fatalf("%s did not leave the transaction", end)
			}
		})
	}
}

func TestQuotaSequenceReadBlockedStopsAtFirstBlocked(t *testing.T) {
	m := &fakeMeter{}
	s := newQuotaStream(t, m)
	ctx := context.Background()
	mustOK(t, s.Handle(ctx, execReq("BEGIN")))
	m.set(metering.Status{ReadBlocked: true})
	wantQuota(t, s.Handle(ctx, seqReq("ROLLBACK; SELECT 1")), engine.ReadQuotaMessage)
	if !s.conn.IsAutocommit() {
		t.Fatal("ROLLBACK before the blocked statement did not run")
	}
}

func TestQuotaSequenceWriteBlocked(t *testing.T) {
	m := &fakeMeter{}
	s := newQuotaStream(t, m)
	ctx := context.Background()
	mustOK(t, s.Handle(ctx, execReq("CREATE TABLE t(x)")))
	m.set(metering.Status{WriteBlocked: true})
	wantQuota(t, s.Handle(ctx, seqReq("SELECT 1; INSERT INTO t VALUES (1)")), engine.WriteQuotaMessage)
	m.set(metering.Status{})
	if got := count(t, s, "SELECT count(*) FROM t"); got != "0" {
		t.Fatalf("count = %s, want 0", got)
	}
}

func TestQuotaSequenceWriteBlockedAllowsReads(t *testing.T) {
	m := &fakeMeter{}
	s := newQuotaStream(t, m)
	ctx := context.Background()
	mustOK(t, s.Handle(ctx, execReq("CREATE TABLE t(x)")))
	m.set(metering.Status{WriteBlocked: true})
	mustOK(t, s.Handle(ctx, seqReq("SELECT 1; SELECT count(*) FROM t")))
	mustOK(t, s.Handle(ctx, seqReq("BEGIN; SELECT * FROM t; COMMIT")))
	if !s.conn.IsAutocommit() {
		t.Fatal("still in a transaction")
	}
}

func TestQuotaStatusError(t *testing.T) {
	m := &fakeMeter{statusErr: errors.New("boom")}
	s := newQuotaStream(t, m)
	r := s.Handle(context.Background(), execReq("SELECT 1"))
	wantErrCode(t, r, "INTERNAL_ERROR")
	if r.Error.Message != "internal error" {
		t.Fatalf("message = %q, want a fixed message", r.Error.Message)
	}
	seq := s.Handle(context.Background(), seqReq("SELECT 1"))
	wantErrCode(t, seq, "INTERNAL_ERROR")
	if seq.Error.Message != "internal error" {
		t.Fatalf("sequence message = %q, want a fixed message", seq.Error.Message)
	}
}

func TestQuotaNilMeter(t *testing.T) {
	s := newQuotaStream(t, nil)
	ctx := context.Background()
	mustOK(t, s.Handle(ctx, execReq("CREATE TABLE t(x)")))
	mustOK(t, s.Handle(ctx, execReq("INSERT INTO t VALUES (1)")))
	mustOK(t, s.Handle(ctx, execReq("SELECT * FROM t")))
}

// The quota is re-checked while a statement runs (sqlite profile), on every
// request kind.
func TestQuotaStopsMidStatement(t *testing.T) {
	const insert = "WITH RECURSIVE r(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM r LIMIT 1000000) INSERT INTO t SELECT x FROM r"
	for _, kind := range []string{"execute", "batch", "cursor", "sequence"} {
		t.Run(kind, func(t *testing.T) {
			m := &fakeMeter{}
			s := newQuotaStreamOn(t, m, capi.ProfileSQLite)
			ctx := context.Background()
			mustOK(t, s.Handle(ctx, execReq("CREATE TABLE t(x)")))
			m.set(metering.Status{WriteLeft: 10000})
			var herr *Error
			switch kind {
			case "execute":
				herr = s.Handle(ctx, execReq(insert)).Error
			case "batch":
				res := mustOK(t, s.Handle(ctx, batchReq(step(insert, nil)))).Result.(BatchResult)
				herr = res.StepErrors[0]
			case "cursor":
				err := s.Cursor(ctx, Batch{Steps: []BatchStep{step(insert, nil)}}, func(e CursorEntry) error {
					if e.Error != nil {
						herr = e.Error
					}
					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
			case "sequence":
				herr = s.Handle(ctx, seqReq(insert)).Error
			}
			if herr == nil || herr.Code != "QUOTA_EXCEEDED" || herr.Message != engine.WriteQuotaMessage {
				t.Fatalf("error = %+v, want QUOTA_EXCEEDED %q", herr, engine.WriteQuotaMessage)
			}
			if _, w := m.counts(); w <= 10000 || w >= 1_000_000 {
				t.Errorf("recorded %d rows written, want in (10000, 1000000)", w)
			}
			m.set(metering.Status{})
			if got := count(t, s, "SELECT count(*) FROM t"); got != "0" {
				t.Fatalf("count = %s, want 0", got)
			}
		})
	}
}

func TestQuotaWriteBlockedAllowsJournalModeRead(t *testing.T) {
	for _, p := range []capi.Profile{capi.ProfileSQLite, capi.ProfileTurso} {
		t.Run(string(p), func(t *testing.T) {
			m := &fakeMeter{}
			s := newQuotaStreamOn(t, m, p)
			m.set(metering.Status{WriteBlocked: true})
			r := mustOK(t, s.Handle(context.Background(), execReq("PRAGMA journal_mode"))).Result.(*StmtResult)
			if got := r.Rows[0][0].Text; got != "wal" {
				t.Fatalf("journal_mode = %q, want wal", got)
			}
		})
	}
}

func TestHandlerReportsQuotaRejections(t *testing.T) {
	var mu sync.Mutex
	var kinds []string
	f := newHFix(t, HandlerOptions{OnQuotaRejected: func(kind string) {
		mu.Lock()
		kinds = append(kinds, kind)
		mu.Unlock()
	}}, time.Minute)
	m := &fakeMeter{}
	do := func(path, body string) {
		t.Helper()
		hd, err := f.m.Acquire(context.Background(), "db1", engine.OpenOptions{})
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest("POST", path, strings.NewReader(body))
		req = req.WithContext(WithTarget(req.Context(), Target{DBID: "db1", Handle: hd, Meter: m}))
		rec := httptest.NewRecorder()
		f.h.ServeHTTP(rec, req)
		if rec.Code != 200 {
			t.Fatalf("status %d: %s", rec.Code, rec.Body)
		}
	}
	do("/v3/pipeline", pipeBody("", exec("CREATE TABLE t(x)"), `{"type":"close"}`))
	m.set(metering.Status{WriteBlocked: true})
	do("/v3/pipeline", pipeBody("", exec("INSERT INTO t VALUES (1)"), exec("SELECT 1"), `{"type":"close"}`))
	m.set(metering.Status{ReadBlocked: true})
	do("/v3/cursor", `{"baton":null,"batch":{"steps":[{"stmt":{"sql":"SELECT 1"}}]}}`)
	mu.Lock()
	defer mu.Unlock()
	if strings.Join(kinds, ",") != "write,read" {
		t.Fatalf("rejections %v, want [write read]", kinds)
	}
}
