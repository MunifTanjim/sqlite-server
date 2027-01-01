package hrana

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/policy"
)

const (
	defaultMaxResponseBytes  = 10 << 20
	defaultMaxStoredSQL      = 1000
	defaultMaxStoredSQLBytes = 4 << 20
	defaultMaxUnsynced       = 2 * time.Second
)

type StreamOptions struct {
	ReadOnly bool
	// MaxResponseBytes caps the estimated encoded size of the rows, column
	// names, describe parameters and errors accumulated between calls to
	// ResetBudget (every request draws from one stream-held budget; the HTTP
	// handler resets it at the start of every pipeline and cursor request).
	// Cursor rows are not charged, but each is limited to MaxResponseBytes.
	// Zero means 10 MiB.
	MaxResponseBytes int
	// MaxStoredSQL caps the statements held by store_sql. Zero means 1000.
	MaxStoredSQL int
	// MaxStoredSQLBytes caps the total size of the stored statements. Zero
	// means 4 MiB.
	MaxStoredSQLBytes int
	// StatementTimeout bounds one statement: an execute request, each batch
	// or cursor step, and a whole sequence. Zero means no limit.
	StatementTimeout time.Duration
	// RequestTimeout is the time budget of one pipeline or cursor request. The
	// caller applies it as the deadline of the context passed to Handle and
	// Cursor; the stream uses it to recognize that deadline and name it in
	// the error. Zero means none.
	RequestTimeout time.Duration
	// DBID and Meter enable usage recording and quota checks. A nil Meter
	// disables both.
	DBID  string
	Meter Meter
	// OnQuotaRejected, if set, is called with "read" or "write" for each
	// QUOTA_EXCEEDED error returned to the client.
	OnQuotaRejected func(kind string)
	// BackupLag reports how long the database's writes have been waiting
	// for a backup sync. It is called before every statement, so it must be
	// cheap. While it is at least MaxUnsynced, writes and commits fail with
	// BACKUP_UNAVAILABLE. Nil disables the check.
	BackupLag func() time.Duration
	// MaxUnsynced is the backup lag at which writes are refused. Zero means
	// 2s.
	MaxUnsynced time.Duration
	// OnBackupRefused, if set, is called for each BACKUP_UNAVAILABLE error
	// returned to the client.
	OnBackupRefused func()
}

// ErrCodeBackupUnavailable is the error of a write or commit refused while
// the database's backups lag.
var ErrCodeBackupUnavailable = &Error{Code: "BACKUP_UNAVAILABLE", Message: "writes are paused until backups resume; retry"}

func backupUnavailable() *Error {
	e := *ErrCodeBackupUnavailable
	return &e
}

// Stream is the state of one Hrana stream: a connection and its stored SQL.
// It is not safe for concurrent use.
type Stream struct {
	conn      engine.Conn
	opts      StreamOptions
	storedSQL map[int32]string
	// storedBytes is the total length of storedSQL.
	storedBytes int
	// sqlBudget, set by Registry.Begin, bounds stored SQL across streams.
	sqlBudget sqlBudget
	budget    int
	// writeBlock is why the last gated statement had writes rejected.
	writeBlock writeBlock
	// changed is set once a statement that leaves per-connection state
	// behind (policy.ChangesConnection) may have been prepared, so Close
	// discards the connection instead of returning it to a pool.
	changed bool
}

type writeBlock int

const (
	writeBlockNone writeBlock = iota
	writeBlockQuota
	writeBlockBackup
)

type sqlBudget interface {
	reserve(n int) *Error
	release(n int)
}

func storedSQLLimit(detail string) *Error {
	return &Error{Code: "PROTOCOL_ERROR", Message: "stored SQL limit reached: " + detail}
}

// ResetBudget restores the response budget to MaxResponseBytes.
func (s *Stream) ResetBudget() { s.budget = s.opts.MaxResponseBytes }

// charge draws n bytes from the response budget. When they do not fit, the
// budget is exhausted and charge reports false.
func (s *Stream) charge(n int) bool {
	if n <= 0 {
		return true
	}
	if n <= s.budget {
		s.budget -= n
		return true
	}
	s.budget = -1
	return false
}

// codeResponseTooLarge is only ever set by this package, never by the
// engine, on fixed-size errors that replace a result that does not fit.
const codeResponseTooLarge = "RESPONSE_TOO_LARGE"

func (s *Stream) responseTooLarge() *Error {
	return &Error{Code: codeResponseTooLarge, Message: fmt.Sprintf("response exceeds %d bytes", s.opts.MaxResponseBytes)}
}

// ranToCompletion is appended to the response-too-large message of a
// statement that was executed.
const ranToCompletion = ". The statement ran to completion and any changes were applied"

// fitError charges herr to the budget, or replaces it with the fixed
// response-too-large error when it does not fit. A response-too-large error
// is itself such a replacement and is not charged. Every error returned to
// the client passes through it, so it also reports quota rejections.
func (s *Stream) fitError(herr *Error) *Error {
	if herr != nil && herr.Code == engine.QuotaExceededCode && s.opts.OnQuotaRejected != nil {
		kind := "write"
		if herr.Message == engine.ReadQuotaMessage {
			kind = "read"
		}
		s.opts.OnQuotaRejected(kind)
	}
	if herr != nil && herr.Code == ErrCodeBackupUnavailable.Code && s.opts.OnBackupRefused != nil {
		s.opts.OnBackupRefused()
	}
	if herr == nil || herr.Code == codeResponseTooLarge || s.charge(errorSize(herr)) {
		return herr
	}
	return s.responseTooLarge()
}

type discardSink struct{}

func (discardSink) Begin([]engine.Col) error { return nil }
func (discardSink) Row([]engine.Value) error { return nil }

func NewStream(conn engine.Conn, o StreamOptions) (*Stream, error) {
	if o.MaxResponseBytes <= 0 {
		o.MaxResponseBytes = defaultMaxResponseBytes
	}
	if o.MaxStoredSQL <= 0 {
		o.MaxStoredSQL = defaultMaxStoredSQL
	}
	if o.MaxStoredSQLBytes <= 0 {
		o.MaxStoredSQLBytes = defaultMaxStoredSQLBytes
	}
	if o.MaxUnsynced <= 0 {
		o.MaxUnsynced = defaultMaxUnsynced
	}
	if o.ReadOnly {
		// Executed directly: the policy blocks query_only assignments from clients.
		_, err := conn.Execute(context.Background(), engine.Stmt{SQL: "PRAGMA query_only = 1"}, discardSink{})
		if err != nil {
			return nil, fmt.Errorf("enable read-only mode: %w", err)
		}
	}
	mode := engine.AccessReadWrite
	if o.ReadOnly {
		mode = engine.AccessReadOnly
	}
	setAccess(conn, mode)
	return &Stream{conn: conn, opts: o, storedSQL: map[int32]string{}, budget: o.MaxResponseBytes}, nil
}

func (s *Stream) InTransaction() bool { return !s.conn.IsAutocommit() }

func (s *Stream) HasState() bool {
	return !s.conn.IsAutocommit() || len(s.storedSQL) > 0
}

// Close closes the connection. A pooled connection is reset to the state a
// new stream expects, or discarded when that cannot be done.
func (s *Stream) Close() error {
	if s.sqlBudget != nil {
		s.sqlBudget.release(s.storedBytes)
		s.sqlBudget = nil
	}
	setAccess(s.conn, engine.AccessServer)
	if !s.changed && s.opts.ReadOnly && s.conn.IsAutocommit() {
		_, err := s.conn.Execute(context.Background(), engine.Stmt{SQL: "PRAGMA query_only = 0"}, discardSink{})
		s.changed = err != nil
	}
	if s.changed {
		return discardConn(s.conn)
	}
	return s.conn.Close()
}

func setAccess(c engine.Conn, m engine.AccessMode) {
	if a, ok := c.(engine.AccessSetter); ok {
		a.SetAccess(m)
	}
}

// discardConn closes c without returning it to a pool.
func discardConn(c engine.Conn) error {
	if d, ok := c.(engine.Discarder); ok {
		return d.Discard()
	}
	return c.Close()
}

// noteChanges records whether sql leaves per-connection state.
func (s *Stream) noteChanges(sql string) {
	if policy.ChangesConnection(sql) {
		s.changed = true
	}
}

// errQuotaGate stops a sequence when the quota gate fails a statement; the
// gate's *Error is returned to the client.
var errQuotaGate = errors.New("hrana: quota gate")

func quotaError(msg string) *Error { return &Error{Code: engine.QuotaExceededCode, Message: msg} }

// writeRejected is the error for engine.ErrWriteRejected. A read-only stream
// rejects every write, so there it is neither a quota nor a backup error.
func (s *Stream) writeRejected() *Error {
	if s.opts.ReadOnly {
		return &Error{Code: "SQLITE_READONLY", Message: "attempt to write a readonly database"}
	}
	if s.writeBlock == writeBlockBackup {
		return backupUnavailable()
	}
	return quotaError(engine.WriteQuotaMessage)
}

func (s *Stream) toError(err error) *Error {
	if errors.Is(err, engine.ErrWriteRejected) {
		return s.writeRejected()
	}
	return toError(err)
}

func toError(err error) *Error {
	var ee *engine.Error
	if errors.As(err, &ee) {
		return &Error{Message: ee.Message, Code: ee.Code, ExtendedCode: ee.ExtendedCode}
	}
	return &Error{Message: err.Error(), Code: "SQLITE_UNKNOWN"}
}

// stmtContext derives the context for one statement. The returned function
// converts an error from that statement: an interrupt becomes the in-band
// statement-timeout error when the statement deadline expired while the
// parent was still live, or the request-timeout error when the request
// deadline has passed.
func (s *Stream) stmtContext(ctx context.Context) (context.Context, context.CancelFunc, func(error) *Error) {
	sctx, cancel := ctx, context.CancelFunc(func() {})
	if s.opts.StatementTimeout > 0 {
		sctx, cancel = context.WithTimeout(ctx, s.opts.StatementTimeout)
	}
	convert := func(err error) *Error {
		if isInterrupt(err) {
			if s.opts.StatementTimeout > 0 && errors.Is(sctx.Err(), context.DeadlineExceeded) && ctx.Err() == nil {
				return &Error{
					Code:    "SQLITE_INTERRUPT",
					Message: fmt.Sprintf("statement timed out after %s", s.opts.StatementTimeout),
				}
			}
			if herr := s.requestTimedOut(ctx); herr != nil {
				return herr
			}
		}
		return s.toError(err)
	}
	return sctx, cancel, convert
}

// requestTimedOut returns the request-timeout error once the request
// deadline in ctx has passed, and nil otherwise, including when the client
// cancelled the request.
func (s *Stream) requestTimedOut(ctx context.Context) *Error {
	if s.opts.RequestTimeout <= 0 || !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return nil
	}
	return &Error{Code: "SQLITE_INTERRUPT", Message: requestTimeoutPrefix + s.opts.RequestTimeout.String()}
}

const requestTimeoutPrefix = "request timed out after "

func isRequestTimeout(e *Error) bool {
	return e != nil && e.Code == "SQLITE_INTERRUPT" && strings.HasPrefix(e.Message, requestTimeoutPrefix)
}

// isInterrupt reports whether err is a statement interrupt: a context
// deadline, or an engine SQLITE_INTERRUPT (the turso adapter's form).
func isInterrupt(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var ee *engine.Error
	return errors.As(err, &ee) && ee.Code == "SQLITE_INTERRUPT"
}

func inputError(format string, args ...any) *Error {
	return &Error{Message: fmt.Sprintf(format, args...), Code: "SQL_INPUT_ERROR"}
}

func (s *Stream) resolveSQL(sql *string, id *int32) (string, *Error) {
	text, herr := s.lookupSQL(sql, id)
	if herr != nil {
		return "", herr
	}
	// The engine reads SQL as a C string and would stop at a NUL, silently
	// skipping what follows.
	if strings.IndexByte(text, 0) >= 0 {
		return "", inputError("SQL text contains a NUL byte")
	}
	return text, nil
}

func (s *Stream) lookupSQL(sql *string, id *int32) (string, *Error) {
	switch {
	case sql != nil && id != nil:
		return "", inputError("both sql and sql_id are set")
	case sql != nil:
		return *sql, nil
	case id != nil:
		text, ok := s.storedSQL[*id]
		if !ok {
			return "", inputError("sql_id %d is not stored", *id)
		}
		return text, nil
	}
	return "", inputError("one of sql and sql_id is required")
}

func (s *Stream) Handle(ctx context.Context, req StreamRequest) StreamResult {
	resp, herr := s.handle(ctx, req)
	if herr != nil {
		return StreamResult{Type: "error", Error: s.fitError(herr)}
	}
	return StreamResult{Type: "ok", Response: resp}
}

func (s *Stream) handle(ctx context.Context, req StreamRequest) (*StreamResponse, *Error) {
	switch req.Type {
	case "close":
		return &StreamResponse{Type: "close"}, nil
	case "execute":
		res, herr := s.execStmt(ctx, *req.Stmt)
		if herr != nil {
			return nil, herr
		}
		return &StreamResponse{Type: "execute", Result: res}, nil
	case "batch":
		return &StreamResponse{Type: "batch", Result: s.execBatch(ctx, *req.Batch)}, nil
	case "sequence":
		if herr := s.requestTimedOut(ctx); herr != nil {
			return nil, herr
		}
		sql, herr := s.resolveSQL(req.SQL, req.SQLID)
		if herr != nil {
			return nil, herr
		}
		sctx, cancel, convert := s.stmtContext(ctx)
		defer cancel()
		// The quota gate runs per statement, as for execute: COMMIT, END and
		// ROLLBACK always run, and under a write block only writes fail.
		var gateErr *Error
		res, err := s.conn.ExecuteSequence(sctx, sql, func(stmt string) (engine.StmtControl, error) {
			// The engine has not prepared stmt yet, so a rejected flag pragma
			// is not applied. The connection is still discarded on rejection,
			// as a precaution.
			s.noteChanges(stmt)
			if err := s.checkPolicy(ctx, stmt); err != nil {
				s.changed = true
				return engine.StmtControl{}, err
			}
			ctl, herr := s.quotaGate(ctx, stmt)
			if herr != nil {
				gateErr = herr
				return engine.StmtControl{}, errQuotaGate
			}
			ctl.RejectWrites = ctl.RejectWrites || s.opts.ReadOnly
			return ctl, nil
		})
		if res.RowsRead > 0 || res.RowsWritten > 0 {
			s.record(res)
		}
		if gateErr != nil && errors.Is(err, errQuotaGate) {
			return nil, gateErr
		}
		if err != nil {
			return nil, convert(err)
		}
		return &StreamResponse{Type: "sequence"}, nil
	case "describe":
		if herr := s.requestTimedOut(ctx); herr != nil {
			return nil, herr
		}
		sql, herr := s.resolveSQL(req.SQL, req.SQLID)
		if herr != nil {
			return nil, herr
		}
		if err := s.checkPolicy(ctx, sql); err != nil {
			return nil, s.policyError(ctx, err)
		}
		// Preparing a flag pragma applies it.
		s.noteChanges(sql)
		d, err := s.conn.Describe(ctx, sql)
		if err != nil {
			if herr := s.requestTimedOut(ctx); herr != nil && isInterrupt(err) {
				return nil, herr
			}
			return nil, toError(err)
		}
		out := DescribeResult{IsExplain: d.IsExplain, IsReadonly: d.IsReadonly}
		for _, p := range d.Params {
			out.Params = append(out.Params, DescribeParam{Name: p})
		}
		size := paramsSize(out.Params)
		for _, c := range d.Cols {
			out.Cols = append(out.Cols, DescribeCol{Name: c.Name, Decltype: c.Decltype})
			size += colSize(c.Name, c.Decltype)
		}
		if !s.charge(size) {
			return nil, s.responseTooLarge()
		}
		return &StreamResponse{Type: "describe", Result: out}, nil
	case "store_sql":
		if _, exists := s.storedSQL[*req.SQLID]; exists {
			return nil, inputError("sql_id %d is already stored", *req.SQLID)
		}
		if len(s.storedSQL) >= s.opts.MaxStoredSQL {
			return nil, storedSQLLimit(fmt.Sprintf("at most %d statements per stream", s.opts.MaxStoredSQL))
		}
		if len(*req.SQL) > s.opts.MaxStoredSQLBytes-s.storedBytes {
			return nil, storedSQLLimit(fmt.Sprintf("at most %d bytes per stream", s.opts.MaxStoredSQLBytes))
		}
		if s.sqlBudget != nil {
			if herr := s.sqlBudget.reserve(len(*req.SQL)); herr != nil {
				return nil, herr
			}
		}
		s.storedSQL[*req.SQLID] = *req.SQL
		s.storedBytes += len(*req.SQL)
		return &StreamResponse{Type: "store_sql"}, nil
	case "close_sql":
		n := len(s.storedSQL[*req.SQLID])
		s.storedBytes -= n
		if s.sqlBudget != nil {
			s.sqlBudget.release(n)
		}
		delete(s.storedSQL, *req.SQLID)
		return &StreamResponse{Type: "close_sql"}, nil
	case "get_autocommit":
		ac := s.conn.IsAutocommit()
		return &StreamResponse{Type: "get_autocommit", IsAutocommit: &ac}, nil
	}
	return nil, inputError("unknown request type %q", engine.ClipIdent(req.Type))
}

func (s *Stream) record(res engine.ExecResult) {
	if s.opts.Meter != nil {
		s.opts.Meter.Record(s.opts.DBID, res.RowsRead, res.RowsWritten)
	}
}

// quotaGate consults the backup lag and the meter before a statement. While
// backups lag, writes are rejected; inside a transaction, COMMIT and END roll
// it back instead and fail, and RELEASE fails without running, since it
// commits when it releases the savepoint that began the transaction. A
// read-only stream cannot have written, so its commits pass. It fails the statement when
// reads are blocked (COMMIT, END and ROLLBACK are exempt), and returns
// whether writes must be rejected and the rows left in the quotas, which the
// engine enforces while the statement runs. It records the reason writes are
// rejected for writeRejected.
func (s *Stream) quotaGate(ctx context.Context, sql string) (engine.StmtControl, *Error) {
	s.writeBlock = writeBlockNone
	lagging := s.opts.BackupLag != nil && s.opts.BackupLag() >= s.opts.MaxUnsynced
	if lagging && !s.opts.ReadOnly && !s.conn.IsAutocommit() {
		switch policy.FirstKeyword(sql) {
		case "COMMIT", "END":
			s.rollbackForBackup(ctx)
			return engine.StmtControl{}, backupUnavailable()
		case "RELEASE":
			return engine.StmtControl{}, backupUnavailable()
		}
	}
	ctl, herr := s.meterGate(ctx, sql)
	if herr != nil {
		return engine.StmtControl{}, herr
	}
	switch {
	case lagging:
		// Retryable, so it is reported over a quota block.
		ctl.RejectWrites = true
		s.writeBlock = writeBlockBackup
	case ctl.RejectWrites:
		s.writeBlock = writeBlockQuota
	}
	return ctl, nil
}

// rollbackForBackup ends the open transaction in place of a commit refused
// while backups lag. It runs even after the request deadline, as a client's
// ROLLBACK would. On failure the transaction stays open and is still never
// committed by the refused statement.
func (s *Stream) rollbackForBackup(ctx context.Context) {
	_, err := s.conn.Execute(context.WithoutCancel(ctx), engine.Stmt{SQL: "ROLLBACK"}, discardSink{})
	if err != nil {
		slog.Error("hrana: roll back a commit refused while backups lag", "db", s.opts.DBID, "err", err)
	}
}

// meterGate is the meter part of quotaGate.
func (s *Stream) meterGate(ctx context.Context, sql string) (engine.StmtControl, *Error) {
	if s.opts.Meter == nil {
		return engine.StmtControl{}, nil
	}
	st, err := s.opts.Meter.Status(ctx, s.opts.DBID)
	if err != nil {
		if herr := s.requestTimedOut(ctx); herr != nil {
			return engine.StmtControl{}, herr
		}
		// The detail may describe the metadata store; clients get a fixed message.
		slog.Error("hrana: quota status", "db", s.opts.DBID, "err", err)
		return engine.StmtControl{}, &Error{Code: "INTERNAL_ERROR", Message: "internal error"}
	}
	if st.ReadBlocked {
		switch policy.FirstKeyword(sql) {
		case "COMMIT", "END", "ROLLBACK":
		default:
			return engine.StmtControl{}, quotaError(engine.ReadQuotaMessage)
		}
	}
	return engine.StmtControl{
		RejectWrites: st.WriteBlocked,
		Limits:       engine.RowLimits{Read: st.ReadLeft, Written: st.WriteLeft},
	}, nil
}

const (
	ftsLookupSQL  = "SELECT sql FROM sqlite_schema WHERE type IN ('table', 'view') AND name = ?1 COLLATE NOCASE"
	triggerSQLSQL = "SELECT sql FROM sqlite_schema WHERE type = 'trigger'"
)

func errFTS5() error {
	return &engine.Error{Code: "BLOCKED", Message: "FTS5 commands are not allowed"}
}

// checkPolicy applies policy.Check to sql, then refuses an FTS5 command: an
// insert whose candidate table is an FTS5 table, or does not exist yet (a
// trigger body may name a table created later). It also refuses creating or
// renaming a table to a name that a stored trigger inserts into as an FTS5
// command, since the trigger resolves the name when it fires. The schema
// lookups run on the stream's connection, so they see the stream's own
// uncommitted schema, and their rows are not recorded.
func (s *Stream) checkPolicy(ctx context.Context, sql string) error {
	res, err := policy.Check(sql, s.opts.ReadOnly)
	if err != nil {
		return err
	}
	for _, name := range res.FTSCandidates {
		var found, fts bool
		err := s.lookup(ctx, ftsLookupSQL, name, func(sql string) {
			found, fts = true, fts || policy.IsFTS5Schema(sql)
		})
		if err != nil {
			return err
		}
		if !found || fts {
			return errFTS5()
		}
	}
	if res.NewTable != "" {
		var named bool
		err := s.lookup(ctx, triggerSQLSQL, "", func(sql string) {
			for _, c := range policy.FTSCandidates(sql) {
				named = named || strings.EqualFold(c, res.NewTable)
			}
		})
		if err != nil {
			return err
		}
		if named {
			return errFTS5()
		}
	}
	return nil
}

// lookup runs a schema query on the stream's connection and passes the text
// of the first column of each row to row. arg binds ?1 when not "".
func (s *Stream) lookup(ctx context.Context, sql, arg string, row func(string)) error {
	st := engine.Stmt{SQL: sql, WantRows: true}
	if arg != "" {
		st.Args = []engine.Value{{Kind: engine.KindText, Text: arg}}
	}
	_, err := s.conn.Execute(ctx, st, schemaSink(row))
	return err
}

// policyError converts an error from checkPolicy. A failed schema lookup may
// be an interrupt at the request deadline.
func (s *Stream) policyError(ctx context.Context, err error) *Error {
	if herr := s.requestTimedOut(ctx); herr != nil && isInterrupt(err) {
		return herr
	}
	return toError(err)
}

// schemaSink passes the text of the first column of each row to the function.
type schemaSink func(string)

func (schemaSink) Begin([]engine.Col) error { return nil }

func (k schemaSink) Row(row []engine.Value) error {
	k(row[0].Text)
	return nil
}

// prepare resolves, converts and policy-checks a statement, then applies the
// quota gate.
func (s *Stream) prepare(ctx context.Context, st Stmt) (engine.Stmt, *Error) {
	sql, herr := s.resolveSQL(st.SQL, st.SQLID)
	if herr != nil {
		return engine.Stmt{}, herr
	}
	if err := s.checkPolicy(ctx, sql); err != nil {
		return engine.Stmt{}, s.policyError(ctx, err)
	}
	es, err := StmtToEngine(st, sql)
	if err != nil {
		return engine.Stmt{}, inputError("%v", err)
	}
	ctl, herr := s.quotaGate(ctx, sql)
	if herr != nil {
		return engine.Stmt{}, herr
	}
	// A read-only stream rejects writes before they run: a write that takes
	// the write gate and then fails on query_only inside a transaction would
	// hold the gate on the turso profile until the transaction ends.
	es.RejectWrites = ctl.RejectWrites || s.opts.ReadOnly
	es.Limits = ctl.Limits
	s.noteChanges(sql)
	return es, nil
}

// Per-value sizes of the {"type":...,"value":...} wrapper, payload excluded.
const (
	intOverhead   = 29
	floatSize     = 26 + 24
	textOverhead  = 26
	blobOverhead  = 27
	nullSize      = 15
	rowSeparators = 2
)

func base64Len(n int) int { return (n + 2) / 3 * 4 }

// Per-item sizes of the JSON wrapper of a column, an error and a describe
// parameter, strings excluded; each is an upper bound with nulls and
// separators included.
const (
	colOverhead   = 40
	errorOverhead = 64
	paramOverhead = 24
)

func optTextSize(s *string) int {
	if s == nil {
		return 0
	}
	return textSize(*s)
}

func colSize(name string, decltype *string) int {
	return colOverhead + textSize(name) + optTextSize(decltype)
}

func colsSize(cols []Col) int {
	n := 0
	for _, c := range cols {
		n += colSize(c.Name, c.Decltype)
	}
	return n
}

func errorSize(e *Error) int {
	return errorOverhead + textSize(e.Message) + textSize(e.Code) + textSize(e.ExtendedCode)
}

func paramsSize(params []DescribeParam) int {
	n := 0
	for _, p := range params {
		n += paramOverhead + optTextSize(p.Name)
	}
	return n
}

// estimateSize returns an upper bound of the JSON-encoded size of a row: the
// fixed wrapper per value, the payload as encoded (integers as decimal
// strings, blobs as base64, text with JSON escaping) and separators.
func estimateSize(row []engine.Value) int {
	n := rowSeparators + len(row)
	for _, v := range row {
		switch v.Kind {
		case engine.KindInt:
			n += intOverhead + len(strconv.FormatInt(v.Int, 10))
		case engine.KindFloat:
			n += floatSize
		case engine.KindText:
			n += textOverhead + textSize(v.Text)
		case engine.KindBlob:
			n += blobOverhead + base64Len(len(v.Blob))
		default:
			n += nullSize
		}
	}
	return n
}

// textSize is an upper bound of the JSON-encoded length of s without quotes:
// <, >, & and control characters become 6-byte escapes, quote and backslash
// 2 bytes, each invalid UTF-8 byte a 6-byte \ufffd, and U+2028/U+2029 6 bytes.
func textSize(s string) int {
	n := 0
	for i := 0; i < len(s); {
		c := s[i]
		if c < utf8.RuneSelf {
			switch {
			case c == '<' || c == '>' || c == '&' || c < 0x20:
				n += 6
			case c == '"' || c == '\\':
				n += 2
			default:
				n++
			}
			i++
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		switch {
		case r == utf8.RuneError && size == 1:
			n += 6
		case r == '\u2028' || r == '\u2029':
			n += 6
		default:
			n += size
		}
		i += size
	}
	return n
}

// minSize is a lower bound of estimateSize for a row with the given headers,
// computed without copying the values.
func minSize(hdr []engine.ValueHeader) int {
	n := rowSeparators + len(hdr)
	for _, h := range hdr {
		switch h.Kind {
		case engine.KindInt:
			n += intOverhead + 1
		case engine.KindFloat:
			n += floatSize
		case engine.KindText:
			n += textOverhead + h.Len
		case engine.KindBlob:
			n += blobOverhead + base64Len(h.Len)
		default:
			n += nullSize
		}
	}
	return n
}

func colsFromEngine(cols []engine.Col) []Col {
	out := make([]Col, len(cols))
	for i, c := range cols {
		out[i] = Col{Name: c.Name, Decltype: c.Decltype}
	}
	return out
}

func lastInsertID(r engine.ExecResult) *string {
	if r.LastInsertRowID == nil {
		return nil
	}
	s := strconv.FormatInt(*r.LastInsertRowID, 10)
	return &s
}

// collectSink accumulates rows, drawing from a shared byte budget. After the
// budget is exhausted it stops collecting but lets the statement run to
// completion. PeekRow rejects a row whose values cannot fit before they are
// copied out of the engine, so at most the remaining budget is copied.
type collectSink struct {
	s            *Stream
	cols         []Col
	rows         [][]Value
	exceeded     bool
	colsTooLarge bool
}

func (c *collectSink) Begin(cols []engine.Col) error {
	c.cols = colsFromEngine(cols)
	if !c.s.charge(colsSize(c.cols)) {
		c.colsTooLarge = true
		c.exceed()
	}
	return nil
}

func (c *collectSink) exceed() {
	c.exceeded = true
	c.cols = nil
	c.rows = nil
	c.s.budget = -1
}

func (c *collectSink) PeekRow(hdr []engine.ValueHeader) bool {
	if c.exceeded {
		return false
	}
	if minSize(hdr) > c.s.budget {
		c.exceed()
		return false
	}
	return true
}

func (c *collectSink) Row(row []engine.Value) error {
	if c.exceeded {
		return nil
	}
	c.s.budget -= estimateSize(row)
	if c.s.budget < 0 {
		c.exceed()
		return nil
	}
	out := make([]Value, len(row))
	for i, v := range row {
		out[i] = ValueFromEngine(v)
	}
	c.rows = append(c.rows, out)
	return nil
}

// stepContext applies the request deadline before a statement runs. After
// the deadline only a ROLLBACK that ends the transaction still runs, detached
// from the deadline, so a client can clean up; every other statement gets the
// request-timeout error.
func (s *Stream) stepContext(ctx context.Context, st Stmt) (context.Context, *Error) {
	herr := s.requestTimedOut(ctx)
	if herr == nil {
		return ctx, nil
	}
	if sql, lerr := s.lookupSQL(st.SQL, st.SQLID); lerr == nil && policy.IsRollback(sql) {
		return context.WithoutCancel(ctx), nil
	}
	return nil, herr
}

func (s *Stream) execStmt(ctx context.Context, st Stmt) (*StmtResult, *Error) {
	ctx, herr := s.stepContext(ctx, st)
	if herr != nil {
		return nil, herr
	}
	es, herr := s.prepare(ctx, st)
	if herr != nil {
		return nil, herr
	}
	sink := &collectSink{s: s}
	sctx, cancel, convert := s.stmtContext(ctx)
	defer cancel()
	start := nowFunc()
	res, err := s.conn.Execute(sctx, es, sink)
	elapsed := nowFunc().Sub(start)
	s.record(res)
	if err != nil {
		return nil, convert(err)
	}
	if sink.colsTooLarge {
		herr := s.responseTooLarge()
		herr.Message += ranToCompletion
		return nil, herr
	}
	if sink.exceeded {
		return nil, &Error{
			Code: codeResponseTooLarge,
			Message: fmt.Sprintf("result exceeds %d bytes; use the cursor endpoint", s.opts.MaxResponseBytes) +
				ranToCompletion,
		}
	}
	return &StmtResult{
		Cols:             sink.cols,
		Rows:             sink.rows,
		AffectedRowCount: res.AffectedRowCount,
		LastInsertRowID:  lastInsertID(res),
		RowsRead:         res.RowsRead,
		RowsWritten:      res.RowsWritten,
		QueryDurationMs:  float64(elapsed.Microseconds()) / 1000,
	}, nil
}
