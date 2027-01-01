package hrana

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sync"
	"time"
)

const (
	defaultHandlerLimit = 10 << 20
	defaultWriteTimeout = 30 * time.Second
)

type HandlerOptions struct {
	MaxRequestBytes  int64 // default 10 MiB
	MaxResponseBytes int   // default 10 MiB
	// MaxStoredSQL and MaxStoredSQLBytes are passed to each stream; zero
	// means the stream defaults.
	MaxStoredSQL      int
	MaxStoredSQLBytes int
	// WriteTimeout is the write deadline set before writing a pipeline
	// response and before each cursor entry, so a peer that stops reading
	// cannot hold a stream lease indefinitely. Default 30s.
	WriteTimeout time.Duration
	// StatementTimeout is passed to each stream. Zero means no limit.
	StatementTimeout time.Duration
	// RequestTimeout bounds each pipeline and cursor request as a whole. Zero
	// means no limit.
	RequestTimeout time.Duration
	// OnQuotaRejected is passed to each stream.
	OnQuotaRejected func(kind string)
	// MaxUnsynced and OnBackupRefused are passed to each stream.
	MaxUnsynced     time.Duration
	OnBackupRefused func()
}

type handler struct {
	reg  *Registry
	opts HandlerOptions
}

func NewHandler(r *Registry, o HandlerOptions) http.Handler {
	if o.MaxRequestBytes <= 0 {
		o.MaxRequestBytes = defaultHandlerLimit
	}
	if o.MaxResponseBytes <= 0 {
		o.MaxResponseBytes = defaultHandlerLimit
	}
	if o.WriteTimeout <= 0 {
		o.WriteTimeout = defaultWriteTimeout
	}
	return &handler{reg: r, opts: o}
}

// setWriteDeadline bounds the next write. Writers without deadline support
// (such as test recorders) are left as they are.
func (h *handler) setWriteDeadline(rc *http.ResponseController) {
	_ = rc.SetWriteDeadline(time.Now().Add(h.opts.WriteTimeout))
}

// requestContext bounds the engine work of one pipeline or cursor request.
func (h *handler) requestContext(r *http.Request) (context.Context, context.CancelFunc) {
	if h.opts.RequestTimeout <= 0 {
		return r.Context(), func() {}
	}
	return context.WithTimeout(r.Context(), h.opts.RequestTimeout)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	t, hasTarget := targetFrom(r.Context())
	switch {
	case r.Method == http.MethodGet && (r.URL.Path == "/v2" || r.URL.Path == "/v3"):
		if hasTarget {
			t.Handle.Release()
		}
		w.WriteHeader(http.StatusOK)
		return
	case r.Method == http.MethodPost && (r.URL.Path == "/v2/pipeline" || r.URL.Path == "/v3/pipeline"):
		if hasTarget {
			h.pipeline(w, r, t)
			return
		}
	case r.Method == http.MethodPost && r.URL.Path == "/v3/cursor":
		if hasTarget {
			h.cursor(w, r, t)
			return
		}
	default:
		if hasTarget {
			t.Handle.Release()
		}
		writeErr(w, http.StatusNotFound, "not found")
		return
	}
	writeErr(w, http.StatusInternalServerError, "no database target")
}

func decodeBody(w http.ResponseWriter, r *http.Request, limit int64, v any) bool {
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			writeErr(w, http.StatusBadRequest, "request body too large")
		} else {
			writeErr(w, http.StatusBadRequest, "cannot read request body")
		}
		return false
	}
	if err := json.Unmarshal(data, v); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid request body: "+err.Error())
		return false
	}
	return true
}

// acquire returns a lease for the request's stream. On success the handle is
// owned by the returned lease (new stream) or released through the returned
// done func (existing stream). On failure the handle has been released and
// the error response written.
func (h *handler) acquire(w http.ResponseWriter, t Target, baton *string) (*Lease, func(), bool) {
	release := sync.OnceFunc(t.Handle.Release)
	if baton != nil {
		lease, err := h.reg.Take(t.DBID, *baton)
		if err != nil {
			release()
			if errors.Is(err, ErrStreamBusy) {
				writeErr(w, http.StatusBadRequest, err.Error())
			} else {
				writeErr(w, http.StatusNotFound, err.Error())
			}
			return nil, nil, false
		}
		if t.ReadOnly && !lease.Stream().opts.ReadOnly {
			lease.Return()
			release()
			writeErr(w, http.StatusForbidden, "stream is not read-only")
			return nil, nil, false
		}
		return lease, release, true
	}
	conn, err := t.Handle.Connect()
	if err != nil {
		release()
		writeErr(w, http.StatusInternalServerError, "cannot open connection")
		return nil, nil, false
	}
	var backupLag func() time.Duration
	if t.BackupLag != nil {
		backupLag = t.BackupLag()
	}
	stream, err := NewStream(conn, StreamOptions{ReadOnly: t.ReadOnly, MaxResponseBytes: h.opts.MaxResponseBytes, MaxStoredSQL: h.opts.MaxStoredSQL, MaxStoredSQLBytes: h.opts.MaxStoredSQLBytes, StatementTimeout: h.opts.StatementTimeout, RequestTimeout: h.opts.RequestTimeout, DBID: t.DBID, Meter: t.Meter, OnQuotaRejected: h.opts.OnQuotaRejected, BackupLag: backupLag, MaxUnsynced: h.opts.MaxUnsynced, OnBackupRefused: h.opts.OnBackupRefused})
	if err != nil {
		// query_only may be in an unknown state.
		discardConn(conn)
		release()
		writeErr(w, http.StatusInternalServerError, "cannot create stream")
		return nil, nil, false
	}
	lease, err := h.reg.Begin(t.DBID, t.Tenant, stream, release)
	if err != nil {
		// Begin closed the stream and released the handle.
		writeErr(w, http.StatusServiceUnavailable, err.Error())
		return nil, nil, false
	}
	return lease, func() {}, true
}

func (h *handler) pipeline(w http.ResponseWriter, r *http.Request, t Target) {
	var body PipelineReqBody
	if !decodeBody(w, r, h.opts.MaxRequestBytes, &body) {
		t.Handle.Release()
		return
	}
	for i, req := range body.Requests {
		if req.Type == "close" && i != len(body.Requests)-1 {
			t.Handle.Release()
			writeErr(w, http.StatusBadRequest, "close must be the last request")
			return
		}
	}
	lease, done, ok := h.acquire(w, t, body.Baton)
	if !ok {
		return
	}
	ended := false
	defer func() {
		if !ended {
			lease.End(false)
		}
		done()
	}()

	ctx, cancel := h.requestContext(r)
	defer cancel()
	stream := lease.Stream()
	stream.ResetBudget()
	results := make([]StreamResult, 0, len(body.Requests))
	closed := false
	for _, req := range body.Requests {
		results = append(results, stream.Handle(ctx, req))
		if req.Type == "close" {
			closed = true
		}
	}
	baton := lease.End(!closed && stream.HasState())
	ended = true
	h.setWriteDeadline(http.NewResponseController(w))
	writeJSON(w, http.StatusOK, PipelineRespBody{Baton: baton, Results: results})
}

func (h *handler) cursor(w http.ResponseWriter, r *http.Request, t Target) {
	var body CursorReqBody
	if !decodeBody(w, r, h.opts.MaxRequestBytes, &body) {
		t.Handle.Release()
		return
	}
	lease, done, ok := h.acquire(w, t, body.Baton)
	if !ok {
		return
	}
	ended := false
	defer func() {
		if !ended {
			lease.End(true)
		}
		done()
	}()

	baton := lease.Rotate()
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.WriteHeader(http.StatusOK)
	enc := json.NewEncoder(w)
	rc := http.NewResponseController(w)
	// write sends one entry under a fresh deadline. A failed write means the
	// peer is gone or stalled: the stream is closed rather than kept.
	var writeErr error
	write := func(v any) error {
		h.setWriteDeadline(rc)
		if err := enc.Encode(v); err != nil {
			writeErr = err
			return err
		}
		if err := rc.Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
			writeErr = err
			return err
		}
		return nil
	}
	if write(CursorRespBody{Baton: &baton}) != nil {
		lease.End(false)
		ended = true
		return
	}

	ctx, cancel := h.requestContext(r)
	defer cancel()
	lease.Stream().ResetBudget()
	err := lease.Stream().Cursor(ctx, body.Batch, func(e CursorEntry) error {
		if err := r.Context().Err(); err != nil {
			return err
		}
		return write(e)
	})
	if err == nil {
		write(CursorEntry{Type: "replication_index"})
	}
	lease.End(writeErr == nil)
	ended = true
}
