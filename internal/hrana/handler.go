package hrana

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sync"
)

const defaultHandlerLimit = 10 << 20

type HandlerOptions struct {
	MaxRequestBytes  int64 // default 10 MiB
	MaxResponseBytes int   // default 10 MiB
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
	return &handler{reg: r, opts: o}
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
	stream, err := NewStream(conn, StreamOptions{ReadOnly: t.ReadOnly, MaxResponseBytes: h.opts.MaxResponseBytes})
	if err != nil {
		conn.Close()
		release()
		writeErr(w, http.StatusInternalServerError, "cannot create stream")
		return nil, nil, false
	}
	lease, err := h.reg.Begin(t.DBID, stream, release)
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

	stream := lease.Stream()
	stream.ResetBudget()
	results := make([]StreamResult, 0, len(body.Requests))
	closed := false
	for _, req := range body.Requests {
		results = append(results, stream.Handle(r.Context(), req))
		if req.Type == "close" {
			closed = true
		}
	}
	baton := lease.End(!closed && stream.HasState())
	ended = true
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
	flusher, _ := w.(http.Flusher)
	flush := func() {
		if flusher != nil {
			flusher.Flush()
		}
	}
	if err := enc.Encode(CursorRespBody{Baton: &baton}); err != nil {
		return
	}
	flush()

	ctx := r.Context()
	err := lease.Stream().Cursor(ctx, body.Batch, func(e CursorEntry) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := enc.Encode(e); err != nil {
			return err
		}
		flush()
		return nil
	})
	if err == nil {
		enc.Encode(CursorEntry{Type: "replication_index"})
		flush()
	}
	lease.End(true)
	ended = true
}
