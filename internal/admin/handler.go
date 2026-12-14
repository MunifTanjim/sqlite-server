// Package admin implements the operator-facing HTTP API for databases and tokens.
package admin

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/auth"
	"github.com/MunifTanjim/sqlite-server/internal/dbmanager"
	"github.com/MunifTanjim/sqlite-server/internal/hrana"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

const (
	maxBodyBytes       = 1 << 20
	defaultMaxSize     = 1 << 30
	minMaxSize         = 64 << 10
	accessRW, accessRO = "rw", "ro"
)

// Deps are the collaborators the admin API operates on. Now defaults to time.Now.
type Deps struct {
	Store    *meta.Store
	Issuer   *auth.Issuer
	Manager  *dbmanager.Manager
	Registry *hrana.Registry
	Now      func() time.Time
}

type handler struct{ d Deps }

// NewHandler returns the admin API. Every request must carry
// "Authorization: Bearer <adminToken>"; an empty adminToken rejects everything.
func NewHandler(d Deps, adminToken string) http.Handler {
	if d.Now == nil {
		d.Now = time.Now
	}
	h := &handler{d: d}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/databases", h.createDatabase)
	mux.HandleFunc("GET /v1/databases", h.listDatabases)
	mux.HandleFunc("GET /v1/databases/{id}", h.getDatabase)
	mux.HandleFunc("DELETE /v1/databases/{id}", h.deleteDatabase)
	mux.HandleFunc("POST /v1/tokens", h.createToken)
	mux.HandleFunc("DELETE /v1/tokens/{jti}", h.revokeToken)

	want := []byte("Bearer " + adminToken)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := []byte(r.Header.Get("Authorization"))
		if adminToken == "" || subtle.ConstantTimeCompare(got, want) != 1 {
			writeErr(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func internalErr(w http.ResponseWriter, r *http.Request, err error) {
	slog.Error("admin: request failed", "method", r.Method, "path", r.URL.Path, "err", err)
	writeErr(w, http.StatusInternalServerError, "internal error")
}

func decodeBody(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid request body")
		return false
	}
	if _, err := dec.Token(); err != io.EOF {
		writeErr(w, http.StatusBadRequest, "invalid request body")
		return false
	}
	return true
}

type databaseJSON struct {
	ID           string `json:"id"`
	TenantID     string `json:"tenant_id"`
	CreatedAt    string `json:"created_at"`
	MaxSizeBytes int64  `json:"max_size_bytes"`
}

func toJSON(d meta.Database) databaseJSON {
	return databaseJSON{
		ID:           d.ID,
		TenantID:     d.TenantID,
		CreatedAt:    d.CreatedAt.UTC().Format(time.RFC3339Nano),
		MaxSizeBytes: d.MaxSizeBytes,
	}
}

func (h *handler) createDatabase(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ID           string `json:"id"`
		TenantID     string `json:"tenant_id"`
		MaxSizeBytes *int64 `json:"max_size_bytes"`
	}
	if !decodeBody(w, r, &req) {
		return
	}
	if strings.TrimSpace(req.TenantID) == "" {
		writeErr(w, http.StatusBadRequest, "tenant_id is required")
		return
	}
	max := int64(defaultMaxSize)
	if req.MaxSizeBytes != nil {
		if *req.MaxSizeBytes < minMaxSize {
			writeErr(w, http.StatusBadRequest, "max_size_bytes must be at least 65536")
			return
		}
		max = *req.MaxSizeBytes
	}
	id := req.ID
	if id == "" {
		id = meta.NewID()
	}
	db := meta.Database{ID: id, TenantID: req.TenantID, CreatedAt: h.d.Now().UTC(), MaxSizeBytes: max}
	switch err := h.d.Store.CreateDatabase(r.Context(), db); {
	case err == nil:
		writeJSON(w, http.StatusCreated, toJSON(db))
	case errors.Is(err, meta.ErrInvalidID):
		writeErr(w, http.StatusBadRequest, "invalid database id")
	case errors.Is(err, meta.ErrExists):
		writeErr(w, http.StatusConflict, "database already exists")
	default:
		internalErr(w, r, err)
	}
}

func (h *handler) listDatabases(w http.ResponseWriter, r *http.Request) {
	dbs, err := h.d.Store.ListDatabases(r.Context(), r.URL.Query().Get("tenant_id"))
	if err != nil {
		internalErr(w, r, err)
		return
	}
	out := make([]databaseJSON, 0, len(dbs))
	for _, d := range dbs {
		out = append(out, toJSON(d))
	}
	writeJSON(w, http.StatusOK, map[string]any{"databases": out})
}

func (h *handler) getDatabase(w http.ResponseWriter, r *http.Request) {
	d, err := h.d.Store.GetDatabase(r.Context(), r.PathValue("id"))
	switch {
	case err == nil:
		writeJSON(w, http.StatusOK, toJSON(d))
	case errors.Is(err, meta.ErrNotFound):
		writeErr(w, http.StatusNotFound, "database not found")
	default:
		internalErr(w, r, err)
	}
}

func (h *handler) deleteDatabase(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !meta.ValidID(id) {
		writeErr(w, http.StatusNotFound, "database not found")
		return
	}
	switch err := h.d.Store.DeleteDatabase(r.Context(), id, h.d.Now()); {
	case err == nil:
	case errors.Is(err, meta.ErrNotFound):
		writeErr(w, http.StatusNotFound, "database not found")
		return
	default:
		internalErr(w, r, err)
		return
	}
	h.d.Registry.CloseDB(id)
	if err := h.d.Manager.Remove(id); err != nil {
		internalErr(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *handler) createToken(w http.ResponseWriter, r *http.Request) {
	var req struct {
		DatabaseID       *string `json:"database_id"`
		TenantID         *string `json:"tenant_id"`
		Access           string  `json:"access"`
		ExpiresInSeconds int64   `json:"expires_in_seconds"`
	}
	if !decodeBody(w, r, &req) {
		return
	}
	hasDB := req.DatabaseID != nil && *req.DatabaseID != ""
	hasTenant := req.TenantID != nil && *req.TenantID != ""
	if hasDB == hasTenant {
		writeErr(w, http.StatusBadRequest, "exactly one of database_id and tenant_id is required")
		return
	}
	if req.Access != accessRW && req.Access != accessRO {
		writeErr(w, http.StatusBadRequest, `access must be "rw" or "ro"`)
		return
	}
	if req.ExpiresInSeconds < 0 || req.ExpiresInSeconds > int64(100*365*24*time.Hour/time.Second) {
		writeErr(w, http.StatusBadRequest, "invalid expires_in_seconds")
		return
	}
	c := auth.Claims{Access: req.Access}
	if hasDB {
		if !meta.ValidID(*req.DatabaseID) {
			writeErr(w, http.StatusNotFound, "database not found")
			return
		}
		if _, err := h.d.Store.GetDatabase(r.Context(), *req.DatabaseID); err != nil {
			if errors.Is(err, meta.ErrNotFound) {
				writeErr(w, http.StatusNotFound, "database not found")
			} else {
				internalErr(w, r, err)
			}
			return
		}
		c.DatabaseID = *req.DatabaseID
	} else {
		c.TenantID = *req.TenantID
	}
	tok, jti, err := h.d.Issuer.Issue(r.Context(), c, time.Duration(req.ExpiresInSeconds)*time.Second)
	if err != nil {
		internalErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]string{"token": tok, "jti": jti})
}

func (h *handler) revokeToken(w http.ResponseWriter, r *http.Request) {
	switch err := h.d.Store.RevokeToken(r.Context(), r.PathValue("jti"), h.d.Now()); {
	case err == nil:
		w.WriteHeader(http.StatusNoContent)
	case errors.Is(err, meta.ErrNotFound):
		writeErr(w, http.StatusNotFound, "token not found")
	default:
		internalErr(w, r, err)
	}
}
