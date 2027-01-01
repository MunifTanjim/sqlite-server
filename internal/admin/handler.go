// Package admin implements the operator-facing HTTP API for databases and tokens.
package admin

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/auth"
	"github.com/MunifTanjim/sqlite-server/internal/backup"
	"github.com/MunifTanjim/sqlite-server/internal/dbmanager"
	"github.com/MunifTanjim/sqlite-server/internal/hrana"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
	"github.com/MunifTanjim/sqlite-server/internal/metering"
	"github.com/MunifTanjim/sqlite-server/internal/tier"
)

// ownerTimeout bounds each write or delete of an ownership record.
const ownerTimeout = 10 * time.Second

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
	Meter    *metering.Meter
	// Backups is nil when backups are disabled.
	Backups *backup.Service
	// NodeID names this node in ownership records; required with Backups.
	NodeID string
	// Tier offloads databases; nil disables the offload endpoint like
	// disabled backups do.
	Tier *tier.Tierer
	// BackupRetention bounds how far back a restore may reach.
	BackupRetention time.Duration
	// DeletedRetention is how long after deletion a database can be undeleted.
	DeletedRetention time.Duration
	// MaxDBSize is the largest max_size_bytes a database may have; zero means
	// 1 GiB.
	MaxDBSize int64
	// Metrics, when set, is served at GET /metrics without the admin token.
	Metrics http.Handler
	Now     func() time.Time
}

type handler struct{ d Deps }

// NewHandler returns the admin API. Every request must carry
// "Authorization: Bearer <adminToken>"; an empty adminToken rejects everything.
// The exception is GET /metrics, served from d.Metrics when it is set.
func NewHandler(d Deps, adminToken string) http.Handler {
	if d.Now == nil {
		d.Now = time.Now
	}
	h := &handler{d: d}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/databases", h.createDatabase)
	mux.HandleFunc("GET /v1/databases", h.listDatabases)
	mux.HandleFunc("GET /v1/databases/{id}", h.getDatabase)
	mux.HandleFunc("PATCH /v1/databases/{id}", h.updateDatabase)
	mux.HandleFunc("DELETE /v1/databases/{id}", h.deleteDatabase)
	mux.HandleFunc("POST /v1/databases/{id}/undelete", h.undeleteDatabase)
	mux.HandleFunc("GET /v1/databases/{id}/usage", h.getDatabaseUsage)
	mux.HandleFunc("POST /v1/databases/{id}/usage/reset", h.resetUsage)
	mux.HandleFunc("GET /v1/databases/{id}/backup", h.getBackup)
	mux.HandleFunc("POST /v1/databases/{id}/restore", h.restoreDatabase)
	mux.HandleFunc("POST /v1/databases/{id}/offload", h.offloadDatabase)
	mux.HandleFunc("GET /v1/usage", h.listUsage)
	mux.HandleFunc("POST /v1/tokens", h.createToken)
	mux.HandleFunc("DELETE /v1/tokens/{jti}", h.revokeToken)

	want := []byte("Bearer " + adminToken)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if d.Metrics != nil && r.Method == http.MethodGet && r.URL.Path == "/metrics" {
			d.Metrics.ServeHTTP(w, r)
			return
		}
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

	RowsReadQuota    int64 `json:"rows_read_quota"`
	RowsWrittenQuota int64 `json:"rows_written_quota"`
	StorageBytes     int64 `json:"storage_bytes"`
}

func toJSON(d meta.Database) databaseJSON {
	return databaseJSON{
		ID:           d.ID,
		TenantID:     d.TenantID,
		CreatedAt:    d.CreatedAt.UTC().Format(time.RFC3339Nano),
		MaxSizeBytes: d.MaxSizeBytes,

		RowsReadQuota:    d.RowsReadQuota,
		RowsWrittenQuota: d.RowsWrittenQuota,
		StorageBytes:     d.StorageBytes,
	}
}

// maxDBSize is the node-wide cap on max_size_bytes.
func (h *handler) maxDBSize() int64 {
	if h.d.MaxDBSize > 0 {
		return h.d.MaxDBSize
	}
	return defaultMaxSize
}

// checkMaxSize writes a 400 and returns false when n is outside the allowed
// range of max_size_bytes.
func (h *handler) checkMaxSize(w http.ResponseWriter, n int64) bool {
	switch {
	case n < minMaxSize:
		writeErr(w, http.StatusBadRequest, "max_size_bytes must be at least 65536")
	case n > h.maxDBSize():
		writeErr(w, http.StatusBadRequest, fmt.Sprintf("max_size_bytes must be at most %d", h.maxDBSize()))
	default:
		return true
	}
	return false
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
	max := min(int64(defaultMaxSize), h.maxDBSize())
	if req.MaxSizeBytes != nil {
		if !h.checkMaxSize(w, *req.MaxSizeBytes) {
			return
		}
		max = *req.MaxSizeBytes
	}
	id := req.ID
	if id == "" {
		id = meta.NewID()
	}
	if !meta.ValidID(id) {
		writeErr(w, http.StatusBadRequest, "invalid database id")
		return
	}
	created := h.d.Now().UTC()
	db := meta.Database{ID: id, TenantID: req.TenantID, CreatedAt: created, UpdatedAt: created, MaxSizeBytes: max}
	if h.d.Backups != nil {
		// The ownership record is created first: creating it if absent is
		// what makes the id unique across the nodes sharing the bucket.
		if !h.createOwner(w, r, id) {
			return
		}
		db.OwnerGeneration = 1
	}
	err := h.d.Store.CreateDatabase(r.Context(), db)
	if err != nil && h.d.Backups != nil {
		// Free the id again; the row that would own the record is not there.
		h.deleteOwner(r, id)
	}
	switch {
	case err == nil:
		h.writeManifest(r, id)
		writeJSON(w, http.StatusCreated, toJSON(db))
	case errors.Is(err, meta.ErrInvalidID):
		writeErr(w, http.StatusBadRequest, "invalid database id")
	case errors.Is(err, meta.ErrExists):
		writeErr(w, http.StatusConflict, "database already exists")
	default:
		internalErr(w, r, err)
	}
}

// createOwner creates the ownership record of a new database id, owned by
// this node at generation 1. On failure it writes the response and returns
// false.
func (h *handler) createOwner(w http.ResponseWriter, r *http.Request, id string) bool {
	ctx, cancel := context.WithTimeout(r.Context(), ownerTimeout)
	defer cancel()
	o := backup.Owner{Node: h.d.NodeID, Generation: 1, State: backup.OwnerOwned}
	err := backup.CreateOwner(ctx, h.d.Backups.Store(), id, o)
	if err == nil {
		return true
	}
	if !errors.Is(err, backup.ErrExists) {
		internalErr(w, r, fmt.Errorf("create owner of %s: %w", id, err))
		return false
	}
	// A local row means a duplicate on this node, reported as before.
	switch _, err := h.d.Store.GetDatabaseIncludingDeleted(r.Context(), id); {
	case err == nil:
		writeErr(w, http.StatusConflict, "database already exists")
	case errors.Is(err, meta.ErrNotFound):
		writeErr(w, http.StatusConflict, "database id already exists on another node")
	default:
		internalErr(w, r, err)
	}
	return false
}

// deleteOwner removes the ownership record a failed create wrote. A failure
// is logged; the record then blocks the id until removed by hand.
func (h *handler) deleteOwner(r *http.Request, id string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), ownerTimeout)
	defer cancel()
	if err := h.d.Backups.Store().Delete(ctx, backup.OwnerKey(id)); err != nil {
		slog.Error("admin: remove owner record of failed create", "db", id, "err", err)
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
	now := h.d.Now()
	del := func() error { return h.d.Store.DeleteDatabase(r.Context(), id, now) }
	var err error
	if h.d.Tier != nil {
		// Refused while a cold start restores the database, and no cold
		// start begins while the row changes.
		err = h.d.Tier.Exclude(id, del)
	} else {
		err = del()
	}
	switch {
	case err == nil:
	case errors.Is(err, meta.ErrNotFound):
		writeErr(w, http.StatusNotFound, "database not found")
		return
	case errors.Is(err, tier.ErrColdStartPending):
		w.Header().Set("Retry-After", "1")
		writeErr(w, http.StatusServiceUnavailable, "database is being restored from backup")
		return
	default:
		internalErr(w, r, err)
		return
	}
	h.writeManifest(r, id)
	h.d.Registry.CloseDB(id)
	if err := h.d.Manager.Remove(id); err != nil {
		internalErr(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// writeManifest stores the manifest of the current row of id when backups
// are enabled. A failure is logged and does not fail the request; the
// pending flag stays set for the sweeper.
func (h *handler) writeManifest(r *http.Request, id string) {
	if h.d.Backups == nil {
		return
	}
	if err := h.d.Backups.WriteManifestOf(r.Context(), id); err != nil {
		slog.Error("admin: write manifest", "db", id, "err", err)
	}
}

func (h *handler) undeleteDatabase(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !meta.ValidID(id) {
		writeErr(w, http.StatusNotFound, "database not found")
		return
	}
	// Purge holds the id exclusively, so undelete cannot race with it.
	now := h.d.Now()
	var d meta.Database
	err := h.d.Manager.Exclusive(r.Context(), id, func() error {
		var err error
		d, err = h.d.Store.UndeleteDatabase(r.Context(), id, now.Add(-h.d.DeletedRetention), now)
		return err
	})
	switch {
	case err == nil:
		h.writeManifest(r, id)
		writeJSON(w, http.StatusOK, toJSON(d))
	case errors.Is(err, meta.ErrNotFound):
		writeErr(w, http.StatusNotFound, "database not found")
	case errors.Is(err, meta.ErrExists):
		writeErr(w, http.StatusConflict, "database is not deleted")
	case errors.Is(err, dbmanager.ErrUnavailable):
		w.Header().Set("Retry-After", "1")
		writeErr(w, http.StatusServiceUnavailable, "database is busy")
	case errors.Is(err, dbmanager.ErrClosed):
		w.Header().Set("Retry-After", "1")
		writeErr(w, http.StatusServiceUnavailable, "server shutting down")
	default:
		internalErr(w, r, err)
	}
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
	if req.TenantID != nil {
		writeErr(w, http.StatusBadRequest, "tenant tokens are not supported")
		return
	}
	if req.DatabaseID == nil || *req.DatabaseID == "" {
		writeErr(w, http.StatusBadRequest, "database_id is required")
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
	if !meta.ValidID(*req.DatabaseID) {
		writeErr(w, http.StatusNotFound, "database not found")
		return
	}
	d, err := h.d.Store.GetDatabase(r.Context(), *req.DatabaseID)
	if err != nil {
		if errors.Is(err, meta.ErrNotFound) {
			writeErr(w, http.StatusNotFound, "database not found")
		} else {
			internalErr(w, r, err)
		}
		return
	}
	if d.State == meta.StateReleased {
		writeNotOnNode(w)
		return
	}
	c := auth.Claims{DatabaseID: d.ID, Access: req.Access}
	tok, jti, err := h.d.Issuer.Issue(r.Context(), c, time.Duration(req.ExpiresInSeconds)*time.Second)
	if err != nil {
		internalErr(w, r, err)
		return
	}
	// The manifest carries the token before it is handed out, so a node that
	// adopts the database accepts it.
	if err := h.writeTokenManifest(r, d.ID); err != nil {
		slog.Error("admin: write manifest after token create; token removed", "db", d.ID, "err", err)
		if derr := h.d.Store.DeleteToken(context.WithoutCancel(r.Context()), jti); derr != nil {
			slog.Error("admin: remove token of failed create", "db", d.ID, "jti", jti, "err", derr)
		}
		writeErr(w, http.StatusServiceUnavailable, "could not record token in backup")
		return
	}
	writeJSON(w, http.StatusCreated, map[string]string{"token": tok, "jti": jti})
}

func (h *handler) revokeToken(w http.ResponseWriter, r *http.Request) {
	jti := r.PathValue("jti")
	t, err := h.d.Store.GetToken(r.Context(), jti)
	if err == nil {
		var d meta.Database
		d, err = h.d.Store.GetDatabaseIncludingDeleted(r.Context(), t.DatabaseID)
		if err == nil && d.State == meta.StateReleased {
			writeNotOnNode(w)
			return
		}
		if errors.Is(err, meta.ErrNotFound) {
			err = nil // a token of an unknown database is still revoked
		}
	}
	if err == nil {
		err = h.d.Store.RevokeToken(r.Context(), jti, h.d.Now())
	}
	switch {
	case err == nil:
	case errors.Is(err, meta.ErrNotFound):
		writeErr(w, http.StatusNotFound, "token not found")
		return
	default:
		internalErr(w, r, err)
		return
	}
	// The revocation is recorded and its manifest flagged; on failure the
	// sweeper retries the write.
	if err := h.writeTokenManifest(r, t.DatabaseID); err != nil {
		slog.Error("admin: write manifest after token revoke; the sweeper retries", "db", t.DatabaseID, "err", err)
		writeErr(w, http.StatusServiceUnavailable, "could not record token revocation in backup")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// writeTokenManifest writes the manifest of database id after a token change
// when backups are enabled.
func (h *handler) writeTokenManifest(r *http.Request, id string) error {
	if h.d.Backups == nil {
		return nil
	}
	return h.d.Backups.WriteManifestOf(r.Context(), id)
}

// writeNotOnNode answers a request for a database this node released.
func writeNotOnNode(w http.ResponseWriter) {
	writeJSON(w, http.StatusMisdirectedRequest, map[string]string{"error": "database is not on this node", "code": "database_not_on_node"})
}

var monthRE = regexp.MustCompile(`^\d{4}-(0[1-9]|1[0-2])$`)

// month returns the requested month, defaulting to the current UTC month.
func (h *handler) month(w http.ResponseWriter, r *http.Request) (string, bool) {
	m := r.URL.Query().Get("month")
	if m == "" {
		return h.d.Now().UTC().Format("2006-01"), true
	}
	if !monthRE.MatchString(m) {
		writeErr(w, http.StatusBadRequest, "month must be YYYY-MM")
		return "", false
	}
	return m, true
}

func (h *handler) updateDatabase(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req struct {
		MaxSizeBytes     *int64 `json:"max_size_bytes"`
		RowsReadQuota    *int64 `json:"rows_read_quota"`
		RowsWrittenQuota *int64 `json:"rows_written_quota"`
	}
	if !decodeBody(w, r, &req) {
		return
	}
	if req.MaxSizeBytes != nil && !h.checkMaxSize(w, *req.MaxSizeBytes) {
		return
	}
	if (req.RowsReadQuota != nil && *req.RowsReadQuota < 0) || (req.RowsWrittenQuota != nil && *req.RowsWrittenQuota < 0) {
		writeErr(w, http.StatusBadRequest, "quotas must not be negative")
		return
	}
	if !meta.ValidID(id) {
		writeErr(w, http.StatusNotFound, "database not found")
		return
	}
	old, err := h.d.Store.GetDatabase(r.Context(), id)
	if err != nil {
		if errors.Is(err, meta.ErrNotFound) {
			writeErr(w, http.StatusNotFound, "database not found")
		} else {
			internalErr(w, r, err)
		}
		return
	}
	d, err := h.d.Store.UpdateLimits(r.Context(), id, meta.Limits{
		MaxSizeBytes: req.MaxSizeBytes, RowsReadQuota: req.RowsReadQuota, RowsWrittenQuota: req.RowsWrittenQuota,
	}, h.d.Now())
	switch {
	case err == nil:
	case errors.Is(err, meta.ErrNotFound):
		writeErr(w, http.StatusNotFound, "database not found")
		return
	default:
		internalErr(w, r, err)
		return
	}
	h.d.Meter.Invalidate(id)
	h.writeManifest(r, id)
	if req.MaxSizeBytes != nil && *req.MaxSizeBytes != old.MaxSizeBytes {
		if err := h.d.Manager.Remove(id); err != nil {
			slog.Error("admin: close database after size change", "db", id, "err", err)
		}
	}
	writeJSON(w, http.StatusOK, toJSON(d))
}

type usageJSON struct {
	DatabaseID       string `json:"database_id"`
	TenantID         string `json:"tenant_id"`
	Month            string `json:"month"`
	RowsRead         uint64 `json:"rows_read"`
	RowsWritten      uint64 `json:"rows_written"`
	QuotaRowsRead    uint64 `json:"quota_rows_read"`
	QuotaRowsWritten uint64 `json:"quota_rows_written"`
	Active           bool   `json:"active"`
	StorageBytes     int64  `json:"storage_bytes"`
}

func toUsageJSON(u meta.Usage) usageJSON {
	return usageJSON{
		DatabaseID: u.DatabaseID, TenantID: u.TenantID, Month: u.Month,
		RowsRead: u.RowsRead, RowsWritten: u.RowsWritten,
		QuotaRowsRead: u.QuotaRowsRead, QuotaRowsWritten: u.QuotaRowsWritten,
		Active: u.Active, StorageBytes: u.StorageBytes,
	}
}

func (h *handler) getDatabaseUsage(w http.ResponseWriter, r *http.Request) {
	month, ok := h.month(w, r)
	if !ok {
		return
	}
	id := r.PathValue("id")
	d, err := h.d.Store.GetDatabase(r.Context(), id)
	if err != nil {
		if errors.Is(err, meta.ErrNotFound) {
			writeErr(w, http.StatusNotFound, "database not found")
		} else {
			internalErr(w, r, err)
		}
		return
	}
	u, err := h.d.Meter.Snapshot(r.Context(), id, month)
	if err != nil {
		internalErr(w, r, err)
		return
	}
	u.TenantID = d.TenantID
	u.StorageBytes = d.StorageBytes
	writeJSON(w, http.StatusOK, toUsageJSON(u))
}

func (h *handler) listUsage(w http.ResponseWriter, r *http.Request) {
	month, ok := h.month(w, r)
	if !ok {
		return
	}
	if err := h.d.Meter.Flush(r.Context()); err != nil {
		internalErr(w, r, err)
		return
	}
	us, err := h.d.Store.ListUsage(r.Context(), month, r.URL.Query().Get("tenant_id"))
	if err != nil {
		internalErr(w, r, err)
		return
	}
	out := make([]usageJSON, 0, len(us))
	active := 0
	for _, u := range us {
		if u.Active {
			active++
		}
		out = append(out, toUsageJSON(u))
	}
	writeJSON(w, http.StatusOK, map[string]any{"month": month, "active_databases": active, "databases": out})
}

func (h *handler) resetUsage(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := h.d.Store.GetDatabase(r.Context(), id); err != nil {
		if errors.Is(err, meta.ErrNotFound) {
			writeErr(w, http.StatusNotFound, "database not found")
		} else {
			internalErr(w, r, err)
		}
		return
	}
	// Flush first so unflushed counts do not re-enter the quota after the reset.
	if err := h.d.Meter.Flush(r.Context()); err != nil {
		internalErr(w, r, err)
		return
	}
	if err := h.d.Store.ResetQuotaUsage(r.Context(), id, h.d.Now().UTC().Format("2006-01")); err != nil {
		internalErr(w, r, err)
		return
	}
	h.d.Meter.Invalidate(id)
	w.WriteHeader(http.StatusNoContent)
}

type backupJSON struct {
	Enabled      bool    `json:"enabled"`
	Replicating  bool    `json:"replicating"`
	Chain        int64   `json:"chain"`
	TXID         uint64  `json:"txid"`
	LastSyncAt   *string `json:"last_sync_at"`
	LastSnapshot *string `json:"last_snapshot_at"`
	LastError    *string `json:"last_error"`
	LastErrorAt  *string `json:"last_error_at"`
}

func timeJSON(t *time.Time) *string {
	if t == nil {
		return nil
	}
	s := t.UTC().Format(time.RFC3339Nano)
	return &s
}

// existingDB reports whether id is a known, non-deleted database, and writes
// the error response when it is not.
func (h *handler) existingDB(w http.ResponseWriter, r *http.Request, id string) bool {
	if !meta.ValidID(id) {
		writeErr(w, http.StatusNotFound, "database not found")
		return false
	}
	if _, err := h.d.Store.GetDatabase(r.Context(), id); err != nil {
		if errors.Is(err, meta.ErrNotFound) {
			writeErr(w, http.StatusNotFound, "database not found")
		} else {
			internalErr(w, r, err)
		}
		return false
	}
	return true
}

func (h *handler) getBackup(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !h.existingDB(w, r, id) {
		return
	}
	if h.d.Backups == nil {
		writeJSON(w, http.StatusOK, map[string]bool{"enabled": false})
		return
	}
	st, err := h.d.Backups.Status(r.Context(), id)
	if err != nil {
		internalErr(w, r, err)
		return
	}
	out := backupJSON{
		Enabled: st.Enabled, Replicating: st.Replicating, Chain: st.Chain, TXID: st.TXID,
		LastSyncAt: timeJSON(st.LastSyncAt), LastSnapshot: timeJSON(st.LastSnapshotAt), LastErrorAt: timeJSON(st.LastErrorAt),
	}
	if st.LastError != "" {
		out.LastError = &st.LastError
	}
	writeJSON(w, http.StatusOK, out)
}

// decodeRestoreBody reads the optional restore body. An empty body is valid.
func decodeRestoreBody(w http.ResponseWriter, r *http.Request) (*string, bool) {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid request body")
		return nil, false
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, true
	}
	var req struct {
		Timestamp *string `json:"timestamp"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid request body")
		return nil, false
	}
	if _, err := dec.Token(); err != io.EOF {
		writeErr(w, http.StatusBadRequest, "invalid request body")
		return nil, false
	}
	return req.Timestamp, true
}

// offloaded reports whether database id, deleted or not, is offloaded.
func (h *handler) offloaded(ctx context.Context, id string) (bool, error) {
	d, err := h.d.Store.GetDatabaseIncludingDeleted(ctx, id)
	if err != nil {
		return false, err
	}
	return d.State == meta.StateOffloaded, nil
}

// restoreTimeout bounds a restore, so stalled storage cannot keep the id
// unavailable forever. A variable so tests can change it.
var restoreTimeout = 10 * time.Minute

func (h *handler) restoreDatabase(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !h.existingDB(w, r, id) {
		return
	}
	if h.d.Backups == nil {
		writeErr(w, http.StatusConflict, "backups are disabled")
		return
	}
	ts, ok := decodeRestoreBody(w, r)
	if !ok {
		return
	}
	var at *time.Time
	if ts != nil {
		t, err := time.Parse(time.RFC3339Nano, *ts)
		if err != nil {
			writeErr(w, http.StatusBadRequest, "invalid timestamp")
			return
		}
		now := h.d.Now()
		switch {
		case t.After(now):
			writeErr(w, http.StatusBadRequest, "timestamp is in the future")
			return
		case t.Before(now.Add(-h.d.BackupRetention)):
			writeErr(w, http.StatusBadRequest, "timestamp is outside the backup retention window")
			return
		}
		at = &t
	}
	// Streams are closed only once the id is blocked, so none can open in
	// between and hold the database open. Restore must not stop halfway when
	// the admin client disconnects: it renames the file before saving the
	// backup state. It is bounded by restoreTimeout instead.
	restoreCtx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), restoreTimeout)
	defer cancel()
	var res backup.RestoreResult
	var wasOffloaded bool
	// Exclusive also keeps out a cold start of an offloaded database.
	err := h.d.Manager.ExclusiveDraining(r.Context(), id, func() { h.d.Registry.CloseDB(id) }, func() error {
		// Read under Exclusive, where an offload or cold start cannot
		// change it.
		var err error
		if wasOffloaded, err = h.offloaded(restoreCtx, id); err != nil {
			return err
		}
		res, err = h.d.Backups.Restore(restoreCtx, id, at)
		if err != nil || !wasOffloaded {
			return err
		}
		// The file is in place and the backup state saved: the row must
		// follow even if the client has gone.
		if h.d.Tier == nil {
			// Only in tests: the server always sets Tier, whose
			// MarkRestored retries and removes the files on failure.
			return h.d.Store.MarkRestored(context.WithoutCancel(restoreCtx), id)
		}
		return h.d.Tier.MarkRestored(context.WithoutCancel(restoreCtx), id)
	})
	switch {
	case err == nil:
		if wasOffloaded {
			// Marking the row active flagged its manifest.
			h.writeManifest(r, id)
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"txid":        res.TXID,
			"restored_to": res.Timestamp.UTC().Format(time.RFC3339Nano),
		})
	case errors.Is(err, dbmanager.ErrUnavailable):
		// Another restore, an offload, a purge or a cold start holds it.
		writeErr(w, http.StatusConflict, "database is busy")
	case errors.Is(err, backup.ErrNoBackup):
		writeErr(w, http.StatusConflict, "database has no backup")
	case errors.Is(err, backup.ErrNoBackupAtTime):
		writeErr(w, http.StatusBadRequest, "no backup at or before the requested time")
	case errors.Is(err, context.DeadlineExceeded) && restoreCtx.Err() != nil:
		slog.Warn("admin: restore timed out", "db", id, "err", err, "timeout", restoreTimeout)
		writeErr(w, http.StatusServiceUnavailable, "restore timed out")
	case errors.Is(err, context.Canceled), errors.Is(err, dbmanager.ErrClosed):
		slog.Warn("admin: restore interrupted", "db", id, "err", err)
		writeErr(w, http.StatusServiceUnavailable, "restore interrupted")
	default:
		internalErr(w, r, err)
	}
}

// offloadTimeout bounds an offload, so stalled storage cannot keep the id
// unavailable forever. A variable so tests can change it.
var offloadTimeout = 10 * time.Minute

func (h *handler) offloadDatabase(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !h.existingDB(w, r, id) {
		return
	}
	if h.d.Backups == nil || h.d.Tier == nil {
		writeErr(w, http.StatusConflict, "backups are disabled")
		return
	}
	// Like a restore, an offload does not stop when the admin client
	// disconnects; it is bounded by offloadTimeout instead.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), offloadTimeout)
	defer cancel()
	err := h.d.Tier.Offload(ctx, id)
	switch {
	case err == nil:
		w.WriteHeader(http.StatusNoContent)
	case errors.Is(err, meta.ErrNotFound):
		writeErr(w, http.StatusNotFound, "database not found")
	case errors.Is(err, dbmanager.ErrUnavailable):
		writeErr(w, http.StatusConflict, "database is busy")
	case errors.Is(err, tier.ErrReleased):
		writeErr(w, http.StatusConflict, "database is owned by another node")
	case errors.Is(err, backup.ErrNotClean):
		slog.Warn("admin: offload refused", "db", id, "err", err)
		w.Header().Set("Retry-After", "5")
		writeErr(w, http.StatusServiceUnavailable, "database backups are not caught up")
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled), errors.Is(err, dbmanager.ErrClosed):
		slog.Warn("admin: offload interrupted", "db", id, "err", err)
		writeErr(w, http.StatusServiceUnavailable, "offload interrupted")
	default:
		internalErr(w, r, err)
	}
}
