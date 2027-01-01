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
	"os"
	"regexp"
	"runtime/metrics"
	"strings"
	"syscall"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/auth"
	"github.com/MunifTanjim/sqlite-server/internal/backup"
	"github.com/MunifTanjim/sqlite-server/internal/dbmanager"
	"github.com/MunifTanjim/sqlite-server/internal/hrana"
	"github.com/MunifTanjim/sqlite-server/internal/httperr"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
	"github.com/MunifTanjim/sqlite-server/internal/metering"
	"github.com/MunifTanjim/sqlite-server/internal/tier"
)

// ownerTimeout bounds each write or delete of an ownership record, and each
// step of a create's backup and rollback. Tests shorten it.
var ownerTimeout = 10 * time.Second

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
	// NodeUsage reads usage from other nodes' meta backups for a forced
	// adopt; nil refuses forced adopts of a database another node owns.
	NodeUsage *backup.NodeUsageCache
	// BackupRetention bounds how far back a restore may reach.
	BackupRetention time.Duration
	// DeletedRetention is how long after deletion a database can be undeleted.
	DeletedRetention time.Duration
	// MaxDBSize is the largest max_size_bytes a database may have; zero means
	// 1 GiB.
	MaxDBSize int64
	// DataDir and TempDir are the directories whose filesystems GET /v1/node
	// reports. An empty TempDir means os.TempDir().
	DataDir, TempDir string
	// NodeCounts returns the database counts, possibly cached; nil reads them
	// from Store on each call.
	NodeCounts func() meta.NodeCounts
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
	mux.HandleFunc("POST /v1/databases/{id}/release", h.releaseDatabase)
	mux.HandleFunc("POST /v1/databases/{id}/adopt", h.adoptDatabase)
	mux.HandleFunc("GET /v1/node", h.getNode)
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

// afterReleasedCheck and beforeTokenManifest, when set, are called by token
// create and revoke right after they found the database not released, and
// just before they write its manifest. They are nil in production.
var afterReleasedCheck, beforeTokenManifest func(id string)

// errNotOnNode is returned inside handlers for a database this node released.
var errNotOnNode = errors.New("admin: database is not on this node")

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
	var err error
	if h.d.Backups == nil {
		err = h.d.Store.CreateDatabase(r.Context(), db)
	} else {
		var backedUp bool
		backedUp, err = h.createBackedUp(r, db)
		if err != nil && backedUp {
			slog.Error("admin: back up new database; create rolled back", "db", id, "err", err)
			writeErr(w, http.StatusServiceUnavailable, "could not back up the new database")
			return
		}
	}
	switch {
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

// beforeBackUpNew, when set, is called by create between inserting the row
// and backing the database up. It is nil in production.
var beforeBackUpNew func(id string)

// createBackedUp inserts the row of new database db, whose ownership record
// this request created, then stores its first backup (see
// backup.Service.BackUpNew) and its manifest, all while holding the id
// exclusively, so no open of it can land in between. A nil error therefore
// means the record, the snapshot and the manifest are all stored. On failure
// it rolls the create back, best effort (see rollbackCreate). backedUp
// reports that the row was inserted, so the failure is in the backup.
func (h *handler) createBackedUp(r *http.Request, db meta.Database) (backedUp bool, err error) {
	id := db.ID
	ctx, cancel := context.WithTimeout(r.Context(), ownerTimeout)
	defer cancel()
	inserted := false
	backUp := func() error {
		if beforeBackUpNew != nil {
			beforeBackUpNew(id)
		}
		if err := h.d.Backups.BackUpNew(ctx, id); err != nil {
			return err
		}
		// CreateDatabase flagged the manifest; a sweep may have written it
		// already, in which case nothing is uploaded.
		if err := h.d.Backups.WriteManifestOf(ctx, id); err != nil {
			return fmt.Errorf("write manifest: %w", err)
		}
		return nil
	}
	create := func() error {
		if err := h.d.Store.CreateDatabase(ctx, db); err != nil {
			return err
		}
		inserted = true
		err := backUp()
		if err != nil {
			// Still exclusive: no open sees the files being removed.
			h.rollbackCreate(r, id)
		}
		return err
	}
	if h.d.Manager != nil {
		err = h.d.Manager.Exclusive(ctx, id, create)
	} else {
		err = create()
	}
	if err != nil && !inserted {
		// Free the id again; the row that would own the record is not there.
		h.deleteOwner(r, id)
	}
	return inserted, err
}

// beforeRollbackLock, when set, is called by a create rollback just before
// it waits for the id lock. It is nil in production.
var beforeRollbackLock func(id string)

// rollbackCreate undoes a create whose row was inserted, best effort, so the
// id can be created again. The caller holds the id exclusively. Every step
// has its own deadline, so a slow step cannot expire the ones after it.
//
// The row goes first, under the manifest lock: a sweep writing the manifest
// finishes first, and a later one finds no row and writes nothing. Then the
// local files, the backup state, the manifest, the stored files and, last,
// the ownership record, which is ours: the request created it. If the row
// cannot be removed, nothing else is: a row that stays keeps its record, so
// it remains a consistent database of this node and no other node can take
// the id from under it.
func (h *handler) rollbackCreate(r *http.Request, id string) {
	base := context.WithoutCancel(r.Context())
	step := func() (context.Context, context.CancelFunc) { return context.WithTimeout(base, ownerTimeout) }
	removed := false
	if beforeRollbackLock != nil {
		beforeRollbackLock(id)
	}
	lctx, lcancel := step()
	err := h.d.Backups.Locked(lctx, id, func() error {
		ctx, cancel := step()
		defer cancel()
		if err := h.d.Store.RemoveDatabase(ctx, id); err != nil {
			return fmt.Errorf("remove row: %w", err)
		}
		removed = true
		mctx, mcancel := step()
		defer mcancel()
		if err := h.d.Backups.Store().Delete(mctx, backup.ManifestKey(id)); err != nil && !errors.Is(err, backup.ErrNotExist) {
			slog.Error("admin: remove manifest of failed create", "db", id, "err", err)
		}
		return nil
	})
	lcancel()
	if !removed {
		slog.Error("admin: failed create could not be rolled back; the database stays on this node with its ownership record and may have no backup",
			"db", id, "err", err)
		return
	}
	if err := h.d.Backups.RemoveLocalFiles(id); err != nil {
		slog.Error("admin: remove local files of failed create", "db", id, "err", err)
	}
	ctx, cancel := step()
	if err := h.d.Store.DeleteBackupState(ctx, id); err != nil {
		slog.Error("admin: remove backup state of failed create", "db", id, "err", err)
	}
	cancel()
	ctx, cancel = step()
	if err := h.d.Backups.Store().DeletePrefix(ctx, backup.DBRoot(id)+"/ltx/"); err != nil {
		slog.Error("admin: remove stored files of failed create", "db", id, "err", err)
	}
	cancel()
	h.deleteOwner(r, id)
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
	del := func() error {
		if d, err := h.d.Store.GetDatabase(r.Context(), id); err == nil && d.State == meta.StateReleased {
			return errNotOnNode
		}
		return h.d.Store.DeleteDatabase(r.Context(), id, now)
	}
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
	case errors.Is(err, errNotOnNode):
		writeNotOnNode(w)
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
	if err := h.d.Backups.WriteManifestOf(r.Context(), id); err != nil && !errors.Is(err, backup.ErrReleased) {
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
	if afterReleasedCheck != nil {
		afterReleasedCheck(d.ID)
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
		released := errors.Is(err, backup.ErrReleased)
		if !released {
			slog.Error("admin: write manifest after token create; token removed", "db", d.ID, "err", err)
		}
		if derr := h.d.Store.DeleteToken(context.WithoutCancel(r.Context()), jti); derr != nil {
			slog.Error("admin: remove token of failed create", "db", d.ID, "jti", jti, "err", derr)
		}
		if released {
			// Released after the check above. The release manifest may
			// lack the token, so it is refused and never handed out.
			writeNotOnNode(w)
			return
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
		if err == nil && afterReleasedCheck != nil {
			afterReleasedCheck(t.DatabaseID)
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
	if err := h.writeTokenManifest(r, t.DatabaseID); errors.Is(err, backup.ErrReleased) {
		// Released after the check above: the revocation is not in the
		// release manifest, so it must be made on the new owner.
		writeNotOnNode(w)
		return
	} else if err != nil {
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
	if beforeTokenManifest != nil {
		beforeTokenManifest(id)
	}
	return h.d.Backups.WriteManifestOf(r.Context(), id)
}

// writeNotOnNode answers a request for a database this node released.
func writeNotOnNode(w http.ResponseWriter) { httperr.NotOnNode(w) }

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
	if old.State == meta.StateReleased {
		writeNotOnNode(w)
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
	if d.State == meta.StateReleased {
		writeNotOnNode(w)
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
	d, err := h.d.Store.GetDatabase(r.Context(), id)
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

// offloaded reports whether database id, deleted or not, is offloaded. It
// returns errNotOnNode for a released database.
func (h *handler) offloaded(ctx context.Context, id string) (bool, error) {
	d, err := h.d.Store.GetDatabaseIncludingDeleted(ctx, id)
	if err != nil {
		return false, err
	}
	if d.State == meta.StateReleased {
		// Its bucket prefix belongs to the node that owns it now.
		return false, errNotOnNode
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
		if h.d.Tier != nil {
			// The restore uploads a new chain: never to a prefix this
			// node has not confirmed as its own since the start.
			if err := h.d.Tier.CheckOwnerHeld(restoreCtx, id); errors.Is(err, tier.ErrNotOnNode) {
				return errNotOnNode
			} else if err != nil {
				return err
			}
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
	case errors.Is(err, errNotOnNode):
		writeNotOnNode(w)
	case errors.Is(err, tier.ErrOwnerUnchecked):
		slog.Warn("admin: restore refused", "db", id, "err", err)
		w.Header().Set("Retry-After", "5")
		writeErr(w, http.StatusServiceUnavailable, "could not read database ownership")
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
	case errors.Is(err, tier.ErrReleased), errors.Is(err, tier.ErrNotOnNode):
		writeErr(w, http.StatusConflict, "database is owned by another node")
	case errors.Is(err, tier.ErrOwnerUnchecked):
		slog.Warn("admin: offload refused", "db", id, "err", err)
		w.Header().Set("Retry-After", "5")
		writeErr(w, http.StatusServiceUnavailable, "could not read database ownership")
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

// releaseTimeout bounds a release, so stalled storage cannot keep the id
// unavailable forever. A variable so tests can change it.
var releaseTimeout = 10 * time.Minute

func (h *handler) releaseDatabase(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !h.existingDB(w, r, id) {
		return
	}
	if h.d.Backups == nil || h.d.Tier == nil {
		writeErr(w, http.StatusConflict, "backups are not enabled")
		return
	}
	// Like an offload, a release does not stop when the admin client
	// disconnects; it is bounded by releaseTimeout instead.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), releaseTimeout)
	defer cancel()
	txid, err := h.d.Tier.Release(ctx, id, h.d.Meter.Flush)
	switch {
	case err == nil:
		h.d.Meter.Invalidate(id)
		writeJSON(w, http.StatusOK, map[string]uint64{"released_txid": txid})
	case errors.Is(err, meta.ErrNotFound):
		writeErr(w, http.StatusNotFound, "database not found")
	case errors.Is(err, dbmanager.ErrUnavailable):
		// An offload, a restore, a purge or a cold start holds it.
		w.Header().Set("Retry-After", "1")
		writeErr(w, http.StatusServiceUnavailable, "database is busy")
	case errors.Is(err, tier.ErrOwnedElsewhere):
		writeErr(w, http.StatusConflict, "database is owned by another node")
	case errors.Is(err, tier.ErrOwnerReleased):
		slog.Warn("admin: release found the ownership record already released; database kept as a tombstone", "db", id)
		writeErr(w, http.StatusConflict, "database ownership record already says released")
	case errors.Is(err, tier.ErrBackupsDisabled):
		writeErr(w, http.StatusConflict, "backups are not enabled")
	case errors.Is(err, tier.ErrBackupFailed):
		slog.Warn("admin: release refused", "db", id, "err", err)
		w.Header().Set("Retry-After", "5")
		writeErr(w, http.StatusServiceUnavailable, "could not back up database")
	case errors.Is(err, tier.ErrOwnerUnavailable):
		// Read before anything changed.
		slog.Warn("admin: release refused", "db", id, "err", err)
		w.Header().Set("Retry-After", "5")
		writeErr(w, http.StatusServiceUnavailable, "could not read database ownership")
	case errors.Is(err, tier.ErrReleaseNotRecorded):
		// Released here; the database is unavailable on this node until a
		// retry records the release in owner.json.
		slog.Warn("admin: release not recorded", "db", id, "err", err)
		w.Header().Set("Retry-After", "5")
		writeErr(w, http.StatusServiceUnavailable, "could not record release; retry")
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled), errors.Is(err, dbmanager.ErrClosed):
		slog.Warn("admin: release interrupted", "db", id, "err", err)
		w.Header().Set("Retry-After", "1")
		writeErr(w, http.StatusServiceUnavailable, "release interrupted")
	default:
		internalErr(w, r, err)
	}
}

// adoptTimeout bounds an adopt, so stalled storage cannot keep the id
// unavailable forever. A variable so tests can change it.
var adoptTimeout = 10 * time.Minute

// adoptDatabase takes ownership of a database from the bucket. With
// "force": true it takes a database another node owns; the caller asserts
// that node's VM is confirmed terminated. A node still running would keep
// writing the same backup, and a later restore could be corrupt.
func (h *handler) adoptDatabase(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !meta.ValidID(id) {
		writeErr(w, http.StatusNotFound, "database not found")
		return
	}
	var req struct {
		Force bool `json:"force"`
	}
	if !decodeOptionalBody(w, r, &req) {
		return
	}
	if h.d.Backups == nil || h.d.Tier == nil {
		writeErr(w, http.StatusConflict, "backups are not enabled")
		return
	}
	// Like a release, an adopt does not stop when the admin client
	// disconnects; it is bounded by adoptTimeout instead.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), adoptTimeout)
	defer cancel()
	var usage tier.NodeUsageFunc
	if h.d.NodeUsage != nil {
		usage = h.d.NodeUsage.Usage
	}
	gen, err := h.d.Tier.Adopt(ctx, id, req.Force, usage)
	var owned *tier.OwnedError
	switch {
	case err == nil:
		// Quota counts carry over: the meter reads the adopted rows.
		h.d.Meter.Invalidate(id)
		writeJSON(w, http.StatusOK, map[string]int64{"owner_generation": gen})
	case errors.As(err, &owned):
		writeErr(w, http.StatusConflict, fmt.Sprintf("database is owned by node %s; release it or force after terminating that node", owned.Node))
	case errors.Is(err, tier.ErrNoOwnerRecord):
		writeErr(w, http.StatusConflict, "database has no ownership record; force after terminating the node that serves it")
	case errors.Is(err, tier.ErrOwnerConflict):
		w.Header().Set("Retry-After", "1")
		writeErr(w, http.StatusConflict, "database ownership changed; retry")
	case errors.Is(err, tier.ErrNotInBucket):
		writeErr(w, http.StatusNotFound, "database not found in bucket")
	case errors.Is(err, tier.ErrBackupsDisabled):
		writeErr(w, http.StatusConflict, "backups are not enabled")
	case errors.Is(err, tier.ErrNotOnNode):
		writeNotOnNode(w)
	case errors.Is(err, dbmanager.ErrUnavailable):
		w.Header().Set("Retry-After", "1")
		writeErr(w, http.StatusServiceUnavailable, "database is busy")
	case errors.Is(err, tier.ErrOwnerUnavailable), errors.Is(err, tier.ErrOwnerUnchecked):
		slog.Warn("admin: adopt refused", "db", id, "err", err)
		w.Header().Set("Retry-After", "5")
		writeErr(w, http.StatusServiceUnavailable, "could not read database ownership")
	case errors.Is(err, tier.ErrBucketUnavailable):
		slog.Warn("admin: adopt refused", "db", id, "err", err)
		w.Header().Set("Retry-After", "5")
		writeErr(w, http.StatusServiceUnavailable, "could not read database from bucket")
	case errors.Is(err, tier.ErrOwnerNotWritten):
		slog.Warn("admin: adopt could not write the ownership record", "db", id, "err", err)
		w.Header().Set("Retry-After", "5")
		writeErr(w, http.StatusServiceUnavailable, "could not update database ownership; retry")
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled), errors.Is(err, dbmanager.ErrClosed):
		slog.Warn("admin: adopt interrupted", "db", id, "err", err)
		w.Header().Set("Retry-After", "1")
		writeErr(w, http.StatusServiceUnavailable, "adopt interrupted")
	default:
		// Includes a failed meta.db change after the record was written;
		// a retry finishes the adopt.
		internalErr(w, r, err)
	}
}

// decodeOptionalBody is decodeBody for a body that may be empty.
func decodeOptionalBody(w http.ResponseWriter, r *http.Request, v any) bool {
	b, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid request body")
		return false
	}
	if len(bytes.TrimSpace(b)) == 0 {
		return true
	}
	r.Body = io.NopCloser(bytes.NewReader(b))
	return decodeBody(w, r, v)
}

// nodeStatus is the GET /v1/node body.
type nodeStatus struct {
	NodeID                        string  `json:"node_id"`
	Owned                         int     `json:"owned"`
	Open                          int     `json:"open"`
	Offloaded                     int     `json:"offloaded"`
	Released                      int     `json:"released"`
	DataDiskUsedBytes             uint64  `json:"data_disk_used_bytes"`
	DataDiskFreeBytes             uint64  `json:"data_disk_free_bytes"`
	TempDiskUsedBytes             uint64  `json:"temp_disk_used_bytes"`
	TempDiskFreeBytes             uint64  `json:"temp_disk_free_bytes"`
	MemoryBytes                   uint64  `json:"memory_bytes"`
	MaxDBSizeBytes                int64   `json:"max_db_size_bytes"`
	OldestUnsyncedWriteAgeSeconds float64 `json:"oldest_unsynced_write_age_seconds"`
}

// getNode reports the node's capacity and backup health for the parent's
// placement decisions.
func (h *handler) getNode(w http.ResponseWriter, r *http.Request) {
	var counts meta.NodeCounts
	var err error
	if h.d.NodeCounts != nil {
		counts = h.d.NodeCounts()
	} else if counts, err = h.d.Store.CountNodeDatabases(r.Context()); err != nil {
		slog.Error("admin: count databases", "err", err)
		writeErr(w, http.StatusInternalServerError, "internal error")
		return
	}
	st := nodeStatus{
		Owned:          counts.Owned,
		Offloaded:      counts.Offloaded,
		Released:       counts.Released,
		MaxDBSizeBytes: h.d.MaxDBSize,
	}
	if st.MaxDBSizeBytes <= 0 {
		st.MaxDBSizeBytes = defaultMaxSize
	}
	ids := h.d.Manager.OpenIDs()
	st.Open = len(ids)
	if h.d.Backups != nil {
		st.NodeID = h.d.NodeID
		var oldest time.Duration
		for _, id := range ids {
			oldest = max(oldest, h.d.Backups.UnsyncedAge(id))
		}
		st.OldestUnsyncedWriteAgeSeconds = oldest.Seconds()
	}
	tempDir := h.d.TempDir
	if tempDir == "" {
		tempDir = os.TempDir()
	}
	for _, d := range []struct {
		dir        string
		used, free *uint64
	}{
		{h.d.DataDir, &st.DataDiskUsedBytes, &st.DataDiskFreeBytes},
		{tempDir, &st.TempDiskUsedBytes, &st.TempDiskFreeBytes},
	} {
		var fs syscall.Statfs_t
		if err := syscall.Statfs(d.dir, &fs); err != nil {
			slog.Error("admin: statfs", "dir", d.dir, "err", err)
			writeErr(w, http.StatusInternalServerError, "internal error")
			return
		}
		bs := uint64(fs.Bsize)
		*d.used, *d.free = (fs.Blocks-fs.Bfree)*bs, fs.Bavail*bs
	}
	sample := []metrics.Sample{{Name: "/memory/classes/total:bytes"}}
	metrics.Read(sample)
	if sample[0].Value.Kind() == metrics.KindUint64 {
		st.MemoryBytes = sample[0].Value.Uint64()
	}
	writeJSON(w, http.StatusOK, st)
}
