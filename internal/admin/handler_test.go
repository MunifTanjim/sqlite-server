package admin

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/auth"
	"github.com/MunifTanjim/sqlite-server/internal/backup"
	"github.com/MunifTanjim/sqlite-server/internal/dbmanager"
	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/engine/enginetest"
	"github.com/MunifTanjim/sqlite-server/internal/hrana"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
	"github.com/MunifTanjim/sqlite-server/internal/metering"
	"github.com/MunifTanjim/sqlite-server/internal/metrics"
	"github.com/MunifTanjim/sqlite-server/internal/tier"
	"github.com/golang-jwt/jwt/v5"
)

const adminTok = "s3cret"

type fix struct {
	t     *testing.T
	key   ed25519.PrivateKey
	store *meta.Store
	mgr   *dbmanager.Manager
	reg   *hrana.Registry
	meter *metering.Meter
	h     http.Handler
	// dataDir and bucket are offloadFix's data directory and bucket.
	dataDir string
	bucket  backup.Store
	svc     *backup.Service
}

func newFix(t *testing.T) *fix { return newFixWith(t, nil) }

func newFixWith(t *testing.T, mod func(*Deps)) *fix {
	t.Helper()
	store, err := meta.Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	key, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	dataDir := t.TempDir()
	mgr := dbmanager.New(enginetest.Engine(t), dataDir, dbmanager.Options{IdleTimeout: time.Minute})
	reg, err := hrana.NewRegistry(hrana.RegistryOptions{Secret: []byte(strings.Repeat("s", 32)), IdleTimeout: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	meter := metering.New(store, nil, metering.Options{})
	t.Cleanup(func() { reg.Close(); mgr.Close(); store.Close() })
	deps := Deps{
		Store:            store,
		Issuer:           &auth.Issuer{Key: key, Store: store},
		Manager:          mgr,
		Registry:         reg,
		Meter:            meter,
		NodeID:           "node-a",
		DataDir:          dataDir,
		DeletedRetention: time.Hour,
	}
	if mod != nil {
		mod(&deps)
	}
	h := NewHandler(deps, adminTok)
	return &fix{t: t, key: key, store: store, mgr: mgr, reg: reg, meter: meter, h: h}
}

func (f *fix) do(method, path, body string, hdr ...string) *httptest.ResponseRecorder {
	f.t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+adminTok)
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	rec := httptest.NewRecorder()
	f.h.ServeHTTP(rec, req)
	return rec
}

func want(t *testing.T, rec *httptest.ResponseRecorder, code int) {
	t.Helper()
	if rec.Code != code {
		t.Fatalf("status %d, want %d: %s", rec.Code, code, rec.Body)
	}
}

func decode(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &m); err != nil {
		t.Fatalf("decode %q: %v", rec.Body, err)
	}
	return m
}

func TestAuth(t *testing.T) {
	f := newFix(t)
	for _, h := range [][]string{
		{"Authorization", ""},
		{"Authorization", "Bearer wrong"},
		{"Authorization", "bearer " + adminTok},
		{"Authorization", adminTok},
	} {
		rec := f.do("GET", "/v1/databases", "", h...)
		want(t, rec, 401)
		if decode(t, rec)["error"] == nil {
			t.Fatal("no error body")
		}
	}
	want(t, f.do("GET", "/v1/databases", ""), 200)
	want(t, f.do("GET", "/nope", "", "Authorization", "x"), 401)
	want(t, f.do("GET", "/nope", ""), 404)
}

func TestEmptyAdminTokenRejectsAll(t *testing.T) {
	f := newFix(t)
	h := NewHandler(Deps{Store: f.store}, "")
	for _, a := range []string{"", "Bearer ", "Bearer"} {
		req := httptest.NewRequest("GET", "/v1/databases", nil)
		req.Header.Set("Authorization", a)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		want(t, rec, 401)
	}
}

func TestCreateDatabase(t *testing.T) {
	f := newFix(t)
	rec := f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`)
	want(t, rec, 201)
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("content-type %q", ct)
	}
	m := decode(t, rec)
	if m["id"] != "abc" || m["tenant_id"] != "t1" || m["max_size_bytes"] != float64(1<<30) {
		t.Fatalf("body %v", m)
	}
	ts, err := time.Parse(time.RFC3339Nano, m["created_at"].(string))
	if err != nil || ts.Location() != time.UTC {
		t.Fatalf("created_at %v %v", m["created_at"], err)
	}

	// generated id
	m = decode(t, f.do("POST", "/v1/databases", `{"tenant_id":"t1","max_size_bytes":65536}`))
	if id, _ := m["id"].(string); !meta.ValidID(id) || m["max_size_bytes"] != float64(65536) {
		t.Fatalf("body %v", m)
	}

	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 409)
	want(t, f.do("POST", "/v1/databases", `{"id":"Bad_ID","tenant_id":"t1"}`), 400)
	want(t, f.do("POST", "/v1/databases", `{"id":"x1"}`), 400)
	want(t, f.do("POST", "/v1/databases", `{"id":"x1","tenant_id":"  "}`), 400)
	want(t, f.do("POST", "/v1/databases", `{"id":"x1","tenant_id":"t","max_size_bytes":65535}`), 400)
	want(t, f.do("POST", "/v1/databases", `{"id":"x1","tenant_id":"t","max_size_bytes":-1}`), 400)
	want(t, f.do("POST", "/v1/databases", `{"id":"x1","tenant_id":"t","bogus":1}`), 400)
	want(t, f.do("POST", "/v1/databases", `{"id":"x1","tenant_id":"t"} {}`), 400)
	want(t, f.do("POST", "/v1/databases", `{`), 400)
	want(t, f.do("POST", "/v1/databases", `{"tenant_id":"`+strings.Repeat("a", 2<<20)+`"}`), 400)
	// soft-deleted ids are not reusable
	want(t, f.do("DELETE", "/v1/databases/abc", ""), 204)
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 409)
}

func TestListGetDatabases(t *testing.T) {
	f := newFix(t)
	list := func(path string) []any {
		rec := f.do("GET", path, "")
		want(t, rec, 200)
		a, ok := decode(t, rec)["databases"].([]any)
		if !ok {
			t.Fatalf("databases not an array: %s", rec.Body)
		}
		return a
	}
	if n := len(list("/v1/databases")); n != 0 {
		t.Fatal(n)
	}
	f.do("POST", "/v1/databases", `{"id":"a1","tenant_id":"t1"}`)
	f.do("POST", "/v1/databases", `{"id":"a2","tenant_id":"t2"}`)
	if n := len(list("/v1/databases")); n != 2 {
		t.Fatal(n)
	}
	if n := len(list("/v1/databases?tenant_id=t1")); n != 1 {
		t.Fatal(n)
	}
	if n := len(list("/v1/databases?tenant_id=zzz")); n != 0 {
		t.Fatal(n)
	}

	rec := f.do("GET", "/v1/databases/a1", "")
	want(t, rec, 200)
	if m := decode(t, rec); m["id"] != "a1" || m["tenant_id"] != "t1" {
		t.Fatal(m)
	}
	want(t, f.do("GET", "/v1/databases/nope", ""), 404)
	want(t, f.do("GET", "/v1/databases/BAD..ID", ""), 404)
}

func TestDeleteDatabase(t *testing.T) {
	f := newFix(t)
	f.do("POST", "/v1/databases", `{"id":"d1","tenant_id":"t"}`)
	want(t, f.do("DELETE", "/v1/databases/d1", ""), 204)
	want(t, f.do("GET", "/v1/databases/d1", ""), 404)
	want(t, f.do("DELETE", "/v1/databases/d1", ""), 404)
	want(t, f.do("DELETE", "/v1/databases/unknown", ""), 404)
	want(t, f.do("DELETE", "/v1/databases/Bad_Id", ""), 404)
	if n := len(decode(t, f.do("GET", "/v1/databases", ""))["databases"].([]any)); n != 0 {
		t.Fatal(n)
	}
}

func TestDeleteDatabaseClosesStreams(t *testing.T) {
	f := newFix(t)
	want(t, f.do("POST", "/v1/databases", `{"id":"s1","tenant_id":"t"}`), 201)
	hh := hrana.NewHandler(f.reg, hrana.HandlerOptions{})
	pipe := func(baton, sql string) *httptest.ResponseRecorder {
		hd, err := f.mgr.Acquire(context.Background(), "s1", engine.OpenOptions{})
		if err != nil {
			t.Fatal(err)
		}
		b := "null"
		if baton != "" {
			b = `"` + baton + `"`
		}
		req := httptest.NewRequest("POST", "/v3/pipeline",
			strings.NewReader(`{"baton":`+b+`,"requests":[{"type":"execute","stmt":{"sql":"`+sql+`"}}]}`))
		req = req.WithContext(hrana.WithTarget(req.Context(), hrana.Target{DBID: "s1", Handle: hd}))
		rec := httptest.NewRecorder()
		hh.ServeHTTP(rec, req)
		return rec
	}
	rec := pipe("", "BEGIN")
	want(t, rec, 200)
	baton, _ := decode(t, rec)["baton"].(string)
	if baton == "" {
		t.Fatalf("no baton: %s", rec.Body)
	}
	baton, _ = decode(t, pipe(baton, "SELECT 1"))["baton"].(string)
	if baton == "" {
		t.Fatal("stream not kept")
	}

	want(t, f.do("DELETE", "/v1/databases/s1", ""), 204)
	if n := f.mgr.OpenCount(); n != 0 {
		t.Fatalf("open count %d", n)
	}
	want(t, pipe(baton, "SELECT 1"), 404)
}

func TestCreateToken(t *testing.T) {
	f := newFix(t)
	f.do("POST", "/v1/databases", `{"id":"k1","tenant_id":"t"}`)
	f.do("POST", "/v1/databases", `{"id":"k2","tenant_id":"t"}`)
	want(t, f.do("DELETE", "/v1/databases/k2", ""), 204)

	rec := f.do("POST", "/v1/tokens", `{"database_id":"k1","access":"ro","expires_in_seconds":60}`)
	want(t, rec, 201)
	m := decode(t, rec)
	tok, jti := m["token"].(string), m["jti"].(string)
	if tok == "" || jti == "" {
		t.Fatal(m)
	}
	var c auth.Claims
	if _, _, err := jwt.NewParser().ParseUnverified(tok, &c); err != nil {
		t.Fatal(err)
	}
	if c.DatabaseID != "k1" || c.Access != "ro" || c.ExpiresAt == nil || c.ID != jti {
		t.Fatalf("claims %+v", c)
	}

	rec = f.do("POST", "/v1/tokens", `{"database_id":"k1","access":"rw"}`)
	want(t, rec, 201)
	c = auth.Claims{}
	jwt.NewParser().ParseUnverified(decode(t, rec)["token"].(string), &c)
	if c.DatabaseID != "k1" || c.Access != "rw" || c.ExpiresAt != nil {
		t.Fatalf("claims %+v", c)
	}
	want(t, f.do("POST", "/v1/tokens", `{"database_id":"k1","access":"rw","expires_in_seconds":0}`), 201)

	rec = f.do("POST", "/v1/tokens", `{"tenant_id":"t","access":"rw"}`)
	want(t, rec, 400)
	if m := decode(t, rec); m["error"] != "tenant tokens are not supported" {
		t.Fatal(m)
	}

	for _, b := range []string{
		`{"access":"rw"}`,
		`{"database_id":"k1","tenant_id":"t","access":"rw"}`,
		`{"database_id":"k1","access":"admin"}`,
		`{"database_id":"k1"}`,
		`{"database_id":"k1","access":"rw","expires_in_seconds":-5}`,
		`{"tenant_id":"","access":"rw"}`,
		`{"database_id":"k1","access":"rw","x":1}`,
		`nope`,
	} {
		want(t, f.do("POST", "/v1/tokens", b), 400)
	}
	for _, b := range []string{
		`{"database_id":"missing","access":"rw"}`,
		`{"database_id":"k2","access":"rw"}`,
		`{"database_id":"Bad_ID","access":"rw"}`,
	} {
		want(t, f.do("POST", "/v1/tokens", b), 404)
	}
}

func TestRevokeToken(t *testing.T) {
	f := newFix(t)
	f.do("POST", "/v1/databases", `{"id":"r1","tenant_id":"t"}`)
	jti := decode(t, f.do("POST", "/v1/tokens", `{"database_id":"r1","access":"rw"}`))["jti"].(string)
	want(t, f.do("DELETE", "/v1/tokens/"+jti, ""), 204)
	tk, err := f.store.GetToken(context.Background(), jti)
	if err != nil || tk.RevokedAt == nil {
		t.Fatalf("%+v %v", tk, err)
	}
	want(t, f.do("DELETE", "/v1/tokens/unknown", ""), 404)
}

func TestMethodNotAllowed(t *testing.T) {
	f := newFix(t)
	want(t, f.do("PUT", "/v1/databases", ""), 405)
}

func TestPatchDatabase(t *testing.T) {
	f := newFix(t)
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 201)

	m := decode(t, f.do("PATCH", "/v1/databases/abc", `{"max_size_bytes":131072,"rows_read_quota":10,"rows_written_quota":20}`))
	if m["max_size_bytes"] != float64(131072) || m["rows_read_quota"] != float64(10) || m["rows_written_quota"] != float64(20) || m["storage_bytes"] != float64(0) {
		t.Fatalf("body %v", m)
	}

	// absent fields are unchanged, 0 is a real value
	m = decode(t, f.do("PATCH", "/v1/databases/abc", `{"rows_read_quota":0}`))
	if m["max_size_bytes"] != float64(131072) || m["rows_read_quota"] != float64(0) || m["rows_written_quota"] != float64(20) {
		t.Fatalf("body %v", m)
	}

	// empty body is a no-op
	rec := f.do("PATCH", "/v1/databases/abc", `{}`)
	want(t, rec, 200)
	if m := decode(t, rec); m["rows_written_quota"] != float64(20) || m["id"] != "abc" {
		t.Fatalf("body %v", m)
	}

	want(t, f.do("PATCH", "/v1/databases/abc", `{"max_size_bytes":65535}`), 400)
	want(t, f.do("PATCH", "/v1/databases/abc", `{"rows_read_quota":-1}`), 400)
	want(t, f.do("PATCH", "/v1/databases/abc", `{"rows_written_quota":-1}`), 400)
	want(t, f.do("PATCH", "/v1/databases/abc", `{"bogus":1}`), 400)
	want(t, f.do("PATCH", "/v1/databases/nope", `{}`), 404)
	want(t, f.do("PATCH", "/v1/databases/Bad_ID", `{}`), 404)
	want(t, f.do("DELETE", "/v1/databases/abc", ""), 204)
	want(t, f.do("PATCH", "/v1/databases/abc", `{"rows_read_quota":1}`), 404)
}

func TestPatchSizeChangeRemovesOpenDatabase(t *testing.T) {
	f := newFix(t)
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 201)
	h, err := f.mgr.Acquire(context.Background(), "abc", engine.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	h.Release()
	if f.mgr.OpenCount() != 1 {
		t.Fatalf("open count %d", f.mgr.OpenCount())
	}
	want(t, f.do("PATCH", "/v1/databases/abc", `{"rows_read_quota":5,"max_size_bytes":1073741824}`), 200)
	if f.mgr.OpenCount() != 1 {
		t.Fatal("database removed although max_size_bytes is unchanged")
	}
	want(t, f.do("PATCH", "/v1/databases/abc", `{"max_size_bytes":131072}`), 200)
	if f.mgr.OpenCount() != 0 {
		t.Fatal("database not removed after max_size_bytes change")
	}
}

func TestUsageEndpoints(t *testing.T) {
	f := newFix(t)
	want(t, f.do("POST", "/v1/databases", `{"id":"a1","tenant_id":"t1"}`), 201)
	want(t, f.do("POST", "/v1/databases", `{"id":"b1","tenant_id":"t2"}`), 201)
	month := time.Now().UTC().Format("2006-01")

	f.meter.Record("a1", 7, 3)
	f.meter.MarkActive("a1")

	// unflushed counts are visible
	rec := f.do("GET", "/v1/databases/a1/usage", "")
	want(t, rec, 200)
	m := decode(t, rec)
	if m["database_id"] != "a1" || m["tenant_id"] != "t1" || m["month"] != month ||
		m["rows_read"] != float64(7) || m["rows_written"] != float64(3) ||
		m["quota_rows_read"] != float64(7) || m["quota_rows_written"] != float64(3) ||
		m["active"] != true || m["storage_bytes"] != float64(0) {
		t.Fatalf("body %v", m)
	}
	m = decode(t, f.do("GET", "/v1/databases/b1/usage?month=2020-01", ""))
	if m["month"] != "2020-01" || m["rows_read"] != float64(0) || m["active"] != false {
		t.Fatalf("body %v", m)
	}

	for _, q := range []string{"2020-13", "2020-00", "202-01", "2020-1", "abc", "2020-01x"} {
		want(t, f.do("GET", "/v1/databases/a1/usage?month="+q, ""), 400)
		want(t, f.do("GET", "/v1/usage?month="+q, ""), 400)
	}
	want(t, f.do("GET", "/v1/databases/nope/usage", ""), 404)

	rec = f.do("GET", "/v1/usage", "")
	want(t, rec, 200)
	m = decode(t, rec)
	dbs := m["databases"].([]any)
	if m["month"] != month || m["active_databases"] != float64(1) || len(dbs) != 2 {
		t.Fatalf("body %v", m)
	}
	if first := dbs[0].(map[string]any); first["database_id"] != "a1" || first["rows_read"] != float64(7) {
		t.Fatalf("first %v", first)
	}

	m = decode(t, f.do("GET", "/v1/usage?tenant_id=t2", ""))
	if dbs := m["databases"].([]any); len(dbs) != 1 || m["active_databases"] != float64(0) {
		t.Fatalf("body %v", m)
	}
}

func TestResetUsage(t *testing.T) {
	f := newFix(t)
	want(t, f.do("POST", "/v1/databases", `{"id":"a1","tenant_id":"t1"}`), 201)
	f.meter.Record("a1", 7, 3) // unflushed

	want(t, f.do("POST", "/v1/databases/a1/usage/reset", ""), 204)
	m := decode(t, f.do("GET", "/v1/databases/a1/usage", ""))
	if m["quota_rows_read"] != float64(0) || m["quota_rows_written"] != float64(0) {
		t.Fatalf("quota counters not reset: %v", m)
	}
	if m["rows_read"] != float64(7) || m["rows_written"] != float64(3) {
		t.Fatalf("billing counters changed: %v", m)
	}
	want(t, f.do("POST", "/v1/databases/nope/usage/reset", ""), 404)
}

func TestBackupDisabled(t *testing.T) {
	f := newFix(t)
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 201)

	rec := f.do("GET", "/v1/databases/abc/backup", "")
	want(t, rec, 200)
	if m := decode(t, rec); len(m) != 1 || m["enabled"] != false {
		t.Fatalf("body %v", m)
	}
	want(t, f.do("GET", "/v1/databases/nope/backup", ""), 404)

	rec = f.do("POST", "/v1/databases/abc/restore", "")
	want(t, rec, 409)
	if decode(t, rec)["error"] != "backups are disabled" {
		t.Fatalf("body %s", rec.Body)
	}
	want(t, f.do("POST", "/v1/databases/nope/restore", ""), 404)
}

// backupFix is a fixture whose backup service writes to a file:// store.
func backupFix(t *testing.T, now func() time.Time) (*fix, backup.Store) {
	t.Helper()
	return nodeFix(t, t.TempDir(), "node-a", now)
}

// nodeFix is a fixture for node nodeID whose backup service writes to the
// file:// bucket in dir.
func nodeFix(t *testing.T, dir, nodeID string, now func() time.Time) (*fix, backup.Store) {
	t.Helper()
	st, err := backup.OpenStore(context.Background(), "file://"+dir, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	f := newFixWith(t, func(d *Deps) {
		d.NodeID = nodeID
		d.Backups = verifiedService(t, st, d)
		d.Now = now
	})
	return f, st
}

func TestCreateDatabaseOwnerAcrossNodes(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	a, st := nodeFix(t, dir, "node-a", nil)
	b, _ := nodeFix(t, dir, "node-b", nil)

	want(t, a.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 201)
	o, _, err := backup.ReadOwner(ctx, st, "abc")
	if err != nil {
		t.Fatal(err)
	}
	if o != (backup.Owner{Node: "node-a", Generation: 1, State: backup.OwnerOwned}) {
		t.Fatalf("owner %+v", o)
	}
	d, err := a.store.GetDatabase(ctx, "abc")
	if err != nil || d.OwnerGeneration != 1 {
		t.Fatalf("owner_generation %d, %v; want 1", d.OwnerGeneration, err)
	}

	rec := b.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`)
	want(t, rec, 409)
	if msg := decode(t, rec)["error"]; msg != "database id already exists on another node" {
		t.Fatalf("error %q", msg)
	}
	if _, err := b.store.GetDatabaseIncludingDeleted(ctx, "abc"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("node-b row: %v, want none", err)
	}
	// A local duplicate keeps its own message.
	rec = a.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`)
	want(t, rec, 409)
	if msg := decode(t, rec)["error"]; msg != "database already exists" {
		t.Fatalf("local duplicate error %q", msg)
	}
	if o2, _, err := backup.ReadOwner(ctx, st, "abc"); err != nil || o2 != o {
		t.Fatalf("owner after duplicates %+v, %v", o2, err)
	}
}

// A create whose meta insert fails removes the owner record it wrote, so
// the id stays free.
func TestCreateDatabaseRemovesOwnerOnFailure(t *testing.T) {
	ctx := context.Background()
	f, st := backupFix(t, nil)
	// A row from before ownership records: no owner.json in the bucket.
	now := time.Now()
	if err := f.store.CreateDatabase(ctx, meta.Database{ID: "old", TenantID: "t1", CreatedAt: now, UpdatedAt: now, MaxSizeBytes: 1 << 20}); err != nil {
		t.Fatal(err)
	}
	rec := f.do("POST", "/v1/databases", `{"id":"old","tenant_id":"t1"}`)
	want(t, rec, 409)
	if msg := decode(t, rec)["error"]; msg != "database already exists" {
		t.Fatalf("error %q", msg)
	}
	if _, _, err := backup.ReadOwner(ctx, st, "old"); !errors.Is(err, backup.ErrNotExist) {
		t.Fatalf("owner after failed create: %v, want ErrNotExist", err)
	}
}

// A create whose ownership record cannot be written fails with a retryable
// 503 and leaves no row.
func TestCreateDatabaseOwnerWriteFails(t *testing.T) {
	st, err := backup.OpenStore(context.Background(), "file://"+t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	var fail atomic.Bool
	fail.Store(true)
	f := newFixWith(t, func(d *Deps) {
		d.Backups = verifiedService(t, failingPutStore{st, &fail, "/owner.json"}, d)
	})
	rec := f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`)
	want(t, rec, 503)
	if rec.Header().Get("Retry-After") == "" {
		t.Fatal("no Retry-After")
	}
	if m := decode(t, rec); m["error"] != "could not create the ownership record; retry" {
		t.Fatalf("body %v", m)
	}
	if _, err := f.store.GetDatabaseIncludingDeleted(context.Background(), "abc"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("row after failed owner write: %v, want none", err)
	}
	fail.Store(false)
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 201)
}

// With backups on, create stores a snapshot of the empty database at TXID 1
// and records a clean stop there, so the first open continues that chain.
func TestCreateDatabaseBacksItUp(t *testing.T) {
	ctx := context.Background()
	f, st := backupFix(t, nil)
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 201)
	if _, err := st.Get(ctx, backup.LTXKey("abc", backup.SnapshotLevel, 1, 1)); err != nil {
		t.Fatalf("initial snapshot: %v", err)
	}
	bs, err := f.store.GetBackupState(ctx, "abc")
	if err != nil {
		t.Fatal(err)
	}
	if bs.Chain != 1 || bs.TXID != 1 || bs.CleanChecksum == nil || bs.WALOffset != 0 {
		t.Fatalf("backup state = %+v", bs)
	}
}

// A failed snapshot upload fails the create with 503 and leaves no row, no
// ownership record and no stored files, so the id can be created again.
func TestCreateDatabaseSnapshotFailure(t *testing.T) {
	ctx := context.Background()
	st, err := backup.OpenStore(ctx, "file://"+t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	var fail atomic.Bool
	fail.Store(true)
	var svc *backup.Service
	f := newFixWith(t, func(d *Deps) {
		svc = verifiedService(t, failingPutStore{st, &fail, ".ltx"}, d)
		d.Backups = svc
	})
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 503)
	if _, err := f.store.GetDatabaseIncludingDeleted(ctx, "abc"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("row after failed snapshot: %v, want none", err)
	}
	if _, _, err := backup.ReadOwner(ctx, st, "abc"); !errors.Is(err, backup.ErrNotExist) {
		t.Fatalf("owner after failed snapshot: %v, want none", err)
	}
	if objs, err := st.List(ctx, backup.DBRoot("abc")+"/"); err != nil || len(objs) != 0 {
		t.Fatalf("stored keys after failed snapshot: %v, %v", objs, err)
	}
	if bs, err := f.store.GetBackupState(ctx, "abc"); err != nil || bs.Chain != 0 {
		t.Fatalf("backup state after failed snapshot: %+v, %v", bs, err)
	}
	fail.Store(false)
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 201)
}

// assertCreateRolledBack checks that a failed create left no row, ownership
// record, stored key or backup state for id.
func assertCreateRolledBack(t *testing.T, f *fix, st backup.Store, id string) {
	t.Helper()
	ctx := context.Background()
	if _, err := f.store.GetDatabaseIncludingDeleted(ctx, id); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("row after failed create: %v, want none", err)
	}
	if _, _, err := backup.ReadOwner(ctx, st, id); !errors.Is(err, backup.ErrNotExist) {
		t.Fatalf("owner after failed create: %v, want none", err)
	}
	if objs, err := st.List(ctx, backup.DBRoot(id)+"/"); err != nil || len(objs) != 0 {
		t.Fatalf("stored keys after failed create: %v, %v", objs, err)
	}
	if bs, err := f.store.GetBackupState(ctx, id); err != nil || bs.Chain != 0 {
		t.Fatalf("backup state after failed create: %+v, %v", bs, err)
	}
}

// With backups on, the manifest is part of the create: a 201 means the
// ownership record, the snapshot and the manifest are all stored.
func TestCreateDatabaseManifestFailure(t *testing.T) {
	st, err := backup.OpenStore(context.Background(), "file://"+t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	var fail atomic.Bool
	fail.Store(true)
	f := newFixWith(t, func(d *Deps) {
		d.Backups = verifiedService(t, failingPutStore{st, &fail, "/manifest.json"}, d)
	})
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 503)
	assertCreateRolledBack(t, f, st, "abc")
	fail.Store(false)
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 201)
	manifest(t, st, "abc")
}

// A manifest sweep that writes the manifest while the row exists, before the
// snapshot fails, leaves nothing after the rollback. No open of the id can
// land in that window.
func TestCreateRollbackRemovesSweptManifest(t *testing.T) {
	ctx := context.Background()
	st, err := backup.OpenStore(ctx, "file://"+t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	var fail atomic.Bool
	fail.Store(true)
	var svc *backup.Service
	f := newFixWith(t, func(d *Deps) {
		svc = verifiedService(t, failingPutStore{st, &fail, ".ltx"}, d)
		d.Backups = svc
	})
	var hookErr error
	beforeBackUpNew = func(id string) {
		// What a sweep does for each pending database.
		if err := svc.WriteManifestOf(ctx, id); err != nil {
			hookErr = err
			return
		}
		if _, err := backup.ReadManifest(ctx, st, id); err != nil {
			hookErr = fmt.Errorf("sweep wrote no manifest: %w", err)
			return
		}
		if h, err := f.mgr.Acquire(ctx, id, engine.OpenOptions{}); !errors.Is(err, dbmanager.ErrUnavailable) {
			if h != nil {
				h.Release()
			}
			hookErr = fmt.Errorf("open during create: err = %v, want ErrUnavailable", err)
		}
	}
	t.Cleanup(func() { beforeBackUpNew = nil })
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 503)
	if hookErr != nil {
		t.Fatal(hookErr)
	}
	assertCreateRolledBack(t, f, st, "abc")
}

// A rollback that cannot take the id lock in time keeps the row and its
// ownership record together: never a row without a record, nor a record
// without its row.
func TestCreateRollbackKeepsOwnerWithRow(t *testing.T) {
	// The lock wait is bounded by the rollback's deadline, not the
	// manifest timeout, so it uses up that deadline.
	old := ownerTimeout
	ownerTimeout = 300 * time.Millisecond
	t.Cleanup(func() { ownerTimeout = old })
	ctx := context.Background()
	st, err := backup.OpenStore(ctx, "file://"+t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	var fail atomic.Bool
	fail.Store(true)
	var svc *backup.Service
	f := newFixWith(t, func(d *Deps) {
		svc = verifiedService(t, failingPutStore{st, &fail, ".ltx"}, d)
		d.Backups = svc
	})
	release := make(chan struct{})
	held := make(chan struct{})
	done := make(chan struct{})
	beforeRollbackLock = func(id string) {
		// A sweep holding the id lock through a slow manifest put.
		go func() {
			defer close(done)
			svc.Locked(ctx, id, func() error {
				close(held)
				<-release
				return nil
			})
		}()
		<-held
	}
	t.Cleanup(func() { beforeRollbackLock = nil })
	rec := f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`)
	close(release)
	<-done
	want(t, rec, 503)
	_, rowErr := f.store.GetDatabaseIncludingDeleted(ctx, "abc")
	_, _, ownerErr := backup.ReadOwner(ctx, st, "abc")
	switch {
	case rowErr == nil && ownerErr == nil:
	case errors.Is(rowErr, meta.ErrNotFound) && errors.Is(ownerErr, backup.ErrNotExist):
	default:
		t.Fatalf("row err %v, owner err %v: one without the other", rowErr, ownerErr)
	}
}

func TestCreateDatabaseWithoutBackupsWritesNoOwner(t *testing.T) {
	f := newFix(t)
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 201)
	d, err := f.store.GetDatabase(context.Background(), "abc")
	if err != nil || d.OwnerGeneration != 0 {
		t.Fatalf("owner_generation %d, %v; want 0", d.OwnerGeneration, err)
	}
}

func manifest(t *testing.T, st backup.Store, id string) backup.Manifest {
	t.Helper()
	ms, err := backup.ReadManifests(context.Background(), st)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range ms {
		if m.ID == id {
			return m
		}
	}
	t.Fatalf("no manifest for %s in %+v", id, ms)
	return backup.Manifest{}
}

func TestManifestWrittenOnLifecycle(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	f, st := backupFix(t, func() time.Time { return now })

	want(t, f.do("POST", "/v1/databases", `{"id":"a1","tenant_id":"t1","max_size_bytes":200000}`), 201)
	sameUpdatedAt := func(stage string) {
		t.Helper()
		d, err := f.store.GetDatabaseIncludingDeleted(context.Background(), "a1")
		if err != nil {
			t.Fatal(err)
		}
		if m := manifest(t, st, "a1"); !m.UpdatedAt.Equal(d.UpdatedAt) {
			t.Fatalf("%s: manifest updated_at %v, row %v", stage, m.UpdatedAt, d.UpdatedAt)
		}
	}
	m := manifest(t, st, "a1")
	sameUpdatedAt("create")
	if m.TenantID != "t1" || m.MaxSizeBytes != 200000 || m.DeletedAt != nil || !m.CreatedAt.Equal(now) {
		t.Fatalf("after create: %+v", m)
	}

	want(t, f.do("PATCH", "/v1/databases/a1", `{"rows_read_quota":50,"rows_written_quota":60}`), 200)
	if m := manifest(t, st, "a1"); m.RowsReadQuota != 50 || m.RowsWrittenQuota != 60 {
		t.Fatalf("after patch: %+v", m)
	}
	sameUpdatedAt("patch")

	now = now.Add(time.Minute)
	want(t, f.do("DELETE", "/v1/databases/a1", ""), 204)
	if m := manifest(t, st, "a1"); m.DeletedAt == nil || !m.DeletedAt.Equal(now) {
		t.Fatalf("after delete: %+v", m)
	}
	sameUpdatedAt("delete")

	want(t, f.do("POST", "/v1/databases/a1/undelete", ""), 200)
	if m := manifest(t, st, "a1"); m.DeletedAt != nil || m.RowsReadQuota != 50 {
		t.Fatalf("after undelete: %+v", m)
	}
	sameUpdatedAt("undelete")
}

// A delete through the API after the last meta upload must survive Recover.
func TestRecoverKeepsDeleteMadeAfterMetaUpload(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	f, st := backupFix(t, func() time.Time { return now })
	want(t, f.do("POST", "/v1/databases", `{"id":"a1","tenant_id":"t1"}`), 201)

	snap := filepath.Join(t.TempDir(), "meta-snapshot.db")
	if err := f.store.SnapshotTo(ctx, snap); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(snap)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Put(ctx, backup.MetaKey("node-a"), bytes.NewReader(b)); err != nil {
		t.Fatal(err)
	}
	// The node marker its first start wrote.
	if err := st.Put(ctx, backup.NodeMarkerKey("node-a"), strings.NewReader(`{"node":"node-a"}`)); err != nil {
		t.Fatal(err)
	}

	now = now.Add(time.Minute)
	want(t, f.do("DELETE", "/v1/databases/a1", ""), 204)

	dataDir := filepath.Join(t.TempDir(), "newnode")
	rep, err := backup.Recover(ctx, backup.RecoverOptions{
		Store: st, NodeID: "node-a", DataDir: dataDir,
		DeletedRetention: time.Hour, Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Reconciled != 1 {
		t.Fatalf("reconciled = %d, want 1", rep.Reconciled)
	}
	ms, err := meta.Open(filepath.Join(dataDir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer ms.Close()
	d, err := ms.GetDatabaseIncludingDeleted(ctx, "a1")
	if err != nil || d.DeletedAt == nil {
		t.Fatalf("a1 after recover = %+v, %v", d, err)
	}
}

func TestUndelete(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	f := newFixWith(t, func(d *Deps) { d.Now = func() time.Time { return now } })
	want(t, f.do("POST", "/v1/databases", `{"id":"a1","tenant_id":"t1"}`), 201)
	want(t, f.do("POST", "/v1/databases", `{"id":"a2","tenant_id":"t1"}`), 201)

	rec := f.do("POST", "/v1/databases/a1/undelete", "")
	want(t, rec, 409)
	if decode(t, rec)["error"] != "database is not deleted" {
		t.Fatalf("body %s", rec.Body)
	}

	want(t, f.do("DELETE", "/v1/databases/a1", ""), 204)
	want(t, f.do("GET", "/v1/databases/a1", ""), 404)
	rec = f.do("POST", "/v1/databases/a1/undelete", "")
	want(t, rec, 200)
	if m := decode(t, rec); m["id"] != "a1" || m["tenant_id"] != "t1" {
		t.Fatalf("body %v", m)
	}
	want(t, f.do("GET", "/v1/databases/a1", ""), 200)

	want(t, f.do("POST", "/v1/databases/nope/undelete", ""), 404)
	want(t, f.do("POST", "/v1/databases/A_/undelete", ""), 404)

	want(t, f.do("DELETE", "/v1/databases/a2", ""), 204)
	now = now.Add(time.Hour + time.Second) // past --deleted-retention
	want(t, f.do("POST", "/v1/databases/a2/undelete", ""), 404)
}

func TestUndeleteAtWindowEdge(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	f := newFixWith(t, func(d *Deps) { d.Now = func() time.Time { return now } })
	want(t, f.do("POST", "/v1/databases", `{"id":"a1","tenant_id":"t1"}`), 201)
	want(t, f.do("DELETE", "/v1/databases/a1", ""), 204)
	now = now.Add(time.Hour)
	want(t, f.do("POST", "/v1/databases/a1/undelete", ""), 200)
}

// stalledStore blocks List until its context ends, like unresponsive
// storage, once stalled is set.
type stalledStore struct {
	backup.Store
	stalled *atomic.Bool
}

func (s stalledStore) List(ctx context.Context, prefix string) ([]backup.ObjectInfo, error) {
	if !s.stalled.Load() {
		return s.Store.List(ctx, prefix)
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestRestoreTimesOutOnStalledStorage(t *testing.T) {
	old := opTimeout
	opTimeout = 100 * time.Millisecond
	t.Cleanup(func() { opTimeout = old })
	st, err := backup.OpenStore(context.Background(), "file://"+t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	var stalled atomic.Bool
	f := newFixWith(t, func(d *Deps) {
		d.Backups = verifiedService(t, stalledStore{st, &stalled}, d)
		d.BackupRetention = time.Hour
	})
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 201)
	stalled.Store(true)

	done := make(chan *httptest.ResponseRecorder, 1)
	go func() { done <- f.do("POST", "/v1/databases/abc/restore", "") }()
	select {
	case rec := <-done:
		want(t, rec, 503)
		if decode(t, rec)["error"] != "restore timed out" {
			t.Fatalf("body %s", rec.Body)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("restore on stalled storage did not time out")
	}
	h, err := f.mgr.Acquire(context.Background(), "abc", engine.OpenOptions{})
	if err != nil {
		t.Fatalf("id still blocked after the timeout: %v", err)
	}
	h.Release()
}

func TestUndeleteWaitsForExclusive(t *testing.T) {
	f := newFix(t)
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 201)
	want(t, f.do("DELETE", "/v1/databases/abc", ""), 204)

	err := f.mgr.Exclusive(context.Background(), "abc", func() error {
		rec := f.do("POST", "/v1/databases/abc/undelete", "")
		want(t, rec, 503)
		if got := rec.Header().Get("Retry-After"); got != "1" {
			t.Fatalf("Retry-After %q, want 1", got)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	want(t, f.do("POST", "/v1/databases/abc/undelete", ""), 200)
}

// Regression guard: the stored manifest is that of the stored row.
func TestDeleteManifestMatchesStoredRow(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 678_000_000, time.UTC)
	f, st := backupFix(t, func() time.Time { return now })
	want(t, f.do("POST", "/v1/databases", `{"id":"a1","tenant_id":"t1"}`), 201)
	now = now.Add(time.Minute)
	want(t, f.do("DELETE", "/v1/databases/a1", ""), 204)

	d, err := f.store.GetDatabaseIncludingDeleted(context.Background(), "a1")
	if err != nil {
		t.Fatal(err)
	}
	if got, exp := manifest(t, st, "a1"), backup.ManifestOf(d, nil, nil); !reflect.DeepEqual(got, exp) {
		t.Fatalf("manifest %+v, row manifest %+v", got, exp)
	}
}

// blockingPutStore blocks manifest puts until their context ends.
type blockingPutStore struct{ backup.Store }

func (s blockingPutStore) Put(ctx context.Context, key string, r io.Reader) error {
	return s.put(ctx, key, r, s.Store.Put)
}

func (s blockingPutStore) PutIfNotExist(ctx context.Context, key string, r io.Reader) error {
	return s.put(ctx, key, r, s.Store.PutIfNotExist)
}

func (s blockingPutStore) PutIfVersion(ctx context.Context, key string, r io.Reader, version string) error {
	return s.put(ctx, key, r, func(ctx context.Context, key string, r io.Reader) error {
		return s.Store.PutIfVersion(ctx, key, r, version)
	})
}

func (s blockingPutStore) put(ctx context.Context, key string, r io.Reader, put func(context.Context, string, io.Reader) error) error {
	if strings.HasSuffix(key, "/manifest.json") {
		<-ctx.Done()
		return ctx.Err()
	}
	return put(ctx, key, r)
}

func TestManifestWriteIsBounded(t *testing.T) {
	t.Cleanup(backup.SetManifestTimeout(100 * time.Millisecond))
	st, err := backup.OpenStore(context.Background(), "file://"+t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	f := newFixWith(t, func(d *Deps) {
		d.Backups = verifiedService(t, blockingPutStore{st}, d)
	})
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() { done <- f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`) }()
	select {
	case rec := <-done:
		// The manifest is part of the create, which is rolled back.
		want(t, rec, 503)
	case <-time.After(time.Second):
		t.Fatal("create did not return within 1s on blocked storage")
	}
	if _, err := f.store.GetDatabaseIncludingDeleted(context.Background(), "abc"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("row after failed manifest write: %v, want none", err)
	}
}

// failingPutStore fails every put of a key ending in suffix while fail is set.
type failingPutStore struct {
	backup.Store
	fail   *atomic.Bool
	suffix string
}

func (s failingPutStore) Put(ctx context.Context, key string, r io.Reader) error {
	return s.put(ctx, key, r, s.Store.Put)
}

func (s failingPutStore) PutIfNotExist(ctx context.Context, key string, r io.Reader) error {
	return s.put(ctx, key, r, s.Store.PutIfNotExist)
}

func (s failingPutStore) PutIfVersion(ctx context.Context, key string, r io.Reader, version string) error {
	return s.put(ctx, key, r, func(ctx context.Context, key string, r io.Reader) error {
		return s.Store.PutIfVersion(ctx, key, r, version)
	})
}

func (s failingPutStore) put(ctx context.Context, key string, r io.Reader, put func(context.Context, string, io.Reader) error) error {
	if s.fail.Load() && strings.HasSuffix(key, s.suffix) {
		return errors.New("injected put failure")
	}
	return put(ctx, key, r)
}

func TestAdminManifestFailureLeavesFlag(t *testing.T) {
	st, err := backup.OpenStore(context.Background(), "file://"+t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	var fail atomic.Bool
	var svc *backup.Service
	f := newFixWith(t, func(d *Deps) {
		svc = verifiedService(t, failingPutStore{st, &fail, "/manifest.json"}, d)
		d.Backups = svc
	})
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 201)
	fail.Store(true)
	want(t, f.do("PATCH", "/v1/databases/abc", `{"rows_read_quota":5}`), 200)
	ctx := context.Background()
	if p, err := f.store.ListManifestPending(ctx); err != nil || !reflect.DeepEqual(p, []string{"abc"}) {
		t.Fatalf("pending %v, %v; want [abc]", p, err)
	}

	fail.Store(false)
	if err := svc.WriteManifestOf(ctx, "abc"); err != nil {
		t.Fatal(err)
	}
	manifest(t, st, "abc")
	if p, err := f.store.ListManifestPending(ctx); err != nil || len(p) != 0 {
		t.Fatalf("pending %v, %v; want none", p, err)
	}
}

func TestUndeleteDuringShutdown(t *testing.T) {
	f := newFix(t)
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 201)
	want(t, f.do("DELETE", "/v1/databases/abc", ""), 204)
	if err := f.mgr.Close(); err != nil {
		t.Fatal(err)
	}
	rec := f.do("POST", "/v1/databases/abc/undelete", "")
	want(t, rec, 503)
	if got := rec.Header().Get("Retry-After"); got != "1" {
		t.Fatalf("Retry-After %q, want 1", got)
	}
}

func TestMetricsEndpoint(t *testing.T) {
	m := metrics.New()
	m.ObserveRequest("pipeline", 200, time.Millisecond)
	f := newFixWith(t, func(d *Deps) { d.Metrics = m.Handler() })
	req := httptest.NewRequest("GET", "/metrics", nil)
	rec := httptest.NewRecorder()
	f.h.ServeHTTP(rec, req)
	want(t, rec, 200)
	for _, s := range []string{"sqlite_server_http_requests_total", "go_goroutines", "process_open_fds"} {
		if !strings.Contains(rec.Body.String(), s) {
			t.Errorf("/metrics lacks %q", s)
		}
	}
	req = httptest.NewRequest("GET", "/v1/databases", nil)
	rec = httptest.NewRecorder()
	f.h.ServeHTTP(rec, req)
	want(t, rec, 401)
}

func TestCreateDatabaseSizeCap(t *testing.T) {
	f := newFixWith(t, func(d *Deps) { d.MaxDBSize = 1 << 20 })
	rec := f.do("POST", "/v1/databases", `{"id":"a","tenant_id":"t","max_size_bytes":2097152}`)
	want(t, rec, 400)
	if !strings.Contains(rec.Body.String(), "max_size_bytes must be at most 1048576") {
		t.Fatalf("body = %s", rec.Body)
	}
	rec = f.do("POST", "/v1/databases", `{"id":"b","tenant_id":"t"}`)
	want(t, rec, 201)
	if got := decode(t, rec)["max_size_bytes"]; got != float64(1<<20) {
		t.Fatalf("default max_size_bytes = %v, want min(1GiB, cap)", got)
	}
	want(t, f.do("POST", "/v1/databases", `{"id":"c","tenant_id":"t","max_size_bytes":1048576}`), 201)
}

func TestUpdateDatabaseSizeCap(t *testing.T) {
	f := newFixWith(t, func(d *Deps) { d.MaxDBSize = 1 << 20 })
	want(t, f.do("POST", "/v1/databases", `{"id":"a","tenant_id":"t"}`), 201)
	rec := f.do("PATCH", "/v1/databases/a", `{"max_size_bytes":1048577}`)
	want(t, rec, 400)
	if !strings.Contains(rec.Body.String(), "max_size_bytes must be at most 1048576") {
		t.Fatalf("body = %s", rec.Body)
	}
	want(t, f.do("PATCH", "/v1/databases/a", `{"max_size_bytes":1048576}`), 200)
}

// offloadFix is a fixture with backups, a database manager that replicates,
// and a Tierer.
func offloadFix(t *testing.T) (*fix, *dbmanager.Manager) {
	t.Helper()
	return offloadFixWith(t, nil)
}

// offloadFixWith is offloadFix with the bucket wrapped by wrap, if set.
func offloadFixWith(t *testing.T, wrap func(backup.Store) backup.Store) (*fix, *dbmanager.Manager) {
	t.Helper()
	raw, err := backup.OpenStore(context.Background(), "file://"+t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	var st backup.Store = raw
	if wrap != nil {
		st = wrap(raw)
	}
	dataDir := t.TempDir()
	eng := enginetest.Engine(t)
	var mgr *dbmanager.Manager
	var tr *tier.Tierer
	var svc *backup.Service
	f := newFixWith(t, func(d *Deps) {
		svc = backup.NewService(backup.Options{Store: st, Meta: d.Store, Engine: eng, DataDir: dataDir, NodeID: d.NodeID})
		// As at server start: releases and adopts need the node marker.
		if err := svc.StartNodeMarker(context.Background()); err != nil {
			t.Fatal(err)
		}
		mgr = dbmanager.New(eng, dataDir, dbmanager.Options{
			IdleTimeout:  time.Minute,
			Prepare:      func(ctx context.Context, id string) error { return tr.Prepare(ctx, id) },
			OnOpen:       svc.Start,
			BeforeClose:  func(id string, _ engine.DB) { svc.Stop(id) },
			CanIdleClose: svc.CaughtUp,
		})
		tr = tier.New(tier.Options{Store: d.Store, Backups: svc, Manager: mgr, Registry: d.Registry, BucketStore: st, Engine: eng, DataDir: dataDir, NodeID: d.NodeID})
		d.Backups, d.Manager, d.Tier = svc, mgr, tr
		t.Cleanup(func() { tr.Close(); mgr.Close(); svc.Close(); st.Close() })
	})
	f.dataDir = dataDir
	f.bucket = st
	f.svc = svc
	return f, mgr
}

func TestOffloadEndpoint(t *testing.T) {
	f, mgr := offloadFix(t)
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 201)
	h, err := mgr.Acquire(context.Background(), "abc", engine.OpenOptions{ManualCheckpoint: true})
	if err != nil {
		t.Fatal(err)
	}
	c, err := h.Connect()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Execute(context.Background(), engine.Stmt{SQL: "CREATE TABLE t (v)"}, nil); err != nil {
		t.Fatal(err)
	}
	c.Close()
	h.Release()

	want(t, f.do("POST", "/v1/databases/abc/offload", ""), 204)
	d, err := f.store.GetDatabase(context.Background(), "abc")
	if err != nil || d.State != meta.StateOffloaded {
		t.Fatalf("row %+v, %v", d, err)
	}
	// Offloading again is a no-op.
	want(t, f.do("POST", "/v1/databases/abc/offload", ""), 204)
	// A restore of an offloaded database makes it active again and clears
	// its offload point.
	want(t, f.do("POST", "/v1/databases/abc/restore", ""), 200)
	d, err = f.store.GetDatabase(context.Background(), "abc")
	if err != nil || d.State != meta.StateActive || d.Offload != nil {
		t.Fatalf("row after restore %+v, %v", d, err)
	}
	h, err = mgr.Acquire(context.Background(), "abc", engine.OpenOptions{ManualCheckpoint: true})
	if err != nil {
		t.Fatal(err)
	}
	c, err = h.Connect()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Execute(context.Background(), engine.Stmt{SQL: "SELECT * FROM t"}, nil); err != nil {
		t.Fatalf("table lost by the restore: %v", err)
	}
	c.Close()
	h.Release()

	want(t, f.do("POST", "/v1/databases/nope/offload", ""), 404)
	want(t, f.do("POST", "/v1/databases", `{"id":"fresh","tenant_id":"t1"}`), 201)
	// A database never opened is opened internally and offloaded too.
	want(t, f.do("POST", "/v1/databases/fresh/offload", ""), 204)
}

func TestOffloadEndpointWithoutBackups(t *testing.T) {
	f := newFix(t)
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 201)
	rec := f.do("POST", "/v1/databases/abc/offload", "")
	want(t, rec, 409)
	if decode(t, rec)["error"] != "backups are disabled" {
		t.Fatalf("body %s", rec.Body)
	}
	want(t, f.do("POST", "/v1/databases/nope/offload", ""), 404)
}

// TestRestoreRechecksOffloadUnderExclusive: an offload that lands while the
// restore waits for the database to close is seen under Exclusive, so the
// restore marks the row active again instead of leaving files under an
// offloaded row.
func TestRestoreRechecksOffloadUnderExclusive(t *testing.T) {
	f, mgr := offloadFix(t)
	ctx := context.Background()
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 201)
	h, err := mgr.Acquire(ctx, "abc", engine.OpenOptions{ManualCheckpoint: true})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() { done <- f.do("POST", "/v1/databases/abc/restore", "") }()
	// The held handle keeps the restore waiting with the id blocked.
	deadline := time.Now().Add(10 * time.Second)
	for {
		h2, err := mgr.Acquire(ctx, "abc", engine.OpenOptions{ManualCheckpoint: true})
		if errors.Is(err, dbmanager.ErrUnavailable) {
			break
		}
		if err == nil {
			h2.Release()
		}
		if time.Now().After(deadline) {
			t.Fatal("restore did not block the database")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := f.store.MarkOffloaded(ctx, "abc", meta.OffloadPoint{TXID: 1, Checksum: 1}); err != nil {
		t.Fatal(err)
	}
	h.Release()
	select {
	case rec := <-done:
		want(t, rec, 200)
		d, err := f.store.GetDatabase(ctx, "abc")
		if err != nil || d.State != meta.StateActive || d.Offload != nil {
			t.Fatalf("row after restore %+v, %v", d, err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("restore did not return")
	}
}

// verify reports whether tok verifies against the fixture's store.
func (f *fix) verify(tok string) error {
	v := &auth.Verifier{Key: f.key.Public().(ed25519.PublicKey), Store: f.store}
	_, err := v.Verify(context.Background(), tok)
	return err
}

func manifestToken(t *testing.T, m backup.Manifest, jti string) backup.ManifestToken {
	t.Helper()
	for _, tk := range m.Tokens {
		if tk.JTI == jti {
			return tk
		}
	}
	t.Fatalf("manifest tokens %+v lack %s", m.Tokens, jti)
	return backup.ManifestToken{}
}

func TestTokenChangesWriteManifest(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	f, st := backupFix(t, func() time.Time { return now })
	want(t, f.do("POST", "/v1/databases", `{"id":"a1","tenant_id":"t1"}`), 201)
	rec := f.do("POST", "/v1/tokens", `{"database_id":"a1","access":"ro"}`)
	want(t, rec, 201)
	jti := decode(t, rec)["jti"].(string)
	if tk := manifestToken(t, manifest(t, st, "a1"), jti); tk.Access != "ro" || tk.RevokedAt != nil {
		t.Fatalf("manifest token %+v", tk)
	}
	now = now.Add(time.Minute)
	want(t, f.do("DELETE", "/v1/tokens/"+jti, ""), 204)
	if tk := manifestToken(t, manifest(t, st, "a1"), jti); tk.RevokedAt == nil || !tk.RevokedAt.Equal(now) {
		t.Fatalf("manifest token after revoke %+v, want revoked_at %v", tk, now)
	}
	if p, err := f.store.ListManifestPending(context.Background()); err != nil || len(p) != 0 {
		t.Fatalf("pending %v, %v", p, err)
	}
}

func failingManifestFix(t *testing.T) (*fix, backup.Store, *atomic.Bool, *backup.Service) {
	t.Helper()
	st, err := backup.OpenStore(context.Background(), "file://"+t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	fail := new(atomic.Bool)
	var svc *backup.Service
	f := newFixWith(t, func(d *Deps) {
		svc = verifiedService(t, failingPutStore{st, fail, "/manifest.json"}, d)
		d.Backups = svc
	})
	return f, st, fail, svc
}

// rejectManifestStore fails manifest puts while fail is set, after keeping
// the body it was given in last.
type rejectManifestStore struct {
	backup.Store
	fail *atomic.Bool
	last *atomic.Pointer[backup.Manifest]
}

func (s rejectManifestStore) Put(ctx context.Context, key string, r io.Reader) error {
	if strings.HasSuffix(key, "/manifest.json") && s.fail.Load() {
		var m backup.Manifest
		if err := json.NewDecoder(r).Decode(&m); err != nil {
			return err
		}
		s.last.Store(&m)
		return errors.New("injected put failure")
	}
	return s.Store.Put(ctx, key, r)
}

// sign returns a token for jti signed with the fixture's key, as the issuer
// signs it.
func (f *fix) sign(jti, dbID, access string) string {
	f.t.Helper()
	c := auth.Claims{DatabaseID: dbID, Access: access}
	c.ID = jti
	tok, err := jwt.NewWithClaims(jwt.SigningMethodEdDSA, c).SignedString(f.key)
	if err != nil {
		f.t.Fatal(err)
	}
	return tok
}

func TestCreateTokenManifestFailure(t *testing.T) {
	st, err := backup.OpenStore(context.Background(), "file://"+t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	var fail atomic.Bool
	var last atomic.Pointer[backup.Manifest]
	f := newFixWith(t, func(d *Deps) {
		d.Backups = verifiedService(t, rejectManifestStore{st, &fail, &last}, d)
	})
	want(t, f.do("POST", "/v1/databases", `{"id":"a1","tenant_id":"t1"}`), 201)

	// A token of a successful create verifies, also when signed here.
	rec := f.do("POST", "/v1/tokens", `{"database_id":"a1","access":"rw"}`)
	want(t, rec, 201)
	first := decode(t, rec)["jti"].(string)
	if err := f.verify(f.sign(first, "a1", "rw")); err != nil {
		t.Fatalf("token of a successful create: %v", err)
	}

	fail.Store(true)
	rec = f.do("POST", "/v1/tokens", `{"database_id":"a1","access":"rw"}`)
	want(t, rec, 503)
	m := decode(t, rec)
	if m["error"] != "could not record token in backup" {
		t.Fatal(m)
	}
	if _, ok := m["token"]; ok {
		t.Fatal("failed create returned a token")
	}
	man := last.Load()
	if man == nil || len(man.Tokens) != 2 {
		t.Fatalf("rejected manifest %+v, want the new token in it", man)
	}
	jti := man.Tokens[0].JTI
	if jti == first {
		jti = man.Tokens[1].JTI
	}
	if err := f.verify(f.sign(jti, "a1", "rw")); !errors.Is(err, auth.ErrUnauthenticated) {
		t.Fatalf("token of a failed create: %v, want unauthenticated", err)
	}
	if toks, err := f.store.ListTokens(context.Background(), "a1"); err != nil || len(toks) != 1 {
		t.Fatalf("tokens after failed create: %+v, %v", toks, err)
	}
}

func TestRevokeTokenManifestFailure(t *testing.T) {
	f, st, fail, svc := failingManifestFix(t)
	ctx := context.Background()
	want(t, f.do("POST", "/v1/databases", `{"id":"a1","tenant_id":"t1"}`), 201)
	rec := f.do("POST", "/v1/tokens", `{"database_id":"a1","access":"rw"}`)
	want(t, rec, 201)
	m := decode(t, rec)
	tok, jti := m["token"].(string), m["jti"].(string)
	fail.Store(true)
	want(t, f.do("DELETE", "/v1/tokens/"+jti, ""), 503)
	if err := f.verify(tok); err == nil {
		t.Fatal("revoked token still verifies")
	}
	if p, err := f.store.ListManifestPending(ctx); err != nil || !reflect.DeepEqual(p, []string{"a1"}) {
		t.Fatalf("pending %v, %v; want [a1]", p, err)
	}
	fail.Store(false)
	if err := svc.WriteManifestOf(ctx, "a1"); err != nil {
		t.Fatal(err)
	}
	if tk := manifestToken(t, manifest(t, st, "a1"), jti); tk.RevokedAt == nil {
		t.Fatalf("manifest token %+v, want revoked", tk)
	}
}

// Concurrent creates on one database all reach the manifest.
func TestConcurrentTokenCreatesAllInManifest(t *testing.T) {
	f, st := backupFix(t, nil)
	want(t, f.do("POST", "/v1/databases", `{"id":"a1","tenant_id":"t1"}`), 201)
	const n = 8
	jtis := make([]string, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rec := f.do("POST", "/v1/tokens", `{"database_id":"a1","access":"rw"}`)
			if rec.Code != 201 {
				t.Errorf("create %d: %d %s", i, rec.Code, rec.Body)
				return
			}
			var m map[string]string
			json.Unmarshal(rec.Body.Bytes(), &m)
			jtis[i] = m["jti"]
		}()
	}
	wg.Wait()
	man := manifest(t, st, "a1")
	if len(man.Tokens) != n {
		t.Fatalf("manifest has %d tokens, want %d", len(man.Tokens), n)
	}
	for _, jti := range jtis {
		manifestToken(t, man, jti)
	}
}

func TestTokenOnOffloadedDatabase(t *testing.T) {
	f, st := backupFix(t, nil)
	ctx := context.Background()
	want(t, f.do("POST", "/v1/databases", `{"id":"a1","tenant_id":"t1"}`), 201)
	if err := f.store.MarkOffloaded(ctx, "a1", meta.OffloadPoint{TXID: 9, Checksum: -3}); err != nil {
		t.Fatal(err)
	}
	rec := f.do("POST", "/v1/tokens", `{"database_id":"a1","access":"rw"}`)
	want(t, rec, 201)
	jti := decode(t, rec)["jti"].(string)
	m := manifest(t, st, "a1")
	manifestToken(t, m, jti)
	if m.OffloadTXID != 9 || m.OffloadChecksum == nil || *m.OffloadChecksum != -3 {
		t.Fatalf("manifest after create %+v, want offload point kept", m)
	}
	want(t, f.do("DELETE", "/v1/tokens/"+jti, ""), 204)
	m = manifest(t, st, "a1")
	if tk := manifestToken(t, m, jti); tk.RevokedAt == nil {
		t.Fatalf("token %+v, want revoked", tk)
	}
	if m.OffloadTXID != 9 || m.OffloadChecksum == nil || *m.OffloadChecksum != -3 {
		t.Fatalf("manifest after revoke %+v, want offload point kept", m)
	}
	if d, err := f.store.GetDatabase(ctx, "a1"); err != nil || d.State != meta.StateOffloaded {
		t.Fatalf("row %+v, %v; want still offloaded", d, err)
	}
}

func wantNotOnNode(t *testing.T, rec *httptest.ResponseRecorder) {
	t.Helper()
	want(t, rec, http.StatusMisdirectedRequest)
	if m := decode(t, rec); m["code"] != "database_not_on_node" {
		t.Fatalf("body %v", m)
	}
}

func TestTokenOnReleasedDatabase(t *testing.T) {
	for _, backups := range []bool{false, true} {
		var f *fix
		if backups {
			f, _ = backupFix(t, nil)
		} else {
			f = newFix(t)
		}
		want(t, f.do("POST", "/v1/databases", `{"id":"a1","tenant_id":"t1"}`), 201)
		jti := decode(t, f.do("POST", "/v1/tokens", `{"database_id":"a1","access":"rw"}`))["jti"].(string)
		if err := f.store.SetState(context.Background(), "a1", meta.StateReleased); err != nil {
			t.Fatal(err)
		}
		wantNotOnNode(t, f.do("POST", "/v1/tokens", `{"database_id":"a1","access":"rw"}`))
		wantNotOnNode(t, f.do("DELETE", "/v1/tokens/"+jti, ""))
		if tk, err := f.store.GetToken(context.Background(), jti); err != nil || tk.RevokedAt != nil {
			t.Fatalf("token %+v, %v; want unrevoked", tk, err)
		}
	}
}

// write runs statements on database id through the manager.
func (f *fix) write(mgr *dbmanager.Manager, id string, sqls ...string) {
	f.t.Helper()
	h, err := mgr.Acquire(context.Background(), id, engine.OpenOptions{ManualCheckpoint: true})
	if err != nil {
		f.t.Fatal(err)
	}
	defer h.Release()
	c, err := h.Connect()
	if err != nil {
		f.t.Fatal(err)
	}
	defer c.Close()
	for _, q := range sqls {
		if _, err := c.Execute(context.Background(), engine.Stmt{SQL: q}, nil); err != nil {
			f.t.Fatal(err)
		}
	}
}

func TestReleaseEndpoint(t *testing.T) {
	f, mgr := offloadFix(t)
	ctx := context.Background()
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 201)
	want(t, f.do("POST", "/v1/databases", `{"id":"other","tenant_id":"t1"}`), 201)
	jti := decode(t, f.do("POST", "/v1/tokens", `{"database_id":"abc","access":"rw"}`))["jti"].(string)
	f.write(mgr, "abc", "CREATE TABLE t (v)", "INSERT INTO t VALUES (1)")
	month := time.Now().UTC().Format("2006-01")
	if err := f.store.ApplyUsage(ctx, []meta.UsageDelta{{DatabaseID: "abc", TenantID: "t1", Month: "2026-01", RowsRead: 4, RowsWritten: 2}}, time.Now()); err != nil {
		t.Fatal(err)
	}
	// Counted just before the release and not yet flushed.
	f.meter.Record("abc", 10, 3)

	rec := f.do("POST", "/v1/databases/abc/release", "")
	want(t, rec, 200)
	txid, ok := decode(t, rec)["released_txid"].(float64)
	if !ok || txid <= 0 {
		t.Fatalf("body %s", rec.Body)
	}
	o, _, err := backup.ReadOwner(ctx, f.bucket, "abc")
	if err != nil || o != (backup.Owner{Node: "node-a", Generation: 1, State: backup.OwnerReleased}) {
		t.Fatalf("owner %+v, %v", o, err)
	}
	if _, err := os.Stat(dbmanager.DBDir(f.dataDir, "abc")); !os.IsNotExist(err) {
		t.Fatalf("local files remain: %v", err)
	}
	m := manifest(t, f.bucket, "abc")
	if m.OffloadTXID != uint64(txid) || m.OffloadChecksum == nil {
		t.Fatalf("manifest point %d %v, want %v", m.OffloadTXID, m.OffloadChecksum, txid)
	}
	manifestToken(t, m, jti)
	wantUsage := []backup.ManifestUsage{
		{Month: "2026-01", RowsRead: 4, RowsWritten: 2, QuotaRowsRead: 4, QuotaRowsWritten: 2},
		{Month: month, RowsRead: 10, RowsWritten: 3, QuotaRowsRead: 10, QuotaRowsWritten: 3},
	}
	if !reflect.DeepEqual(m.Usage, wantUsage) {
		t.Fatalf("manifest usage\n got %+v\nwant %+v", m.Usage, wantUsage)
	}

	// Idempotent.
	rec = f.do("POST", "/v1/databases/abc/release", "")
	want(t, rec, 200)
	if got := decode(t, rec)["released_txid"]; got != txid {
		t.Fatalf("second release %v, want %v", got, txid)
	}
	want(t, f.do("POST", "/v1/databases/nope/release", ""), 404)

	// Only the owner reports usage.
	rec = f.do("GET", "/v1/usage", "")
	want(t, rec, 200)
	if strings.Contains(rec.Body.String(), `"abc"`) || !strings.Contains(rec.Body.String(), `"other"`) {
		t.Fatalf("usage lists %s", rec.Body)
	}
	wantNotOnNode(t, f.do("GET", "/v1/databases/abc/usage", ""))
	wantNotOnNode(t, f.do("POST", "/v1/databases/abc/usage/reset", ""))
	// Changes belong to the new owner.
	wantNotOnNode(t, f.do("POST", "/v1/tokens", `{"database_id":"abc","access":"rw"}`))
	wantNotOnNode(t, f.do("DELETE", "/v1/tokens/"+jti, ""))
	wantNotOnNode(t, f.do("PATCH", "/v1/databases/abc", `{"rows_read_quota":5}`))
	wantNotOnNode(t, f.do("POST", "/v1/databases/abc/restore", ""))
	wantNotOnNode(t, f.do("DELETE", "/v1/databases/abc", ""))
	if d, err := f.store.GetDatabase(ctx, "abc"); err != nil || d.State != meta.StateReleased {
		t.Fatalf("row %+v, %v", d, err)
	}
	// None of the refused calls touched the bucket.
	if after := manifest(t, f.bucket, "abc"); !reflect.DeepEqual(after, m) {
		t.Fatalf("manifest changed after release:\n%+v\nwas\n%+v", after, m)
	}
}

func TestReleaseOffloadedEndpoint(t *testing.T) {
	f, mgr := offloadFix(t)
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 201)
	f.write(mgr, "abc", "CREATE TABLE t (v)")
	want(t, f.do("POST", "/v1/databases/abc/offload", ""), 204)
	d, err := f.store.GetDatabase(context.Background(), "abc")
	if err != nil || d.Offload == nil {
		t.Fatalf("row %+v, %v", d, err)
	}
	rec := f.do("POST", "/v1/databases/abc/release", "")
	want(t, rec, 200)
	if got := decode(t, rec)["released_txid"]; got != float64(d.Offload.TXID) {
		t.Fatalf("released_txid %v, want %d", got, d.Offload.TXID)
	}
}

func TestReleaseWithoutBackups(t *testing.T) {
	f := newFix(t)
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 201)
	rec := f.do("POST", "/v1/databases/abc/release", "")
	want(t, rec, 409)
	if decode(t, rec)["error"] != "backups are not enabled" {
		t.Fatalf("body %s", rec.Body)
	}
	want(t, f.do("POST", "/v1/databases/nope/release", ""), 404)
}

func TestReleaseOwnedElsewhereEndpoint(t *testing.T) {
	f, _ := offloadFix(t)
	ctx := context.Background()
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 201)
	_, version, err := backup.ReadOwner(ctx, f.bucket, "abc")
	if err != nil {
		t.Fatal(err)
	}
	theirs := backup.Owner{Node: "node-b", Generation: 2, State: backup.OwnerOwned}
	if err := backup.UpdateOwner(ctx, f.bucket, "abc", theirs, version); err != nil {
		t.Fatal(err)
	}
	rec := f.do("POST", "/v1/databases/abc/release", "")
	want(t, rec, 409)
	if decode(t, rec)["error"] != "database is owned by another node" {
		t.Fatalf("body %s", rec.Body)
	}
	if o, _, _ := backup.ReadOwner(ctx, f.bucket, "abc"); o != theirs {
		t.Fatalf("owner %+v", o)
	}
}

func TestReleaseBusyEndpoint(t *testing.T) {
	f, mgr := offloadFix(t)
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 201)
	f.write(mgr, "abc", "CREATE TABLE t (v)")
	entered, done := make(chan struct{}), make(chan struct{})
	go mgr.Exclusive(context.Background(), "abc", func() error { close(entered); <-done; return nil })
	<-entered
	rec := f.do("POST", "/v1/databases/abc/release", "")
	close(done)
	want(t, rec, 503)
	if decode(t, rec)["error"] != "database is busy" || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("body %s, headers %v", rec.Body, rec.Header())
	}
}

// Delete of a released database answers 421 and leaves its tombstone as it
// is, so a retried release still answers.
func TestDeleteReleasedDatabase(t *testing.T) {
	f, mgr := offloadFix(t)
	ctx := context.Background()
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 201)
	f.write(mgr, "abc", "CREATE TABLE t (v)")
	want(t, f.do("POST", "/v1/databases/abc/release", ""), 200)
	wantNotOnNode(t, f.do("DELETE", "/v1/databases/abc", ""))
	d, err := f.store.GetDatabaseIncludingDeleted(ctx, "abc")
	if err != nil || d.DeletedAt != nil || d.State != meta.StateReleased {
		t.Fatalf("row %+v, %v", d, err)
	}
	want(t, f.do("POST", "/v1/databases/abc/release", ""), 200)
}

// A release that lands between a token call's released check and its
// manifest write: the call answers 421, never success for a change that is
// in no release manifest.
func TestTokenChangeRacingRelease(t *testing.T) {
	f, mgr := offloadFix(t)
	ctx := context.Background()
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 201)
	want(t, f.do("POST", "/v1/databases", `{"id":"def","tenant_id":"t1"}`), 201)
	f.write(mgr, "abc", "CREATE TABLE t (v)")
	f.write(mgr, "def", "CREATE TABLE t (v)")
	jti := decode(t, f.do("POST", "/v1/tokens", `{"database_id":"abc","access":"rw"}`))["jti"].(string)
	release := func(id string) {
		if rec := f.do("POST", "/v1/databases/"+id+"/release", ""); rec.Code != 200 {
			t.Errorf("release %s: %d %s", id, rec.Code, rec.Body)
		}
	}
	afterReleasedCheck = release
	// Another manifest writer (the sweep, another token call) runs after
	// the change committed and before the call's own write.
	beforeTokenManifest = func(id string) {
		if err := f.svc.WriteManifestOf(ctx, id); !errors.Is(err, backup.ErrReleased) {
			t.Errorf("other writer: %v, want ErrReleased", err)
		}
	}
	t.Cleanup(func() { afterReleasedCheck, beforeTokenManifest = nil, nil })

	wantNotOnNode(t, f.do("DELETE", "/v1/tokens/"+jti, ""))
	if tk := manifestToken(t, manifest(t, f.bucket, "abc"), jti); tk.RevokedAt != nil {
		t.Fatalf("release manifest has the revocation %+v", tk)
	}

	rec := f.do("POST", "/v1/tokens", `{"database_id":"def","access":"rw"}`)
	wantNotOnNode(t, rec)
	toks, err := f.store.ListTokens(ctx, "def")
	if err != nil || len(toks) != 0 {
		t.Fatalf("tokens of def %+v, %v; want the refused one removed", toks, err)
	}
	if m := manifest(t, f.bucket, "def"); len(m.Tokens) != 0 {
		t.Fatalf("release manifest tokens %+v", m.Tokens)
	}
}

// ownerHookStore calls hook before every conditional write of an ownership
// record; an error from hook fails the write.
type ownerHookStore struct {
	backup.Store
	hook *atomic.Pointer[func(key string) error]
}

func (s ownerHookStore) run(key string) error {
	if h := s.hook.Load(); h != nil && strings.HasSuffix(key, "/owner.json") {
		return (*h)(key)
	}
	return nil
}

func (s ownerHookStore) PutIfNotExist(ctx context.Context, key string, r io.Reader) error {
	if err := s.run(key); err != nil {
		return err
	}
	return s.Store.PutIfNotExist(ctx, key, r)
}

func (s ownerHookStore) PutIfVersion(ctx context.Context, key string, r io.Reader, version string) error {
	if err := s.run(key); err != nil {
		return err
	}
	return s.Store.PutIfVersion(ctx, key, r, version)
}

// adoptFix is an offloadFix whose ownership-record writes run hook, with
// database abc released by this node and its record then released by
// node-b, so an adopt writes the record.
func adoptFix(t *testing.T) (*fix, *atomic.Pointer[func(key string) error]) {
	t.Helper()
	hook := &atomic.Pointer[func(key string) error]{}
	var raw backup.Store
	f, mgr := offloadFixWith(t, func(s backup.Store) backup.Store { raw = s; return ownerHookStore{s, hook} })
	ctx := context.Background()
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 201)
	f.write(mgr, "abc", "CREATE TABLE t (v)")
	want(t, f.do("POST", "/v1/databases/abc/release", ""), 200)
	_, v, err := backup.ReadOwner(ctx, raw, "abc")
	if err != nil {
		t.Fatal(err)
	}
	if err := backup.UpdateOwner(ctx, raw, "abc", backup.Owner{Node: "node-b", Generation: 1, State: backup.OwnerReleased}, v); err != nil {
		t.Fatal(err)
	}
	f.bucket = raw
	return f, hook
}

func TestAdoptOwnerWriteFailure(t *testing.T) {
	f, hook := adoptFix(t)
	fail := func(string) error { return errors.New("put failed") }
	hook.Store(&fail)
	rec := f.do("POST", "/v1/databases/abc/adopt", "")
	want(t, rec, 503)
	if m := decode(t, rec); m["error"] != "could not update database ownership; retry" || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("body %v, headers %v", m, rec.Header())
	}
	hook.Store(nil)
	want(t, f.do("POST", "/v1/databases/abc/adopt", `{"force":false}`), 200)
}

func TestAdoptOwnerChanged(t *testing.T) {
	f, hook := adoptFix(t)
	conflict := func(string) error { return backup.ErrConflict }
	hook.Store(&conflict)
	rec := f.do("POST", "/v1/databases/abc/adopt", "")
	want(t, rec, 409)
	if m := decode(t, rec); m["error"] != "database ownership changed; retry" {
		t.Fatalf("body %v", m)
	}
	if d, err := f.store.GetDatabase(context.Background(), "abc"); err != nil || d.State != meta.StateReleased {
		t.Fatalf("row %+v, %v", d, err)
	}
}

// A database from before ownership records, served here, whose record
// another node creates first: adopt finds it owned elsewhere and answers 421.
func TestAdoptNotOnNode(t *testing.T) {
	hook := &atomic.Pointer[func(key string) error]{}
	var raw backup.Store
	f, _ := offloadFixWith(t, func(s backup.Store) backup.Store { raw = s; return ownerHookStore{s, hook} })
	ctx := context.Background()
	if err := f.store.CreateDatabase(ctx, meta.Database{ID: "old", TenantID: "t1", CreatedAt: time.Now(), MaxSizeBytes: 1 << 20}); err != nil {
		t.Fatal(err)
	}
	f.svc.Fence("old") // as at startup
	race := func(string) error {
		return backup.CreateOwner(ctx, raw, "old", backup.Owner{Node: "node-b", Generation: 1, State: backup.OwnerOwned})
	}
	hook.Store(&race)
	wantNotOnNode(t, f.do("POST", "/v1/databases/old/adopt", `{"force":true}`))
	if d, _ := f.store.GetDatabaseIncludingDeleted(ctx, "old"); d.State != meta.StateReleased || !d.OwnedElsewhere {
		t.Fatalf("row %+v", d)
	}
}

func TestAdoptInvalidBody(t *testing.T) {
	f, _ := offloadFix(t)
	want(t, f.do("POST", "/v1/databases/abc/adopt", `{"force":"yes"}`), 400)
	want(t, f.do("POST", "/v1/databases/abc/adopt", `{"force":true}`), 404)
}

// svcOpts returns the options of a backup service on st for a fixture whose
// manager does not replicate: new databases get their first backup in a data
// directory of their own.
// verifiedService is a backup service of node d.NodeID over st whose node
// marker is verified, as at server start.
func verifiedService(t *testing.T, st backup.Store, d *Deps) *backup.Service {
	t.Helper()
	o := svcOpts(t, st, d.Store)
	o.NodeID = d.NodeID
	svc := backup.NewService(o)
	t.Cleanup(func() { svc.Close() })
	if err := svc.StartNodeMarker(context.Background()); err != nil {
		t.Fatal(err)
	}
	return svc
}

func svcOpts(t *testing.T, st backup.Store, ms *meta.Store) backup.Options {
	t.Helper()
	return backup.Options{Store: st, Meta: ms, Engine: enginetest.Engine(t), DataDir: t.TempDir()}
}

func TestNodeEndpoint(t *testing.T) {
	f, mgr := offloadFix(t)
	for _, id := range []string{"a", "b", "c", "d"} {
		want(t, f.do("POST", "/v1/databases", fmt.Sprintf(`{"id":%q,"tenant_id":"t1"}`, id)), 201)
	}
	f.write(mgr, "a", "CREATE TABLE t (v)")
	want(t, f.do("POST", "/v1/databases/b/offload", ""), 204)
	want(t, f.do("POST", "/v1/databases/c/release", ""), 200)
	want(t, f.do("DELETE", "/v1/databases/d", ""), 204)

	rec := f.do("GET", "/v1/node", "")
	want(t, rec, 200)
	got := decode(t, rec)
	num := func(k string) float64 {
		t.Helper()
		v, ok := got[k].(float64)
		if !ok {
			t.Fatalf("field %s missing or not a number in %s", k, rec.Body)
		}
		return v
	}
	if got["node_id"] != "node-a" {
		t.Fatalf("node_id %v", got["node_id"])
	}
	for k, v := range map[string]float64{"owned": 2, "offloaded": 1, "released": 1, "max_db_size_bytes": defaultMaxSize} {
		if num(k) != v {
			t.Fatalf("%s = %v, want %v: %s", k, got[k], v, rec.Body)
		}
	}
	if n := num("open"); n != float64(len(mgr.OpenIDs())) {
		t.Fatalf("open = %v, want %d", n, len(mgr.OpenIDs()))
	}
	for _, k := range []string{"data_disk_used_bytes", "data_disk_free_bytes", "temp_disk_used_bytes", "temp_disk_free_bytes", "memory_bytes"} {
		if num(k) <= 0 {
			t.Fatalf("%s = %v, want > 0", k, got[k])
		}
	}
	if num("oldest_unsynced_write_age_seconds") < 0 {
		t.Fatalf("oldest_unsynced_write_age_seconds = %v", got["oldest_unsynced_write_age_seconds"])
	}
	want(t, f.do("GET", "/v1/node", "", "Authorization", "Bearer wrong"), 401)
}

func TestNodeEndpointWithoutBackups(t *testing.T) {
	f := newFix(t)
	want(t, f.do("POST", "/v1/databases", `{"id":"a","tenant_id":"t1"}`), 201)
	rec := f.do("GET", "/v1/node", "")
	want(t, rec, 200)
	got := decode(t, rec)
	if got["node_id"] != "" || got["oldest_unsynced_write_age_seconds"] != float64(0) || got["owned"] != float64(1) {
		t.Fatalf("body %s", rec.Body)
	}
}

// Until the node marker is verified in this process, a create with backups
// on answers 503 and writes nothing: the bucket may not be this node's.
func TestCreateDatabaseNeedsVerifiedMarker(t *testing.T) {
	ctx := context.Background()
	st, err := backup.OpenStore(ctx, "file://"+t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	var svc *backup.Service
	f := newFixWith(t, func(d *Deps) {
		o := svcOpts(t, st, d.Store)
		o.NodeID = d.NodeID
		svc = backup.NewService(o)
		t.Cleanup(func() { svc.Close() })
		d.Backups = svc
	})
	rec := f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`)
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("create: %d %s (Retry-After %q), want 503 with Retry-After", rec.Code, rec.Body, rec.Header().Get("Retry-After"))
	}
	if _, _, err := backup.ReadOwner(ctx, st, "abc"); !errors.Is(err, backup.ErrNotExist) {
		t.Fatalf("owner.json written: %v", err)
	}
	if _, err := f.store.GetDatabaseIncludingDeleted(ctx, "abc"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("row created: %v", err)
	}
	if err := svc.StartNodeMarker(ctx); err != nil {
		t.Fatal(err)
	}
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 201)
}
