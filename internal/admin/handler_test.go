package admin

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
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
	mgr := dbmanager.New(enginetest.Engine(t), t.TempDir(), dbmanager.Options{IdleTimeout: time.Minute})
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
		d.Backups = backup.NewService(backup.Options{Store: st, Meta: d.Store})
		d.NodeID = nodeID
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

// A create whose ownership record cannot be written fails and leaves no row.
func TestCreateDatabaseOwnerWriteFails(t *testing.T) {
	st, err := backup.OpenStore(context.Background(), "file://"+t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	var fail atomic.Bool
	fail.Store(true)
	f := newFixWith(t, func(d *Deps) {
		d.Backups = backup.NewService(backup.Options{Store: failingPutStore{st, &fail, "/owner.json"}, Meta: d.Store})
	})
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 500)
	if _, err := f.store.GetDatabaseIncludingDeleted(context.Background(), "abc"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("row after failed owner write: %v, want none", err)
	}
	fail.Store(false)
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 201)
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
	if err := st.Put(ctx, backup.MetaKey("n1"), bytes.NewReader(b)); err != nil {
		t.Fatal(err)
	}

	now = now.Add(time.Minute)
	want(t, f.do("DELETE", "/v1/databases/a1", ""), 204)

	dataDir := filepath.Join(t.TempDir(), "newnode")
	rep, err := backup.Recover(ctx, backup.RecoverOptions{
		Store: st, NodeID: "n1", Engine: enginetest.Engine(t), DataDir: dataDir,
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

// stalledStore blocks List until its context ends, like unresponsive storage.
type stalledStore struct{ backup.Store }

func (s stalledStore) List(ctx context.Context, prefix string) ([]backup.ObjectInfo, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestRestoreTimesOutOnStalledStorage(t *testing.T) {
	old := restoreTimeout
	restoreTimeout = 100 * time.Millisecond
	t.Cleanup(func() { restoreTimeout = old })
	st, err := backup.OpenStore(context.Background(), "file://"+t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	f := newFixWith(t, func(d *Deps) {
		d.Backups = backup.NewService(backup.Options{Store: stalledStore{st}, Meta: d.Store})
		d.BackupRetention = time.Hour
	})
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 201)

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
		d.Backups = backup.NewService(backup.Options{Store: blockingPutStore{st}, Meta: d.Store})
	})
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() { done <- f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`) }()
	select {
	case rec := <-done:
		want(t, rec, 201)
	case <-time.After(time.Second):
		t.Fatal("create did not return within 1s on blocked storage")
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
	fail.Store(true)
	var svc *backup.Service
	f := newFixWith(t, func(d *Deps) {
		svc = backup.NewService(backup.Options{Store: failingPutStore{st, &fail, "/manifest.json"}, Meta: d.Store})
		d.Backups = svc
	})
	want(t, f.do("POST", "/v1/databases", `{"id":"abc","tenant_id":"t1"}`), 201)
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
	st, err := backup.OpenStore(context.Background(), "file://"+t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	dataDir := t.TempDir()
	eng := enginetest.Engine(t)
	var mgr *dbmanager.Manager
	var tr *tier.Tierer
	f := newFixWith(t, func(d *Deps) {
		svc := backup.NewService(backup.Options{Store: st, Meta: d.Store, Engine: eng, DataDir: dataDir})
		mgr = dbmanager.New(eng, dataDir, dbmanager.Options{
			IdleTimeout:  time.Minute,
			Prepare:      func(ctx context.Context, id string) error { return tr.Prepare(ctx, id) },
			OnOpen:       svc.Start,
			BeforeClose:  func(id string, _ engine.DB) { svc.Stop(id) },
			CanIdleClose: svc.CaughtUp,
		})
		tr = tier.New(tier.Options{Store: d.Store, Backups: svc, Manager: mgr, Registry: d.Registry, BucketStore: st, Engine: eng, DataDir: dataDir})
		d.Backups, d.Manager, d.Tier = svc, mgr, tr
		t.Cleanup(func() { tr.Close(); mgr.Close(); svc.Close(); st.Close() })
	})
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
		svc = backup.NewService(backup.Options{Store: failingPutStore{st, fail, "/manifest.json"}, Meta: d.Store})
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
		d.Backups = backup.NewService(backup.Options{Store: rejectManifestStore{st, &fail, &last}, Meta: d.Store})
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
