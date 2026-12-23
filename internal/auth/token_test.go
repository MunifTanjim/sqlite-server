package auth

import (
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/meta"
	"github.com/golang-jwt/jwt/v5"
)

type env struct {
	store *meta.Store
	priv  ed25519.PrivateKey
	iss   *Issuer
	ver   *Verifier
	now   time.Time
}

func newEnv(t *testing.T) *env {
	t.Helper()
	ctx := context.Background()
	store, err := meta.Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	for _, d := range []meta.Database{
		{ID: "db1", TenantID: "t1", CreatedAt: time.Now()},
		{ID: "db2", TenantID: "t1", CreatedAt: time.Now()},
		{ID: "db3", TenantID: "t2", CreatedAt: time.Now()},
		{ID: "db4", CreatedAt: time.Now()},
	} {
		if err := store.CreateDatabase(ctx, d); err != nil {
			t.Fatal(err)
		}
	}
	priv, err := GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	e := &env{store: store, priv: priv, now: time.Now().Truncate(time.Second)}
	clock := func() time.Time { return e.now }
	e.iss = &Issuer{Key: priv, Store: store, Now: clock}
	e.ver = &Verifier{Key: priv.Public().(ed25519.PublicKey), Store: store, Now: clock}
	return e
}

func db(id, tenant string) meta.Database { return meta.Database{ID: id, TenantID: tenant} }

func TestIssueAuthorizeRWAndRO(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	for access, wantRO := range map[string]bool{"rw": false, "ro": true} {
		tok, jti, err := e.iss.Issue(ctx, Claims{DatabaseID: "db1", Access: access}, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		if jti == "" {
			t.Fatal("empty jti")
		}
		ro, err := e.ver.Authorize(ctx, tok, db("db1", "t1"))
		if err != nil {
			t.Fatalf("%s: %v", access, err)
		}
		if ro != wantRO {
			t.Fatalf("%s: readOnly=%v", access, ro)
		}
		row, err := e.store.GetToken(ctx, jti)
		if err != nil || row.DatabaseID != "db1" || row.Access != access || row.ExpiresAt == nil {
			t.Fatalf("stored row: %+v %v", row, err)
		}
	}
}

func TestNoExpiry(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	tok, jti, err := e.iss.Issue(ctx, Claims{DatabaseID: "db1", Access: "rw"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	row, _ := e.store.GetToken(ctx, jti)
	if row.ExpiresAt != nil {
		t.Fatal("expected no expiry in row")
	}
	e.now = e.now.Add(10 * 365 * 24 * time.Hour)
	if _, err := e.ver.Authorize(ctx, tok, db("db1", "t1")); err != nil {
		t.Fatal(err)
	}
}

func TestTenantToken(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	tok, _, err := e.iss.Issue(ctx, Claims{TenantID: "t1", Access: "rw"}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"db1", "db2"} {
		if _, err := e.ver.Authorize(ctx, tok, db(id, "t1")); err != nil {
			t.Fatalf("%s: %v", id, err)
		}
	}
	if _, err := e.ver.Authorize(ctx, tok, db("db3", "t2")); !errors.Is(err, ErrForbidden) {
		t.Fatalf("other tenant: %v", err)
	}
	if _, err := e.ver.Authorize(ctx, tok, db("db4", "")); !errors.Is(err, ErrForbidden) {
		t.Fatalf("no tenant: %v", err)
	}
}

func TestVerifyAndAllows(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	dbTok, _, err := e.iss.Issue(ctx, Claims{DatabaseID: "db1", Access: "ro"}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	g, err := e.ver.Verify(ctx, dbTok)
	if err != nil {
		t.Fatal(err)
	}
	if !g.ReadOnly || g.DatabaseID != "db1" || g.TenantID != "" {
		t.Fatalf("grant %+v", g)
	}
	if !g.Allows(db("db1", "t1")) || g.Allows(db("db2", "t1")) {
		t.Fatal("db token must allow its database only")
	}
	tenTok, _, err := e.iss.Issue(ctx, Claims{TenantID: "t1", Access: "rw"}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	g, err = e.ver.Verify(ctx, tenTok)
	if err != nil {
		t.Fatal(err)
	}
	if g.ReadOnly || g.TenantID != "t1" {
		t.Fatalf("grant %+v", g)
	}
	if !g.Allows(db("db1", "t1")) || !g.Allows(db("db2", "t1")) || g.Allows(db("db3", "t2")) || g.Allows(db("db4", "")) {
		t.Fatal("tenant token must allow its tenant's databases only")
	}
	if _, err := e.ver.Verify(ctx, "garbage"); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("bad token: %v", err)
	}
}

func TestDBTokenForbiddenOnOtherDB(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	tok, _, _ := e.iss.Issue(ctx, Claims{DatabaseID: "db1", Access: "rw"}, time.Hour)
	if _, err := e.ver.Authorize(ctx, tok, db("db2", "t1")); !errors.Is(err, ErrForbidden) {
		t.Fatalf("got %v", err)
	}
}

func TestExpired(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	tok, _, _ := e.iss.Issue(ctx, Claims{DatabaseID: "db1", Access: "rw"}, time.Minute)
	e.now = e.now.Add(2 * time.Minute)
	if _, err := e.ver.Authorize(ctx, tok, db("db1", "t1")); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("got %v", err)
	}
}

func TestExpiredPerStoredRow(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	// Token without exp claim but row has an expiry in the past.
	jti := "row-expired"
	past := e.now.Add(-time.Minute)
	if err := e.store.CreateToken(ctx, meta.Token{JTI: jti, DatabaseID: "db1", Access: "rw", CreatedAt: e.now.Add(-time.Hour), ExpiresAt: &past}); err != nil {
		t.Fatal(err)
	}
	tok := sign(t, e.priv, jwt.SigningMethodEdDSA, Claims{DatabaseID: "db1", Access: "rw", RegisteredClaims: jwt.RegisteredClaims{ID: jti}})
	if _, err := e.ver.Authorize(ctx, tok, db("db1", "t1")); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("got %v", err)
	}
}

func TestRevoked(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	tok, jti, _ := e.iss.Issue(ctx, Claims{DatabaseID: "db1", Access: "rw"}, time.Hour)
	if err := e.store.RevokeToken(ctx, jti, e.now); err != nil {
		t.Fatal(err)
	}
	if _, err := e.ver.Authorize(ctx, tok, db("db1", "t1")); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("got %v", err)
	}
}

func sign(t *testing.T, key any, m jwt.SigningMethod, c Claims) string {
	t.Helper()
	s, err := jwt.NewWithClaims(m, c).SignedString(key)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestUnknownJTI(t *testing.T) {
	e := newEnv(t)
	tok := sign(t, e.priv, jwt.SigningMethodEdDSA, Claims{DatabaseID: "db1", Access: "rw", RegisteredClaims: jwt.RegisteredClaims{ID: "nope"}})
	if _, err := e.ver.Authorize(context.Background(), tok, db("db1", "t1")); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("got %v", err)
	}
}

func TestOtherKey(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	other, _ := GenerateKey()
	iss := &Issuer{Key: other, Store: e.store, Now: e.iss.Now}
	tok, _, err := iss.Issue(ctx, Claims{DatabaseID: "db1", Access: "rw"}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.ver.Authorize(ctx, tok, db("db1", "t1")); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("got %v", err)
	}
}

func TestAlgNoneAndHS256(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	_, jti, _ := e.iss.Issue(ctx, Claims{DatabaseID: "db1", Access: "rw"}, time.Hour)
	c := Claims{DatabaseID: "db1", Access: "rw", RegisteredClaims: jwt.RegisteredClaims{ID: jti}}
	none := sign(t, jwt.UnsafeAllowNoneSignatureType, jwt.SigningMethodNone, c)
	hs := sign(t, []byte(e.priv.Public().(ed25519.PublicKey)), jwt.SigningMethodHS256, c)
	for name, tok := range map[string]string{"none": none, "hs256": hs, "garbage": "x.y.z", "empty": ""} {
		if _, err := e.ver.Authorize(ctx, tok, db("db1", "t1")); !errors.Is(err, ErrUnauthenticated) {
			t.Fatalf("%s: got %v", name, err)
		}
	}
}

func TestStoredRowMismatch(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	// Row says ro on db1; claims say rw on db1.
	if err := e.store.CreateToken(ctx, meta.Token{JTI: "m1", DatabaseID: "db1", Access: "ro", CreatedAt: e.now}); err != nil {
		t.Fatal(err)
	}
	tok := sign(t, e.priv, jwt.SigningMethodEdDSA, Claims{DatabaseID: "db1", Access: "rw", RegisteredClaims: jwt.RegisteredClaims{ID: "m1"}})
	if _, err := e.ver.Authorize(ctx, tok, db("db1", "t1")); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("got %v", err)
	}
}

func TestInvalidClaimShapes(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	bad := []Claims{
		{Access: "rw"},
		{DatabaseID: "db1", TenantID: "t1", Access: "rw"},
		{DatabaseID: "db1", Access: "admin"},
		{DatabaseID: "db1"},
	}
	for _, c := range bad {
		if _, _, err := e.iss.Issue(ctx, c, time.Hour); err == nil || errors.Is(err, ErrForbidden) || errors.Is(err, ErrUnauthenticated) {
			t.Fatalf("Issue(%+v): %v", c, err)
		}
		c.ID = "shape"
		tok := sign(t, e.priv, jwt.SigningMethodEdDSA, c)
		if _, err := e.ver.Authorize(ctx, tok, db("db1", "t1")); !errors.Is(err, ErrUnauthenticated) {
			t.Fatalf("Authorize(%+v): %v", c, err)
		}
	}
}

func TestErrorDoesNotLeakToken(t *testing.T) {
	e := newEnv(t)
	tok, _, _ := e.iss.Issue(context.Background(), Claims{DatabaseID: "db1", Access: "rw"}, time.Minute)
	e.now = e.now.Add(time.Hour)
	_, err := e.ver.Authorize(context.Background(), tok, db("db1", "t1"))
	if err == nil || strings.Contains(err.Error(), tok) {
		t.Fatalf("err=%v", err)
	}
}

func TestStoreErrorIsNotUnauthenticated(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	tok, _, _ := e.iss.Issue(ctx, Claims{DatabaseID: "db1", Access: "rw"}, time.Hour)
	e.store.Close()
	_, err := e.ver.Authorize(ctx, tok, db("db1", "t1"))
	if err == nil || errors.Is(err, ErrUnauthenticated) || errors.Is(err, ErrForbidden) {
		t.Fatalf("got %v", err)
	}
}

func TestKeyRoundTrip(t *testing.T) {
	k, err := GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(t.TempDir(), "key.pem")
	if err := WritePrivateKey(p, k); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("mode %v", fi.Mode().Perm())
	}
	got, err := LoadPrivateKey(p)
	if err != nil {
		t.Fatal(err)
	}
	if !k.Equal(got) {
		t.Fatal("key mismatch")
	}
	if err := WritePrivateKey(p, k); err == nil {
		t.Fatal("expected error overwriting existing key")
	}
}

func TestLoadPrivateKeyRejects(t *testing.T) {
	dir := t.TempDir()
	if _, err := LoadPrivateKey(filepath.Join(dir, "missing")); err == nil {
		t.Fatal("missing file")
	}
	junk := filepath.Join(dir, "junk")
	os.WriteFile(junk, []byte("not pem"), 0o600)
	if _, err := LoadPrivateKey(junk); err == nil {
		t.Fatal("junk")
	}
	ec, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	der, _ := x509.MarshalPKCS8PrivateKey(ec)
	ecp := filepath.Join(dir, "ec.pem")
	os.WriteFile(ecp, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0o600)
	if _, err := LoadPrivateKey(ecp); err == nil {
		t.Fatal("ecdsa key accepted")
	}
}

func TestVerifierCachesClaims(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	var parses int
	parseHook = func() { parses++ }
	t.Cleanup(func() { parseHook = nil })
	tok, _, err := e.iss.Issue(ctx, Claims{DatabaseID: "db1", Access: "rw"}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := e.ver.Authorize(ctx, tok, db("db1", "t1")); err != nil {
			t.Fatal(err)
		}
	}
	if parses != 1 {
		t.Fatalf("parsed %d times, want 1", parses)
	}
}

func TestVerifierCacheHonoursExpiry(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	tok, _, err := e.iss.Issue(ctx, Claims{DatabaseID: "db1", Access: "rw"}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.ver.Authorize(ctx, tok, db("db1", "t1")); err != nil {
		t.Fatal(err)
	}
	e.now = e.now.Add(2 * time.Hour)
	if _, err := e.ver.Authorize(ctx, tok, db("db1", "t1")); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("got %v, want ErrUnauthenticated", err)
	}
}

func TestVerifierRevokedAfterCache(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	tok, jti, err := e.iss.Issue(ctx, Claims{DatabaseID: "db1", Access: "rw"}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.ver.Authorize(ctx, tok, db("db1", "t1")); err != nil {
		t.Fatal(err)
	}
	if err := e.store.RevokeToken(ctx, jti, e.now); err != nil {
		t.Fatal(err)
	}
	_, err = e.ver.Authorize(ctx, tok, db("db1", "t1"))
	if !errors.Is(err, ErrUnauthenticated) || !strings.Contains(err.Error(), "revoked") {
		t.Fatalf("got %v, want revoked", err)
	}
}

func TestVerifierDoesNotCacheFailures(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	var parses int
	parseHook = func() { parses++ }
	t.Cleanup(func() { parseHook = nil })
	tok, _, err := e.iss.Issue(ctx, Claims{DatabaseID: "db1", Access: "rw"}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	bad := tok[:len(tok)-2] + "AA"
	if bad == tok {
		bad = tok[:len(tok)-2] + "BB"
	}
	for range 2 {
		if _, err := e.ver.Authorize(ctx, bad, db("db1", "t1")); !errors.Is(err, ErrUnauthenticated) {
			t.Fatalf("got %v", err)
		}
	}
	if parses != 2 {
		t.Fatalf("parsed %d times, want 2", parses)
	}
}

func TestFailureReason(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	revoked, jti, _ := e.iss.Issue(ctx, Claims{DatabaseID: "db1", Access: "rw"}, time.Hour)
	if err := e.store.RevokeToken(ctx, jti, e.now); err != nil {
		t.Fatal(err)
	}
	expiring, _, _ := e.iss.Issue(ctx, Claims{DatabaseID: "db1", Access: "rw"}, time.Minute)
	cached, _, _ := e.iss.Issue(ctx, Claims{DatabaseID: "db1", Access: "rw"}, time.Minute)
	if _, err := e.ver.Verify(ctx, cached); err != nil {
		t.Fatal(err)
	}
	rowJTI := "row-expired"
	past := e.now.Add(-time.Minute)
	if err := e.store.CreateToken(ctx, meta.Token{JTI: rowJTI, DatabaseID: "db1", Access: "rw", CreatedAt: e.now.Add(-time.Hour), ExpiresAt: &past}); err != nil {
		t.Fatal(err)
	}
	rowExpired := sign(t, e.priv, jwt.SigningMethodEdDSA, Claims{DatabaseID: "db1", Access: "rw", RegisteredClaims: jwt.RegisteredClaims{ID: rowJTI}})
	e.now = e.now.Add(2 * time.Minute)
	for _, c := range []struct{ name, tok, want string }{
		{"revoked", revoked, "revoked"},
		{"expired", expiring, "expired"},
		{"expired after caching", cached, "expired"},
		{"expired per stored row", rowExpired, "expired"},
		{"garbage", "garbage", "invalid"},
	} {
		_, err := e.ver.Verify(ctx, c.tok)
		if !errors.Is(err, ErrUnauthenticated) {
			t.Fatalf("%s: got %v", c.name, err)
		}
		if got := FailureReason(err); got != c.want {
			t.Errorf("%s: FailureReason(%v) = %q, want %q", c.name, err, got, c.want)
		}
	}
}
