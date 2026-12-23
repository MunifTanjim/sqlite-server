// Package auth issues and verifies Ed25519 JWT access tokens.
package auth

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/MunifTanjim/sqlite-server/internal/lru"
	"github.com/MunifTanjim/sqlite-server/internal/meta"
	"github.com/golang-jwt/jwt/v5"
)

var (
	// ErrUnauthenticated means the token is missing, malformed, expired, revoked or untrusted (HTTP 401).
	ErrUnauthenticated = errors.New("unauthenticated")
	// ErrForbidden means the token is valid but not allowed for the database. The
	// server answers it as an unknown database (HTTP 404).
	ErrForbidden = errors.New("forbidden")
)

const (
	accessRW = "rw"
	accessRO = "ro"
)

// Claims are the JWT claims. Exactly one of DatabaseID/TenantID must be set.
type Claims struct {
	DatabaseID string `json:"db,omitempty"`
	TenantID   string `json:"tid,omitempty"`
	Access     string `json:"a"`
	jwt.RegisteredClaims
}

func (c Claims) validate() error {
	if (c.DatabaseID == "") == (c.TenantID == "") {
		return errors.New("exactly one of database id and tenant id must be set")
	}
	if c.Access != accessRW && c.Access != accessRO {
		return fmt.Errorf("invalid access %q", c.Access)
	}
	return nil
}

func now(f func() time.Time) time.Time {
	if f == nil {
		return time.Now()
	}
	return f()
}

type Issuer struct {
	Key   ed25519.PrivateKey
	Store *meta.Store
	Now   func() time.Time
}

// Issue signs a token for c and records it in the store. ttl 0 means no expiry.
// The issuer owns jti, iat and exp; values in c.RegisteredClaims for those are ignored.
func (i *Issuer) Issue(ctx context.Context, c Claims, ttl time.Duration) (string, string, error) {
	if err := c.validate(); err != nil {
		return "", "", fmt.Errorf("auth: invalid claims: %w", err)
	}
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", "", fmt.Errorf("auth: generate jti: %w", err)
	}
	jti := base64.RawURLEncoding.EncodeToString(raw[:])
	iat := now(i.Now).Truncate(time.Second)

	c.ID = jti
	c.IssuedAt = jwt.NewNumericDate(iat)
	c.ExpiresAt = nil
	rec := meta.Token{
		JTI:        jti,
		DatabaseID: c.DatabaseID,
		TenantID:   c.TenantID,
		Access:     c.Access,
		CreatedAt:  iat,
	}
	if ttl > 0 {
		exp := iat.Add(ttl)
		c.ExpiresAt = jwt.NewNumericDate(exp)
		rec.ExpiresAt = &exp
	}
	tok, err := jwt.NewWithClaims(jwt.SigningMethodEdDSA, c).SignedString(i.Key)
	if err != nil {
		return "", "", fmt.Errorf("auth: sign token: %w", err)
	}
	if err := i.Store.CreateToken(ctx, rec); err != nil {
		return "", "", fmt.Errorf("auth: record token: %w", err)
	}
	return tok, jti, nil
}

const claimsCacheSize = 10000

// parseHook, if set, runs before each signature verification. Tests use it to count parses.
var parseHook func()

type Verifier struct {
	Key   ed25519.PublicKey
	Store *meta.Store
	Now   func() time.Time

	once  sync.Once
	cache *lru.Cache[[32]byte, Claims]
}

func unauth(reason string) error { return fmt.Errorf("%w: %s", ErrUnauthenticated, reason) }

var (
	errExpired = errors.New("token expired")
	errRevoked = errors.New("token revoked")
)

func unauthErr(err error) error { return fmt.Errorf("%w: %w", ErrUnauthenticated, err) }

// FailureReason classifies an ErrUnauthenticated error from Verify as
// "expired", "revoked" or "invalid".
func FailureReason(err error) string {
	switch {
	case errors.Is(err, errExpired):
		return "expired"
	case errors.Is(err, errRevoked):
		return "revoked"
	}
	return "invalid"
}

// claimsError is the error for a token whose claims fail validation.
func claimsError(err error) error {
	if errors.Is(err, jwt.ErrTokenExpired) {
		return unauthErr(errExpired)
	}
	return unauth("invalid token")
}

// Grant is what a verified token allows. Allows checks it against a database.
type Grant struct {
	DatabaseID string
	TenantID   string
	ReadOnly   bool
}

// Allows reports whether the grant covers db. A tenant grant never covers a
// database with no tenant.
func (g Grant) Allows(db meta.Database) bool {
	if g.DatabaseID != "" {
		return g.DatabaseID == db.ID
	}
	return db.TenantID != "" && g.TenantID == db.TenantID
}

// Authorize verifies token and checks it grants access to db. It returns
// whether access is read-only. Store failures are returned wrapped, not as
// ErrUnauthenticated.
func (v *Verifier) Authorize(ctx context.Context, token string, db meta.Database) (bool, error) {
	g, err := v.Verify(ctx, token)
	if err != nil {
		return false, err
	}
	if !g.Allows(db) {
		return false, fmt.Errorf("%w: token not valid for this database", ErrForbidden)
	}
	return g.ReadOnly, nil
}

// Verify checks the token's signature, claims and store record, without
// reference to any database. Store failures are returned wrapped, not as
// ErrUnauthenticated.
func (v *Verifier) Verify(ctx context.Context, token string) (Grant, error) {
	v.once.Do(func() { v.cache = lru.New[[32]byte, Claims](claimsCacheSize) })
	key := sha256.Sum256([]byte(token))
	c, ok := v.cache.Get(key)
	if ok {
		if err := jwt.NewValidator(jwt.WithTimeFunc(func() time.Time { return now(v.Now) })).Validate(&c); err != nil {
			return Grant{}, claimsError(err)
		}
	} else {
		if parseHook != nil {
			parseHook()
		}
		if _, err := jwt.ParseWithClaims(token, &c, func(*jwt.Token) (any, error) { return v.Key, nil },
			jwt.WithValidMethods([]string{"EdDSA"}),
			jwt.WithTimeFunc(func() time.Time { return now(v.Now) }),
		); err != nil {
			return Grant{}, claimsError(err)
		}
		if c.validate() != nil || c.ID == "" {
			return Grant{}, unauth("invalid claims")
		}
		v.cache.Add(key, c)
	}
	rec, err := v.Store.GetToken(ctx, c.ID)
	if errors.Is(err, meta.ErrNotFound) {
		return Grant{}, unauth("unknown token")
	}
	if err != nil {
		return Grant{}, fmt.Errorf("auth: look up token: %w", err)
	}
	if rec.RevokedAt != nil {
		return Grant{}, unauthErr(errRevoked)
	}
	if rec.ExpiresAt != nil && !now(v.Now).Before(*rec.ExpiresAt) {
		return Grant{}, unauthErr(errExpired)
	}
	if rec.DatabaseID != c.DatabaseID || rec.TenantID != c.TenantID || rec.Access != c.Access {
		return Grant{}, unauth("token does not match record")
	}
	return Grant{DatabaseID: c.DatabaseID, TenantID: c.TenantID, ReadOnly: c.Access == accessRO}, nil
}
