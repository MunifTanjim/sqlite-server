package meta

import (
	"crypto/rand"
	"encoding/base32"
	"regexp"
	"strings"
)

var idRe = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

var b32 = base32.StdEncoding.WithPadding(base32.NoPadding)

// ValidID reports whether id is a valid database ID (a DNS label).
func ValidID(id string) bool { return idRe.MatchString(id) }

// NewID returns a random 20-character lowercase base32 ID.
func NewID() string {
	b := make([]byte, 12)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return strings.ToLower(b32.EncodeToString(b))[:20]
}
