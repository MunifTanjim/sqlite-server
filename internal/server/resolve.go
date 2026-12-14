package server

import (
	"net"
	"net/http"
	"path"
	"strings"

	"github.com/MunifTanjim/sqlite-server/internal/meta"
)

// ResolveDB extracts the database id and the remaining request path. With a
// base domain, Host "<id>.<baseDomain>" selects the database; otherwise the
// path must be /db/<id>/<rest>.
func ResolveDB(r *http.Request, baseDomain string) (id string, rest string, ok bool) {
	p := path.Clean("/" + r.URL.Path)
	// A fully qualified name may end with a dot; compare without it.
	baseDomain = strings.TrimSuffix(baseDomain, ".")
	if baseDomain != "" {
		host := strings.ToLower(r.Host)
		if h, _, err := net.SplitHostPort(host); err == nil {
			host = h
		}
		host = strings.TrimSuffix(host, ".")
		if label, found := strings.CutSuffix(host, "."+strings.ToLower(baseDomain)); found {
			if !meta.ValidID(label) {
				return "", "", false
			}
			return label, p, true
		}
	}
	tail, found := strings.CutPrefix(p, "/db/")
	if !found {
		return "", "", false
	}
	id, rest, _ = strings.Cut(tail, "/")
	if !meta.ValidID(id) {
		return "", "", false
	}
	return id, "/" + rest, true
}
