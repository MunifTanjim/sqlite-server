package server

import (
	"net/http/httptest"
	"testing"
)

func TestResolveDB(t *testing.T) {
	tests := []struct {
		name, base, host, path string
		id, rest               string
		ok                     bool
	}{
		{"subdomain with port", "db.example.com", "abc.db.example.com:443", "/v2/pipeline", "abc", "/v2/pipeline", true},
		{"uppercase host", "db.example.com", "ABC.db.example.com", "/v2", "abc", "/v2", true},
		{"nested subdomain", "db.example.com", "x.y.db.example.com", "/v2", "", "", false},
		{"path form", "", "localhost:8080", "/db/abc/v2/pipeline", "abc", "/v2/pipeline", true},
		{"path traversal", "", "localhost", "/db/../etc/v2/pipeline", "", "", false},
		{"no rest", "", "localhost", "/db/abc", "abc", "/", true},
		{"trailing slash", "", "localhost", "/db/abc/", "abc", "/", true},
		{"plain host falls back to path", "db.example.com", "other.example.com", "/db/abc/v3/cursor", "abc", "/v3/cursor", true},
		{"base host itself uses path", "db.example.com", "db.example.com", "/db/abc/v2", "abc", "/v2", true},
		{"invalid id", "", "localhost", "/db/-bad/v2", "", "", false},
		{"uppercase id in path", "", "localhost", "/db/ABC/v2", "", "", false},
		{"invalid label", "db.example.com", "-x.db.example.com", "/v2", "", "", false},
		{"no db prefix", "", "localhost", "/v2/pipeline", "", "", false},
		{"dbx prefix", "", "localhost", "/dbx/abc/v2", "", "", false},
		{"host trailing dot", "db.example.com", "abc.db.example.com.", "/v2", "abc", "/v2", true},
		{"host trailing dot with port", "db.example.com", "abc.db.example.com.:443", "/v2", "abc", "/v2", true},
		{"base trailing dot", "db.example.com.", "abc.db.example.com", "/v2", "abc", "/v2", true},
		{"both trailing dots", "db.example.com.", "abc.db.example.com.", "/v2", "abc", "/v2", true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest("GET", "http://x"+tc.path, nil)
			r.Host = tc.host
			id, rest, ok := ResolveDB(r, tc.base)
			if ok != tc.ok || id != tc.id || rest != tc.rest {
				t.Fatalf("got (%q, %q, %v), want (%q, %q, %v)", id, rest, ok, tc.id, tc.rest, tc.ok)
			}
		})
	}
}
