// Package httperr writes the JSON error bodies shared by the client and
// admin APIs.
package httperr

import (
	"encoding/json"
	"net/http"
	"strconv"
)

// CodeNotOnNode is the error code of a request for a database this node
// does not own.
const CodeNotOnNode = "database_not_on_node"

// Write writes {"error": msg} with status.
func Write(w http.ResponseWriter, status int, msg string) {
	JSON(w, status, map[string]string{"error": msg})
}

// WriteCode writes {"error": msg, "code": code} with status.
func WriteCode(w http.ResponseWriter, status int, code, msg string) {
	JSON(w, status, map[string]string{"error": msg, "code": code})
}

// Unavailable writes {"error": msg} with HTTP 503 and a Retry-After of
// retryAfter seconds.
func Unavailable(w http.ResponseWriter, retryAfter int, msg string) {
	w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
	Write(w, http.StatusServiceUnavailable, msg)
}

// NotOnNode answers a request for a database this node released: HTTP 421,
// so the router can look up the database's node and retry there.
func NotOnNode(w http.ResponseWriter) {
	WriteCode(w, http.StatusMisdirectedRequest, CodeNotOnNode, "database is not on this node")
}

// JSON writes v as a JSON body with status.
func JSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}
