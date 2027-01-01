// Package httperr writes the JSON error bodies shared by the client and
// admin APIs.
package httperr

import (
	"encoding/json"
	"net/http"
)

// CodeNotOnNode is the error code of a request for a database this node
// does not own.
const CodeNotOnNode = "database_not_on_node"

// Write writes {"error": msg} with status.
func Write(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

// WriteCode writes {"error": msg, "code": code} with status.
func WriteCode(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, map[string]string{"error": msg, "code": code})
}

// NotOnNode answers a request for a database this node released: HTTP 421,
// so the router can look up the database's node and retry there.
func NotOnNode(w http.ResponseWriter) {
	WriteCode(w, http.StatusMisdirectedRequest, CodeNotOnNode, "database is not on this node")
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}
