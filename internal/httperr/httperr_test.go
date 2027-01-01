package httperr

import (
	"net/http/httptest"
	"testing"
)

func TestNotOnNode(t *testing.T) {
	rec := httptest.NewRecorder()
	NotOnNode(rec)
	if rec.Code != 421 || rec.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("status %d, headers %v", rec.Code, rec.Header())
	}
	if got := rec.Body.String(); got != `{"code":"database_not_on_node","error":"database is not on this node"}`+"\n" {
		t.Fatalf("body %q", got)
	}
}

func TestWrite(t *testing.T) {
	rec := httptest.NewRecorder()
	Write(rec, 404, "not found")
	if rec.Code != 404 || rec.Body.String() != `{"error":"not found"}`+"\n" {
		t.Fatalf("%d %q", rec.Code, rec.Body)
	}
}
