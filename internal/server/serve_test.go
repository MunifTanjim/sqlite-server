package server

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestServeOnProvidedListeners(t *testing.T) {
	f := newFixture(t)
	f.createDB("abc")
	cl, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	al, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.s.Serve(ctx, cl, al) }()

	req, _ := http.NewRequest("POST", "http://"+cl.Addr().String()+"/db/abc/v3/pipeline", strings.NewReader(pipeline))
	req.Header.Set("Authorization", "Bearer "+f.token("abc"))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	resp, err = http.Get("http://" + al.Addr().String() + "/v1/databases")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 401 {
		t.Fatalf("admin status %d", resp.StatusCode)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return")
	}
}

func TestVersionProbeWithoutAuth(t *testing.T) {
	f := newFixture(t)
	get := func(path string) int {
		rec := httptest.NewRecorder()
		f.s.ClientHandler().ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
		return rec.Code
	}
	for _, p := range []string{"/db/unknown/v3", "/db/unknown/v2"} {
		if c := get(p); c != 200 {
			t.Fatalf("GET %s: status %d", p, c)
		}
	}
	if c := get("/db/unknown/v3-protobuf"); c != 401 {
		t.Fatalf("v3-protobuf: status %d", c)
	}
	f.createDB("abc")
	if rec := f.post("/db/abc/v3/pipeline", ""); rec.Code != 401 {
		t.Fatalf("pipeline without token: status %d", rec.Code)
	}
	for _, p := range []string{"/db/abc/v2", "/db/unknown/v2"} {
		rec := httptest.NewRecorder()
		f.s.ClientHandler().ServeHTTP(rec, httptest.NewRequest("POST", p, strings.NewReader("{}")))
		if rec.Code != 401 {
			t.Fatalf("POST %s without token: status %d", p, rec.Code)
		}
	}
	if c := get("/db/abc/v2/foo"); c != 401 {
		t.Fatalf("GET /v2/foo without token: status %d", c)
	}
}
