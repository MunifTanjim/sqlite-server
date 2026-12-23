package metrics

import (
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func scrape(t *testing.T, m *Metrics) string {
	t.Helper()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	b, _ := io.ReadAll(rec.Body)
	return string(b)
}

func TestObserveRequest(t *testing.T) {
	m := New()
	m.ObserveRequest("pipeline", 200, 20*time.Millisecond)
	m.ObserveRequest("pipeline", 200, 30*time.Millisecond)
	m.ObserveRequest("health", 503, time.Millisecond)
	body := scrape(t, m)
	for _, want := range []string{
		`sqlite_server_http_requests_total{class="pipeline",code="200"} 2`,
		`sqlite_server_http_requests_total{class="health",code="503"} 1`,
		`sqlite_server_http_request_duration_seconds_bucket{class="pipeline",le="0.025"} 1`,
		`sqlite_server_http_request_duration_seconds_bucket{class="pipeline",le="60"} 2`,
		`sqlite_server_http_request_duration_seconds_count{class="pipeline"} 2`,
		"go_goroutines",
		"process_open_fds",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q in:\n%s", want, body)
		}
	}
}

func TestRegistriesAreIndependent(t *testing.T) {
	a, b := New(), New()
	a.ObserveRequest("other", 404, time.Millisecond)
	if strings.Contains(scrape(t, b), `class="other"`) {
		t.Fatal("registry shared between instances")
	}
}
