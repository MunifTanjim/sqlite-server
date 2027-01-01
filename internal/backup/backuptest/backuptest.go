// Package backuptest opens backup stores on real bucket drivers against
// local fake servers, for tests of how bucket errors are read.
package backuptest

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/MunifTanjim/sqlite-server/internal/backup"
)

// fakeServer answers every request with status and body.
func fakeServer(t testing.TB, status int, contentType, body string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if contentType != "" {
			w.Header().Set("Content-Type", contentType)
		}
		w.WriteHeader(status)
		if r.Method != http.MethodHead {
			_, _ = w.Write([]byte(body))
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// OpenGCS opens a gs:// store, on the real GCS driver, whose every request
// gets status and body. It sets STORAGE_EMULATOR_HOST for the test.
func OpenGCS(t testing.TB, status int, body string) backup.Store {
	t.Helper()
	srv := fakeServer(t, status, "application/json", body)
	t.Setenv("STORAGE_EMULATOR_HOST", strings.TrimPrefix(srv.URL, "http://"))
	st, err := backup.OpenStore(context.Background(), "gs://bucket?anonymous=true", 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	return st
}

// OpenS3 opens an s3:// store, on the real S3 driver, whose every request
// gets status and body.
func OpenS3(t testing.TB, status int, body string) backup.Store {
	t.Helper()
	srv := fakeServer(t, status, "application/xml", body)
	// The SDK logs every error response without a checksum otherwise.
	t.Setenv("AWS_RESPONSE_CHECKSUM_VALIDATION", "when_required")
	url := fmt.Sprintf("s3://bucket?endpoint=%s&use_path_style=true&anonymous=true&region=us-east-1&disable_https=true", srv.URL)
	st, err := backup.OpenStore(context.Background(), url, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	return st
}

// S3ErrorBody is an S3 error response with code.
func S3ErrorBody(code string) string {
	return `<?xml version="1.0" encoding="UTF-8"?><Error><Code>` + code + `</Code><Message>m</Message></Error>`
}

const gcsForbiddenBody = `{"error":{"code":403,"message":"caller does not have storage.objects.get access","errors":[{"reason":"forbidden"}]}}`

// BucketLevel returns openers of stores whose every request fails with an
// error the gocloud driver codes NotFound but that says nothing about the
// object: GCS 403, S3 NoSuchBucket, S3 301 (bucket in another region).
func BucketLevel() map[string]func(t testing.TB) backup.Store {
	return map[string]func(t testing.TB) backup.Store{
		"gcs 403": func(t testing.TB) backup.Store { return OpenGCS(t, http.StatusForbidden, gcsForbiddenBody) },
		"s3 NoSuchBucket": func(t testing.TB) backup.Store {
			return OpenS3(t, http.StatusNotFound, S3ErrorBody("NoSuchBucket"))
		},
		// The SDK at this version reports a bare 301 as api error
		// MovedPermanently (code Unknown); gocloud codes a 301 without an
		// API error NotFound. Either way it must not read as absent.
		"s3 301": func(t testing.TB) backup.Store { return OpenS3(t, http.StatusMovedPermanently, "") },
		"s3 301 with body": func(t testing.TB) backup.Store {
			return OpenS3(t, http.StatusMovedPermanently, S3ErrorBody("PermanentRedirect"))
		},
	}
}
