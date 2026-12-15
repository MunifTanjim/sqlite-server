package metering

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
)

// webhookBackoff holds the waits before each retry; tests shorten it.
var webhookBackoff = []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}

type nopCloser struct{}

func (nopCloser) Close() error { return nil }

type writerSink struct {
	mu sync.Mutex
	w  io.Writer
}

// NewWriterSink writes one JSON object per line. Each Publish issues a single
// Write under a mutex so concurrent calls never interleave partial lines.
func NewWriterSink(w io.Writer) Sink { return &writerSink{w: w} }

func (s *writerSink) Publish(_ context.Context, recs []Record) error {
	if len(recs) == 0 {
		return nil
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for i := range recs {
		if err := enc.Encode(&recs[i]); err != nil {
			return err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.w.Write(buf.Bytes())
	return err
}

// NewFileSink appends JSON Lines to path, creating it with mode 0600.
func NewFileSink(path string) (Sink, io.Closer, error) {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, nil, err
	}
	return NewWriterSink(f), f, nil
}

type webhookSink struct {
	url, token string
	client     *http.Client
}

// NewWebhookSink POSTs a JSON array of records. It retries network errors and
// 5xx responses with webhookBackoff; 4xx responses are not retried.
func NewWebhookSink(url, token string, client *http.Client) Sink {
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	return &webhookSink{url: url, token: token, client: client}
}

func (s *webhookSink) Publish(ctx context.Context, recs []Record) error {
	body, err := json.Marshal(recs)
	if err != nil {
		return err
	}
	var lastErr error
	for attempt := 0; ; attempt++ {
		retry, err := s.post(ctx, body)
		if err == nil {
			return nil
		}
		if cerr := ctx.Err(); cerr != nil {
			return cerr
		}
		lastErr = err
		if !retry || attempt >= len(webhookBackoff) {
			return lastErr
		}
		t := time.NewTimer(webhookBackoff[attempt])
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
	}
}

// post makes one attempt and reports whether a failure is worth retrying.
func (s *webhookSink) post(ctx context.Context, body []byte) (retry bool, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(body))
	if err != nil {
		return false, err
	}
	req.Header.Set("Content-Type", "application/json")
	if s.token != "" {
		req.Header.Set("Authorization", "Bearer "+s.token)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return true, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return false, nil
	}
	return resp.StatusCode >= 500, fmt.Errorf("webhook: unexpected status %d", resp.StatusCode)
}

// ParseSink builds a sink from a --usage-sink value: "none", "stdout",
// "file:<path>" or "webhook:<url>". "none" returns a nil Sink and nil Closer.
func ParseSink(spec, token string) (Sink, io.Closer, error) {
	switch {
	case spec == "none":
		return nil, nil, nil
	case spec == "stdout":
		return NewWriterSink(os.Stdout), nopCloser{}, nil
	case strings.HasPrefix(spec, "file:"):
		path := strings.TrimPrefix(spec, "file:")
		if path == "" {
			return nil, nil, errors.New("usage sink: file path is empty")
		}
		return NewFileSink(path)
	case strings.HasPrefix(spec, "webhook:"):
		raw := strings.TrimPrefix(spec, "webhook:")
		u, err := url.Parse(raw)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return nil, nil, errors.New("usage sink: webhook url must be http or https")
		}
		return NewWebhookSink(raw, token, nil), nopCloser{}, nil
	}
	return nil, nil, fmt.Errorf("usage sink: unknown spec %q", spec)
}
