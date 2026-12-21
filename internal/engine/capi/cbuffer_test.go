package capi_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/MunifTanjim/sqlite-server/internal/engine"
	"github.com/MunifTanjim/sqlite-server/internal/engine/capi"
)

type rowSink struct{ row []engine.Value }

func (s *rowSink) Begin([]engine.Col) error { return nil }
func (s *rowSink) Row(r []engine.Value) error {
	s.row = append([]engine.Value(nil), r...)
	return nil
}

// growStack recurses depth frames before calling f, so f runs at a varying
// stack depth and the goroutine stack is grown (moved) on the way.
//
//go:noinline
func growStack(depth int, f func()) {
	var pad [16]byte
	if depth > 0 {
		pad[depth%16] = byte(depth)
		growStack(depth-1, f)
		_ = pad
		return
	}
	f()
}

// TestShortBuffersSurviveStackMoves checks that short SQL and parameter
// buffers stay valid for C while goroutine stacks move.
func TestShortBuffersSurviveStackMoves(t *testing.T) {
	eachProfile(t, func(t *testing.T, lib *capi.Lib) {
		db, err := capi.New(lib).Open(filepath.Join(t.TempDir(), "d.db"), engine.OpenOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		var failures, logged atomic.Int64
		report := func(format string, args ...any) {
			failures.Add(1)
			if logged.Add(1) <= 5 {
				t.Logf(format, args...)
			}
		}

		conns := make([]engine.Conn, 32)
		for w := range conns {
			c, err := db.Connect()
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			conns[w] = c
		}

		var wg sync.WaitGroup
		for w, c := range conns {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 3000; i++ {
					want := fmt.Sprintf("w%02dv%015d", w, i)
					done := make(chan struct{})
					go func() {
						defer close(done)
						growStack((i*7+w)%400, func() {
							s := &rowSink{}
							_, err := c.Execute(context.Background(), engine.Stmt{
								SQL:      "SELECT ?, ?",
								WantRows: true,
								Args: []engine.Value{
									{Kind: engine.KindText, Text: want},
									{Kind: engine.KindBlob, Blob: []byte(want)},
								},
							}, s)
							if err != nil {
								report("w=%d i=%d: %v", w, i, err)
								return
							}
							if len(s.row) != 2 || s.row[0].Text != want || string(s.row[1].Blob) != want {
								report("w=%d i=%d: got %+v want %q", w, i, s.row, want)
							}
						})
					}()
					<-done
				}
			}()
		}
		wg.Wait()
		if n := failures.Load(); n > 0 {
			t.Fatalf("%d of %d executions failed", n, 32*3000)
		}
	})
}

func TestBufferEdgeCases(t *testing.T) {
	eachProfile(t, func(t *testing.T, lib *capi.Lib) {
		db, err := capi.New(lib).Open(filepath.Join(t.TempDir(), "d.db"), engine.OpenOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		c, err := db.Connect()
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()

		run := func(sql string, args ...engine.Value) ([]engine.Value, error) {
			s := &rowSink{}
			_, err := c.Execute(context.Background(), engine.Stmt{SQL: sql, WantRows: true, Args: args}, s)
			return s.row, err
		}

		t.Run("empty text", func(t *testing.T) {
			row, err := run("SELECT typeof(?), ?", engine.Value{Kind: engine.KindText}, engine.Value{Kind: engine.KindText})
			if err != nil {
				t.Fatal(err)
			}
			if len(row) != 2 || row[0].Text != "text" || row[1].Kind != engine.KindText || row[1].Text != "" {
				t.Fatalf("got %+v", row)
			}
		})
		t.Run("empty blob", func(t *testing.T) {
			row, err := run("SELECT typeof(?), length(?)", engine.Value{Kind: engine.KindBlob, Blob: []byte{}}, engine.Value{Kind: engine.KindBlob, Blob: []byte{}})
			if err != nil {
				t.Fatal(err)
			}
			if len(row) != 2 || row[0].Text != "blob" || row[1].Int != 0 {
				t.Fatalf("got %+v", row)
			}
		})
		t.Run("many statements", func(t *testing.T) {
			_, err := run("SELECT 'é'; SELECT 2")
			var ee *engine.Error
			if !errors.As(err, &ee) || ee.Code != "SQL_MANY_STATEMENTS" {
				t.Fatalf("got %v", err)
			}
		})
		t.Run("trailing comment", func(t *testing.T) {
			row, err := run("SELECT 'é' -- ü")
			if err != nil {
				t.Fatal(err)
			}
			if len(row) != 1 || row[0].Text != "é" {
				t.Fatalf("got %+v", row)
			}
		})
	})
}
