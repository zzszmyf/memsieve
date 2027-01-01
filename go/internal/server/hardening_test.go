package server

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zzszmyf/memsieve/internal/msffi"
)

func TestBodySizeLimit(t *testing.T) {
	_, ts, _ := newTestServer(t, func(c *Config) { c.MaxBodyBytes = 64 })
	big := `{"table":"items","filters":[{"col":"status","op":"eq","value":1}],"limit":1,"explain":true}`
	if len(big) <= 64 {
		t.Fatal("test body not large enough")
	}
	status, _, body := doReq(t, "POST", ts.URL+"/v1/query", big, nil)
	if status != http.StatusRequestEntityTooLarge || errorCode(t, body) != "body_too_large" {
		t.Fatalf("query oversized body: %d %s", status, body)
	}
	status, _, body = doReq(t, "POST", ts.URL+"/v1/tables/items/rows", big, nil)
	if status != http.StatusRequestEntityTooLarge || errorCode(t, body) != "body_too_large" {
		t.Fatalf("batch oversized body: %d %s", status, body)
	}
}

func TestLoadShedding429(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	_, ts, _ := newTestServer(t, func(c *Config) {
		c.MaxConcurrentQueries = 1
		c.QueryTimeout = 5 * time.Second
		c.BeforeQuery = func(ctx context.Context) {
			if calls.Add(1) == 1 {
				close(started)
				<-release
			}
		}
	})

	type result struct {
		status int
		body   []byte
	}
	first := make(chan result, 1)
	go func() {
		status, _, body := doReq(t, "POST", ts.URL+"/v1/query", `{"table":"items"}`, nil)
		first <- result{status, body}
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("first query did not reach worker")
	}
	// Second concurrent query is rejected with 429 load shedding.
	status, hdr, body := doReq(t, "POST", ts.URL+"/v1/query", `{"table":"items"}`, nil)
	if status != http.StatusTooManyRequests || errorCode(t, body) != "load_shedding" {
		t.Fatalf("expected 429 load shedding, got %d %s", status, body)
	}
	if hdr.Get("Retry-After") == "" {
		t.Fatal("missing Retry-After header on 429")
	}
	close(release)
	res := <-first
	// The table does not exist yet, so the released query returns 404.
	if res.status != http.StatusNotFound {
		t.Fatalf("first query status = %d %s", res.status, res.body)
	}
	// Semaphore is free again.
	status, _, body = doReq(t, "POST", ts.URL+"/v1/query", `{"table":"items"}`, nil)
	if status != http.StatusNotFound || errorCode(t, body) != "table_not_found" {
		t.Fatalf("after release: %d %s", status, body)
	}
}

func TestQueryTimeout504(t *testing.T) {
	release := make(chan struct{})
	var calls atomic.Int32
	_, ts, _ := newTestServer(t, func(c *Config) {
		c.MaxConcurrentQueries = 1
		c.QueryTimeout = 30 * time.Millisecond
		c.BeforeQuery = func(ctx context.Context) {
			if calls.Add(1) == 1 {
				<-release
			}
		}
	})
	start := time.Now()
	status, _, body := doReq(t, "POST", ts.URL+"/v1/query", `{"table":"items"}`, nil)
	elapsed := time.Since(start)
	if status != http.StatusGatewayTimeout || errorCode(t, body) != "timeout" {
		t.Fatalf("expected 504 timeout, got %d %s", status, body)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("timeout took too long: %v", elapsed)
	}
	// Let the uncancellable worker finish and release the semaphore.
	close(release)
	deadline := time.Now().Add(2 * time.Second)
	for {
		status, _, body = doReq(t, "POST", ts.URL+"/v1/query", `{"table":"items"}`, nil)
		if status != http.StatusTooManyRequests && status != http.StatusGatewayTimeout {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("semaphore not released after timeout: %d %s", status, body)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if status != http.StatusNotFound || errorCode(t, body) != "table_not_found" {
		t.Fatalf("post-timeout query: %d %s", status, body)
	}
}

type fakeEngine struct {
	query func(*msffi.QueryRequest) (*msffi.QueryResponse, error)
}

func (f fakeEngine) CreateTable(string) error              { return nil }
func (f fakeEngine) LoadNDJSON(string, string) error       { return nil }
func (f fakeEngine) ApplyBatch(string, *msffi.Batch) error { return nil }
func (f fakeEngine) QueryJSON([]byte) (*msffi.QueryResponse, error) {
	return &msffi.QueryResponse{}, nil
}
func (f fakeEngine) Stats() (*msffi.TableStats, error) {
	return &msffi.TableStats{TableLiveRows: map[string]int{}}, nil
}
func (f fakeEngine) Query(req *msffi.QueryRequest) (*msffi.QueryResponse, error) {
	if f.query != nil {
		return f.query(req)
	}
	return &msffi.QueryResponse{}, nil
}

func TestPanicRecoveryMiddleware(t *testing.T) {
	srv := New(DefaultConfig(), fakeEngine{})
	h := srv.recoverMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic("boom")
	}))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/boom", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
	var env errorEnvelope
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("not JSON: %q", rec.Body.String())
	}
	if env.Error.Code != "internal_error" {
		t.Fatalf("code = %q", env.Error.Code)
	}
}

func TestQueryWorkerPanicReturns500(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Logger = discardLogger()
	eng := fakeEngine{query: func(*msffi.QueryRequest) (*msffi.QueryResponse, error) {
		panic("engine exploded")
	}}
	srv := New(cfg, eng)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	// CreateTable is a no-op on the fake, but query validation passes.
	status, _, body := doReq(t, "POST", ts.URL+"/v1/query", `{"table":"items"}`, nil)
	if status != http.StatusInternalServerError || errorCode(t, body) != "internal_error" {
		t.Fatalf("expected 500 internal_error, got %d %s", status, body)
	}
	// Server still answers after the recovered panic.
	status, _, _ = doReq(t, "GET", ts.URL+"/healthz", "", nil)
	if status != http.StatusOK {
		t.Fatalf("healthz after panic: %d", status)
	}
}

func TestGzipMiddleware(t *testing.T) {
	_, ts, _ := newTestServer(t, nil)
	req, _ := http.NewRequest("GET", ts.URL+"/healthz", nil)
	req.Header.Set("Accept-Encoding", "gzip")
	// Disable the transport's automatic decompression to inspect the wire.
	client := &http.Client{Transport: &http.Transport{DisableCompression: true}}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	defer resp.Body.Close()
	if resp.Header.Get("Content-Encoding") != "gzip" {
		t.Fatalf("Content-Encoding = %q", resp.Header.Get("Content-Encoding"))
	}
	gz, err := gzip.NewReader(resp.Body)
	if err != nil {
		t.Fatalf("gzip reader: %v", err)
	}
	plain, err := io.ReadAll(gz)
	if err != nil {
		t.Fatalf("read gzip: %v", err)
	}
	if !strings.Contains(string(plain), `"status":"ok"`) {
		t.Fatalf("unexpected body: %s", plain)
	}

	// Without Accept-Encoding no compression.
	status, hdr, body := doReq(t, "GET", ts.URL+"/healthz", "", nil)
	if status != 200 || hdr.Get("Content-Encoding") != "" || !strings.Contains(string(body), `"status":"ok"`) {
		t.Fatalf("plain response: %d %q %s", status, hdr.Get("Content-Encoding"), body)
	}
}

func TestGzipDisabled(t *testing.T) {
	_, ts, _ := newTestServer(t, func(c *Config) { c.Gzip = false })
	client := &http.Client{Transport: &http.Transport{DisableCompression: true}}
	req, _ := http.NewRequest("GET", ts.URL+"/healthz", nil)
	req.Header.Set("Accept-Encoding", "gzip")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	defer resp.Body.Close()
	if resp.Header.Get("Content-Encoding") != "" {
		t.Fatalf("gzip should be disabled, got %q", resp.Header.Get("Content-Encoding"))
	}
}

func TestRequestIDAndAccessLog(t *testing.T) {
	var logBuf bytes.Buffer
	var mu sync.Mutex
	cfg := DefaultConfig()
	cfg.Logger = slog.New(slog.NewJSONHandler(&syncWriter{mu: &mu, w: &logBuf}, &slog.HandlerOptions{Level: slog.LevelDebug}))
	eng := newEngine(t)
	srv := New(cfg, eng)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	status, hdr, _ := doReq(t, "GET", ts.URL+"/healthz", "", map[string]string{"X-Request-ID": "req-123"})
	if status != 200 || hdr.Get("X-Request-ID") != "req-123" {
		t.Fatalf("request id echo: %d %q", status, hdr.Get("X-Request-ID"))
	}
	status, hdr, _ = doReq(t, "GET", ts.URL+"/healthz", "", nil)
	if status != 200 || len(hdr.Get("X-Request-ID")) < 16 {
		t.Fatalf("generated request id: %d %q", status, hdr.Get("X-Request-ID"))
	}
	mu.Lock()
	logs := logBuf.String()
	mu.Unlock()
	if !strings.Contains(logs, `"request_id":"req-123"`) || !strings.Contains(logs, `"route":"/healthz"`) {
		t.Fatalf("access log missing fields: %s", logs)
	}
}

type syncWriter struct {
	mu *sync.Mutex
	w  io.Writer
}

func (s *syncWriter) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.Write(p)
}
