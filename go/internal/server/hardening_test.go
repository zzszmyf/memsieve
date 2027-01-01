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
	"os"
	"path/filepath"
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

func (f fakeEngine) CreateTable(string) error        { return nil }
func (f fakeEngine) LoadNDJSON(string, string) error { return nil }
func (f fakeEngine) ApplyBatch(string, *msffi.Batch) error {
	return nil
}
func (f fakeEngine) ApplyBatchJSON(string, []byte) error { return nil }
func (f fakeEngine) Generation() (uint64, error)         { return 0, nil }
func (f fakeEngine) QueryJSON([]byte) (*msffi.QueryResponse, error) {
	return &msffi.QueryResponse{}, nil
}
func (f fakeEngine) QueryRawJSON(req []byte) ([]byte, error) {
	if f.query != nil {
		var q msffi.QueryRequest
		if err := json.Unmarshal(req, &q); err != nil {
			return nil, err
		}
		resp, err := f.query(&q)
		if err != nil {
			return nil, err
		}
		if resp == nil {
			return []byte(`{"ids":[]}`), nil
		}
		return json.Marshal(resp)
	}
	return []byte(`{"ids":[]}`), nil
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

type countingEngine struct {
	*msffi.Engine
	statsCalls atomic.Int64
}

func (c *countingEngine) Stats() (*msffi.TableStats, error) {
	c.statsCalls.Add(1)
	return c.Engine.Stats()
}

func TestBatchApplyAvoidsStatsAndCachesMetrics(t *testing.T) {
	eng, err := msffi.New("")
	if err != nil {
		t.Fatalf("msffi.New: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close() })
	ce := &countingEngine{Engine: eng}
	cfg := DefaultConfig()
	cfg.Logger = discardLogger()
	cfg.StatsCacheTTL = 100 * time.Millisecond
	srv := New(cfg, ce)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)

	// Schema creation must not need full Stats either.
	status, _, body := doReq(t, "POST", ts.URL+"/v1/tables", itemsSchema, nil)
	if status != http.StatusCreated || !strings.Contains(string(body), `"generation":1`) {
		t.Fatalf("create table: %d %s", status, body)
	}
	if got := ce.statsCalls.Load(); got != 0 {
		t.Fatalf("create table called Stats %d times, want 0", got)
	}

	// Preload one row directly (outside the HTTP layer).
	dataDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dataDir, "items.ndjson"),
		[]byte(`{"id":1,"campaign_id":1,"status":1,"bid":10,"tag":"sports"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := eng.LoadNDJSON("items", filepath.Join(dataDir, "items.ndjson")); err != nil {
		t.Fatalf("LoadNDJSON: %v", err)
	}

	batch := `{"ops":[{"op":"upsert","row":{"id":2,"campaign_id":1,"status":2,"bid":20,"tag":"sports"}}]}`
	status, _, body = doReq(t, "POST", ts.URL+"/v1/tables/items/rows", batch, nil)
	if status != http.StatusOK {
		t.Fatalf("batch apply: %d %s", status, body)
	}
	var applied map[string]any
	decodeJSON(t, body, &applied)
	if applied["applied"].(float64) != 1 || applied["generation"].(float64) != 3 {
		t.Fatalf("unexpected batch response: %s", body)
	}
	if got := ce.statsCalls.Load(); got != 0 {
		t.Fatalf("batch apply called Stats %d times, want 0", got)
	}

	// First /metrics scrape refreshes gauges through Stats once; a second
	// scrape within the TTL must reuse the cached snapshot.
	status, _, body = doReq(t, "GET", ts.URL+"/metrics", "", nil)
	if status != 200 {
		t.Fatalf("metrics: %d", status)
	}
	if got := ce.statsCalls.Load(); got != 1 {
		t.Fatalf("first /metrics scrape called Stats %d times, want 1", got)
	}
	metricsText := string(body)
	for _, want := range []string{
		"memsieve_engine_generation 3",
		"memsieve_engine_live_snapshots 1",
	} {
		if !strings.Contains(metricsText, want) {
			t.Fatalf("/metrics missing %q:\n%s", want, metricsText)
		}
	}
	status, _, _ = doReq(t, "GET", ts.URL+"/metrics", "", nil)
	if status != 200 {
		t.Fatalf("second metrics: %d", status)
	}
	if got := ce.statsCalls.Load(); got != 1 {
		t.Fatalf("second /metrics scrape within TTL called Stats %d times, want 1", got)
	}

	// After the TTL expires the collector refreshes again.
	time.Sleep(130 * time.Millisecond)
	status, _, _ = doReq(t, "GET", ts.URL+"/metrics", "", nil)
	if status != 200 {
		t.Fatalf("third metrics: %d", status)
	}
	if got := ce.statsCalls.Load(); got != 2 {
		t.Fatalf("/metrics after TTL called Stats %d times, want 2", got)
	}

	// The stats endpoint still returns fresh data and calls Stats.
	status, _, body = doReq(t, "GET", ts.URL+"/v1/tables/items/stats", "", nil)
	if status != 200 {
		t.Fatalf("stats: %d %s", status, body)
	}
	var stats tableStatsResponse
	decodeJSON(t, body, &stats)
	if stats.Rows != 2 || stats.Generation != 3 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	if got := ce.statsCalls.Load(); got != 3 {
		t.Fatalf("stats endpoint called Stats %d times, want 3", got)
	}
}

type rawFakeEngine struct {
	fakeEngine
	gotQuery   []byte
	rawResp    []byte
	gotBatch   []byte
	generation uint64
}

func (f *rawFakeEngine) QueryRawJSON(req []byte) ([]byte, error) {
	f.gotQuery = append([]byte(nil), req...)
	return f.rawResp, nil
}

func (f *rawFakeEngine) ApplyBatchJSON(_ string, body []byte) error {
	f.gotBatch = append([]byte(nil), body...)
	return nil
}

func (f *rawFakeEngine) Generation() (uint64, error) { return f.generation, nil }

func TestRawJSONPassthrough(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Logger = discardLogger()
	fake := &rawFakeEngine{
		rawResp:    []byte("{\"ids\":[1,2],\"rows\":[{\"items.id\":1}]}\n"),
		generation: 9,
	}
	srv := New(cfg, fake)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	queryBody := "{\n  \"table\": \"items\",\n  \"filters\": [{\"col\": \"id\", \"op\": \"eq\", \"value\": 1}],\n  \"limit\": 5\n}"
	status, _, body := doReq(t, "POST", ts.URL+"/v1/query", queryBody, nil)
	if status != http.StatusOK {
		t.Fatalf("query: %d %s", status, body)
	}
	if string(body) != string(fake.rawResp) {
		t.Fatalf("response was re-encoded:\n got: %q\nwant: %q", body, fake.rawResp)
	}
	if string(fake.gotQuery) != queryBody {
		t.Fatalf("raw request body not passed through:\n got: %q\nwant: %q", fake.gotQuery, queryBody)
	}

	// Validation/unknown-field rejection happens before the engine call.
	status, _, body = doReq(t, "POST", ts.URL+"/v1/query", `{"table":"items","bogus":1}`, nil)
	if status != http.StatusBadRequest || errorCode(t, body) != "invalid_json" {
		t.Fatalf("unknown field: %d %s", status, body)
	}
	if string(fake.gotQuery) != queryBody {
		t.Fatalf("engine was called for rejected request: %q", fake.gotQuery)
	}

	batchBody := "{ \"ops\" : [ {\"op\":\"delete\",\"key\":1} ] }\n"
	status, _, body = doReq(t, "POST", ts.URL+"/v1/tables/items/rows", batchBody, nil)
	if status != http.StatusOK {
		t.Fatalf("batch: %d %s", status, body)
	}
	if string(fake.gotBatch) != batchBody {
		t.Fatalf("raw batch body not passed through:\n got: %q\nwant: %q", fake.gotBatch, batchBody)
	}
	var applied map[string]any
	decodeJSON(t, body, &applied)
	if applied["generation"].(float64) != 9 || applied["applied"].(float64) != 1 {
		t.Fatalf("unexpected batch response: %s", body)
	}
}

func TestAccessLoggingLevels(t *testing.T) {
	var logBuf bytes.Buffer
	var mu sync.Mutex
	cfg := DefaultConfig()
	cfg.Logger = slog.New(slog.NewJSONHandler(&syncWriter{mu: &mu, w: &logBuf}, &slog.HandlerOptions{Level: slog.LevelInfo}))
	eng := newEngine(t)
	srv := New(cfg, eng)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	status, _, _ := doReq(t, "GET", ts.URL+"/v1/tables/items/stats", "", nil)
	if status != http.StatusNotFound {
		t.Fatalf("stats missing table: %d", status)
	}
	mu.Lock()
	logs := logBuf.String()
	mu.Unlock()
	if strings.Contains(logs, `"msg":"http request"`) {
		t.Fatalf("access log emitted at info without opt-in: %s", logs)
	}

	// Opt-in enables info-level access logs.
	logBuf.Reset()
	cfg2 := DefaultConfig()
	cfg2.AccessLog = true
	cfg2.Logger = slog.New(slog.NewJSONHandler(&syncWriter{mu: &mu, w: &logBuf}, &slog.HandlerOptions{Level: slog.LevelInfo}))
	srv2 := New(cfg2, eng)
	ts2 := httptest.NewServer(srv2.Handler())
	defer ts2.Close()
	status, _, _ = doReq(t, "GET", ts2.URL+"/v1/tables/items/stats", "", nil)
	if status != http.StatusNotFound {
		t.Fatalf("stats missing table 2: %d", status)
	}
	mu.Lock()
	logs = logBuf.String()
	mu.Unlock()
	if !strings.Contains(logs, `"msg":"http request"`) {
		t.Fatalf("opt-in access log missing: %s", logs)
	}
}
