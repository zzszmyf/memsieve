package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestSummarizeHistogramPercentiles(t *testing.T) {
	h := newHistogram()
	for i := 1; i <= 1000; i++ {
		if err := h.RecordValue(int64(i)); err != nil {
			t.Fatalf("record %d: %v", i, err)
		}
	}
	us, ms := summarizeHistogram(h)
	if us.Min < 1 || us.Min > 2 {
		t.Fatalf("min=%d", us.Min)
	}
	if us.Max < 999 || us.Max > 1000 {
		t.Fatalf("max=%d", us.Max)
	}
	if us.P50 < 490 || us.P50 > 510 {
		t.Fatalf("p50=%d want ~500", us.P50)
	}
	if us.P90 < 890 || us.P90 > 910 {
		t.Fatalf("p90=%d want ~900", us.P90)
	}
	if us.P99 < 980 || us.P99 > 1000 {
		t.Fatalf("p99=%d want ~990", us.P99)
	}
	if us.P999 < 990 || us.P999 > 1000 {
		t.Fatalf("p999=%d want ~999", us.P999)
	}
	if !(us.P50 <= us.P90 && us.P90 <= us.P99 && us.P99 <= us.P999) {
		t.Fatalf("percentiles not monotonic: %+v", us)
	}
	if got := ms.P50 * 1000; got < 490 || got > 520 {
		t.Fatalf("ms p50=%f does not match us p50=%d", ms.P50, us.P50)
	}
	if us.P50 != int64(h.ValueAtPercentile(50)) {
		t.Fatalf("p50 mismatch")
	}
}

func TestSummarizeEmptyHistogram(t *testing.T) {
	us, ms := summarizeHistogram(newHistogram())
	if us != (LatencyUs{}) || ms != (LatencyMs{}) {
		t.Fatalf("expected zero stats, got %+v %+v", us, ms)
	}
}

func TestRunLoadgenConcurrentSuccess(t *testing.T) {
	var hits atomic.Int64
	body := `{"ids":[1,2,3]}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("method = %s", r.Method)
		}
		if ct := r.Header.Get("Content-Type"); ct != "application/json" {
			t.Errorf("content-type = %q", ct)
		}
		if _, err := io.ReadAll(r.Body); err != nil {
			t.Errorf("read body: %v", err)
		}
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, body)
	}))
	defer srv.Close()

	cfg := Config{
		URL:         srv.URL,
		Query:       []byte(`{"table":"items","limit":3}`),
		Concurrency: 4,
		Requests:    40,
		Warmup:      4,
		Timeout:     2 * time.Second,
	}
	start := time.Now()
	sum, err := runLoadgen(context.Background(), cfg)
	if err != nil {
		t.Fatalf("runLoadgen: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 10*time.Second {
		t.Fatalf("took too long: %s", elapsed)
	}
	if sum.Requests != 40 {
		t.Fatalf("requests = %d, want 40", sum.Requests)
	}
	if sum.Errors != 0 || sum.ErrorRate != 0 {
		t.Fatalf("errors = %d rate=%f sample=%q", sum.Errors, sum.ErrorRate, sum.ErrorSample)
	}
	if got := hits.Load(); got != 44 {
		t.Fatalf("server hits = %d, want 40 measured + 4 warmup", got)
	}
	if sum.Concurrency != 4 || sum.Warmup != 4 || sum.URL != srv.URL {
		t.Fatalf("unexpected metadata: %+v", sum)
	}
	if sum.DurationMs <= 0 || sum.Throughput <= 0 {
		t.Fatalf("duration=%f throughput=%f", sum.DurationMs, sum.Throughput)
	}
	if sum.LatencyUs.P50 <= 0 || sum.LatencyUs.P99 <= 0 || sum.LatencyUs.P999 <= 0 {
		t.Fatalf("latency stats missing: %+v", sum.LatencyUs)
	}
	if !(sum.LatencyUs.Min <= sum.LatencyUs.P50 && sum.LatencyUs.P50 <= sum.LatencyUs.P99 &&
		sum.LatencyUs.P99 <= sum.LatencyUs.P999 && sum.LatencyUs.P999 <= sum.LatencyUs.Max) {
		t.Fatalf("latency order invalid: %+v", sum.LatencyUs)
	}

	// JSON summary contract.
	raw, err := json.Marshal(sum)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	for _, key := range []string{"url", "concurrency", "requests", "errors", "throughput_rps", "duration_ms", "latency_us", "latency_ms"} {
		if _, ok := decoded[key]; !ok {
			t.Fatalf("missing JSON key %q in %s", key, raw)
		}
	}
	lat := decoded["latency_us"].(map[string]any)
	for _, key := range []string{"p50_us", "p90_us", "p99_us", "p999_us"} {
		if _, ok := lat[key]; !ok {
			t.Fatalf("missing latency_us.%s in %s", key, raw)
		}
	}
}

func TestRunLoadgenCountsHTTPErrors(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1)%2 == 0 {
			http.Error(w, "boom", http.StatusInternalServerError)
			return
		}
		_, _ = io.WriteString(w, `{"ids":[]}`)
	}))
	defer srv.Close()

	cfg := Config{
		URL:         srv.URL,
		Query:       []byte(`{"table":"items"}`),
		Concurrency: 2,
		Requests:    10,
		Warmup:      0,
		Timeout:     2 * time.Second,
	}
	sum, err := runLoadgen(context.Background(), cfg)
	if err != nil {
		t.Fatalf("runLoadgen: %v", err)
	}
	if sum.Requests != 10 {
		t.Fatalf("requests = %d, want 10", sum.Requests)
	}
	if sum.Errors != 5 {
		t.Fatalf("errors = %d, want 5", sum.Errors)
	}
	if sum.ErrorRate != 0.5 {
		t.Fatalf("error rate = %f, want 0.5", sum.ErrorRate)
	}
	if !strings.Contains(sum.ErrorSample, "500") {
		t.Fatalf("error sample = %q", sum.ErrorSample)
	}
}

func TestRunLoadgenTimeoutIsError(t *testing.T) {
	done := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-done:
		}
	}))
	defer func() {
		close(done)
		srv.Close()
	}()
	cfg := Config{
		URL:         srv.URL,
		Query:       []byte(`{}`),
		Concurrency: 1,
		Requests:    1,
		Warmup:      0,
		Timeout:     50 * time.Millisecond,
	}
	sum, err := runLoadgen(context.Background(), cfg)
	if err != nil {
		t.Fatalf("runLoadgen: %v", err)
	}
	if sum.Requests != 1 || sum.Errors != 1 {
		t.Fatalf("requests=%d errors=%d, want 1/1", sum.Requests, sum.Errors)
	}
	if sum.ErrorSample == "" {
		t.Fatal("expected error sample")
	}
}

func TestRunLoadgenValidation(t *testing.T) {
	base := Config{URL: "http://127.0.0.1:1", Query: []byte(`{}`), Concurrency: 1, Requests: 1, Timeout: time.Second}
	cases := []struct {
		name string
		mut  func(*Config)
	}{
		{"empty url", func(c *Config) { c.URL = "" }},
		{"empty query", func(c *Config) { c.Query = nil }},
		{"zero concurrency", func(c *Config) { c.Concurrency = 0 }},
		{"zero requests", func(c *Config) { c.Requests = 0 }},
		{"negative warmup", func(c *Config) { c.Warmup = -1 }},
		{"zero timeout", func(c *Config) { c.Timeout = 0 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base
			tc.mut(&cfg)
			if _, err := runLoadgen(context.Background(), cfg); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}

func TestRunLoadgenContextCanceled(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"ids":[]}`)
	}))
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cfg := Config{URL: srv.URL, Query: []byte(`{}`), Concurrency: 2, Requests: 10, Warmup: 2, Timeout: time.Second}
	if _, err := runLoadgen(ctx, cfg); err == nil {
		t.Fatal("expected context error")
	}
}

func TestParseFlags(t *testing.T) {
	cfg, jsonOut, err := parseFlags([]string{"-url", "http://x/v1/query", "-c", "8", "-n", "50", "-warmup", "5", "-query", `{"table":"items"}`, "-json", "-timeout", "2s"}, io.Discard)
	if err != nil {
		t.Fatalf("parseFlags: %v", err)
	}
	if !jsonOut || cfg.URL != "http://x/v1/query" || cfg.Concurrency != 8 || cfg.Requests != 50 || cfg.Warmup != 5 || cfg.Timeout != 2*time.Second {
		t.Fatalf("unexpected config: %+v json=%v", cfg, jsonOut)
	}
	if string(cfg.Query) != `{"table":"items"}` {
		t.Fatalf("query = %q", cfg.Query)
	}

	if _, _, err := parseFlags([]string{}, io.Discard); err == nil {
		t.Fatal("expected missing query error")
	}
	if _, _, err := parseFlags([]string{"-query", "not json"}, io.Discard); err == nil {
		t.Fatal("expected invalid JSON error")
	}
	if _, _, err := parseFlags([]string{"-query", "{}", "extra"}, io.Discard); err == nil {
		t.Fatal("expected positional args error")
	}
}

func TestFormatSummary(t *testing.T) {
	s := Summary{
		URL: "http://x", Concurrency: 2, Requests: 3, Warmup: 1, Errors: 0,
		DurationMs: 10, Throughput: 300,
		LatencyUs: LatencyUs{P50: 1000, P90: 2000, P99: 3000, P999: 4000, Mean: 1500, Min: 500, Max: 5000},
		LatencyMs: LatencyMs{P50: 1, P90: 2, P99: 3, P999: 4, Mean: 1.5, Min: 0.5, Max: 5},
	}
	out := formatSummary(s)
	for _, want := range []string{"p50=1000", "p99=3000", "p999=4000", "p50=1.000", "p99=3.000"} {
		if !strings.Contains(out, want) {
			t.Fatalf("formatSummary missing %q:\n%s", want, out)
		}
	}
}
