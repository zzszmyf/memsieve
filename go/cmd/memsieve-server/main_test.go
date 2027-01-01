package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

const testSchema = `{
  "name": "items",
  "columns": [
    {"name": "id", "type": "u64"},
    {"name": "v", "type": "u32"}
  ],
  "primary_key": ["id"],
  "bitmap_columns": ["v"]
}`

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func getJSON(t *testing.T, url string) (int, map[string]any) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(body, &m); err != nil {
		t.Fatalf("decode %q: %v", body, err)
	}
	return resp.StatusCode, m
}

func waitReady(t *testing.T, ready <-chan string, errCh <-chan error) string {
	t.Helper()
	select {
	case addr := <-ready:
		return addr
	case err := <-errCh:
		t.Fatalf("run exited early: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("server did not start")
	}
	return ""
}

func TestRunStartupPreloadAndGracefulShutdown(t *testing.T) {
	dir := t.TempDir()
	schemaPath := filepath.Join(dir, "schema.json")
	if err := os.WriteFile(schemaPath, []byte(testSchema), 0o644); err != nil {
		t.Fatal(err)
	}
	dataDir := filepath.Join(dir, "data")
	if err := os.Mkdir(dataDir, 0o755); err != nil {
		t.Fatal(err)
	}
	ndjson := `{"id":1,"v":1}
{"id":2,"v":2}
`
	if err := os.WriteFile(filepath.Join(dataDir, "items.ndjson"), []byte(ndjson), 0o644); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var logs syncBuffer
	ready := make(chan string, 1)
	errCh := make(chan error, 1)
	go func() {
		errCh <- run(ctx, []string{
			"--addr", "127.0.0.1:0",
			"--schema-file", schemaPath,
			"--data-dir", dataDir,
			"--log-level", "debug",
			"--max-limit", "5",
		}, &logs, func(addr string) { ready <- addr })
	}()
	addr := waitReady(t, ready, errCh)
	base := "http://" + addr

	status, body := getJSON(t, base+"/healthz")
	if status != 200 || body["status"] != "ok" {
		t.Fatalf("healthz: %d %v", status, body)
	}
	status, stats := getJSON(t, base+"/v1/tables/items/stats")
	if status != 200 {
		t.Fatalf("stats: %d %v", status, stats)
	}
	if stats["rows"].(float64) != 2 {
		t.Fatalf("rows = %v, want 2", stats["rows"])
	}
	// max-limit flag is applied: limit 6 exceeds cap 5.
	resp, err := http.Post(base+"/v1/query", "application/json",
		strings.NewReader(`{"table":"items","limit":6}`))
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	qbody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(qbody), "limit_exceeded") {
		t.Fatalf("limit cap: %d %s", resp.StatusCode, qbody)
	}

	// Cancel triggers graceful shutdown; run returns nil and the listener closes.
	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("run returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("run did not exit after context cancellation")
	}
	logText := logs.String()
	if !strings.Contains(logText, `"msg":"shutdown complete"`) {
		t.Fatalf("missing shutdown log: %s", logText)
	}
	if _, err := net.DialTimeout("tcp", addr, 100*time.Millisecond); err == nil {
		t.Fatal("server still listening after shutdown")
	}
}

func TestRunStartupErrors(t *testing.T) {
	var logs syncBuffer
	ctx := context.Background()
	if err := run(ctx, []string{"--addr", "127.0.0.1:0", "--unknown-flag"}, &logs, nil); err == nil {
		t.Fatal("expected error for unknown flag")
	}
	if err := run(ctx, []string{"--addr", "127.0.0.1:0", "--log-level", "loud"}, &logs, nil); err == nil {
		t.Fatal("expected error for invalid log level")
	}
	missing := filepath.Join(t.TempDir(), "nope.json")
	if err := run(ctx, []string{"--addr", "127.0.0.1:0", "--schema-file", missing}, &logs, nil); err == nil {
		t.Fatal("expected error for missing schema file")
	}
	// Data dir with a table that was never defined in schema-file.
	dataDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dataDir, "items.ndjson"), []byte(`{"id":1,"v":1}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := run(ctx, []string{"--addr", "127.0.0.1:0", "--data-dir", dataDir}, &logs, nil); err == nil {
		t.Fatal("expected error for preload without table")
	}
}

func TestParseConfigEnvAndFlags(t *testing.T) {
	t.Setenv("MEMSIERVE_ADDR", "127.0.0.1:9999")
	t.Setenv("MEMSIERVE_MAX_LIMIT", "7")
	t.Setenv("MEMSIERVE_QUERY_TIMEOUT", "250ms")
	t.Setenv("MEMSIERVE_GZIP", "false")
	t.Setenv("MEMSIERVE_LOG_LEVEL", "debug")
	var stderr bytes.Buffer
	cfg, err := parseConfig([]string{"--max-body-bytes", "1234"}, &stderr)
	if err != nil {
		t.Fatalf("parseConfig: %v", err)
	}
	if cfg.addr != "127.0.0.1:9999" || cfg.server.MaxLimit != 7 ||
		cfg.server.QueryTimeout != 250*time.Millisecond || cfg.server.Gzip ||
		cfg.server.MaxBodyBytes != 1234 || cfg.logLevel != "debug" {
		t.Fatalf("unexpected config: %+v", cfg)
	}
	if _, err := parseConfig([]string{"extra"}, &stderr); err == nil {
		t.Fatal("expected error for positional args")
	}
	t.Setenv("MEMSIERVE_ACCESS_LOG", "true")
	t.Setenv("MEMSIERVE_STATS_CACHE_TTL", "750ms")
	cfg, err = parseConfig(nil, &stderr)
	if err != nil {
		t.Fatalf("parseConfig access-log: %v", err)
	}
	if !cfg.server.AccessLog || cfg.server.StatsCacheTTL != 750*time.Millisecond {
		t.Fatalf("unexpected access-log config: %+v", cfg.server)
	}
	cfg, err = parseConfig([]string{"--access-log=false", "--stats-cache-ttl", "2s"}, &stderr)
	if err != nil {
		t.Fatalf("parseConfig flags: %v", err)
	}
	if cfg.server.AccessLog || cfg.server.StatsCacheTTL != 2*time.Second {
		t.Fatalf("flags should override env: %+v", cfg.server)
	}
	t.Setenv("MEMSIERVE_MAX_LIMIT", "notanumber")
	if _, err := parseConfig(nil, &stderr); err == nil {
		t.Fatal("expected error for invalid env int")
	}
}
