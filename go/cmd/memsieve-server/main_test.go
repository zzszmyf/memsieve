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

func startTestServer(t *testing.T, args []string, logs *syncBuffer) (string, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan string, 1)
	errCh := make(chan error, 1)
	go func() {
		errCh <- run(ctx, args, logs, func(addr string) { ready <- addr })
	}()
	addr := waitReady(t, ready, errCh)
	stop := func() {
		cancel()
		select {
		case err := <-errCh:
			if err != nil {
				t.Errorf("run returned error: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("server did not exit after cancellation")
		}
	}
	return "http://" + addr, stop
}

func postJSON(t *testing.T, url, body string) (int, []byte) {
	t.Helper()
	resp, err := http.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	return resp.StatusCode, out
}

func writeSnapshotFixture(t *testing.T) (dir, schemaPath, dataDir string) {
	t.Helper()
	dir = t.TempDir()
	schemaPath = filepath.Join(dir, "schema.json")
	if err := os.WriteFile(schemaPath, []byte(testSchema), 0o644); err != nil {
		t.Fatal(err)
	}
	dataDir = filepath.Join(dir, "data")
	if err := os.Mkdir(dataDir, 0o755); err != nil {
		t.Fatal(err)
	}
	ndjson := `{"id":1,"v":1}
{"id":2,"v":2}
{"id":3,"v":1}
`
	if err := os.WriteFile(filepath.Join(dataDir, "items.ndjson"), []byte(ndjson), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir, schemaPath, dataDir
}

func TestRunSnapshotSaveAndRestart(t *testing.T) {
	dir, schemaPath, dataDir := writeSnapshotFixture(t)
	snap := filepath.Join(dir, "items.msnap")
	queryReq := `{"table":"items","filters":[{"col":"v","op":"eq","value":2}],"format":"rows"}`

	var logs1 syncBuffer
	base1, stop1 := startTestServer(t, []string{
		"--addr", "127.0.0.1:0",
		"--schema-file", schemaPath,
		"--data-dir", dataDir,
		"--save-snapshot", snap,
	}, &logs1)
	status1, query1 := postJSON(t, base1+"/v1/query", queryReq)
	if status1 != 200 {
		t.Fatalf("query on NDJSON server: %d %s", status1, query1)
	}
	_, stats1 := getJSON(t, base1+"/v1/tables/items/stats")
	stop1()

	info, err := os.Stat(snap)
	if err != nil || info.Size() == 0 {
		t.Fatalf("snapshot not written: %v", err)
	}
	if logs := logs1.String(); !strings.Contains(logs, `"msg":"saved binary snapshot"`) {
		t.Fatalf("missing save log: %s", logs)
	}

	var logs2 syncBuffer
	base2, stop2 := startTestServer(t, []string{
		"--addr", "127.0.0.1:0",
		"--snapshot", snap,
	}, &logs2)
	defer stop2()
	status2, query2 := postJSON(t, base2+"/v1/query", queryReq)
	if status2 != 200 {
		t.Fatalf("query on snapshot server: %d %s", status2, query2)
	}
	if string(query2) != string(query1) {
		t.Fatalf("query results differ:\n snapshot: %s\n ndjson:   %s", query2, query1)
	}
	_, stats2 := getJSON(t, base2+"/v1/tables/items/stats")
	for _, field := range []string{"rows", "generation", "tables", "table_live_rows"} {
		if !jsonEqual(stats1[field], stats2[field]) {
			t.Fatalf("stats field %s differs: ndjson=%v snapshot=%v", field, stats1[field], stats2[field])
		}
	}
	if logs := logs2.String(); !strings.Contains(logs, `"msg":"loaded binary snapshot"`) {
		t.Fatalf("missing load log: %s", logs)
	}

	// The restored server accepts writes.
	batchReq := `{"ops":[{"op":"upsert","row":{"id":4,"v":2}}]}`
	if status, body := postJSON(t, base2+"/v1/tables/items/rows", batchReq); status != 200 {
		t.Fatalf("batch on snapshot server: %d %s", status, body)
	}
	status3, query3 := postJSON(t, base2+"/v1/query", queryReq)
	if status3 != 200 {
		t.Fatalf("query after batch: %d %s", status3, query3)
	}
	var resp struct {
		IDs []uint32 `json:"ids"`
	}
	if err := json.Unmarshal(query3, &resp); err != nil {
		t.Fatalf("decode query: %v", err)
	}
	if len(resp.IDs) != 2 {
		t.Fatalf("expected rows 1 and 3 after upsert, got %v", resp.IDs)
	}
}

func jsonEqual(a, b any) bool {
	ab, err1 := json.Marshal(a)
	bb, err2 := json.Marshal(b)
	return err1 == nil && err2 == nil && string(ab) == string(bb)
}

func TestRunSnapshotSaveOnly(t *testing.T) {
	dir, schemaPath, dataDir := writeSnapshotFixture(t)
	snap := filepath.Join(dir, "only.msnap")
	var logs syncBuffer
	if err := run(context.Background(), []string{
		"--schema-file", schemaPath,
		"--data-dir", dataDir,
		"--save-snapshot", snap,
		"--save-snapshot-only",
	}, &logs, nil); err != nil {
		t.Fatalf("run save-snapshot-only: %v", err)
	}
	if info, err := os.Stat(snap); err != nil || info.Size() == 0 {
		t.Fatalf("snapshot missing: %v", err)
	}
	if !strings.Contains(logs.String(), "save-snapshot-only") {
		t.Fatalf("missing exit log: %s", logs.String())
	}
	// The file written by save-snapshot-only loads into a new server.
	var logs2 syncBuffer
	base, stop := startTestServer(t, []string{"--addr", "127.0.0.1:0", "--snapshot", snap}, &logs2)
	defer stop()
	status, stats := getJSON(t, base+"/v1/tables/items/stats")
	if status != 200 || stats["rows"].(float64) != 3 {
		t.Fatalf("stats from save-only snapshot: %d %v", status, stats)
	}
}

func TestRunSnapshotStartupErrors(t *testing.T) {
	dir := t.TempDir()
	var logs syncBuffer
	missing := filepath.Join(dir, "missing.msnap")
	if err := run(context.Background(), []string{"--addr", "127.0.0.1:0", "--snapshot", missing}, &logs, nil); err == nil {
		t.Fatal("expected error for missing snapshot")
	} else if !strings.Contains(err.Error(), "snapshot") {
		t.Fatalf("unexpected error: %v", err)
	}
	corrupt := filepath.Join(dir, "corrupt.msnap")
	if err := os.WriteFile(corrupt, []byte("not a snapshot"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := run(context.Background(), []string{"--addr", "127.0.0.1:0", "--snapshot", corrupt}, &logs, nil); err == nil {
		t.Fatal("expected error for corrupt snapshot")
	} else if !strings.Contains(err.Error(), "snapshot") || !strings.Contains(err.Error(), "magic") {
		t.Fatalf("unexpected corrupt error: %v", err)
	}
	// Schema/data flags conflict with --snapshot.
	schemaPath := filepath.Join(dir, "schema.json")
	if err := os.WriteFile(schemaPath, []byte(testSchema), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := run(context.Background(), []string{"--snapshot", corrupt, "--schema-file", schemaPath}, &logs, nil); err == nil {
		t.Fatal("expected conflict error")
	}
	if err := run(context.Background(), []string{"--snapshot", corrupt, "--data-dir", dir}, &logs, nil); err == nil {
		t.Fatal("expected conflict error for data-dir")
	}
	if err := run(context.Background(), []string{"--save-snapshot-only"}, &logs, nil); err == nil {
		t.Fatal("expected error for save-snapshot-only without save-snapshot")
	}
}

func TestParseConfigSnapshotFlagsAndEnv(t *testing.T) {
	t.Setenv("MEMSIERVE_SNAPSHOT", "/env/snap.msnap")
	t.Setenv("MEMSIERVE_SAVE_SNAPSHOT", "/env/out.msnap")
	t.Setenv("MEMSIERVE_SAVE_SNAPSHOT_ONLY", "true")
	var stderr bytes.Buffer
	cfg, err := parseConfig(nil, &stderr)
	if err != nil {
		t.Fatalf("parseConfig env: %v", err)
	}
	if cfg.snapshot != "/env/snap.msnap" || cfg.saveSnapshot != "/env/out.msnap" || !cfg.saveSnapshotOnly {
		t.Fatalf("unexpected snapshot config: %+v", cfg)
	}
	cfg, err = parseConfig([]string{
		"--snapshot", "/flag/snap.msnap",
		"--save-snapshot", "/flag/out.msnap",
		"--save-snapshot-only=false",
	}, &stderr)
	if err != nil {
		t.Fatalf("parseConfig flags: %v", err)
	}
	if cfg.snapshot != "/flag/snap.msnap" || cfg.saveSnapshot != "/flag/out.msnap" || cfg.saveSnapshotOnly {
		t.Fatalf("flags should override env: %+v", cfg)
	}
	t.Setenv("MEMSIERVE_SAVE_SNAPSHOT_ONLY", "notabool")
	if _, err := parseConfig(nil, &stderr); err == nil {
		t.Fatal("expected error for invalid env bool")
	}
}
