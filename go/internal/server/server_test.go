package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zzszmyf/memsieve/internal/msffi"
)

const itemsSchema = `{
  "name": "items",
  "columns": [
    {"name": "id", "type": "u64"},
    {"name": "campaign_id", "type": "u32"},
    {"name": "status", "type": "u32"},
    {"name": "bid", "type": "u64"},
    {"name": "tag", "type": "tag32"}
  ],
  "primary_key": ["id"],
  "cluster_keys": [
    {"hash_columns": ["campaign_id"], "cluster_columns": ["bid"], "reversed": false}
  ],
  "bitmap_columns": ["status", "tag"]
}`

const campaignsSchema = `{
  "name": "campaigns",
  "columns": [
    {"name": "id", "type": "u32"},
    {"name": "active", "type": "bool"},
    {"name": "name", "type": "tag32"}
  ],
  "primary_key": ["id"],
  "bitmap_columns": ["active"]
}`

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
}

func newEngine(t *testing.T) *msffi.Engine {
	t.Helper()
	eng, err := msffi.New("")
	if err != nil {
		t.Fatalf("msffi.New: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close() })
	return eng
}

func newTestServer(t *testing.T, mod func(*Config)) (*Server, *httptest.Server, *msffi.Engine) {
	t.Helper()
	cfg := DefaultConfig()
	cfg.Logger = discardLogger()
	if mod != nil {
		mod(&cfg)
	}
	eng := newEngine(t)
	srv := New(cfg, eng)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return srv, ts, eng
}

func doReq(t *testing.T, method, url, body string, headers map[string]string) (int, http.Header, []byte) {
	t.Helper()
	var rdr io.Reader
	if body != "" {
		rdr = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, url, rdr)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return resp.StatusCode, resp.Header, data
}

func decodeJSON(t *testing.T, data []byte, v any) {
	t.Helper()
	if err := json.Unmarshal(data, v); err != nil {
		t.Fatalf("invalid JSON %q: %v", string(data), err)
	}
}

func errorCode(t *testing.T, data []byte) string {
	t.Helper()
	var env errorEnvelope
	decodeJSON(t, data, &env)
	return env.Error.Code
}

func TestIntegrationFlow(t *testing.T) {
	_, ts, eng := newTestServer(t, nil)

	// Create tables via the admin endpoint.
	status, _, body := doReq(t, "POST", ts.URL+"/v1/tables", itemsSchema, nil)
	if status != http.StatusCreated {
		t.Fatalf("create items: %d %s", status, body)
	}
	var created map[string]any
	decodeJSON(t, body, &created)
	if created["table"] != "items" || created["generation"].(float64) != 1 {
		t.Fatalf("unexpected create response: %s", body)
	}
	status, _, body = doReq(t, "POST", ts.URL+"/v1/tables", campaignsSchema, nil)
	if status != http.StatusCreated {
		t.Fatalf("create campaigns: %d %s", status, body)
	}

	// Load NDJSON lines via the data-dir preload helper.
	dataDir := t.TempDir()
	itemsNDJSON := strings.Join([]string{
		`{"id":1,"campaign_id":10,"status":1,"bid":100,"tag":"sports"}`,
		`{"id":2,"campaign_id":10,"status":2,"bid":200,"tag":"news"}`,
		`{"id":3,"campaign_id":20,"status":2,"bid":300,"tag":"sports"}`,
	}, "\n") + "\n"
	if err := os.WriteFile(filepath.Join(dataDir, "items.ndjson"), []byte(itemsNDJSON), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dataDir, "campaigns.ndjson"),
		[]byte(`{"id":10,"active":true,"name":"camp-10"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	counts, err := PreloadDataDir(eng, dataDir)
	if err != nil {
		t.Fatalf("PreloadDataDir: %v", err)
	}
	if counts["items"] != 3 || counts["campaigns"] != 1 {
		t.Fatalf("preload counts = %v", counts)
	}

	// Apply a batch: upsert one row (reusing an interned tag) and delete one.
	batch := `{"ops":[
		{"op":"upsert","row":{"id":4,"campaign_id":10,"status":2,"bid":400,"tag":"sports"}},
		{"op":"delete","key":1}
	]}`
	status, _, body = doReq(t, "POST", ts.URL+"/v1/tables/items/rows", batch, nil)
	if status != http.StatusOK {
		t.Fatalf("apply batch: %d %s", status, body)
	}
	var applied map[string]any
	decodeJSON(t, body, &applied)
	if applied["applied"].(float64) != 2 || applied["generation"].(float64) != 5 {
		t.Fatalf("unexpected batch response: %s", body)
	}

	// ids fast path.
	status, _, body = doReq(t, "POST", ts.URL+"/v1/query",
		`{"table":"items","filters":[{"col":"status","op":"eq","value":2}]}`, nil)
	if status != http.StatusOK {
		t.Fatalf("query ids: %d %s", status, body)
	}
	var idsResp map[string]any
	decodeJSON(t, body, &idsResp)
	if fmt.Sprint(idsResp["ids"]) != "[1 2 3]" {
		t.Fatalf("unexpected ids: %s", body)
	}
	if _, hasRows := idsResp["rows"]; hasRows {
		t.Fatalf("ids response should not include rows: %s", body)
	}
	if _, hasExplain := idsResp["explain"]; hasExplain {
		t.Fatalf("response should not include explain: %s", body)
	}

	// rows format (objects keyed by select) + explain passthrough.
	query := `{
		"table":"items",
		"filters":[{"col":"campaign_id","op":"eq","value":10}],
		"select":["items.id","items.bid","items.tag"],
		"limit":10,
		"explain":true,
		"format":"rows"
	}`
	status, _, body = doReq(t, "POST", ts.URL+"/v1/query", query, nil)
	if status != http.StatusOK {
		t.Fatalf("query rows: %d %s", status, body)
	}
	var rowsResp struct {
		IDs     []uint32                     `json:"ids"`
		Rows    []map[string]json.RawMessage `json:"rows"`
		Explain json.RawMessage              `json:"explain"`
	}
	decodeJSON(t, body, &rowsResp)
	if len(rowsResp.IDs) != 2 || len(rowsResp.Rows) != 2 {
		t.Fatalf("unexpected rows response: %s", body)
	}
	if string(rowsResp.Rows[0]["items.bid"]) != "200" || string(rowsResp.Rows[0]["items.tag"]) != `"news"` {
		t.Fatalf("unexpected first row: %s", rowsResp.Rows[0])
	}
	if string(rowsResp.Rows[1]["items.bid"]) != "400" {
		t.Fatalf("unexpected second row: %s", rowsResp.Rows[1])
	}
	if len(rowsResp.Explain) == 0 || string(rowsResp.Explain) == "null" {
		t.Fatalf("expected explain object: %s", body)
	}

	// arrays format: values in select order.
	status, _, body = doReq(t, "POST", ts.URL+"/v1/query", `{
		"table":"items",
		"filters":[{"col":"status","op":"eq","value":2}],
		"select":["items.id","items.bid"],
		"format":"arrays"
	}`, nil)
	if status != http.StatusOK {
		t.Fatalf("query arrays: %d %s", status, body)
	}
	var arrResp struct {
		IDs  []uint32            `json:"ids"`
		Rows [][]json.RawMessage `json:"rows"`
	}
	decodeJSON(t, body, &arrResp)
	if len(arrResp.Rows) != 3 || string(arrResp.Rows[0][0]) != "2" || string(arrResp.Rows[0][1]) != "200" {
		t.Fatalf("unexpected arrays response: %s", body)
	}
	if string(arrResp.Rows[1][0]) != "3" || string(arrResp.Rows[1][1]) != "300" {
		t.Fatalf("unexpected second arrays row: %s", body)
	}
	if string(arrResp.Rows[2][0]) != "4" || string(arrResp.Rows[2][1]) != "400" {
		t.Fatalf("unexpected second arrays row: %s", body)
	}

	// join query (left join with remote columns).
	status, _, body = doReq(t, "POST", ts.URL+"/v1/query", `{
		"table":"items",
		"join":{"table":"campaigns","on":{"items.campaign_id":"campaigns.id"},"kind":"left"},
		"select":["items.id","campaigns.name"],
		"limit":10,
		"format":"rows"
	}`, nil)
	if status != http.StatusOK {
		t.Fatalf("join query: %d %s", status, body)
	}
	var joinResp struct {
		Rows []map[string]json.RawMessage `json:"rows"`
	}
	decodeJSON(t, body, &joinResp)
	if len(joinResp.Rows) != 3 {
		t.Fatalf("unexpected join rows: %s", body)
	}
	if string(joinResp.Rows[1]["campaigns.name"]) != "null" {
		t.Fatalf("expected null unmatched remote column: %s", body)
	}

	// table stats: rows, generation, indexes.
	status, _, body = doReq(t, "GET", ts.URL+"/v1/tables/items/stats", "", nil)
	if status != http.StatusOK {
		t.Fatalf("stats: %d %s", status, body)
	}
	var stats tableStatsResponse
	decodeJSON(t, body, &stats)
	if stats.Table != "items" || stats.Rows != 3 || stats.Generation != 5 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	if stats.Indexes == nil || len(stats.Indexes.Primary) != 1 || stats.Indexes.Primary[0] != "id" {
		t.Fatalf("missing indexes metadata: %s", body)
	}
	if len(stats.Indexes.Cluster) != 1 || stats.Indexes.Cluster[0].HashColumns[0] != "campaign_id" {
		t.Fatalf("missing cluster index metadata: %s", body)
	}
	if len(stats.Indexes.Bitmap) != 2 {
		t.Fatalf("missing bitmap index metadata: %s", body)
	}

	// healthz.
	status, _, body = doReq(t, "GET", ts.URL+"/healthz", "", nil)
	if status != http.StatusOK || !strings.Contains(string(body), `"status":"ok"`) {
		t.Fatalf("healthz: %d %s", status, body)
	}

	// pprof index.
	status, _, _ = doReq(t, "GET", ts.URL+"/debug/pprof/", "", nil)
	if status != http.StatusOK {
		t.Fatalf("pprof: %d", status)
	}

	// 404 / 405 JSON envelopes.
	status, _, body = doReq(t, "GET", ts.URL+"/nope", "", nil)
	if status != http.StatusNotFound || errorCode(t, body) != "not_found" {
		t.Fatalf("404 envelope: %d %s", status, body)
	}
	status, _, body = doReq(t, "GET", ts.URL+"/v1/query", "", nil)
	if status != http.StatusMethodNotAllowed || errorCode(t, body) != "method_not_allowed" {
		t.Fatalf("405 envelope: %d %s", status, body)
	}

	// metrics endpoint exposes all required metrics and labels.
	status, _, body = doReq(t, "GET", ts.URL+"/metrics", "", nil)
	if status != http.StatusOK {
		t.Fatalf("metrics: %d %s", status, body)
	}
	metricsText := string(body)
	for _, want := range []string{
		"memsieve_http_requests_total",
		`memsieve_http_requests_total{route="/v1/query",status="200"}`,
		"memsieve_http_request_duration_seconds",
		"memsieve_query_rows_returned",
		"memsieve_batch_rows_applied_total 2",
		"memsieve_engine_generation",
		"memsieve_engine_live_snapshots",
	} {
		if !strings.Contains(metricsText, want) {
			t.Fatalf("metrics output missing %q:\n%s", want, metricsText)
		}
	}
}

func TestValidationErrors(t *testing.T) {
	srv, ts, _ := newTestServer(t, func(c *Config) { c.MaxLimit = 10 })
	if _, e := srv.AddTableSchema([]byte(itemsSchema)); e != nil {
		t.Fatalf("AddTableSchema: %v", e)
	}

	cases := []struct {
		name   string
		method string
		path   string
		body   string
		status int
		code   string
	}{
		{"invalid json", "POST", "/v1/query", "{", 400, "invalid_json"},
		{"empty body", "POST", "/v1/query", "", 400, "invalid_json"},
		{"unknown field", "POST", "/v1/query", `{"table":"items","bogus":1}`, 400, "invalid_json"},
		{"invalid table name", "POST", "/v1/query", `{"table":"bad table"}`, 400, "invalid_table"},
		{"limit over cap", "POST", "/v1/query", `{"table":"items","limit":11}`, 400, "limit_exceeded"},
		{"negative limit", "POST", "/v1/query", `{"table":"items","limit":-1}`, 400, "invalid_limit"},
		{"negative offset", "POST", "/v1/query", `{"table":"items","offset":-1}`, 400, "invalid_query"},
		{"bad op", "POST", "/v1/query", `{"table":"items","filters":[{"col":"status","op":"gt","value":1}]}`, 400, "invalid_filter"},
		{"bad filter col", "POST", "/v1/query", `{"table":"items","filters":[{"col":"bad col","op":"eq","value":1}]}`, 400, "invalid_filter"},
		{"missing value", "POST", "/v1/query", `{"table":"items","filters":[{"col":"status","op":"eq"}]}`, 400, "invalid_filter"},
		{"null eq value", "POST", "/v1/query", `{"table":"items","filters":[{"col":"status","op":"eq","value":null}]}`, 400, "invalid_filter"},
		{"in not array", "POST", "/v1/query", `{"table":"items","filters":[{"col":"status","op":"in","value":1}]}`, 400, "invalid_filter"},
		{"range wrong shape", "POST", "/v1/query", `{"table":"items","filters":[{"col":"bid","op":"range","value":[1]}]}`, 400, "invalid_filter"},
		{"bad format", "POST", "/v1/query", `{"table":"items","format":"xml"}`, 400, "invalid_format"},
		{"arrays without select", "POST", "/v1/query", `{"table":"items","format":"arrays"}`, 400, "invalid_format"},
		{"unknown table", "POST", "/v1/query", `{"table":"missing"}`, 404, "table_not_found"},
		{"unknown column query", "POST", "/v1/query", `{"table":"items","filters":[{"col":"nope","op":"eq","value":1}]}`, 400, "query_error"},
		{"bad join kind", "POST", "/v1/query", `{"table":"items","join":{"table":"items","on":{"items.id":"items.id"},"kind":"outer"}}`, 400, "invalid_query"},
		{"bad select", "POST", "/v1/query", `{"table":"items","select":["a.b.c"]}`, 400, "invalid_query"},
		{"batch bad op", "POST", "/v1/tables/items/rows", `{"ops":[{"op":"merge"}]}`, 400, "invalid_batch"},
		{"batch missing ops", "POST", "/v1/tables/items/rows", `{}`, 400, "invalid_batch"},
		{"batch upsert missing row", "POST", "/v1/tables/items/rows", `{"ops":[{"op":"upsert"}]}`, 400, "invalid_batch"},
		{"batch delete missing key", "POST", "/v1/tables/items/rows", `{"ops":[{"op":"delete"}]}`, 400, "invalid_batch"},
		{"batch unknown table", "POST", "/v1/tables/missing/rows", `{"ops":[]}`, 404, "table_not_found"},
		{"batch engine error", "POST", "/v1/tables/items/rows", `{"ops":[{"op":"upsert","row":{"id":1}}]}`, 400, "batch_error"},
		{"stats unknown table", "GET", "/v1/tables/missing/stats", "", 404, "table_not_found"},
		{"stats bad table", "GET", "/v1/tables/bad%20name/stats", "", 400, "invalid_table"},
		{"schema invalid", "POST", "/v1/tables", `{"name":"t","columns":[{"name":"id","type":"u64"}]}`, 400, "schema_error"},
		{"schema bad name", "POST", "/v1/tables", `{"name":"bad name","columns":[{"name":"id","type":"u64"}],"primary_key":["id"]}`, 400, "invalid_table"},
		{"schema duplicate", "POST", "/v1/tables", itemsSchema, 409, "table_exists"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			status, _, body := doReq(t, tc.method, ts.URL+tc.path, tc.body, nil)
			if status != tc.status {
				t.Fatalf("status = %d, want %d: %s", status, tc.status, body)
			}
			if code := errorCode(t, body); code != tc.code {
				t.Fatalf("code = %q, want %q: %s", code, tc.code, body)
			}
		})
	}
}

func TestGracefulShutdownDrainsInFlight(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	cfg := DefaultConfig()
	cfg.Logger = discardLogger()
	cfg.BeforeQuery = func(ctx context.Context) {
		once.Do(func() {
			close(started)
			<-release
		})
	}
	eng := newEngine(t)
	srv := New(cfg, eng)
	if _, e := srv.AddTableSchema([]byte(itemsSchema)); e != nil {
		t.Fatalf("schema: %v", e)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	httpSrv := &http.Server{Handler: srv.Handler()}
	serveErr := make(chan error, 1)
	go func() { serveErr <- httpSrv.Serve(ln) }()
	base := "http://" + ln.Addr().String()

	type result struct {
		status int
		body   []byte
	}
	reqDone := make(chan result, 1)
	go func() {
		status, _, body := doReq(t, "POST", base+"/v1/query", `{"table":"items","limit":5}`, nil)
		reqDone <- result{status, body}
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight query did not start")
	}

	shutDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		shutDone <- httpSrv.Shutdown(ctx)
	}()
	// Give Shutdown a moment to begin draining; it must wait for the query.
	select {
	case err := <-shutDone:
		t.Fatalf("Shutdown returned early (%v) while request was in flight", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	res := <-reqDone
	if res.status != http.StatusOK {
		t.Fatalf("in-flight request failed: %d %s", res.status, res.body)
	}
	select {
	case err := <-shutDone:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Shutdown did not complete")
	}
	if err := <-serveErr; err != http.ErrServerClosed {
		t.Fatalf("Serve returned %v, want ErrServerClosed", err)
	}
	// New connections are refused after shutdown.
	if _, err := net.DialTimeout("tcp", ln.Addr().String(), 100*time.Millisecond); err == nil {
		t.Fatal("listener still accepting connections after shutdown")
	}
}

func TestStartupHelpers(t *testing.T) {
	dir := t.TempDir()
	schemaSingle := filepath.Join(dir, "schema.json")
	if err := os.WriteFile(schemaSingle, []byte(itemsSchema), 0o644); err != nil {
		t.Fatal(err)
	}
	schemaArray := filepath.Join(dir, "schemas.json")
	if err := os.WriteFile(schemaArray, []byte("["+itemsSchema+","+campaignsSchema+"]"), 0o644); err != nil {
		t.Fatal(err)
	}
	names, err := LoadSchemaFile(New(DefaultConfig(), newEngine(t)), schemaSingle)
	if err != nil || len(names) != 1 || names[0] != "items" {
		t.Fatalf("LoadSchemaFile single: %v %v", names, err)
	}
	names, err = LoadSchemaFile(New(DefaultConfig(), newEngine(t)), schemaArray)
	if err != nil || len(names) != 2 || names[0] != "items" || names[1] != "campaigns" {
		t.Fatalf("LoadSchemaFile array: %v %v", names, err)
	}

	eng := newEngine(t)
	srv := New(DefaultConfig(), eng)
	if _, e := srv.AddTableSchema([]byte(itemsSchema)); e != nil {
		t.Fatal(e)
	}
	dataDir := filepath.Join(dir, "data")
	if err := os.Mkdir(dataDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dataDir, "items.ndjson"),
		[]byte("{\"id\":1,\"campaign_id\":1,\"status\":1,\"bid\":10,\"tag\":\"sports\"}\n"+
			"{\"id\":2,\"campaign_id\":1,\"status\":2,\"bid\":20,\"tag\":\"news\"}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	counts, err := PreloadDataDir(eng, dataDir)
	if err != nil {
		t.Fatalf("PreloadDataDir: %v", err)
	}
	if counts["items"] != 2 {
		t.Fatalf("counts = %v", counts)
	}
	// Missing table for data file is an error.
	if err := os.WriteFile(filepath.Join(dataDir, "missing.ndjson"), []byte("{}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := PreloadDataDir(eng, dataDir); err == nil {
		t.Fatal("expected error for data file without table")
	}
}
