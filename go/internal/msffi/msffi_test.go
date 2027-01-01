package msffi

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
)

const itemsSchema = `{
  "name": "items",
  "columns": [
    {"name": "id", "type": "u64"},
    {"name": "campaign_id", "type": "u32"},
    {"name": "status", "type": "u32"},
    {"name": "region", "type": "u32"},
    {"name": "bid", "type": "u64"},
    {"name": "tag", "type": "tag32"},
    {"name": "score", "type": "f64"}
  ],
  "primary_key": ["id"],
  "cluster_keys": [
    {"hash_columns": ["campaign_id"], "cluster_columns": ["bid"], "reversed": false}
  ],
  "bitmap_columns": ["status", "region", "tag"]
}`

const campaignsSchema = `{
  "name": "campaigns",
  "columns": [
    {"name": "id", "type": "u32"},
    {"name": "active", "type": "bool"},
    {"name": "budget", "type": "u64"},
    {"name": "name", "type": "tag32"}
  ],
  "primary_key": ["id"],
  "bitmap_columns": ["active"]
}`

func TestMain(m *testing.M) {
	// cgo links dist/lib/libmemsieve_ffi.a at build time; if it is missing
	// when tests are launched directly, attempt to build/stage it.
	lib := filepath.Join("..", "..", "..", "dist", "lib", "libmemsieve_ffi.a")
	if _, err := os.Stat(lib); err != nil {
		script := filepath.Join("..", "..", "..", "scripts", "build-ffi.sh")
		cmd := exec.Command("bash", script)
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		if err := cmd.Run(); err != nil {
			fmt.Fprintf(os.Stderr, "msffi TestMain: failed to build FFI library: %v\n", err)
			os.Exit(1)
		}
	}
	os.Exit(m.Run())
}

func goldenDir() string {
	return filepath.Join("..", "..", "..", "crates", "memsieve-core", "tests", "golden")
}

func newLoadedEngine(t *testing.T) *Engine {
	t.Helper()
	eng, err := New("")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close() })
	if err := eng.CreateTable(itemsSchema); err != nil {
		t.Fatalf("CreateTable items: %v", err)
	}
	if err := eng.CreateTable(campaignsSchema); err != nil {
		t.Fatalf("CreateTable campaigns: %v", err)
	}
	if err := eng.LoadNDJSON("items", filepath.Join(goldenDir(), "items.ndjson")); err != nil {
		t.Fatalf("LoadNDJSON items: %v", err)
	}
	if err := eng.LoadNDJSON("campaigns", filepath.Join(goldenDir(), "campaigns.ndjson")); err != nil {
		t.Fatalf("LoadNDJSON campaigns: %v", err)
	}
	return eng
}

func TestVersion(t *testing.T) {
	v := Version()
	if v == "" {
		t.Fatal("empty version")
	}
	eng, err := New("")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer eng.Close()
	if got := eng.Version(); got != v {
		t.Fatalf("engine version %q != %q", got, v)
	}
}

func TestEndToEndGoldenAndStats(t *testing.T) {
	eng := newLoadedEngine(t)

	// Golden query responses through raw JSON requests.
	for _, name := range []string{"filter", "join", "explain"} {
		req, err := os.ReadFile(filepath.Join(goldenDir(), name+"_request.json"))
		if err != nil {
			t.Fatalf("read %s request: %v", name, err)
		}
		resp, err := eng.QueryJSON(req)
		if err != nil {
			t.Fatalf("QueryJSON %s: %v", name, err)
		}
		if name == "filter" || name == "join" {
			if !resp.HasRows() {
				t.Fatalf("%s: expected rows", name)
			}
		}
		gotJSON, err := json.Marshal(resp)
		if err != nil {
			t.Fatalf("marshal response: %v", err)
		}
		var got, want any
		if err := json.Unmarshal(gotJSON, &got); err != nil {
			t.Fatalf("unmarshal got: %v", err)
		}
		wantBytes, err := os.ReadFile(filepath.Join(goldenDir(), name+"_response.json"))
		if err != nil {
			t.Fatalf("read %s response: %v", name, err)
		}
		if err := json.Unmarshal(wantBytes, &want); err != nil {
			t.Fatalf("unmarshal want: %v", err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s golden mismatch:\n got: %s\nwant: %s", name, gotJSON, wantBytes)
		}
	}

	// Typed query API.
	limit := 3
	resp, err := eng.Query(&QueryRequest{
		Table:   "items",
		Filters: []Filter{{Col: "status", Op: "eq", Value: json.RawMessage(`2`)}},
		Select:  []string{"items.id", "items.status"},
		Limit:   &limit,
		Format:  "rows",
	})
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if len(resp.IDs) != 3 || len(resp.Rows) != 3 {
		t.Fatalf("unexpected result: ids=%v rows=%v", resp.IDs, resp.Rows)
	}
	if string(resp.Rows[0]["items.status"]) != "2" {
		t.Fatalf("unexpected first row: %v", resp.Rows[0])
	}

	// ids fast path has no rows key.
	resp, err = eng.Query(&QueryRequest{Table: "items", Limit: &limit})
	if err != nil {
		t.Fatalf("Query ids: %v", err)
	}
	if resp.HasRows() || len(resp.IDs) != 3 {
		t.Fatalf("unexpected ids result: %+v", resp)
	}
	idsJSON, _ := json.Marshal(resp)
	var m map[string]any
	_ = json.Unmarshal(idsJSON, &m)
	if _, ok := m["rows"]; ok {
		t.Fatalf("ids response unexpectedly contains rows: %s", idsJSON)
	}

	stats, err := eng.Stats()
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if stats.Generation != 4 {
		t.Fatalf("generation = %d, want 4", stats.Generation)
	}
	if stats.Tables != 2 || stats.TableLiveRows["items"] != 50 || stats.TableLiveRows["campaigns"] != 5 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	if stats.LiveSnapshots != 1 || stats.StaleSnapshots != 0 {
		t.Fatalf("unexpected snapshot stats: %+v", stats)
	}
}

func TestQueryRawJSONAndGeneration(t *testing.T) {
	eng := newLoadedEngine(t)
	gen, err := eng.Generation()
	if err != nil {
		t.Fatalf("Generation: %v", err)
	}
	if gen != 4 {
		t.Fatalf("generation = %d, want 4", gen)
	}
	for _, name := range []string{"filter", "join", "explain"} {
		req, err := os.ReadFile(filepath.Join(goldenDir(), name+"_request.json"))
		if err != nil {
			t.Fatalf("read %s request: %v", name, err)
		}
		raw, err := eng.QueryRawJSON(req)
		if err != nil {
			t.Fatalf("QueryRawJSON %s: %v", name, err)
		}
		resp, err := eng.QueryJSON(req)
		if err != nil {
			t.Fatalf("QueryJSON %s: %v", name, err)
		}
		want, err := json.Marshal(resp)
		if err != nil {
			t.Fatalf("marshal %s: %v", name, err)
		}
		var gotV, wantV any
		if err := json.Unmarshal(raw, &gotV); err != nil {
			t.Fatalf("raw %s is not JSON: %v (%s)", name, err, raw)
		}
		if err := json.Unmarshal(want, &wantV); err != nil {
			t.Fatalf("want %s is not JSON: %v", name, err)
		}
		if !reflect.DeepEqual(gotV, wantV) {
			t.Fatalf("%s raw response mismatch:\n got: %s\nwant: %s", name, raw, want)
		}
	}
	// Malformed query maps to CodeQuery; NUL is rejected locally; closed engine
	// returns ErrClosed.
	if _, err := eng.QueryRawJSON([]byte(`{bad`)); !isCode(err, CodeQuery) {
		t.Fatalf("bad raw query: %v", err)
	}
	if _, err := eng.QueryRawJSON([]byte("{\"table\":\"items\"}\x00")); !isCode(err, CodeInvalidArg) {
		t.Fatalf("NUL raw query: %v", err)
	}
	if err := eng.ApplyBatchJSON("items", []byte(`{"ops":[]}`)); err != nil {
		t.Fatalf("ApplyBatchJSON: %v", err)
	}
	if gen, err = eng.Generation(); err != nil || gen != 5 {
		t.Fatalf("generation after batch = %d, %v; want 5", gen, err)
	}
	if err := eng.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.QueryRawJSON([]byte(`{"table":"items"}`)); !errors.Is(err, ErrClosed) {
		t.Fatalf("QueryRawJSON after Close: %v", err)
	}
	if _, err := eng.Generation(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Generation after Close: %v", err)
	}
}

func TestBatchApply(t *testing.T) {
	eng := newLoadedEngine(t)
	batch := &Batch{Ops: []BatchOp{
		{Op: "upsert", Row: json.RawMessage(`{"id":1000,"campaign_id":1,"status":1,"region":1,"bid":100,"tag":"tag-28","score":1.25}`)},
		{Op: "delete", Key: json.RawMessage(`0`)},
	}}
	if err := eng.ApplyBatch("items", batch); err != nil {
		t.Fatalf("ApplyBatch: %v", err)
	}
	stats, err := eng.Stats()
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if stats.TableLiveRows["items"] != 50 {
		t.Fatalf("rows = %d, want 50", stats.TableLiveRows["items"])
	}
	// New row visible; deleted id=0 key not visible.
	limit := 10
	resp, err := eng.Query(&QueryRequest{
		Table:   "items",
		Filters: []Filter{{Col: "id", Op: "eq", Value: json.RawMessage(`1000`)}},
		Limit:   &limit,
	})
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if len(resp.IDs) != 1 {
		t.Fatalf("expected inserted row, got %v", resp.IDs)
	}
	if err := eng.ApplyBatch("items", nil); err == nil {
		t.Fatal("expected error for nil batch")
	}
}

func TestErrorMapping(t *testing.T) {
	eng, err := New("")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer eng.Close()

	if err := eng.CreateTable("{bad"); !isCode(err, CodeSchema) {
		t.Fatalf("bad schema: %v", err)
	}
	if err := eng.CreateTable(itemsSchema); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if err := eng.CreateTable(itemsSchema); !isCode(err, CodeTableExists) {
		t.Fatalf("duplicate table: %v", err)
	}
	if err := eng.LoadNDJSON("missing", "/tmp/nope.ndjson"); !isCode(err, CodeTableNotFound) {
		t.Fatalf("missing table load: %v", err)
	}
	if err := eng.LoadNDJSON("items", "/nonexistent/nope.ndjson"); !isCode(err, CodeIO) {
		t.Fatalf("missing file load: %v", err)
	}
	if err := eng.ApplyBatchJSON("missing", []byte(`{"ops":[]}`)); !isCode(err, CodeTableNotFound) {
		t.Fatalf("missing table batch: %v", err)
	}
	if err := eng.ApplyBatchJSON("items", []byte(`{"ops":[{"op":"nope"}]}`)); !isCode(err, CodeBatch) {
		t.Fatalf("bad batch: %v", err)
	}
	_, err = eng.QueryJSON([]byte(`{"table":"missing"}`))
	if !isCode(err, CodeTableNotFound) {
		t.Fatalf("missing table query: %v", err)
	}
	_, err = eng.QueryJSON([]byte(`{"table":"items","filters":[{"col":"nope","op":"eq","value":1}]}`))
	if !isCode(err, CodeQuery) {
		t.Fatalf("bad query: %v", err)
	}
	_, err = eng.QueryJSON([]byte(`{bad`))
	if !isCode(err, CodeQuery) {
		t.Fatalf("invalid JSON query: %v", err)
	}
	// Constructed errors should expose code and message.
	var ee *EngineError
	if !errors.As(err, &ee) || ee.Code == 0 || ee.Message == "" {
		t.Fatalf("unexpected error shape: %#v", err)
	}
	// NUL byte validation.
	if _, err := New("a\x00b"); !isCode(err, CodeInvalidArg) {
		t.Fatalf("NUL schema: %v", err)
	}
	if err := eng.CreateTable("a\x00b"); !isCode(err, CodeInvalidArg) {
		t.Fatalf("NUL table: %v", err)
	}
}

func isCode(err error, code int) bool {
	var ee *EngineError
	return errors.As(err, &ee) && ee.Code == code
}

func TestAfterClose(t *testing.T) {
	eng := newLoadedEngine(t)
	if err := eng.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := eng.Query(&QueryRequest{Table: "items"}); !errors.Is(err, ErrClosed) {
		t.Fatalf("Query after Close: %v", err)
	}
	if _, err := eng.QueryJSON([]byte(`{"table":"items"}`)); !errors.Is(err, ErrClosed) {
		t.Fatalf("QueryJSON after Close: %v", err)
	}
	if err := eng.CreateTable(itemsSchema); !errors.Is(err, ErrClosed) {
		t.Fatalf("CreateTable after Close: %v", err)
	}
	if err := eng.LoadNDJSON("items", "x"); !errors.Is(err, ErrClosed) {
		t.Fatalf("LoadNDJSON after Close: %v", err)
	}
	if err := eng.ApplyBatch("items", &Batch{}); !errors.Is(err, ErrClosed) {
		t.Fatalf("ApplyBatch after Close: %v", err)
	}
	if _, err := eng.Stats(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Stats after Close: %v", err)
	}
	if eng.Version() == "" {
		t.Fatal("Version after Close should still work")
	}
}

func TestConcurrentQueries(t *testing.T) {
	eng := newLoadedEngine(t)
	const (
		readers = 8
		iters   = 40
	)
	var wg sync.WaitGroup
	errCh := make(chan error, readers*iters)
	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func(r int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				limit := 5
				resp, err := eng.Query(&QueryRequest{
					Table:   "items",
					Filters: []Filter{{Col: "status", Op: "eq", Value: json.RawMessage(`2`)}},
					Limit:   &limit,
					Format:  "rows",
				})
				if err != nil {
					errCh <- err
					return
				}
				if len(resp.IDs) == 0 || len(resp.IDs) != len(resp.Rows) {
					errCh <- fmt.Errorf("reader %d iter %d: bad result %+v", r, i, resp.IDs)
					return
				}
			}
		}(r)
	}
	// One writer updates rows concurrently with readers.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			id := 100000 + i
			row := fmt.Sprintf(`{"id":%d,"campaign_id":1,"status":2,"region":1,"bid":1,"tag":"tag-28","score":1.0}`, id)
			if err := eng.ApplyBatch("items", &Batch{Ops: []BatchOp{{Op: "upsert", Row: json.RawMessage(row)}}}); err != nil {
				errCh <- err
				return
			}
		}
	}()
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent error: %v", err)
	}
	stats, err := eng.Stats()
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if stats.TableLiveRows["items"] != 70 {
		t.Fatalf("rows = %d, want 70", stats.TableLiveRows["items"])
	}
}
