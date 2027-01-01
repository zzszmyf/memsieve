// Package msffi wraps the memsieve Rust core through its C ABI.
//
// The package links the staged static library at ../../../dist/lib
// (libmemsieve_ffi.a) and includes ../../../dist/include/memsieve.h; run
// `make ffi-build` (or scripts/build-ffi.sh) before building or testing Go
// code. See docs/api.md for cgo build instructions and MS_LIB_DIR /
// CGO_CFLAGS / CGO_LDFLAGS overrides.
package msffi

/*
#cgo CFLAGS: -I${SRCDIR}/../../../dist/include
#cgo linux LDFLAGS: -L${SRCDIR}/../../../dist/lib ${SRCDIR}/../../../dist/lib/libmemsieve_ffi.a -lpthread -ldl -lm
#cgo darwin LDFLAGS: -L${SRCDIR}/../../../dist/lib ${SRCDIR}/../../../dist/lib/libmemsieve_ffi.a

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "memsieve.h"

static void ms_go_copy_error(char *buf, size_t len) {
    if (buf == NULL || len == 0) {
        return;
    }
    const char *msg = ms_last_error();
    if (msg == NULL) {
        msg = "";
    }
    snprintf(buf, len, "%s", msg);
    buf[len - 1] = '\0';
}

static ms_engine_t *ms_go_engine_new(const char *schema, int *code, char *errbuf, size_t errlen) {
    ms_engine_t *e = ms_engine_new(schema);
    if (e == NULL) {
        *code = ms_last_error_code();
        ms_go_copy_error(errbuf, errlen);
    } else {
        *code = MS_OK;
    }
    return e;
}

static char *ms_go_query(ms_engine_t *e, const char *req, int *code, char *errbuf, size_t errlen) {
    char *res = ms_query_json(e, req);
    if (res == NULL) {
        *code = ms_last_error_code();
        ms_go_copy_error(errbuf, errlen);
    } else {
        *code = MS_OK;
    }
    return res;
}

static char *ms_go_query_bytes(ms_engine_t *e, const char *req, size_t reqlen, int *code, char *errbuf, size_t errlen) {
    char *tmp = (char *)malloc(reqlen + 1);
    if (tmp == NULL) {
        *code = MS_ERR_INTERNAL;
        if (errbuf != NULL && errlen > 0) {
            snprintf(errbuf, errlen, "out of memory");
        }
        return NULL;
    }
    if (reqlen > 0) {
        memcpy(tmp, req, reqlen);
    }
    tmp[reqlen] = '\0';
    char *res = ms_go_query(e, tmp, code, errbuf, errlen);
    free(tmp);
    return res;
}

static int ms_go_generation(ms_engine_t *e, uint64_t *gen, int *code, char *errbuf, size_t errlen) {
    *gen = (uint64_t)ms_engine_generation(e);
    *code = ms_last_error_code();
    if (*code != MS_OK) {
        ms_go_copy_error(errbuf, errlen);
    }
    return *code;
}

static char *ms_go_stats(ms_engine_t *e, int *code, char *errbuf, size_t errlen) {
    char *res = ms_stats_json(e);
    if (res == NULL) {
        *code = ms_last_error_code();
        ms_go_copy_error(errbuf, errlen);
    } else {
        *code = MS_OK;
    }
    return res;
}

static int ms_go_table_create(ms_engine_t *e, const char *schema, char *errbuf, size_t errlen) {
    int rc = ms_table_create(e, schema);
    if (rc != MS_OK) {
        ms_go_copy_error(errbuf, errlen);
    }
    return rc;
}

static int ms_go_load_ndjson(ms_engine_t *e, const char *table, const char *path, char *errbuf, size_t errlen) {
    int rc = ms_load_ndjson(e, table, path);
    if (rc != MS_OK) {
        ms_go_copy_error(errbuf, errlen);
    }
    return rc;
}

static int ms_go_apply_batch(ms_engine_t *e, const char *table, const char *batch, char *errbuf, size_t errlen) {
    int rc = ms_apply_batch(e, table, batch);
    if (rc != MS_OK) {
        ms_go_copy_error(errbuf, errlen);
    }
    return rc;
}

static int ms_go_save_snapshot(ms_engine_t *e, const char *path, char *errbuf, size_t errlen) {
    int rc = ms_save_snapshot(e, path);
    if (rc != MS_OK) {
        ms_go_copy_error(errbuf, errlen);
    }
    return rc;
}

static ms_engine_t *ms_go_engine_new_from_snapshot(const char *path, int *code, char *errbuf, size_t errlen) {
    ms_engine_t *e = ms_engine_new_from_snapshot(path);
    if (e == NULL) {
        *code = ms_last_error_code();
        ms_go_copy_error(errbuf, errlen);
    } else {
        *code = MS_OK;
    }
    return e;
}

static int ms_go_apply_batch_bytes(ms_engine_t *e, const char *table, const char *batch, size_t batchlen, char *errbuf, size_t errlen) {
    char *tmp = (char *)malloc(batchlen + 1);
    if (tmp == NULL) {
        if (errbuf != NULL && errlen > 0) {
            snprintf(errbuf, errlen, "out of memory");
        }
        return MS_ERR_INTERNAL;
    }
    if (batchlen > 0) {
        memcpy(tmp, batch, batchlen);
    }
    tmp[batchlen] = '\0';
    int rc = ms_go_apply_batch(e, table, tmp, errbuf, errlen);
    free(tmp);
    return rc;
}
*/
import "C"

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"unsafe"
)

// Error codes mirrored from the C ABI (ms_error_code in memsieve.h).
const (
	CodeOK            = int(C.MS_OK)
	CodeInvalidArg    = int(C.MS_ERR_INVALID_ARG)
	CodeUTF8          = int(C.MS_ERR_UTF8)
	CodeSchema        = int(C.MS_ERR_SCHEMA)
	CodeQuery         = int(C.MS_ERR_QUERY)
	CodeTableExists   = int(C.MS_ERR_TABLE_EXISTS)
	CodeTableNotFound = int(C.MS_ERR_TABLE_NOT_FOUND)
	CodeBatch         = int(C.MS_ERR_BATCH)
	CodeLoad          = int(C.MS_ERR_LOAD)
	CodeIO            = int(C.MS_ERR_IO)
	CodePanic         = int(C.MS_ERR_PANIC)
	CodeInternal      = int(C.MS_ERR_INTERNAL)
	CodeSnapshot      = int(C.MS_ERR_SNAPSHOT)
)

// ErrClosed is returned by Engine methods after Close has been called.
var ErrClosed = errors.New("msffi: engine is closed")

// EngineError reports a failure from the Rust core (C ABI error code plus
// thread-local error message).
type EngineError struct {
	Code    int
	Message string
}

func (e *EngineError) Error() string {
	if e.Message == "" {
		return fmt.Sprintf("memsieve error code %d", e.Code)
	}
	return fmt.Sprintf("memsieve error code %d: %s", e.Code, e.Message)
}

// Filter is one predicate in a query request. Col is a column name string or
// (for composite primary/cluster key equality) an array of column names.
// Value is kept as raw JSON so large u64 literals survive round-trips.
type Filter struct {
	Col       any             `json:"col"`
	Op        string          `json:"op"`
	Value     json.RawMessage `json:"value,omitempty"`
	IncludeLo *bool           `json:"include_lo,omitempty"`
	IncludeHi *bool           `json:"include_hi,omitempty"`
}

// Join describes a lookup join against a foreign-key dimension table.
type Join struct {
	Table   string            `json:"table"`
	On      map[string]string `json:"on"`
	Kind    string            `json:"kind,omitempty"`
	Filters []Filter          `json:"filters,omitempty"`
}

// QueryRequest mirrors the core QueryRequest wire format.
type QueryRequest struct {
	Table   string   `json:"table"`
	Filters []Filter `json:"filters,omitempty"`
	Join    *Join    `json:"join,omitempty"`
	Select  []string `json:"select,omitempty"`
	Limit   *int     `json:"limit,omitempty"`
	Offset  int      `json:"offset,omitempty"`
	Explain bool     `json:"explain,omitempty"`
	Format  string   `json:"format,omitempty"`
}

// QueryResponse mirrors the core QueryResult wire format. Rows is present
// (possibly empty) only when the request used format "rows"; Explain is
// present only when explain was true.
type QueryResponse struct {
	IDs     []uint32                     `json:"ids"`
	Rows    []map[string]json.RawMessage `json:"rows,omitempty"`
	Explain json.RawMessage              `json:"explain,omitempty"`

	rowsPresent bool
}

// UnmarshalJSON preserves raw row values (including uint64 precision) and
// records whether the "rows" key was present.
func (r *QueryResponse) UnmarshalJSON(data []byte) error {
	var aux struct {
		IDs     []uint32        `json:"ids"`
		Rows    json.RawMessage `json:"rows"`
		Explain json.RawMessage `json:"explain"`
	}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	r.IDs = aux.IDs
	if r.IDs == nil {
		r.IDs = []uint32{}
	}
	if len(aux.Rows) > 0 && string(aux.Rows) != "null" {
		var rows []map[string]json.RawMessage
		if err := json.Unmarshal(aux.Rows, &rows); err != nil {
			return err
		}
		if rows == nil {
			rows = []map[string]json.RawMessage{}
		}
		r.Rows = rows
		r.rowsPresent = true
	} else {
		r.Rows = nil
		r.rowsPresent = false
	}
	r.Explain = aux.Explain
	return nil
}

// MarshalJSON keeps an empty "rows" array for format "rows" responses.
func (r QueryResponse) MarshalJSON() ([]byte, error) {
	type out struct {
		IDs     []uint32                      `json:"ids"`
		Rows    *[]map[string]json.RawMessage `json:"rows,omitempty"`
		Explain json.RawMessage               `json:"explain,omitempty"`
	}
	o := out{IDs: r.IDs, Explain: r.Explain}
	if o.IDs == nil {
		o.IDs = []uint32{}
	}
	if r.rowsPresent || r.Rows != nil {
		rows := r.Rows
		if rows == nil {
			rows = []map[string]json.RawMessage{}
		}
		o.Rows = &rows
	}
	return json.Marshal(o)
}

// HasRows reports whether the response carries a rows array.
func (r *QueryResponse) HasRows() bool {
	return r.rowsPresent || r.Rows != nil
}

// SetRows marks the response as carrying a rows array (also when empty).
func (r *QueryResponse) SetRows(rows []map[string]json.RawMessage) {
	if rows == nil {
		rows = []map[string]json.RawMessage{}
	}
	r.Rows = rows
	r.rowsPresent = true
}

// BatchOp is one upsert or delete operation in a Batch.
type BatchOp struct {
	Op  string          `json:"op"`
	Row json.RawMessage `json:"row,omitempty"`
	Key json.RawMessage `json:"key,omitempty"`
}

// Batch is the write batch wire format accepted by ms_apply_batch and
// POST /v1/tables/{table}/rows.
type Batch struct {
	Ops []BatchOp `json:"ops"`
}

// TableStats mirrors the engine statistics JSON returned by ms_stats_json.
// It contains per-table row counts in TableLiveRows plus snapshot/generation
// counters shared by the engine.
type TableStats struct {
	Generation        uint64         `json:"generation"`
	Tables            int            `json:"tables"`
	TableNames        []string       `json:"table_names"`
	TableLiveRows     map[string]int `json:"table_live_rows"`
	MemoryUsage       uint64         `json:"memory_usage"`
	UniqueMemoryUsage uint64         `json:"unique_memory_usage"`
	SharedMemoryUsage uint64         `json:"shared_memory_usage"`
	LiveSnapshots     int            `json:"live_snapshots"`
	StaleSnapshots    int            `json:"stale_snapshots"`
	AppliedBatches    uint64         `json:"applied_batches"`
}

// EngineStats is an alias for TableStats (engine-wide statistics snapshot).
type EngineStats = TableStats

// Engine is a concurrency-safe wrapper around an opaque ms_engine_t handle.
type Engine struct {
	mu     sync.RWMutex
	handle *C.ms_engine_t
	closed bool
}

const errBufSize = 2048

func cString(s string) (*C.char, error) {
	if strings.IndexByte(s, 0) >= 0 {
		return nil, &EngineError{Code: CodeInvalidArg, Message: "string argument contains a NUL byte"}
	}
	return C.CString(s), nil
}

func newError(code C.int, buf *[errBufSize]C.char) *EngineError {
	msg := C.GoString(&buf[0])
	if msg == "" {
		msg = fmt.Sprintf("memsieve error code %d", int(code))
	}
	return &EngineError{Code: int(code), Message: msg}
}

// New creates an engine. schemaJSON may be empty to create an engine with no
// tables, or a single table schema JSON object which is created immediately.
func New(schemaJSON string) (*Engine, error) {
	cs, err := cString(schemaJSON)
	if err != nil {
		return nil, err
	}
	defer C.free(unsafe.Pointer(cs))
	var errBuf [errBufSize]C.char
	var code C.int
	h := C.ms_go_engine_new(cs, &code, &errBuf[0], errBufSize)
	if h == nil {
		return nil, newError(code, &errBuf)
	}
	return &Engine{handle: h}, nil
}

// Close frees the underlying engine handle. It is idempotent, waits for
// in-flight method calls and makes subsequent calls return ErrClosed.
func (e *Engine) Close() error {
	if e == nil {
		return nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return nil
	}
	e.closed = true
	if e.handle != nil {
		C.ms_engine_free(e.handle)
		e.handle = nil
	}
	return nil
}

// Version returns the Rust core library version.
func Version() string {
	return C.GoString(C.ms_version())
}

// Version returns the Rust core library version (static; valid after Close).
func (e *Engine) Version() string {
	return Version()
}

func (e *Engine) rlock() (*C.ms_engine_t, func(), error) {
	e.mu.RLock()
	if e.closed || e.handle == nil {
		e.mu.RUnlock()
		return nil, nil, ErrClosed
	}
	return e.handle, e.mu.RUnlock, nil
}

// CreateTable creates a table from a schema JSON object.
func (e *Engine) CreateTable(schemaJSON string) error {
	h, unlock, err := e.rlock()
	if err != nil {
		return err
	}
	defer unlock()
	cs, err := cString(schemaJSON)
	if err != nil {
		return err
	}
	defer C.free(unsafe.Pointer(cs))
	var errBuf [errBufSize]C.char
	rc := C.ms_go_table_create(h, cs, &errBuf[0], errBufSize)
	if rc != C.MS_OK {
		return newError(rc, &errBuf)
	}
	return nil
}

// LoadNDJSON loads an NDJSON file into an existing table.
func (e *Engine) LoadNDJSON(table, path string) error {
	h, unlock, err := e.rlock()
	if err != nil {
		return err
	}
	defer unlock()
	ct, err := cString(table)
	if err != nil {
		return err
	}
	defer C.free(unsafe.Pointer(ct))
	cp, err := cString(path)
	if err != nil {
		return err
	}
	defer C.free(unsafe.Pointer(cp))
	var errBuf [errBufSize]C.char
	rc := C.ms_go_load_ndjson(h, ct, cp, &errBuf[0], errBufSize)
	if rc != C.MS_OK {
		return newError(rc, &errBuf)
	}
	return nil
}

// SaveSnapshot writes the engine's current catalog snapshot (generation,
// dictionary and all tables) to path in the binary MSNP format.
func (e *Engine) SaveSnapshot(path string) error {
	h, unlock, err := e.rlock()
	if err != nil {
		return err
	}
	defer unlock()
	cp, err := cString(path)
	if err != nil {
		return err
	}
	defer C.free(unsafe.Pointer(cp))
	var errBuf [errBufSize]C.char
	rc := C.ms_go_save_snapshot(h, cp, &errBuf[0], errBufSize)
	if rc != C.MS_OK {
		return newError(rc, &errBuf)
	}
	return nil
}

// OpenSnapshot loads a binary MSNP snapshot file into a new Engine. The file
// is fully parsed and verified (magic, version, endianness, schema metadata
// and CRC32 footer) before the engine is returned, so failures never expose a
// partially restored engine.
func OpenSnapshot(path string) (*Engine, error) {
	cp, err := cString(path)
	if err != nil {
		return nil, err
	}
	defer C.free(unsafe.Pointer(cp))
	var errBuf [errBufSize]C.char
	var code C.int
	h := C.ms_go_engine_new_from_snapshot(cp, &code, &errBuf[0], errBufSize)
	if h == nil {
		return nil, newError(code, &errBuf)
	}
	return &Engine{handle: h}, nil
}

// ApplyBatch applies a write batch to a table.
func (e *Engine) ApplyBatch(table string, batch *Batch) error {
	if batch == nil {
		return &EngineError{Code: CodeInvalidArg, Message: "batch must not be nil"}
	}
	data, err := json.Marshal(batch)
	if err != nil {
		return fmt.Errorf("msffi: marshal batch: %w", err)
	}
	return e.ApplyBatchJSON(table, data)
}

// ApplyBatchJSON applies raw batch JSON to a table without re-encoding it.
func (e *Engine) ApplyBatchJSON(table string, batchJSON []byte) error {
	h, unlock, err := e.rlock()
	if err != nil {
		return err
	}
	defer unlock()
	if bytes.IndexByte(batchJSON, 0) >= 0 {
		return &EngineError{Code: CodeInvalidArg, Message: "string argument contains a NUL byte"}
	}
	ct, err := cString(table)
	if err != nil {
		return err
	}
	defer C.free(unsafe.Pointer(ct))
	var bp *C.char
	if len(batchJSON) > 0 {
		bp = (*C.char)(unsafe.Pointer(unsafe.SliceData(batchJSON)))
	}
	var errBuf [errBufSize]C.char
	rc := C.ms_go_apply_batch_bytes(h, ct, bp, C.size_t(len(batchJSON)), &errBuf[0], errBufSize)
	runtime.KeepAlive(batchJSON)
	if rc != C.MS_OK {
		return newError(rc, &errBuf)
	}
	return nil
}

// Query executes a typed query request. Format must be "", "ids" or "rows".
func (e *Engine) Query(req *QueryRequest) (*QueryResponse, error) {
	if req == nil {
		return nil, &EngineError{Code: CodeInvalidArg, Message: "query request must not be nil"}
	}
	data, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("msffi: marshal query: %w", err)
	}
	return e.QueryJSON(data)
}

// QueryRawJSON executes a raw JSON query request and returns the raw JSON
// response bytes produced by the core. The request bytes are passed to the
// FFI as-is (no re-marshal) and the response bytes are copied out of the C
// buffer without decoding, so callers can write them straight to a client.
func (e *Engine) QueryRawJSON(reqJSON []byte) ([]byte, error) {
	h, unlock, err := e.rlock()
	if err != nil {
		return nil, err
	}
	defer unlock()
	if bytes.IndexByte(reqJSON, 0) >= 0 {
		return nil, &EngineError{Code: CodeInvalidArg, Message: "string argument contains a NUL byte"}
	}
	var rp *C.char
	if len(reqJSON) > 0 {
		rp = (*C.char)(unsafe.Pointer(unsafe.SliceData(reqJSON)))
	}
	var errBuf [errBufSize]C.char
	var code C.int
	res := C.ms_go_query_bytes(h, rp, C.size_t(len(reqJSON)), &code, &errBuf[0], errBufSize)
	runtime.KeepAlive(reqJSON)
	if res == nil {
		return nil, newError(code, &errBuf)
	}
	n := C.strlen(res)
	out := C.GoBytes(unsafe.Pointer(res), C.int(n))
	C.ms_string_free(res)
	return out, nil
}

// QueryJSON executes a raw JSON query request and decodes the response.
func (e *Engine) QueryJSON(reqJSON []byte) (*QueryResponse, error) {
	raw, err := e.QueryRawJSON(reqJSON)
	if err != nil {
		return nil, err
	}
	var out QueryResponse
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("msffi: decode query response: %w", err)
	}
	return &out, nil
}

// Generation returns the current catalog generation in O(1) without
// computing the engine statistics snapshot.
func (e *Engine) Generation() (uint64, error) {
	h, unlock, err := e.rlock()
	if err != nil {
		return 0, err
	}
	defer unlock()
	var errBuf [errBufSize]C.char
	var code C.int
	var gen C.uint64_t
	rc := C.ms_go_generation(h, &gen, &code, &errBuf[0], errBufSize)
	if rc != C.MS_OK {
		return 0, newError(code, &errBuf)
	}
	return uint64(gen), nil
}

// Stats returns engine statistics.
func (e *Engine) Stats() (*TableStats, error) {
	h, unlock, err := e.rlock()
	if err != nil {
		return nil, err
	}
	defer unlock()
	var errBuf [errBufSize]C.char
	var code C.int
	res := C.ms_go_stats(h, &code, &errBuf[0], errBufSize)
	if res == nil {
		return nil, newError(code, &errBuf)
	}
	raw := C.GoString(res)
	C.ms_string_free(res)
	var out TableStats
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil, fmt.Errorf("msffi: decode stats: %w", err)
	}
	if out.TableLiveRows == nil {
		out.TableLiveRows = map[string]int{}
	}
	if out.TableNames == nil {
		out.TableNames = []string{}
	}
	return &out, nil
}
