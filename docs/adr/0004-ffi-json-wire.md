# ADR 0004: JSON at the FFI boundary and the error/ownership model

## Status

Accepted (implemented in #16–#17, shipped in v0.1.0).

## Context

The C ABI must expose schema creation, NDJSON loading, query execution, batch
application and stats to Go and other languages. The engine accepts dynamic
schemas (arbitrary column lists, types, keys), arbitrary filter conjunctions
with typed literals, joins with remote filters, and returns projected rows
with heterogeneous column types. There is no fixed struct layout shared across
Rust and C/Go; structs containing Rust `String`/`Vec` cannot cross an FFI
boundary by value, and cbindgen-generated layouts for dynamic data would
require complex manual marshalling.

Options were: a JSON string wire, a binary protocol (protobuf/flatbuffers/
custom), or C structs/vtables for requests/responses. Additionally, errors
must propagate without panics or leaked allocations, and memory ownership must
be unambiguous across languages with different allocators (Go's GC vs Rust's
allocator).

## Decision

### JSON strings at the FFI boundary

- Every fallible operation takes UTF-8 JSON inputs and returns JSON strings:
  - `ms_engine_new(schema_json)`, `ms_table_create(table_json)`;
  - `ms_query_json(req_json)` → `QueryResult` JSON;
  - `ms_apply_batch(table, batch_json)`;
  - `ms_stats_json()` → `EngineStats` JSON;
  - `ms_load_ndjson(table, path)` takes table name and filesystem path (no
    JSON).
- Rust uses `serde`/`serde_json` directly for serialization; the core's
  `QueryRequest`/`QueryResult`/`Explain`/`TableSchema` types define the wire
  formats documented in `docs/api.md`. The Go binding mirrors the same JSON
  with structs and `json.RawMessage` fields for values it must not lose
  precision on (`Filter.Value`, `QueryResponse.Rows`/`Explain`,
  `BatchOp.Row`/`Key`), preserving `u64` literals and arbitrary row values.
- Results are returned as `CString::into_raw()` pointers (`char *`). A NUL
  byte inside a result string is reported as `MS_ERR_INTERNAL` (serde JSON
  output cannot normally contain raw NUL; strings are escaped).
- The Go HTTP layer performs validation and wraps/normalizes JSON, then passes
  JSON or marshalled Go structs (`QueryRequest`, `Batch`) to cgo.

### Error and ownership model

- **Error codes**: `ms_error_code` is a `repr(C)` enum with values 0–11
  (`MS_OK`, `MS_ERR_INVALID_ARG`, `MS_ERR_UTF8`, `MS_ERR_SCHEMA`,
  `MS_ERR_QUERY`, `MS_ERR_TABLE_EXISTS`, `MS_ERR_TABLE_NOT_FOUND`,
  `MS_ERR_BATCH`, `MS_ERR_LOAD`, `MS_ERR_IO`, `MS_ERR_PANIC`,
  `MS_ERR_INTERNAL`). `int` functions return the code; `char *` functions
  return `NULL` on failure and store the code/message in a thread-local slot
  read by `ms_last_error_code()` / `ms_last_error()`.
- The thread-local slot holds a `CString` message; `ms_last_error()` returns
  a borrowed pointer valid until the next `ms_*` call on the same thread that
  sets/clears the error. The slot is cleared on entry to each fallible entry
  point so stale errors are not misattributed to a later successful call.
- Every pointer argument is null-checked (`MS_ERR_INVALID_ARG`), every string
  argument is validated as UTF-8 (`MS_ERR_UTF8`), and empty table/path
  arguments that are not allowed return `MS_ERR_INVALID_ARG`.
- **Ownership**: strings returned by `ms_query_json`/`ms_stats_json` are
  allocated by Rust (`CString::into_raw`) and owned by the caller, who must
  release them with `ms_string_free` (implemented via `CString::from_raw`).
  `ms_string_free(NULL)` is a no-op. `ms_last_error()` is borrowed (never
  freed). The engine handle is owned by the caller and released with
  `ms_engine_free`.
- **Threading**: the engine handle is `Send + Sync` and usable concurrently
  from multiple threads; only `ms_engine_free` requires exclusive ownership
  (must not race with other calls). Each thread has its own last-error slot.
  The Go `msffi` helper functions (`ms_go_query`, `ms_go_engine_new`, ...)
  read `ms_last_error` in the same C call frame so Go never calls
  `ms_last_error` from a different OS thread. `msffi.Engine` uses an
  `RWMutex` so `Close` waits for in-flight calls.
- **Panics**: all entry points are wrapped in `catch_unwind` and report
  `MS_ERR_PANIC` (see ADR 0003).
- **Allocation checks**: FFI tests cover leak-free repeated new/query/free
  loops, null/UTF-8 validation, all error-code mappings, batch parsing and
  golden query/stats round trips; the C smoke test links both static and
  shared libraries.

## Consequences

- **Correctness and development velocity**: one wire format documents and
  tests all layers; `curl`, Go, C and Rust tests use the same JSON fixtures
  (`crates/memsieve-core/tests/golden/`); adding a schema/query feature
  requires no ABI struct/version negotiation. cbindgen only exports an opaque
  handle and scalar signatures, keeping the ABI small and stable.
- **Performance cost**: each query crosses the boundary twice as text
  (Go/other client marshals request → Rust parses; Rust serializes response →
  caller parses). Measured (#21, 1M rows, `limit 100`): `Engine::query_json`
  costs +0.38–2.10 µs over the typed `Engine::query` path (conjunction_2
  12.07 vs 10.47 µs, pk_eq 0.775 vs 0.392 µs, join_inner 27.95 vs 25.85 µs),
  i.e. <1% of the ~150–240 µs HTTP loadgen latency. Pre-sized result
  serialization (`serde_json::to_writer` into a capacity-estimated buffer)
  shaved ~1–2%. The dominant HTTP cost is the Go layer's double JSON
  conversion (marshal typed request → Rust parse; parse response JSON) plus
  middleware, not the wire format itself, so a binary protocol is not
  justified for v0.1.0; it remains the largest follow-up if HTTP p50/p99
  targets become blocking (see `docs/benchmarks.md`). The `ids` fast path
  returns a compact id array, and the typed Rust API remains available for
  embedding without JSON.
- **String-copy semantics**: every request/response is copied across the
  boundary (no zero-copy); result strings must be freed explicitly, so leaks
  are possible for careless foreign callers. The Go wrapper always frees;
  C smoke/leak tests exercise this.
- **Thread-local error requires discipline**: foreign callers must read the
  error on the same thread; the Go binding wraps this in helpers. Error codes
  are coarse (e.g. all query/planning failures map to `MS_ERR_QUERY`); the
  message string carries details.
- **Strictness differences between layers**: the C ABI batch parser accepts a
  `values` alias for `upsert` `row` and rejects unknown fields; the Go HTTP
  strict JSON decoder rejects `values` with `400 invalid_json`. This is a
  documented wire difference (see `docs/api.md` §5), not a correctness bug for
  the C ABI.
- **Version skew**: JSON is self-describing and serde ignores unknown fields
  by default, which tolerates additive evolution, but field renames or
  semantic changes need coordinated docs/versioning.

## Alternatives considered

- **Binary protocol (protobuf, FlatBuffers, Cap'n Proto, custom)**: lower
  encoding/decoding overhead and smaller payloads, but requires schema
  generation toolchains for Rust and Go, handles dynamic rows poorly without
  `Value`/`Any` wrapping, complicates debugging and magic-less curl testing,
  and still needs an error/envelope design. Could be added later as an
  additional entry point behind the same core API (e.g. a binary query call)
  while keeping JSON for compatibility and admin operations.
- **C structs/vtables via cbindgen**: avoids text parsing but requires manual
  converting of every dynamic field/string into C-owned buffers, explicit
  free functions for nested structures, and ABI/layout compatibility between
  compiler targets; much more surface area and higher bug risk for dynamic
  schemas/rows.
- **Shared memory / mmap exchange**: only useful for very large results;
  introduces lifetime and synchronization complexity across languages; not
  worth it while responses are bounded (default HTTP `limit` ≤ 1000).
- **Returning error strings instead of codes**: simple, but callers would
  need string parsing/classification; the numeric enum + message pair lets Go
  map to HTTP statuses and codes reliably while keeping messages human
  readable.
- **Allocator-agnostic binary buffers with explicit free**: still requires
  ownership rules and adds serialization code; JSON via `serde_json` already
  gives validated UTF-8 and NUL-free output for free.

## References

- `crates/memsieve-ffi/src/lib.rs`, `include/memsieve.h`.
- `go/internal/msffi/msffi.go`.
- [`docs/api.md`](../api.md) §2, §4–§7.
- `crates/memsieve-ffi/tests/ffi.rs`, `tests/leak.rs`.
