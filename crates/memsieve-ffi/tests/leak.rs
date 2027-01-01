//! Repeated new/query/free loop checked with a counting global allocator.

use memsieve_ffi::*;
use std::alloc::{GlobalAlloc, Layout, System};
use std::ffi::{CStr, CString};
use std::sync::atomic::{AtomicIsize, AtomicUsize, Ordering};

struct Counting;

static LIVE_BYTES: AtomicUsize = AtomicUsize::new(0);
static LIVE_ALLOCS: AtomicIsize = AtomicIsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            LIVE_BYTES.fetch_add(layout.size(), Ordering::Relaxed);
            LIVE_ALLOCS.fetch_add(1, Ordering::Relaxed);
        }
        p
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE_BYTES.fetch_sub(layout.size(), Ordering::Relaxed);
        LIVE_ALLOCS.fetch_sub(1, Ordering::Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let p = unsafe { System.realloc(ptr, layout, new_size) };
        if !p.is_null() {
            if new_size >= layout.size() {
                LIVE_BYTES.fetch_add(new_size - layout.size(), Ordering::Relaxed);
            } else {
                LIVE_BYTES.fetch_sub(layout.size() - new_size, Ordering::Relaxed);
            }
        }
        p
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

const SCHEMA: &str = r#"{
  "name": "t",
  "columns": [{"name": "id", "type": "u64"}, {"name": "v", "type": "u32"}],
  "primary_key": ["id"],
  "bitmap_columns": ["v"]
}"#;

fn one_round(schema: &CString, table: &CString, query: &CString, batch: &CString) {
    unsafe {
        let e = ms_engine_new(schema.as_ptr());
        assert!(!e.is_null());
        assert_eq!(ms_apply_batch(e, table.as_ptr(), batch.as_ptr()), 0);
        let q = ms_query_json(e, query.as_ptr());
        assert!(!q.is_null());
        let s = CStr::from_ptr(q).to_str().unwrap();
        assert!(s.contains("\"ids\""));
        ms_string_free(q);
        let st = ms_stats_json(e);
        assert!(!st.is_null());
        let _ = CStr::from_ptr(st);
        ms_string_free(st);
        ms_engine_free(e);
    }
}

#[test]
fn repeated_new_query_free_does_not_leak() {
    let schema = CString::new(SCHEMA).unwrap();
    let table = CString::new("t").unwrap();
    let query =
        CString::new(r#"{"table":"t","filters":[{"col":"v","op":"eq","value":1}]}"#).unwrap();
    let batch = CString::new(
        r#"{"ops":[{"op":"upsert","row":{"id":1,"v":1}},{"op":"upsert","row":{"id":2,"v":2}}]}"#,
    )
    .unwrap();

    for _ in 0..20 {
        one_round(&schema, &table, &query, &batch);
    }
    let bytes_before = LIVE_BYTES.load(Ordering::SeqCst);
    let allocs_before = LIVE_ALLOCS.load(Ordering::SeqCst);

    for _ in 0..300 {
        one_round(&schema, &table, &query, &batch);
    }

    let bytes_after = LIVE_BYTES.load(Ordering::SeqCst);
    let allocs_after = LIVE_ALLOCS.load(Ordering::SeqCst);
    let bytes_delta = bytes_after as isize - bytes_before as isize;
    let allocs_delta = allocs_after - allocs_before;
    assert!(
        bytes_delta <= 4096 && allocs_delta <= 8,
        "leak suspected: live bytes {bytes_before} -> {bytes_after} (delta {bytes_delta}), \
         live allocs {allocs_before} -> {allocs_after} (delta {allocs_delta})"
    );
}
