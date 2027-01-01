//! Allocation measurement for structural sharing (issue #15).
//!
//! This is the only test in this integration-test binary so the global
//! allocator counters observe only the measured update path.

use memsieve_core::batch::WriteBatch;
use memsieve_core::engine::Engine;
use memsieve_core::gen::{items_schema, SplitMix64};
use memsieve_core::query::{ColumnRef, FilterRequest, QueryRequest};
use memsieve_core::table::Table;
use memsieve_core::value::Value;
use serde_json::json;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

struct CountingAllocator;

static ALLOCATED_BYTES: AtomicUsize = AtomicUsize::new(0);
static ALLOC_COUNT: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            ALLOCATED_BYTES.fetch_add(layout.size(), Ordering::Relaxed);
            ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            ALLOCATED_BYTES.fetch_add(layout.size(), Ordering::Relaxed);
            ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let ptr = unsafe { System.realloc(ptr, layout, new_size) };
        if !ptr.is_null() {
            ALLOCATED_BYTES.fetch_add(new_size.saturating_sub(layout.size()), Ordering::Relaxed);
            ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        }
        ptr
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

#[test]
fn updating_1k_rows_of_1m_allocates_under_5_percent_of_table() {
    const N: u64 = 1_000_000;
    let mut table = Table::new(items_schema());
    for i in 0..N {
        let i32v = i as u32;
        table
            .insert_row_deferred(&[
                Value::U64(i),
                Value::U32(i32v % 10_000),
                Value::U32(i32v % 4),
                Value::U32(i32v % 100),
                Value::U64((i * 7_919) % 1_000_000),
                Value::Tag32(i32v % 64),
                Value::F64((i % 1000) as f64 / 1000.0),
            ])
            .unwrap();
    }
    table.rebuild_dirty_indexes();
    assert_eq!(table.live_count(), N as usize);

    let engine = Engine::new();
    engine.create_table(items_schema()).unwrap();
    engine.replace_table(table).unwrap();
    let table_memory = engine.snapshot().table("items").unwrap().memory_usage();
    assert!(table_memory > 0);

    // 1000 distinct existing keys updated across the row space.
    let mut rng = SplitMix64::new(1234);
    let mut seen = std::collections::BTreeSet::new();
    let mut batch = WriteBatch::new();
    while seen.len() < 1000 {
        let key = rng.next_below(N);
        if !seen.insert(key) {
            continue;
        }
        batch.push_upsert(vec![
            Value::U64(key),
            Value::U32(rng.next_below(10_000) as u32),
            Value::U32(rng.next_below(4) as u32),
            Value::U32(rng.next_below(100) as u32),
            Value::U64(rng.next_below(1_000_000)),
            Value::Tag32(rng.next_below(64) as u32),
            Value::F64(rng.next_below(1000) as f64 / 1000.0),
        ]);
    }

    ALLOCATED_BYTES.store(0, Ordering::SeqCst);
    ALLOC_COUNT.store(0, Ordering::SeqCst);
    let stats = engine.apply_batch("items", batch).unwrap();
    let allocated = ALLOCATED_BYTES.load(Ordering::SeqCst);
    let alloc_count = ALLOC_COUNT.load(Ordering::SeqCst);
    assert_eq!(stats.updated, 1000);
    assert_eq!(stats.inserted, 0);
    assert_eq!(stats.deleted, 0);

    let ratio = allocated as f64 / table_memory as f64;
    eprintln!(
        "1M-row table: memory_usage={} bytes ({} MiB), update 1k rows allocated={} bytes ({} KiB, {} allocs, {:.2}% of table)",
        table_memory,
        table_memory / (1024 * 1024),
        allocated,
        allocated / 1024,
        alloc_count,
        ratio * 100.0
    );
    assert!(
        ratio <= 0.05,
        "updating 1k rows allocated {allocated} bytes ({:.2}% of {table_memory}-byte table), target <= 5%",
        ratio * 100.0
    );

    // Correctness of the applied updates.
    let snap = engine.snapshot();
    let final_table = snap.table("items").unwrap().table();
    assert_eq!(final_table.live_count(), N as usize);
    for &key in &seen {
        let row = final_table.lookup_key(&[Value::U64(key)]).unwrap();
        assert!(row < N as u32);
        // The first key is still readable and updated; pick a handful and
        // validate row identity via the primary key column.
        assert_eq!(final_table.get_value(row, 0), Value::U64(key));
    }
    let result = snap
        .query(&QueryRequest {
            table: "items".into(),
            filters: vec![FilterRequest {
                col: ColumnRef::One("status".into()),
                op: "eq".into(),
                value: Some(json!(0)),
                include_lo: true,
                include_hi: true,
            }],
            join: None,
            select: Vec::new(),
            limit: Some(20),
            offset: 0,
            explain: false,
            format: Default::default(),
        })
        .unwrap();
    assert_eq!(result.ids.len(), 20);
}
