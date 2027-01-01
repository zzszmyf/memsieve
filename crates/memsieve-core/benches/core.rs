//! Criterion benchmarks for the memsieve core hot paths (issue #20).
//!
//! The deterministic dataset is built once per process from the same
//! SplitMix64 sequence as the `memsieve-gen` generator (issue #5):
//! `items` defaults to 1,000,000 rows and `campaigns` to 10,000 rows. Sizes
//! are parameterized with `MEMSIERVE_BENCH_ITEMS` / `MEMSIERVE_BENCH_CAMPAIGNS`.
//!
//! Criterion can be run in a short smoke configuration via
//! `--quick`/`--sample-size`/`--measurement-time` or the env vars
//! `MEMSIERVE_BENCH_SAMPLE_SIZE`, `MEMSIERVE_BENCH_MEASUREMENT_TIME` and
//! `MEMSIERVE_BENCH_WARMUP_TIME`.

use criterion::{criterion_group, criterion_main, BatchSize, Criterion};
use memsieve_core::batch::WriteBatch;
use memsieve_core::engine::Engine;
use memsieve_core::gen::{campaigns_schema, items_schema, SplitMix64, ITEM_TAG_COUNT};
use memsieve_core::query::{ColumnRef, FilterRequest, JoinKind, JoinRequest, QueryRequest};
use memsieve_core::table::Table;
use memsieve_core::value::Value;
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::OnceLock;

struct Fixture {
    engine: Engine,
    items: usize,
    campaigns: usize,
}

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|&v| v > 0)
        .unwrap_or(default)
}

fn build_items_table(rows: usize, campaigns: usize) -> Table {
    let mut table = Table::new(items_schema());
    let mut rng = SplitMix64::new(42 ^ 0x1000_0000_0000_0000);
    let campaign_bound = campaigns.max(1) as u64;
    for id in 0..rows {
        let campaign_id = rng.next_below(campaign_bound) as u32;
        let status = rng.next_below(4) as u32;
        let region = rng.next_below(100) as u32;
        let bid = rng.next_below(1_000_000);
        let tag = rng.next_below(ITEM_TAG_COUNT) as u32;
        let score = rng.next_f64();
        table
            .insert_row_deferred(&[
                Value::U64(id as u64),
                Value::U32(campaign_id),
                Value::U32(status),
                Value::U32(region),
                Value::U64(bid),
                Value::Tag32(tag),
                Value::F64(score),
            ])
            .expect("bench item row is valid");
    }
    table.rebuild_dirty_indexes();
    table
}

fn build_campaigns_table(rows: usize) -> Table {
    let mut table = Table::new(campaigns_schema());
    let mut rng = SplitMix64::new(42 ^ 0x2000_0000_0000_0000);
    for id in 0..rows {
        let active = rng.next_u64() & 1 == 0;
        let budget = rng.next_below(10_000_000);
        table
            .insert_row_deferred(&[
                Value::U32(id as u32),
                Value::Bool(active),
                Value::U64(budget),
                Value::Tag32(id as u32),
            ])
            .expect("bench campaign row is valid");
    }
    table.rebuild_dirty_indexes();
    table
}

fn build_fixture() -> Fixture {
    let items = env_usize("MEMSIERVE_BENCH_ITEMS", 1_000_000);
    let campaigns = env_usize("MEMSIERVE_BENCH_CAMPAIGNS", 10_000);
    let engine = Engine::new();
    engine
        .replace_table(build_items_table(items, campaigns))
        .expect("install items table");
    engine
        .replace_table(build_campaigns_table(campaigns))
        .expect("install campaigns table");
    Fixture {
        engine,
        items,
        campaigns,
    }
}

fn fixture() -> &'static Fixture {
    static FIXTURE: OnceLock<Fixture> = OnceLock::new();
    FIXTURE.get_or_init(build_fixture)
}

fn eq(col: &str, value: serde_json::Value) -> FilterRequest {
    FilterRequest {
        col: ColumnRef::One(col.to_string()),
        op: "eq".to_string(),
        value: Some(value),
        include_lo: true,
        include_hi: true,
    }
}

fn neq(col: &str, value: serde_json::Value) -> FilterRequest {
    FilterRequest {
        col: ColumnRef::One(col.to_string()),
        op: "neq".to_string(),
        value: Some(value),
        include_lo: true,
        include_hi: true,
    }
}

fn range(col: &str, lo: serde_json::Value, hi: serde_json::Value) -> FilterRequest {
    FilterRequest {
        col: ColumnRef::One(col.to_string()),
        op: "range".to_string(),
        value: Some(json!([lo, hi])),
        include_lo: true,
        include_hi: true,
    }
}

fn in_(col: &str, values: Vec<serde_json::Value>) -> FilterRequest {
    FilterRequest {
        col: ColumnRef::One(col.to_string()),
        op: "in".to_string(),
        value: Some(json!(values)),
        include_lo: true,
        include_hi: true,
    }
}

fn q(filters: Vec<FilterRequest>, limit: Option<usize>) -> QueryRequest {
    QueryRequest {
        table: "items".to_string(),
        filters,
        join: None,
        select: Vec::new(),
        limit,
        offset: 0,
        explain: false,
        format: Default::default(),
    }
}

fn bench_filters(c: &mut Criterion) {
    let f = fixture();
    let limit = Some(100);

    c.bench_function("filter/eq_low_cardinality", |b| {
        let req = q(vec![eq("status", json!(1))], limit);
        b.iter(|| f.engine.query(&req).expect("query ok"));
    });

    c.bench_function("filter/eq_high_cardinality", |b| {
        let req = q(vec![eq("region", json!(7))], limit);
        b.iter(|| f.engine.query(&req).expect("query ok"));
    });

    c.bench_function("filter/pk_eq", |b| {
        let req = q(vec![eq("id", json!(f.items / 2))], limit);
        b.iter(|| f.engine.query(&req).expect("query ok"));
    });

    c.bench_function("filter/range", |b| {
        let req = q(vec![range("region", json!(10), json!(20))], limit);
        b.iter(|| f.engine.query(&req).expect("query ok"));
    });

    let conj2 = vec![eq("status", json!(1)), eq("region", json!(7))];
    c.bench_function("filter/conjunction_2", |b| {
        let req = q(conj2.clone(), limit);
        b.iter(|| f.engine.query(&req).expect("query ok"));
    });

    let conj4 = vec![
        eq("status", json!(1)),
        eq("region", json!(7)),
        eq("tag", json!(3)),
        range("bid", json!(100_000), json!(500_000)),
    ];
    c.bench_function("filter/conjunction_4", |b| {
        let req = q(conj4.clone(), limit);
        b.iter(|| f.engine.query(&req).expect("query ok"));
    });

    let conj8 = vec![
        eq("status", json!(1)),
        eq("region", json!(7)),
        eq("tag", json!(3)),
        range("bid", json!(100_000), json!(500_000)),
        range("score", json!(0.25), json!(0.75)),
        eq("campaign_id", json!(42)),
        neq("id", json!(1)),
        neq("bid", json!(0)),
    ];
    c.bench_function("filter/conjunction_8", |b| {
        let req = q(conj8.clone(), limit);
        b.iter(|| f.engine.query(&req).expect("query ok"));
    });

    // Tag ids are raw `Tag32` ids in this fixture (`tag-01`/`tag-02` are the
    // human-readable names of ids 1 and 2 in the generated dataset).
    let eq_in = vec![
        eq("status", json!(1)),
        in_("region", vec![json!(1), json!(7), json!(9)]),
    ];
    c.bench_function("filter/eq_in_limit100", |b| {
        let req = q(eq_in.clone(), limit);
        b.iter(|| f.engine.query(&req).expect("query ok"));
    });
    c.bench_function("filter/eq_in_nolimit", |b| {
        let req = q(eq_in.clone(), None);
        b.iter(|| f.engine.query(&req).expect("query ok"));
    });

    let conjunction4 = vec![
        eq("status", json!(1)),
        in_("region", vec![json!(1), json!(7), json!(9)]),
        range("bid", json!(100_000), json!(400_000)),
        in_("tag", vec![json!(1), json!(2)]),
    ];
    c.bench_function("filter/conjunction4_limit100", |b| {
        let req = q(conjunction4.clone(), limit);
        b.iter(|| f.engine.query(&req).expect("query ok"));
    });
    c.bench_function("filter/conjunction4_nolimit", |b| {
        let req = q(conjunction4.clone(), None);
        b.iter(|| f.engine.query(&req).expect("query ok"));
    });
}

fn bench_join(c: &mut Criterion) {
    let f = fixture();
    let mut on = BTreeMap::new();
    on.insert("items.campaign_id".to_string(), "campaigns.id".to_string());
    let req = QueryRequest {
        table: "items".to_string(),
        filters: vec![eq("status", json!(1)), eq("region", json!(7))],
        join: Some(JoinRequest {
            table: "campaigns".to_string(),
            on,
            kind: JoinKind::Inner,
            filters: vec![eq("active", json!(true))],
        }),
        select: Vec::new(),
        limit: Some(100),
        offset: 0,
        explain: false,
        format: Default::default(),
    };
    c.bench_function("join/inner", |b| {
        b.iter(|| f.engine.query(&req).expect("query ok"));
    });
}

fn bench_json(c: &mut Criterion) {
    let f = fixture();
    let conj2 = r#"{"table":"items","filters":[{"col":"status","op":"eq","value":1},{"col":"region","op":"eq","value":7}],"limit":100}"#;
    c.bench_function("json/query_json_conjunction_2", |b| {
        b.iter(|| f.engine.query_json(conj2).expect("query_json ok"));
    });
    let pk = format!(
        r#"{{"table":"items","filters":[{{"col":"id","op":"eq","value":{}}}],"limit":100}}"#,
        f.items / 2
    );
    c.bench_function("json/query_json_pk_eq", |b| {
        b.iter(|| f.engine.query_json(&pk).expect("query_json ok"));
    });
    let join = r#"{"table":"items","filters":[{"col":"status","op":"eq","value":1},{"col":"region","op":"eq","value":7}],"join":{"table":"campaigns","on":{"items.campaign_id":"campaigns.id"},"kind":"inner","filters":[{"col":"active","op":"eq","value":true}]},"limit":100}"#;
    c.bench_function("json/query_json_join_inner", |b| {
        b.iter(|| f.engine.query_json(join).expect("query_json ok"));
    });
}

fn bench_updates(c: &mut Criterion) {
    let f = fixture();
    for (label, ops) in [
        ("update/apply_batch_1k", 1_000usize),
        ("update/apply_batch_10k", 10_000),
    ] {
        let mut rng = SplitMix64::new(0x9e37_79b9 ^ ops as u64);
        let mut seen = std::collections::BTreeSet::new();
        let mut batch = WriteBatch::new();
        while seen.len() < ops && seen.len() < f.items {
            let key = rng.next_below(f.items as u64);
            if !seen.insert(key) {
                continue;
            }
            let row = [
                Value::U64(key),
                Value::U32(rng.next_below(f.campaigns.max(1) as u64) as u32),
                Value::U32(rng.next_below(4) as u32),
                Value::U32(rng.next_below(100) as u32),
                Value::U64(rng.next_below(1_000_000)),
                Value::Tag32(rng.next_below(ITEM_TAG_COUNT) as u32),
                Value::F64(rng.next_f64()),
            ];
            batch.push_upsert(row.to_vec());
        }
        c.bench_function(label, |b| {
            b.iter_batched(
                || batch.clone(),
                |batch| {
                    f.engine
                        .apply_batch("items", batch)
                        .expect("apply batch ok");
                },
                BatchSize::SmallInput,
            );
        });
    }
}

fn criterion_config() -> Criterion {
    let mut c = Criterion::default().configure_from_args();
    if let Ok(v) = std::env::var("MEMSIERVE_BENCH_SAMPLE_SIZE") {
        if let Ok(n) = v.parse::<usize>() {
            c = c.sample_size(n.max(10));
        }
    }
    if let Ok(v) = std::env::var("MEMSIERVE_BENCH_MEASUREMENT_TIME") {
        if let Ok(secs) = v.parse::<f64>() {
            c = c.measurement_time(std::time::Duration::from_secs_f64(secs));
        }
    }
    if let Ok(v) = std::env::var("MEMSIERVE_BENCH_WARMUP_TIME") {
        if let Ok(secs) = v.parse::<f64>() {
            c = c.warm_up_time(std::time::Duration::from_secs_f64(secs));
        }
    }
    c
}

fn benches(c: &mut Criterion) {
    bench_filters(c);
    bench_join(c);
    bench_json(c);
    bench_updates(c);
}

criterion_group! {
    name = core_benches;
    config = criterion_config();
    targets = benches
}
criterion_main!(core_benches);
