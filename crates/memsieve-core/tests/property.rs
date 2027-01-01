//! Randomized differential tests against the naive oracle and fresh index
//! rebuilds. Default case count is 128 per suite; override with
//! `MEMSIERVE_PROPTEST_CASES` or `PROPTEST_CASES`.

use memsieve_core::batch::{ApplyStats, WriteBatch, WriteOp};
use memsieve_core::fixtures::{all_types_schema, populate_table, random_batch, random_row};
use memsieve_core::gen::SplitMix64;
use memsieve_core::index::{BitmapIndex, ClusterIndex, PrimaryIndex};
use memsieve_core::oracle::NaiveTable;
use memsieve_core::query::{execute, JoinKind, JoinSpec, OutputFormat, Predicate, Query};
use memsieve_core::schema::{ColumnType, TableSchema};
use memsieve_core::table::Table;
use memsieve_core::value::{Dictionary, RowId, Value};
use proptest::prelude::*;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

fn cases() -> u32 {
    std::env::var("MEMSIERVE_PROPTEST_CASES")
        .or_else(|_| std::env::var("PROPTEST_CASES"))
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(128)
}

fn eq(col: &str, value: Value) -> Predicate {
    Predicate::Eq {
        col: col.into(),
        value,
    }
}

fn in_(col: &str, values: Vec<Value>) -> Predicate {
    Predicate::In {
        col: col.into(),
        values,
    }
}

fn range(col: &str, lo: Option<Value>, hi: Option<Value>, il: bool, ih: bool) -> Predicate {
    Predicate::Range {
        col: col.into(),
        lo,
        hi,
        include_lo: il,
        include_hi: ih,
    }
}

#[derive(Debug, Clone)]
enum PredSpec {
    EqGrp(u32),
    InStatus(Vec<u32>),
    RangeU64(Option<u64>, Option<u64>, bool, bool),
    EqFlag(bool),
    EqTag(u32),
    NeqI64(i64),
    RangeF64(Option<f64>, Option<f64>, bool, bool),
    EqId(u32),
    CompositeGrpStatus(u32, u32),
    CompositeStatus(u32),
    CompositeGrp(u32),
}

fn pred_spec_strategy() -> impl Strategy<Value = PredSpec> {
    prop_oneof![
        (0u32..8).prop_map(PredSpec::EqGrp),
        prop::collection::vec(0u32..6, 0..4).prop_map(PredSpec::InStatus),
        (
            prop::option::of(0u64..1100),
            prop::option::of(0u64..1100),
            any::<bool>(),
            any::<bool>()
        )
            .prop_map(|(lo, hi, il, ih)| PredSpec::RangeU64(lo, hi, il, ih)),
        any::<bool>().prop_map(PredSpec::EqFlag),
        (0u32..10).prop_map(PredSpec::EqTag),
        (-23i64..23).prop_map(PredSpec::NeqI64),
        (
            prop::option::of(-55.0f64..55.0f64),
            prop::option::of(-55.0f64..55.0f64),
            any::<bool>(),
            any::<bool>()
        )
            .prop_map(|(lo, hi, il, ih)| PredSpec::RangeF64(lo, hi, il, ih)),
        (0u32..60).prop_map(PredSpec::EqId),
        (0u32..6, 0u32..4).prop_map(|(a, b)| PredSpec::CompositeGrpStatus(a, b)),
        (0u32..4).prop_map(PredSpec::CompositeStatus),
        (0u32..6).prop_map(PredSpec::CompositeGrp),
    ]
}

fn spec_to_pred(s: &PredSpec) -> Predicate {
    match s {
        PredSpec::EqGrp(v) => eq("grp", Value::U32(*v)),
        PredSpec::InStatus(vs) => in_(
            "status",
            vs.iter().map(|&v| Value::U32(v)).collect::<Vec<_>>(),
        ),
        PredSpec::RangeU64(lo, hi, il, ih) => {
            range("u64", lo.map(Value::U64), hi.map(Value::U64), *il, *ih)
        }
        PredSpec::EqFlag(v) => eq("flag", Value::Bool(*v)),
        PredSpec::EqTag(v) => eq("tag", Value::Tag32(*v)),
        PredSpec::NeqI64(v) => Predicate::Neq {
            col: "i64".into(),
            value: Value::I64(*v),
        },
        PredSpec::RangeF64(lo, hi, il, ih) => {
            range("f64", lo.map(Value::F64), hi.map(Value::F64), *il, *ih)
        }
        PredSpec::EqId(v) => eq("id", Value::U32(*v)),
        PredSpec::CompositeGrpStatus(a, b) => Predicate::CompositeEq {
            cols: vec!["grp".into(), "status".into()],
            values: vec![Value::U32(*a), Value::U32(*b)],
        },
        PredSpec::CompositeStatus(v) => Predicate::CompositeEq {
            cols: vec!["status".into()],
            values: vec![Value::U32(*v)],
        },
        PredSpec::CompositeGrp(v) => Predicate::CompositeEq {
            cols: vec!["grp".into()],
            values: vec![Value::U32(*v)],
        },
    }
}

fn table_live_by_key(table: &Table) -> BTreeMap<Vec<Value>, BTreeMap<String, Value>> {
    let schema = table.schema();
    table
        .store()
        .iter_live()
        .map(|row| {
            let vals = table.get_row(row).unwrap();
            let map: BTreeMap<String, Value> = schema
                .columns()
                .iter()
                .zip(vals)
                .map(|(c, v)| (c.name.clone(), v))
                .collect();
            let key: Vec<Value> = schema.primary_key().iter().map(|name| map[name]).collect();
            (key, map)
        })
        .collect()
}

proptest! {
    #![proptest_config(ProptestConfig { cases: cases(), ..ProptestConfig::default() })]

    #[test]
    fn random_schemas_and_predicates_match_oracle(
        seed in any::<u64>(),
        rows in 0usize..50,
        specs in prop::collection::vec(pred_spec_strategy(), 0..6),
    ) {
        let mut dict = Dictionary::new();
        let schema = all_types_schema("fact");
        let mut table = Table::new(schema);
        populate_table(&mut table, &mut dict, rows, seed);
        let naive = NaiveTable::from_table(&table);
        let preds: Vec<Predicate> = specs.iter().map(spec_to_pred).collect();
        let mut query = Query::new("fact");
        query.filters = preds.clone();
        let res = execute(&table, None, &dict, &query).unwrap();
        let want = naive.filter(&preds);
        prop_assert_eq!(res.ids, want);

        // Also verify limit/offset on a prefix of the naive result.
        let mut limited = Query::new("fact");
        limited.filters = preds;
        limited.offset = 3;
        limited.limit = Some(7);
        let got = execute(&table, None, &dict, &limited).unwrap();
        let naive_res = execute(&table, None, &dict, &query).unwrap();
        let start = 3.min(naive_res.ids.len());
        let end = (start + 7).min(naive_res.ids.len());
        prop_assert_eq!(got.ids, naive_res.ids[start..end].to_vec());
    }

    #[test]
    fn random_joins_match_nested_loop_oracle(
        seed in any::<u64>(),
        rows in 0usize..45,
        local_specs in prop::collection::vec(pred_spec_strategy(), 0..5),
        remote_active in prop::option::of(any::<bool>()),
        budget_lo in prop::option::of(0u64..500),
        budget_hi in prop::option::of(0u64..500),
        id_filter in prop::option::of(0u32..6),
        left in any::<bool>(),
        limit in prop::option::of(0usize..12),
        offset in 0usize..6,
    ) {
        let mut dict = Dictionary::new();
        let local_schema = all_types_schema("fact");
        let mut local = Table::new(local_schema);
        populate_table(&mut local, &mut dict, rows, seed);
        let remote_schema = TableSchema::builder("dim")
            .columns([
                ("id", ColumnType::U32),
                ("active", ColumnType::Bool),
                ("budget", ColumnType::U64),
                ("label", ColumnType::Tag32),
            ])
            .primary_key(["id"])
            .bitmap_columns(["active", "budget"])
            .build()
            .unwrap();
        let mut remote = Table::new(remote_schema);
        for i in 0..4u32 {
            let label = dict.intern(&format!("dim-{i}"));
            remote
                .insert_row(&[
                    Value::U32(i),
                    Value::Bool(i % 2 == 0),
                    Value::U64(i as u64 * 100),
                    Value::Tag32(label),
                ])
                .unwrap();
        }
        let local_naive = NaiveTable::from_table(&local);
        let remote_naive = NaiveTable::from_table(&remote);
        let local_preds: Vec<Predicate> =
            local_specs.iter().map(spec_to_pred).collect();
        let mut remote_preds = Vec::new();
        if let Some(a) = remote_active {
            remote_preds.push(eq("active", Value::Bool(a)));
        }
        if budget_lo.is_some() || budget_hi.is_some() {
            remote_preds.push(range(
                "budget",
                budget_lo.map(Value::U64),
                budget_hi.map(Value::U64),
                true,
                true,
            ));
        }
        if let Some(id) = id_filter {
            remote_preds.push(eq("id", Value::U32(id)));
        }
        let kind = if left { JoinKind::Left } else { JoinKind::Inner };
        let join = JoinSpec {
            table: "dim".into(),
            local_columns: vec!["grp".into()],
            remote_columns: vec!["id".into()],
            kind,
            filters: remote_preds.clone(),
        };
        let mut query = Query::new("fact");
        query.filters = local_preds.clone();
        query.join = Some(join.clone());
        query.limit = limit;
        query.offset = offset;
        query.format = OutputFormat::Rows;
        query.select = vec!["id".into(), "dim.id".into()];
        let res = execute(&local, Some(&remote), &dict, &query).unwrap();
        let want_all = local_naive.join(&remote_naive, &join, &local_preds);
        let start = offset.min(want_all.len());
        let end = match limit {
            Some(l) => start.saturating_add(l).min(want_all.len()),
            None => want_all.len(),
        };
        let want = &want_all[start..end];
        prop_assert_eq!(
            res.ids.clone(),
            want.iter().map(|(l, _)| *l).collect::<Vec<_>>()
        );
        let rows = res.rows.unwrap();
        prop_assert_eq!(rows.len(), want.len());
        for (row, (lid, rid)) in rows.iter().zip(want) {
            let lmap = local_naive.row(*lid).unwrap();
            prop_assert_eq!(&row["id"], &lmap["id"].to_json(None));
            match rid {
                Some(r) => {
                    let rmap = remote_naive.row(*r).unwrap();
                    prop_assert_eq!(&row["dim.id"], &rmap["id"].to_json(None));
                }
                None => prop_assert!(row["dim.id"].is_null()),
            }
        }
    }

    #[test]
    fn index_maintenance_matches_fresh_rebuild_and_oracle(
        seed in any::<u64>(),
        initial_rows in 0usize..30,
        batch_seeds in prop::collection::vec(any::<u64>(), 0..3),
        ops_counts in prop::collection::vec(0usize..25, 0..3),
    ) {
        let mut dict = Dictionary::new();
        let schema = all_types_schema("fact");
        let mut table = Table::new(schema.clone());
        populate_table(&mut table, &mut dict, initial_rows, seed);
        let mut naive = NaiveTable::from_table(&table);
        for (i, &bs) in batch_seeds.iter().enumerate() {
            let ops = ops_counts.get(i).copied().unwrap_or(10);
            let batch = random_batch(bs ^ seed, ops, 40, &mut dict);
            let stats_engine = table.apply_batch(&batch).unwrap();
            let stats_naive = naive.apply_batch(&batch);
            prop_assert_eq!(stats_engine, stats_naive);
        }
        // Content agrees with the naive model (keyed by primary key).
        prop_assert_eq!(table_live_by_key(&table), naive.live_by_key());
        table.check_invariants().map_err(proptest::test_runner::TestCaseError::fail)?;

        let store = table.store();
        let schema = table.schema();

        // Primary index equals fresh rebuild.
        let pk_cols = schema.primary_key_columns().to_vec();
        let pk_types: Vec<ColumnType> = pk_cols
            .iter()
            .map(|&c| schema.columns()[c].ty)
            .collect();
        let mut fresh_primary = PrimaryIndex::new(pk_types);
        fresh_primary
            .rebuild_from_columns(store, &pk_cols)
            .unwrap();
        fresh_primary
            .check_invariants(store, &pk_cols)
            .map_err(proptest::test_runner::TestCaseError::fail)?;
        prop_assert_eq!(fresh_primary.len(), table.primary_index().len());
        for row in store.iter_live() {
            let vals = store.get_row(row).unwrap();
            let key: Vec<Value> = pk_cols.iter().map(|&c| vals[c]).collect();
            prop_assert_eq!(
                fresh_primary.get(&key).unwrap(),
                table.primary_index().get(&key).unwrap()
            );
            prop_assert_eq!(table.primary_index().get(&key).unwrap(), Some(row));
        }

        // Every cluster index equals a fresh rebuild.
        prop_assert_eq!(table.cluster_indexes().len(), schema.cluster_keys().len());
        for (i, spec) in schema.cluster_keys().iter().enumerate() {
            let mut fresh = ClusterIndex::new(schema, spec).unwrap();
            fresh.rebuild_from_store(store).unwrap();
            fresh
                .check_invariants(store)
                .map_err(proptest::test_runner::TestCaseError::fail)?;
            let inc = &table.cluster_indexes()[i];
            inc.check_invariants(store)
                .map_err(proptest::test_runner::TestCaseError::fail)?;
            prop_assert_eq!(fresh.len(), inc.len());
            prop_assert_eq!(
                fresh.scan_all().collect::<Vec<_>>(),
                inc.scan_all().collect::<Vec<_>>()
            );
        }

        // Every bitmap index equals a fresh rebuild.
        for &col in schema.bitmap_columns() {
            let ty = schema.column_type_at(col).unwrap();
            let mut fresh = BitmapIndex::new(col, ty);
            fresh.rebuild_from_column(store).unwrap();
            fresh
                .check_invariants(store)
                .map_err(proptest::test_runner::TestCaseError::fail)?;
            let inc = table.bitmap_index_for_column(col).unwrap();
            inc.check_invariants(store)
                .map_err(proptest::test_runner::TestCaseError::fail)?;
            prop_assert_eq!(fresh.distinct_count(), inc.distinct_count());
            prop_assert_eq!(fresh.total_cardinality(), inc.total_cardinality());
            let all_fresh: Vec<u32> = fresh
                .range_bitmap(Bound::Unbounded, Bound::Unbounded)
                .iter()
                .collect();
            let all_inc: Vec<u32> = inc
                .range_bitmap(Bound::Unbounded, Bound::Unbounded)
                .iter()
                .collect();
            prop_assert_eq!(all_fresh, all_inc);
            for row in store.iter_live() {
                let v = store.get_value_checked(row, col).unwrap();
                prop_assert_eq!(fresh.cardinality(v), inc.cardinality(v));
                prop_assert_eq!(
                    fresh.eq_bitmap(v).map(|b| b.len()),
                    inc.eq_bitmap(v).map(|b| b.len())
                );
            }
        }
    }

    #[test]
    fn write_batch_apply_equals_row_by_row_and_oracle(
        seed in any::<u64>(),
        initial_rows in 0usize..25,
        ops in 0usize..35,
        batch_seed in any::<u64>(),
    ) {
        let mut dict = Dictionary::new();
        let schema = all_types_schema("fact");
        let mut base = Table::new(schema);
        populate_table(&mut base, &mut dict, initial_rows, seed);
        let batch: WriteBatch = random_batch(batch_seed, ops, 35, &mut dict);

        // Engine: batch apply.
        let mut t_batch = base.clone();
        let stats_batch: ApplyStats = t_batch.apply_batch(&batch).unwrap();

        // Engine: row-by-row apply using the public single-row APIs.
        let mut t_row = base.clone();
        let mut stats_row = ApplyStats::default();
        for op in &batch.ops {
            match op {
                WriteOp::Upsert(vals) => {
                    match t_row.upsert_row(vals).unwrap() {
                        memsieve_core::table::UpsertOutcome::Inserted(_) => {
                            stats_row.inserted += 1
                        }
                        memsieve_core::table::UpsertOutcome::Updated(_) => {
                            stats_row.updated += 1
                        }
                    }
                }
                WriteOp::Delete(key) => {
                    if t_row.delete_by_key(key).unwrap() {
                        stats_row.deleted += 1;
                    }
                }
            }
        }
        prop_assert_eq!(stats_batch, stats_row);
        prop_assert_eq!(t_batch.live_count(), t_row.live_count());
        prop_assert_eq!(t_batch.row_count(), t_row.row_count());
        for id in 0..t_batch.row_count() as RowId {
            prop_assert_eq!(
                t_batch.store().is_alive(id),
                t_row.store().is_alive(id)
            );
            if t_batch.store().is_alive(id) {
                prop_assert_eq!(t_batch.get_row(id).unwrap(), t_row.get_row(id).unwrap());
            }
        }
        t_batch
            .check_invariants()
            .map_err(proptest::test_runner::TestCaseError::fail)?;
        t_row
            .check_invariants()
            .map_err(proptest::test_runner::TestCaseError::fail)?;

        // Naive oracle agrees on stats and logical content.
        let mut naive = NaiveTable::from_table(&base);
        let stats_naive = naive.apply_batch(&batch);
        prop_assert_eq!(stats_batch, stats_naive);
        prop_assert_eq!(table_live_by_key(&t_batch), naive.live_by_key());
    }

    #[test]
    fn random_duplicate_heavy_rows_keep_unique_keys(
        seed in any::<u64>(),
        ops in 1usize..40,
    ) {
        let mut dict = Dictionary::new();
        let schema = all_types_schema("fact");
        let mut table = Table::new(schema);
        let mut rng = SplitMix64::new(seed);
        let mut seen = BTreeSet::new();
        for _ in 0..ops {
            let id = rng.next_below(6) as u32;
            let vals = random_row(&mut rng, &mut dict, id);
            let outcome = table.upsert_row(&vals).unwrap();
            match outcome {
                memsieve_core::table::UpsertOutcome::Inserted(_) => {
                    assert!(seen.insert(id));
                }
                memsieve_core::table::UpsertOutcome::Updated(_) => {}
            }
            table.check_invariants().unwrap();
            let live_ids: Vec<u32> = table.store().iter_live().collect();
            prop_assert_eq!(live_ids.len(), seen.len());
        }
    }
}
