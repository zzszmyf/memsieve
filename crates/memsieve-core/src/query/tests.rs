use super::*;
use crate::query::plan::IndexKind;
use crate::schema::{ClusterKey, ColumnType, TableSchema};
use crate::table::Table;
use crate::value::{Dictionary, Value};
use proptest::prelude::*;
use serde_json::json;

struct Fixture {
    table: Table,
    dict: Dictionary,
}

fn build_fixture(rows: usize) -> Fixture {
    let mut dict = Dictionary::new();
    for t in 0..8 {
        dict.intern(&format!("t{t}"));
    }
    let schema = TableSchema::builder("items")
        .columns([
            ("id", ColumnType::U64),
            ("campaign_id", ColumnType::U32),
            ("status", ColumnType::U32),
            ("region", ColumnType::U32),
            ("bid", ColumnType::U64),
            ("tag", ColumnType::Tag32),
            ("score", ColumnType::F64),
            ("active", ColumnType::Bool),
            ("delta", ColumnType::I64),
        ])
        .primary_key(["id"])
        .cluster_key(ClusterKey::new(["campaign_id"], ["bid"], false))
        .bitmap_columns(["status", "region", "tag", "active", "bid"])
        .build()
        .unwrap();
    let mut table = Table::new(schema);
    for i in 0..rows {
        let vals = vec![
            Value::U64(i as u64),
            Value::U32((i * 7 % 12) as u32),
            Value::U32(((i * 5 + 1) % 4) as u32),
            Value::U32((i * 13 % 30) as u32),
            Value::U64((i as u64 * 7919) % 1000),
            Value::Tag32(((i * 3) % 8) as u32),
            Value::F64(((i * 37) % 200) as f64 / 10.0),
            Value::Bool(i % 3 == 0),
            Value::I64((i as i64 % 21) - 10),
        ];
        table.insert_row(&vals).unwrap();
    }
    Fixture { table, dict }
}

fn fixture() -> Fixture {
    build_fixture(240)
}

fn eq(col: &str, value: Value) -> Predicate {
    Predicate::Eq {
        col: col.into(),
        value,
    }
}

fn neq(col: &str, value: Value) -> Predicate {
    Predicate::Neq {
        col: col.into(),
        value,
    }
}

fn range(
    col: &str,
    lo: Option<Value>,
    hi: Option<Value>,
    include_lo: bool,
    include_hi: bool,
) -> Predicate {
    Predicate::Range {
        col: col.into(),
        lo,
        hi,
        include_lo,
        include_hi,
    }
}

fn in_(col: &str, values: Vec<Value>) -> Predicate {
    Predicate::In {
        col: col.into(),
        values,
    }
}

fn composite_eq(cols: &[&str], values: Vec<Value>) -> Predicate {
    Predicate::CompositeEq {
        cols: cols.iter().map(|s| s.to_string()).collect(),
        values,
    }
}

fn query(filters: Vec<Predicate>) -> Query {
    Query {
        table: "items".into(),
        filters,
        join: None,
        select: vec![],
        limit: None,
        offset: 0,
        explain: false,
        format: OutputFormat::Ids,
    }
}

// Deliberately independent naive predicate evaluator used as a local oracle.
fn naive_value_match(pred: &Predicate, row: &[Value], schema: &TableSchema) -> bool {
    let get = |name: &str| -> Value {
        let idx = schema.column_index(name).unwrap();
        row[idx]
    };
    match pred {
        Predicate::Eq { col, value } => get(col) == *value,
        Predicate::Neq { col, value } => get(col) != *value,
        Predicate::In { col, values } => {
            let v = get(col);
            values.contains(&v)
        }
        Predicate::Range {
            col,
            lo,
            hi,
            include_lo,
            include_hi,
        } => {
            let v = get(col);
            let lo_ok = match lo {
                None => true,
                Some(l) => {
                    if *include_lo {
                        v >= *l
                    } else {
                        v > *l
                    }
                }
            };
            let hi_ok = match hi {
                None => true,
                Some(h) => {
                    if *include_hi {
                        v <= *h
                    } else {
                        v < *h
                    }
                }
            };
            lo_ok && hi_ok
        }
        Predicate::CompositeEq { cols, values } => {
            cols.iter().zip(values).all(|(c, val)| get(c) == *val)
        }
    }
}

fn naive_ids(table: &Table, preds: &[Predicate]) -> Vec<u32> {
    let schema = table.schema();
    table
        .store()
        .iter_live()
        .filter(|&row| {
            let row_vals = table.get_row(row).unwrap();
            preds
                .iter()
                .all(|p| naive_value_match(p, &row_vals, schema))
        })
        .collect()
}

fn ids_of(fx: &Fixture, preds: Vec<Predicate>) -> Vec<u32> {
    let res = execute(&fx.table, None, &fx.dict, &query(preds)).unwrap();
    res.ids
}

#[test]
fn eq_in_range_neq_and_residual() {
    let fx = fixture();
    let preds = vec![eq("status", Value::U32(1))];
    assert_eq!(ids_of(&fx, preds.clone()), naive_ids(&fx.table, &preds));

    let preds = vec![in_(
        "region",
        vec![Value::U32(3), Value::U32(7), Value::U32(9)],
    )];
    assert_eq!(ids_of(&fx, preds.clone()), naive_ids(&fx.table, &preds));

    let preds = vec![range(
        "bid",
        Some(Value::U64(100)),
        Some(Value::U64(500)),
        true,
        true,
    )];
    assert_eq!(ids_of(&fx, preds.clone()), naive_ids(&fx.table, &preds));

    let preds = vec![range(
        "bid",
        Some(Value::U64(100)),
        Some(Value::U64(500)),
        false,
        false,
    )];
    assert_eq!(ids_of(&fx, preds.clone()), naive_ids(&fx.table, &preds));

    let preds = vec![range("bid", Some(Value::U64(900)), None, true, true)];
    assert_eq!(ids_of(&fx, preds.clone()), naive_ids(&fx.table, &preds));

    let preds = vec![range("bid", None, Some(Value::U64(50)), true, false)];
    assert_eq!(ids_of(&fx, preds.clone()), naive_ids(&fx.table, &preds));

    let preds = vec![neq("delta", Value::I64(0))];
    assert_eq!(ids_of(&fx, preds.clone()), naive_ids(&fx.table, &preds));

    // residual (non-indexed) equality
    let preds = vec![eq("score", Value::F64(3.7))];
    assert_eq!(ids_of(&fx, preds.clone()), naive_ids(&fx.table, &preds));

    // residual range on I64
    let preds = vec![range(
        "delta",
        Some(Value::I64(-3)),
        Some(Value::I64(4)),
        true,
        false,
    )];
    assert_eq!(ids_of(&fx, preds.clone()), naive_ids(&fx.table, &preds));
}

#[test]
fn composite_key_predicates() {
    let fx = fixture();
    // full primary key (single column)
    let preds = vec![composite_eq(&["id"], vec![Value::U64(17)])];
    assert_eq!(ids_of(&fx, preds.clone()), vec![17]);
    assert_eq!(
        ids_of(&fx, preds),
        naive_ids(&fx.table, &[composite_eq(&["id"], vec![Value::U64(17)])])
    );
    // missing key
    assert!(ids_of(&fx, vec![composite_eq(&["id"], vec![Value::U64(9999)])]).is_empty());
    // cluster prefix (hash column campaign_id)
    let preds = vec![composite_eq(&["campaign_id"], vec![Value::U32(3)])];
    assert_eq!(ids_of(&fx, preds.clone()), naive_ids(&fx.table, &preds));
    // composite key not matching any index falls back to residual
    let preds = vec![composite_eq(
        &["campaign_id", "status"],
        vec![Value::U32(3), Value::U32(1)],
    )];
    assert_eq!(ids_of(&fx, preds.clone()), naive_ids(&fx.table, &preds));

    // multi-column primary key + composite cluster hash in a second table
    let mut t = Table::new(
        TableSchema::builder("multi")
            .columns([
                ("a", ColumnType::U32),
                ("b", ColumnType::U32),
                ("h1", ColumnType::U32),
                ("h2", ColumnType::U32),
                ("c", ColumnType::I64),
                ("v", ColumnType::U64),
            ])
            .primary_key(["a", "b"])
            .cluster_key(ClusterKey::new(["h1", "h2"], ["c"], true))
            .bitmap_columns(["h1"])
            .build()
            .unwrap(),
    );
    for i in 0..30u32 {
        t.insert_row(&[
            Value::U32(i % 4),
            Value::U32(i / 4),
            Value::U32(i % 3),
            Value::U32(i % 2),
            Value::I64(i as i64 - 15),
            Value::U64(i as u64),
        ])
        .unwrap();
    }
    let d = Dictionary::new();
    let mut q = query(vec![composite_eq(
        &["a", "b"],
        vec![Value::U32(1), Value::U32(2)],
    )]);
    q.table = "multi".into();
    let res = execute(&t, None, &d, &q).unwrap();
    assert_eq!(res.ids, vec![9]);
    let mut q = query(vec![composite_eq(
        &["h2", "h1"],
        vec![Value::U32(1), Value::U32(0)],
    )]);
    q.table = "multi".into();
    let res = execute(&t, None, &d, &q).unwrap();
    let mut want: Vec<u32> = (0..30).filter(|i| i % 3 == 0 && i % 2 == 1).collect();
    want.sort();
    assert_eq!(res.ids, want);
}

#[test]
fn conjunctions_empty_filters_and_contradictions() {
    let fx = fixture();
    // empty filter list -> all live rows
    let res = execute(&fx.table, None, &fx.dict, &query(vec![])).unwrap();
    let all: Vec<u32> = fx.table.store().iter_live().collect();
    assert_eq!(res.ids, all);

    let preds = vec![
        in_("status", vec![Value::U32(0), Value::U32(1), Value::U32(2)]),
        neq("region", Value::U32(5)),
        range(
            "bid",
            Some(Value::U64(100)),
            Some(Value::U64(900)),
            true,
            false,
        ),
        eq("active", Value::Bool(true)),
        eq("tag", Value::Tag32(2)),
        range(
            "delta",
            Some(Value::I64(-5)),
            Some(Value::I64(5)),
            true,
            true,
        ),
    ];
    assert_eq!(ids_of(&fx, preds.clone()), naive_ids(&fx.table, &preds));

    // contradictory indexed predicates
    let preds = vec![eq("status", Value::U32(1)), eq("status", Value::U32(2))];
    assert!(ids_of(&fx, preds).is_empty());

    // contradictory residual predicate
    let preds = vec![eq("delta", Value::I64(100))];
    assert!(ids_of(&fx, preds).is_empty());

    // three-way contradiction on disjoint bitmaps
    let preds = vec![
        eq("status", Value::U32(0)),
        eq("region", Value::U32(0)),
        eq("active", Value::Bool(false)),
        in_("tag", vec![Value::Tag32(0), Value::Tag32(1)]),
    ];
    assert_eq!(ids_of(&fx, preds.clone()), naive_ids(&fx.table, &preds));
}

#[test]
fn limit_offset_and_zero_limit() {
    let fx = fixture();
    let preds = vec![in_("status", vec![Value::U32(0), Value::U32(1)])];
    let all = naive_ids(&fx.table, &preds);
    assert!(all.len() > 20);
    let mut q = query(preds.clone());
    q.limit = Some(10);
    q.offset = 5;
    let res = execute(&fx.table, None, &fx.dict, &q).unwrap();
    assert_eq!(res.ids, all[5..15].to_vec());

    let mut q = query(preds.clone());
    q.limit = Some(0);
    let res = execute(&fx.table, None, &fx.dict, &q).unwrap();
    assert!(res.ids.is_empty());

    let mut q = query(preds.clone());
    q.offset = all.len() + 10;
    let res = execute(&fx.table, None, &fx.dict, &q).unwrap();
    assert!(res.ids.is_empty());

    let mut q = query(preds);
    q.limit = Some(usize::MAX);
    let res = execute(&fx.table, None, &fx.dict, &q).unwrap();
    assert_eq!(res.ids, all);
}

#[test]
fn rows_format_projects_selected_columns() {
    let fx = fixture();
    let preds = vec![eq("status", Value::U32(1))];
    let expected_ids = naive_ids(&fx.table, &preds);
    let mut q = query(preds);
    q.format = OutputFormat::Rows;
    q.select = vec![
        "items.id".into(),
        "items.bid".into(),
        "items.tag".into(),
        "active".into(),
    ];
    q.limit = Some(5);
    let res = execute(&fx.table, None, &fx.dict, &q).unwrap();
    assert_eq!(res.ids, expected_ids[..5].to_vec());
    let rows = res.rows.unwrap();
    assert_eq!(rows.len(), 5);
    for (row_json, &row_id) in rows.iter().zip(&res.ids) {
        let vals = fx.table.get_row(row_id).unwrap();
        assert_eq!(row_json["items.id"], json!(vals[0].to_json(None)));
        assert_eq!(row_json["items.bid"], json!(vals[4].to_json(None)));
        assert_eq!(
            row_json["items.tag"],
            json!(fx.dict.resolve(match vals[5] {
                Value::Tag32(id) => id,
                _ => unreachable!(),
            }))
        );
        assert_eq!(row_json["active"], json!(vals[7].to_json(None)));
    }
    // ids-only format has no rows
    let mut q = query(vec![eq("status", Value::U32(1))]);
    q.format = OutputFormat::Ids;
    let res = execute(&fx.table, None, &fx.dict, &q).unwrap();
    assert!(res.rows.is_none());

    // invalid select column
    let mut q = query(vec![]);
    q.format = OutputFormat::Rows;
    q.select = vec!["items.nope".into()];
    let err = execute(&fx.table, None, &fx.dict, &q).unwrap_err();
    assert!(matches!(err, QueryError::UnknownColumn(ref c) if c == "nope"));
}

#[test]
fn plan_driver_and_index_choices() {
    let fx = fixture();
    let q = query(vec![
        neq("delta", Value::I64(0)),
        range(
            "bid",
            Some(Value::U64(100)),
            Some(Value::U64(500)),
            true,
            true,
        ),
        eq("status", Value::U32(1)),
    ]);
    let p = plan(&fx.table, None, &q).unwrap();
    assert_eq!(p.predicates.len(), 3);
    assert_eq!(p.predicates[0].index, None); // residual
    assert_eq!(p.predicates[1].index, Some(IndexKind::Bitmap { column: 4 }));
    assert_eq!(p.predicates[2].index, Some(IndexKind::Bitmap { column: 2 }));
    // driver is the smaller indexed cardinality (status eq vs bid range)
    let drv = p.driver.unwrap();
    assert!(drv == 2 || drv == 1);
    let est = |i: usize| p.predicates[i].estimate;
    assert!(est(drv) <= est(if drv == 1 { 2 } else { 1 }));
    // intersection order is ascending estimate
    let order_est: Vec<u64> = p
        .intersection_order
        .iter()
        .map(|&i| p.predicates[i].estimate)
        .collect();
    assert!(order_est.windows(2).all(|w| w[0] <= w[1]));
    assert_eq!(p.intersection_order[0], drv);
    assert_eq!(p.final_estimate, est(drv));

    // primary key eq -> primary_hash estimate 1
    let q = query(vec![eq("id", Value::U64(5))]);
    let p = plan(&fx.table, None, &q).unwrap();
    assert_eq!(p.predicates[0].index, Some(IndexKind::PrimaryHash));
    assert_eq!(p.predicates[0].estimate, 1);
    assert_eq!(p.driver, Some(0));

    // cluster prefix eq -> cluster index
    let q = query(vec![composite_eq(&["campaign_id"], vec![Value::U32(3)])]);
    let p = plan(&fx.table, None, &q).unwrap();
    assert!(matches!(
        p.predicates[0].index,
        Some(IndexKind::Cluster { .. })
    ));
    assert_eq!(
        p.predicates[0].estimate,
        naive_ids(&fx.table, &q.filters).len() as u64
    );

    // empty filters -> full scan plan, no driver
    let p = plan(&fx.table, None, &query(vec![])).unwrap();
    assert!(p.driver.is_none());
    assert!(p.predicates.is_empty());
    assert_eq!(p.final_estimate, fx.table.live_count() as u64);
}

#[test]
fn explain_structure_serializes() {
    let fx = fixture();
    let mut q = query(vec![
        eq("status", Value::U32(1)),
        range(
            "bid",
            Some(Value::U64(100)),
            Some(Value::U64(500)),
            true,
            true,
        ),
        neq("delta", Value::I64(0)),
    ]);
    q.explain = true;
    let res = execute(&fx.table, None, &fx.dict, &q).unwrap();
    let explain = res.explain.expect("explain present");
    assert_eq!(explain.table, "items");
    assert_eq!(explain.predicates.len(), 3);
    assert!(explain.predicates[0].pred.contains("status"));
    assert_eq!(explain.predicates[0].index.as_deref(), Some("bitmap"));
    assert_eq!(explain.predicates[1].index.as_deref(), Some("bitmap"));
    assert_eq!(explain.predicates[2].index, None);
    let drv = explain.driver.as_ref().expect("driver present");
    assert!(drv.pred.contains("status") || drv.pred.contains("bid"));
    assert_eq!(drv.index, "bitmap");
    assert!(
        explain.final_estimate
            <= explain.predicates[0]
                .est_cardinality
                .max(explain.predicates[1].est_cardinality)
    );
    let v = serde_json::to_value(&explain).unwrap();
    assert!(v.get("table").is_some());
    assert!(v.get("driver").is_some());
    assert!(v.get("predicates").is_some());
    assert!(v.get("final_estimate").is_some());
    assert!(v.get("join").is_some());
    // explain absent when not requested
    let res = execute(&fx.table, None, &fx.dict, &query(vec![])).unwrap();
    assert!(res.explain.is_none());
}

#[test]
fn structured_errors_on_bad_predicates_and_wire() {
    let fx = fixture();
    let err = execute(
        &fx.table,
        None,
        &fx.dict,
        &query(vec![eq("nope", Value::U32(1))]),
    )
    .unwrap_err();
    assert!(matches!(err, QueryError::UnknownColumn(ref c) if c == "nope"));

    let err = execute(
        &fx.table,
        None,
        &fx.dict,
        &query(vec![eq("status", Value::U64(1))]),
    )
    .unwrap_err();
    assert!(matches!(
        err,
        QueryError::TypeMismatch {
            ref column,
            expected: ColumnType::U32,
            got: ColumnType::U64
        } if column == "status"
    ));

    let err = execute(
        &fx.table,
        None,
        &fx.dict,
        &query(vec![in_("status", vec![Value::I64(1)])]),
    )
    .unwrap_err();
    assert!(matches!(err, QueryError::TypeMismatch { .. }));

    let err = execute(
        &fx.table,
        None,
        &fx.dict,
        &query(vec![range("bid", Some(Value::U32(1)), None, true, true)]),
    )
    .unwrap_err();
    assert!(matches!(err, QueryError::TypeMismatch { .. }));

    let err = execute(
        &fx.table,
        None,
        &fx.dict,
        &query(vec![composite_eq(&["id"], vec![])]),
    )
    .unwrap_err();
    assert!(matches!(err, QueryError::InvalidPredicate(_)));

    let err = execute(
        &fx.table,
        None,
        &fx.dict,
        &query(vec![Predicate::CompositeEq {
            cols: vec!["a".into(), "b".into()],
            values: vec![Value::U64(1)],
        }]),
    )
    .unwrap_err();
    assert!(matches!(err, QueryError::InvalidPredicate(_)));

    // wire parsing errors
    let err = execute_request_json(
        &fx.table,
        None,
        &fx.dict,
        r#"{"table":"items","filters":[{"col":"status","op":"bogus","value":1}]}"#,
    )
    .unwrap_err();
    assert!(matches!(err, QueryError::InvalidPredicate(_)));

    let err = execute_request_json(
        &fx.table,
        None,
        &fx.dict,
        r#"{"table":"items","filters":[{"col":"status","op":"eq","value":"x"}]}"#,
    )
    .unwrap_err();
    assert!(matches!(err, QueryError::ValueError { .. }));

    let err = execute_request_json(&fx.table, None, &fx.dict, "{not json").unwrap_err();
    assert!(matches!(err, QueryError::InvalidQuery(_)));

    let err = execute_request_json(
        &fx.table,
        None,
        &fx.dict,
        r#"{"table":"items","filters":[{"col":["id"],"op":"eq","value":[1,2]}]}"#,
    )
    .unwrap_err();
    assert!(matches!(err, QueryError::InvalidPredicate(_)));

    let err = execute_request_json(
        &fx.table,
        None,
        &fx.dict,
        r#"{"table":"items","filters":[{"col":"tag","op":"eq","value":"unknown-tag"}]}"#,
    )
    .unwrap_err();
    assert!(matches!(err, QueryError::ValueError { .. }));
}

#[test]
fn wire_request_end_to_end() {
    let fx = fixture();
    let req = r#"{
        "table": "items",
        "filters": [
            {"col": "status", "op": "eq", "value": 2},
            {"col": "region", "op": "in", "value": [3, 7, 9]},
            {"col": "bid", "op": "range", "value": [100, 500], "include_lo": true, "include_hi": false},
            {"col": "tag", "op": "eq", "value": "t3"},
            {"col": "delta", "op": "neq", "value": 0}
        ],
        "select": ["items.id", "items.tag", "items.bid"],
        "limit": 25,
        "offset": 2,
        "explain": true,
        "format": "rows"
    }"#;
    let out = execute_request_json(&fx.table, None, &fx.dict, req).unwrap();
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    let ids: Vec<u32> = v["ids"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| x.as_u64().unwrap() as u32)
        .collect();
    let preds = vec![
        eq("status", Value::U32(2)),
        in_("region", vec![Value::U32(3), Value::U32(7), Value::U32(9)]),
        range(
            "bid",
            Some(Value::U64(100)),
            Some(Value::U64(500)),
            true,
            false,
        ),
        eq("tag", Value::Tag32(3)),
        neq("delta", Value::I64(0)),
    ];
    let all = naive_ids(&fx.table, &preds);
    let want: Vec<u32> = if all.len() > 2 {
        all[2..all.len().min(27)].to_vec()
    } else {
        Vec::new()
    };
    assert!(!want.is_empty(), "fixture query should match rows");
    assert_eq!(ids, want);
    let rows = v["rows"].as_array().unwrap();
    assert_eq!(rows.len(), ids.len());
    for (r, &id) in rows.iter().zip(&ids) {
        assert_eq!(r["items.id"], json!(id));
        let vals = fx.table.get_row(id).unwrap();
        assert_eq!(r["items.bid"], json!(vals[4].to_json(None)));
        let tag_id = match vals[5] {
            Value::Tag32(id) => id,
            _ => unreachable!(),
        };
        assert_eq!(r["items.tag"], json!(fx.dict.resolve(tag_id).unwrap()));
    }
    assert_eq!(v["explain"]["table"], "items");
    assert!(v["explain"]["driver"].is_object());

    // ids-only default format omits rows
    let out = execute_request_json(
        &fx.table,
        None,
        &fx.dict,
        r#"{"table":"items","filters":[{"col":"status","op":"eq","value":1}]}"#,
    )
    .unwrap();
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert!(v.get("rows").is_none());
    assert!(v.get("explain").is_none());
    assert!(v["ids"].is_array());

    // range null bounds and empty in
    let out = execute_request_json(
        &fx.table,
        None,
        &fx.dict,
        r#"{"table":"items","filters":[{"col":"bid","op":"range","value":[null, 10]},{"col":"region","op":"in","value":[]}]}"#,
    )
    .unwrap();
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["ids"], json!([]));

    // composite pk equality via wire
    let out = execute_request_json(
        &fx.table,
        None,
        &fx.dict,
        r#"{"table":"items","filters":[{"col":["id"],"op":"eq","value":[17]}]}"#,
    )
    .unwrap();
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["ids"], json!([17]));
}

#[derive(Debug, Clone)]
enum Spec {
    StatusEq(u32),
    StatusIn(Vec<u32>),
    RegionEq(u32),
    RegionIn(Vec<u32>),
    RegionRange(Option<u32>, Option<u32>, bool, bool),
    BidRange(Option<u64>, Option<u64>, bool, bool),
    TagEq(u32),
    TagIn(Vec<u32>),
    ActiveEq(bool),
    DeltaNeq(i64),
    ScoreRange(Option<f64>, Option<f64>, bool, bool),
}

fn spec_strategy() -> impl Strategy<Value = Spec> {
    prop_oneof![
        (0u32..8).prop_map(Spec::StatusEq),
        prop::collection::vec(0u32..6, 0..4).prop_map(Spec::StatusIn),
        (0u32..35).prop_map(Spec::RegionEq),
        prop::collection::vec(0u32..35, 0..4).prop_map(Spec::RegionIn),
        (
            prop::option::of(0u32..35),
            prop::option::of(0u32..35),
            any::<bool>(),
            any::<bool>()
        )
            .prop_map(|(lo, hi, il, ih)| Spec::RegionRange(lo, hi, il, ih)),
        (
            prop::option::of(0u64..1100),
            prop::option::of(0u64..1100),
            any::<bool>(),
            any::<bool>()
        )
            .prop_map(|(lo, hi, il, ih)| Spec::BidRange(lo, hi, il, ih)),
        (0u32..10).prop_map(Spec::TagEq),
        prop::collection::vec(0u32..10, 0..4).prop_map(Spec::TagIn),
        any::<bool>().prop_map(Spec::ActiveEq),
        (-12i64..12).prop_map(Spec::DeltaNeq),
        (
            prop::option::of(-2.0f64..22.0f64),
            prop::option::of(-2.0f64..22.0f64),
            any::<bool>(),
            any::<bool>()
        )
            .prop_map(|(lo, hi, il, ih)| Spec::ScoreRange(lo, hi, il, ih)),
    ]
}

fn spec_to_pred(s: &Spec) -> Predicate {
    match s {
        Spec::StatusEq(v) => eq("status", Value::U32(*v)),
        Spec::StatusIn(vs) => in_("status", vs.iter().map(|&v| Value::U32(v)).collect()),
        Spec::RegionEq(v) => eq("region", Value::U32(*v)),
        Spec::RegionIn(vs) => in_("region", vs.iter().map(|&v| Value::U32(v)).collect()),
        Spec::RegionRange(lo, hi, il, ih) => {
            range("region", lo.map(Value::U32), hi.map(Value::U32), *il, *ih)
        }
        Spec::BidRange(lo, hi, il, ih) => {
            range("bid", lo.map(Value::U64), hi.map(Value::U64), *il, *ih)
        }
        Spec::TagEq(v) => eq("tag", Value::Tag32(*v)),
        Spec::TagIn(vs) => in_("tag", vs.iter().map(|&v| Value::Tag32(v)).collect()),
        Spec::ActiveEq(v) => eq("active", Value::Bool(*v)),
        Spec::DeltaNeq(v) => neq("delta", Value::I64(*v)),
        Spec::ScoreRange(lo, hi, il, ih) => {
            range("score", lo.map(Value::F64), hi.map(Value::F64), *il, *ih)
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig { cases: crate::proptest_cases(), ..ProptestConfig::default() })]
    #[test]
    fn random_filter_conjunctions_match_naive(specs in prop::collection::vec(spec_strategy(), 0..6)) {
        let fx = build_fixture(80);
        let preds: Vec<Predicate> = specs.iter().map(spec_to_pred).collect();
        let got = execute(&fx.table, None, &fx.dict, &query(preds.clone())).unwrap().ids;
        let want = naive_ids(&fx.table, &preds);
        prop_assert_eq!(got, want);
    }

    #[test]
    fn streaming_matches_full_and_oracle(
        specs in prop::collection::vec(spec_strategy(), 0..6),
        limit in prop::option::of(prop_oneof![Just(0usize), Just(1), 2usize..120, Just(usize::MAX)]),
        offset in 0usize..8,
    ) {
        use crate::query::exec::execute_forced;
        let fx = build_fixture(160);
        let preds: Vec<Predicate> = specs.iter().map(spec_to_pred).collect();
        let base = query(preds.clone());
        let full = execute_forced(&fx.table, None, &fx.dict, &base, false).unwrap();
        let mut q = query(preds.clone());
        q.limit = limit;
        q.offset = offset;
        let stream = execute_forced(&fx.table, None, &fx.dict, &q, true).unwrap();
        let full_limited = execute_forced(&fx.table, None, &fx.dict, &q, false).unwrap();
        let oracle_all = naive_ids(&fx.table, &preds);
        let start = offset.min(oracle_all.len());
        let end = match limit {
            Some(l) => start.saturating_add(l).min(oracle_all.len()),
            None => oracle_all.len(),
        };
        let want = oracle_all[start..end].to_vec();
        prop_assert_eq!(&stream.ids, &want);
        prop_assert_eq!(&full_limited.ids, &want);
        prop_assert_eq!(stream.ids, full_limited.ids);
        // Unbounded execution agrees as well.
        let mut unbounded = query(preds);
        unbounded.offset = offset;
        let unbounded_stream = execute_forced(&fx.table, None, &fx.dict, &unbounded, true).unwrap();
        let unbounded_full = execute_forced(&fx.table, None, &fx.dict, &unbounded, false).unwrap();
        let want_unbounded = oracle_all[start.min(oracle_all.len())..].to_vec();
        prop_assert_eq!(unbounded_stream.ids, want_unbounded.clone());
        prop_assert_eq!(unbounded_full.ids, want_unbounded.clone());
        // Full un-limited execution matches the oracle too.
        let base_ids = full.ids;
        let start0 = offset.min(base_ids.len());
        prop_assert_eq!(&base_ids[start0..], &want_unbounded[..]);
    }
}
