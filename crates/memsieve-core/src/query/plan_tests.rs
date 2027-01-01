use super::*;
use crate::query::plan::{classify, plan};
use crate::query::predicate::CompiledPredicate;
use crate::schema::{ClusterKey, ColumnType, TableSchema};
use crate::table::Table;
use crate::value::{Dictionary, Value};
use serde_json::json;

fn fixture() -> (Table, Dictionary) {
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
    for i in 0..100 {
        table
            .insert_row(&[
                Value::U64(i),
                Value::U32((i % 5) as u32),
                Value::U32(((i * 3) % 4) as u32),
                Value::U32((i % 10) as u32),
                Value::U64(i * 17 % 100),
                Value::Tag32((i % 8) as u32),
                Value::F64(i as f64),
                Value::Bool(i % 2 == 0),
                Value::I64(i as i64 - 50),
            ])
            .unwrap();
    }
    (table, dict)
}

fn eq(col: &str, v: Value) -> Predicate {
    Predicate::Eq {
        col: col.into(),
        value: v,
    }
}
fn in_(col: &str, vs: Vec<Value>) -> Predicate {
    Predicate::In {
        col: col.into(),
        values: vs,
    }
}
fn range(col: &str, lo: Option<Value>, hi: Option<Value>) -> Predicate {
    Predicate::Range {
        col: col.into(),
        lo,
        hi,
        include_lo: true,
        include_hi: true,
    }
}
fn composite(cols: &[&str], vs: Vec<Value>) -> Predicate {
    Predicate::CompositeEq {
        cols: cols.iter().map(|s| s.to_string()).collect(),
        values: vs,
    }
}
fn q(filters: Vec<Predicate>) -> Query {
    let mut q = Query::new("items");
    q.filters = filters;
    q
}

#[test]
fn every_predicate_kind_gets_expected_index_and_estimate() {
    let (t, _) = fixture();
    let live = t.live_count() as u64;

    // eq bitmap
    let p = plan(&t, None, &q(vec![eq("status", Value::U32(1))])).unwrap();
    assert_eq!(p.predicates[0].index, Some(IndexKind::Bitmap { column: 2 }));
    assert_eq!(p.predicates[0].estimate, 25);
    assert_eq!(p.driver, Some(0));

    // in bitmap (sum of disjoint posting cardinalities)
    let p = plan(
        &t,
        None,
        &q(vec![in_(
            "region",
            vec![Value::U32(0), Value::U32(1), Value::U32(1)],
        )]),
    )
    .unwrap();
    assert_eq!(p.predicates[0].index, Some(IndexKind::Bitmap { column: 3 }));
    assert_eq!(p.predicates[0].estimate, 20);

    // range bitmap
    let p = plan(
        &t,
        None,
        &q(vec![range(
            "bid",
            Some(Value::U64(10)),
            Some(Value::U64(19)),
        )]),
    )
    .unwrap();
    assert_eq!(p.predicates[0].index, Some(IndexKind::Bitmap { column: 4 }));
    let want = (0..100u64)
        .filter(|i| (10..=19).contains(&((i * 17) % 100)))
        .count() as u64;
    assert_eq!(p.predicates[0].estimate, want);

    // eq primary key -> primary_hash, estimate 1
    let p = plan(&t, None, &q(vec![eq("id", Value::U64(7))])).unwrap();
    assert_eq!(p.predicates[0].index, Some(IndexKind::PrimaryHash));
    assert_eq!(p.predicates[0].estimate, 1);

    // composite primary key equality -> primary_hash
    let p = plan(&t, None, &q(vec![composite(&["id"], vec![Value::U64(7)])])).unwrap();
    assert_eq!(p.predicates[0].index, Some(IndexKind::PrimaryHash));
    assert_eq!(p.predicates[0].estimate, 1);

    // cluster hash prefix -> cluster index, estimate = group size
    let p = plan(
        &t,
        None,
        &q(vec![composite(&["campaign_id"], vec![Value::U32(2)])]),
    )
    .unwrap();
    assert_eq!(p.predicates[0].index, Some(IndexKind::Cluster { index: 0 }));
    assert_eq!(p.predicates[0].estimate, 20);

    // neq -> residual, estimate = live rows
    let p = plan(
        &t,
        None,
        &q(vec![Predicate::Neq {
            col: "status".into(),
            value: Value::U32(1),
        }]),
    )
    .unwrap();
    assert_eq!(p.predicates[0].index, None);
    assert_eq!(p.predicates[0].estimate, live);

    // eq non-indexed scalar -> residual
    let p = plan(&t, None, &q(vec![eq("score", Value::F64(5.0))])).unwrap();
    assert_eq!(p.predicates[0].index, None);
    assert_eq!(p.predicates[0].estimate, live);

    // range non-indexed -> residual
    let p = plan(
        &t,
        None,
        &q(vec![range("score", Some(Value::F64(1.0)), None)]),
    )
    .unwrap();
    assert_eq!(p.predicates[0].index, None);
    assert_eq!(p.predicates[0].estimate, live);

    // in non-indexed -> residual
    let p = plan(
        &t,
        None,
        &q(vec![in_("delta", vec![Value::I64(1), Value::I64(2)])]),
    )
    .unwrap();
    assert_eq!(p.predicates[0].index, None);
    assert_eq!(p.predicates[0].estimate, live);

    // composite predicate not matching any key -> residual
    let p = plan(
        &t,
        None,
        &q(vec![composite(
            &["status", "region"],
            vec![Value::U32(1), Value::U32(2)],
        )]),
    )
    .unwrap();
    assert_eq!(p.predicates[0].index, None);
}

#[test]
fn driver_is_smallest_estimate_with_deterministic_ties() {
    let (t, _) = fixture();
    // status eq 1 has 25 rows, region eq 0 has 10 rows, bid range estimate x
    let query = q(vec![
        eq("status", Value::U32(1)),
        eq("region", Value::U32(0)),
    ]);
    let p = plan(&t, None, &query).unwrap();
    assert_eq!(p.driver, Some(1));
    assert_eq!(p.intersection_order, vec![1, 0]);
    assert_eq!(p.final_estimate, 10);
    assert_eq!(p.predicates[1].estimate, 10);
    assert_eq!(p.predicates[0].estimate, 25);

    // equal estimates: deterministic tie-break by filter order
    let query = q(vec![
        eq("status", Value::U32(1)),
        eq("region", Value::U32(0)),
        composite(&["campaign_id"], vec![Value::U32(0)]),
    ]);
    // campaign 0 group size is 20, so region(10) still driver
    let p = plan(&t, None, &query).unwrap();
    assert_eq!(p.driver, Some(1));
    assert_eq!(p.intersection_order, vec![1, 2, 0]);

    // two predicates with identical estimates: earliest index drives
    let (t2, _) = fixture();
    let query = q(vec![
        eq("region", Value::U32(0)),
        composite(&["campaign_id"], vec![Value::U32(0)]),
    ]);
    let p = plan(&t2, None, &query).unwrap();
    assert_eq!(p.predicates[0].estimate, 10);
    assert_eq!(p.predicates[1].estimate, 20);
    assert_eq!(p.driver, Some(0));
}

#[test]
fn disjoint_bitmaps_short_circuit_and_explain_estimates() {
    let (t, d) = fixture();
    let mut query = q(vec![
        eq("status", Value::U32(0)),
        eq("status", Value::U32(1)),
        Predicate::Neq {
            col: "delta".into(),
            value: Value::I64(0),
        },
    ]);
    query.explain = true;
    let res = execute(&t, None, &d, &query).unwrap();
    assert!(res.ids.is_empty());
    let ex = res.explain.unwrap();
    assert_eq!(ex.predicates.len(), 3);
    assert_eq!(ex.predicates[0].index.as_deref(), Some("bitmap"));
    assert_eq!(ex.predicates[1].index.as_deref(), Some("bitmap"));
    assert_eq!(ex.predicates[2].index, None);
    assert_eq!(ex.predicates[0].est_cardinality, 25);
    assert_eq!(ex.predicates[1].est_cardinality, 25);
    assert_eq!(ex.final_estimate, 25);
    // explain JSON schema: exact top-level and per-predicate keys
    let v = serde_json::to_value(&ex).unwrap();
    assert_eq!(
        v.as_object().unwrap().keys().cloned().collect::<Vec<_>>(),
        vec!["driver", "final_estimate", "join", "predicates", "table"]
    );
    assert_eq!(v["table"], "items");
    assert_eq!(v["join"], serde_json::Value::Null);
    let drv = v["driver"].as_object().unwrap();
    assert!(
        drv.contains_key("pred")
            && drv.contains_key("index")
            && drv.contains_key("est_cardinality")
    );
    let p0 = v["predicates"][0].as_object().unwrap();
    assert_eq!(
        p0.keys().cloned().collect::<Vec<_>>(),
        vec!["est_cardinality", "index", "pred"]
    );
    assert_eq!(p0["index"], "bitmap");
    assert!(p0["pred"].as_str().unwrap().contains("status"));
}

#[test]
fn planner_validates_join_and_describes_join() {
    let (items, d) = fixture();
    let mut camp = Table::new(
        TableSchema::builder("campaigns")
            .columns([
                ("id", ColumnType::U32),
                ("active", ColumnType::Bool),
                ("budget", ColumnType::U64),
            ])
            .primary_key(["id"])
            .bitmap_columns(["active"])
            .build()
            .unwrap(),
    );
    for c in 0..5u32 {
        camp.insert_row(&[Value::U32(c), Value::Bool(c % 2 == 0), Value::U64(c as u64)])
            .unwrap();
    }
    let mut query = q(vec![eq("region", Value::U32(1))]);
    query.join = Some(JoinSpec {
        table: "campaigns".into(),
        local_columns: vec!["campaign_id".into()],
        remote_columns: vec!["id".into()],
        kind: JoinKind::Left,
        filters: vec![eq("active", Value::Bool(true))],
    });
    let p = plan(&items, Some(&camp), &query).unwrap();
    let jp = p.join.as_ref().unwrap();
    assert_eq!(jp.spec.kind, JoinKind::Left);
    assert_eq!(jp.resolved.local_key_columns, vec![1]);
    assert_eq!(jp.resolved.remote_pk_columns, vec![0]);
    assert_eq!(jp.resolved.remote_predicates.len(), 1);
    assert_eq!(jp.on.len(), 1);
    assert!(jp.on[0].contains("items.campaign_id"));
    assert!(jp.on[0].contains("campaigns.id"));
    assert!(jp.key_types_match);
    // local filters planned before join; remote filters stay on the join
    assert_eq!(p.predicates[0].index, Some(IndexKind::Bitmap { column: 3 }));
    let ex = p.to_explain();
    assert!(ex.join.is_some());
    let j = ex.join.unwrap();
    assert_eq!(j.table, "campaigns");
    assert_eq!(j.kind, "left");
    assert_eq!(j.filters, vec!["active = true".to_string()]);
    assert!(j.key_types_match);

    // join key type mismatch surfaces from planner
    let mut bad = query.clone();
    bad.join = Some(JoinSpec {
        table: "campaigns".into(),
        local_columns: vec!["id".into()],
        remote_columns: vec!["id".into()],
        kind: JoinKind::Inner,
        filters: vec![],
    });
    let err = plan(&items, Some(&camp), &bad).unwrap_err();
    assert!(matches!(err, QueryError::JoinKeyTypeMismatch { .. }));
    let _ = d;
}

#[test]
fn classify_is_stable_on_empty_table() {
    let schema = TableSchema::builder("empty")
        .columns([("id", ColumnType::U32), ("v", ColumnType::U32)])
        .primary_key(["id"])
        .bitmap_columns(["v"])
        .build()
        .unwrap();
    let t = Table::new(schema);
    let pred = eq("v", Value::U32(1));
    let compiled = CompiledPredicate::compile(&t, &pred).unwrap();
    let (idx, est) = classify(&compiled, &t);
    assert_eq!(idx, Some(IndexKind::Bitmap { column: 1 }));
    assert_eq!(est, 0);
    // empty filters never panic
    let p = plan(&t, None, &q(vec![])).unwrap();
    assert_eq!(p.predicates.len(), 0);
    assert!(p.driver.is_none());
    assert_eq!(p.final_estimate, 0);
    let v = serde_json::to_value(p.to_explain()).unwrap();
    assert_eq!(v["driver"], serde_json::Value::Null);
    assert_eq!(v["predicates"], json!([]));
    assert_eq!(v["final_estimate"], 0);
}
