use super::*;
use crate::schema::{ClusterKey, ColumnType, TableSchema};
use crate::table::Table;
use crate::value::{Dictionary, RowId, Value};
use proptest::prelude::*;
use serde_json::json;

struct JoinFixture {
    items: Table,
    campaigns: Table,
    dict: Dictionary,
}

fn build_join_fixture(item_rows: usize) -> JoinFixture {
    let mut dict = Dictionary::new();
    for t in 0..8 {
        dict.intern(&format!("t{t}"));
    }
    for c in 0..12 {
        dict.intern(&format!("campaign-{c}"));
    }
    let items_schema = TableSchema::builder("items")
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
    let mut items = Table::new(items_schema);
    for i in 0..item_rows {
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
        items.insert_row(&vals).unwrap();
    }
    let campaigns_schema = TableSchema::builder("campaigns")
        .columns([
            ("id", ColumnType::U32),
            ("active", ColumnType::Bool),
            ("budget", ColumnType::U64),
            ("name", ColumnType::Tag32),
        ])
        .primary_key(["id"])
        .bitmap_columns(["active", "budget"])
        .build()
        .unwrap();
    let mut campaigns = Table::new(campaigns_schema);
    for c in 0..12u32 {
        let name_id = dict.lookup(&format!("campaign-{c}")).unwrap();
        campaigns
            .insert_row(&[
                Value::U32(c),
                Value::Bool(c % 3 == 0),
                Value::U64(c as u64 * 1000),
                Value::Tag32(name_id),
            ])
            .unwrap();
    }
    JoinFixture {
        items,
        campaigns,
        dict,
    }
}

fn q() -> Query {
    Query::new("items")
}

fn inner_join(remote_filters: Vec<Predicate>) -> JoinSpec {
    JoinSpec {
        table: "campaigns".into(),
        local_columns: vec!["campaign_id".into()],
        remote_columns: vec!["id".into()],
        kind: JoinKind::Inner,
        filters: remote_filters,
    }
}

fn left_join(remote_filters: Vec<Predicate>) -> JoinSpec {
    let mut j = inner_join(remote_filters);
    j.kind = JoinKind::Left;
    j
}

fn eqp(col: &str, value: Value) -> Predicate {
    Predicate::Eq {
        col: col.into(),
        value,
    }
}

fn neqp(col: &str, value: Value) -> Predicate {
    Predicate::Neq {
        col: col.into(),
        value,
    }
}

fn rangep(col: &str, lo: Option<Value>, hi: Option<Value>, il: bool, ih: bool) -> Predicate {
    Predicate::Range {
        col: col.into(),
        lo,
        hi,
        include_lo: il,
        include_hi: ih,
    }
}

fn naive_local_match(pred: &Predicate, row: &[Value], schema: &TableSchema) -> bool {
    let get = |name: &str| row[schema.column_index(name).unwrap()];
    match pred {
        Predicate::Eq { col, value } => get(col) == *value,
        Predicate::Neq { col, value } => get(col) != *value,
        Predicate::In { col, values } => values.contains(&get(col)),
        Predicate::Range {
            col,
            lo,
            hi,
            include_lo,
            include_hi,
        } => {
            let v = get(col);
            let a = match lo {
                None => true,
                Some(l) => {
                    if *include_lo {
                        v >= *l
                    } else {
                        v > *l
                    }
                }
            };
            let b = match hi {
                None => true,
                Some(h) => {
                    if *include_hi {
                        v <= *h
                    } else {
                        v < *h
                    }
                }
            };
            a && b
        }
        Predicate::CompositeEq { .. } => unreachable!("not used in join tests"),
    }
}

// Dead-simple nested-loop oracle for inner/left lookup joins.
fn naive_join(
    items: &Table,
    campaigns: &Table,
    local_preds: &[Predicate],
    remote_preds: &[Predicate],
    local_key: &str,
    remote_key: &str,
    kind: JoinKind,
) -> Vec<(RowId, Option<RowId>)> {
    let lr: Vec<(RowId, Vec<Value>)> = items
        .store()
        .iter_live()
        .map(|r| (r, items.get_row(r).unwrap()))
        .collect();
    let rr: Vec<(RowId, Vec<Value>)> = campaigns
        .store()
        .iter_live()
        .map(|r| (r, campaigns.get_row(r).unwrap()))
        .collect();
    let mut out = Vec::new();
    for (lid, lvals) in &lr {
        if !local_preds
            .iter()
            .all(|p| naive_local_match(p, lvals, items.schema()))
        {
            continue;
        }
        let lv = lvals[items.schema().column_index(local_key).unwrap()];
        let mut matched = None;
        for (rid, rvals) in &rr {
            let rv = rvals[campaigns.schema().column_index(remote_key).unwrap()];
            if lv != rv {
                continue;
            }
            if remote_preds
                .iter()
                .all(|p| naive_local_match(p, rvals, campaigns.schema()))
            {
                matched = Some(*rid);
                break;
            }
        }
        match matched {
            Some(rid) => out.push((*lid, Some(rid))),
            None if kind == JoinKind::Left => out.push((*lid, None)),
            None => {}
        }
    }
    out
}

#[test]
fn inner_join_drops_unmatched_and_filtered_rows() {
    let fx = build_join_fixture(240);
    let local_preds = vec![eqp("status", Value::U32(1))];
    let remote_preds = vec![eqp("active", Value::Bool(true))];
    let mut query = q();
    query.filters = local_preds.clone();
    query.join = Some(inner_join(remote_preds.clone()));
    query.format = OutputFormat::Rows;
    query.select = vec![
        "items.id".into(),
        "items.campaign_id".into(),
        "campaigns.id".into(),
        "campaigns.name".into(),
        "campaigns.budget".into(),
    ];
    let res = execute(&fx.items, Some(&fx.campaigns), &fx.dict, &query).unwrap();
    let want = naive_join(
        &fx.items,
        &fx.campaigns,
        &local_preds,
        &remote_preds,
        "campaign_id",
        "id",
        JoinKind::Inner,
    );
    assert_eq!(res.ids, want.iter().map(|(l, _)| *l).collect::<Vec<_>>());
    // Some rows must be dropped in both directions: inactive campaign filter
    let local_only = execute(&fx.items, None, &fx.dict, &{
        let mut qq = q();
        qq.filters = local_preds.clone();
        qq
    })
    .unwrap();
    assert!(res.ids.len() < local_only.ids.len());
    assert!(!res.ids.is_empty());
    let rows = res.rows.unwrap();
    assert_eq!(rows.len(), res.ids.len());
    for (row, &(lid, rid)) in rows.iter().zip(&want) {
        let rid = rid.unwrap();
        let item = fx.items.get_row(lid).unwrap();
        let camp = fx.campaigns.get_row(rid).unwrap();
        assert_eq!(row["items.id"], json!(lid));
        assert_eq!(row["items.campaign_id"], json!(item[1].to_json(None)));
        assert_eq!(row["campaigns.id"], json!(rid));
        assert_eq!(
            row["campaigns.name"],
            json!(fx.dict.resolve(match camp[3] {
                Value::Tag32(id) => id,
                _ => unreachable!(),
            }))
        );
        assert_eq!(row["campaigns.budget"], json!(camp[2].to_json(None)));
    }
}

#[test]
fn left_join_keeps_unmatched_and_rejected_with_nulls() {
    let fx = build_join_fixture(120);
    let local_preds = vec![eqp("status", Value::U32(2))];
    let remote_preds = vec![eqp("active", Value::Bool(true))];
    let mut query = q();
    query.filters = local_preds.clone();
    query.join = Some(left_join(remote_preds.clone()));
    query.format = OutputFormat::Rows;
    query.select = vec![
        "items.id".into(),
        "campaigns.id".into(),
        "campaigns.name".into(),
    ];
    let res = execute(&fx.items, Some(&fx.campaigns), &fx.dict, &query).unwrap();
    let want = naive_join(
        &fx.items,
        &fx.campaigns,
        &local_preds,
        &remote_preds,
        "campaign_id",
        "id",
        JoinKind::Left,
    );
    assert_eq!(res.ids, want.iter().map(|(l, _)| *l).collect::<Vec<_>>());
    let local_only = execute(&fx.items, None, &fx.dict, &{
        let mut qq = q();
        qq.filters = local_preds.clone();
        qq
    })
    .unwrap();
    // left join keeps every locally matching row
    assert_eq!(res.ids, local_only.ids);
    let rows = res.rows.unwrap();
    let mut had_null = false;
    let mut had_match = false;
    for (row, &(_, rid)) in rows.iter().zip(&want) {
        match rid {
            Some(rid) => {
                had_match = true;
                assert_eq!(row["campaigns.id"], json!(rid));
                assert!(row["campaigns.name"].is_string());
            }
            None => {
                had_null = true;
                assert!(row["campaigns.id"].is_null());
                assert!(row["campaigns.name"].is_null());
            }
        }
    }
    assert!(had_null && had_match);

    // Remote filter rejecting all matches: inner -> empty, left -> all local with nulls
    let reject = vec![rangep(
        "budget",
        Some(Value::U64(1_000_000)),
        None,
        true,
        true,
    )];
    let mut inner = q();
    inner.filters = local_preds.clone();
    inner.join = Some(inner_join(reject.clone()));
    let res = execute(&fx.items, Some(&fx.campaigns), &fx.dict, &inner).unwrap();
    assert!(res.ids.is_empty());

    let mut left = q();
    left.filters = local_preds.clone();
    left.join = Some(left_join(reject));
    left.format = OutputFormat::Rows;
    left.select = vec!["items.id".into(), "campaigns.id".into()];
    let res = execute(&fx.items, Some(&fx.campaigns), &fx.dict, &left).unwrap();
    assert_eq!(res.ids, local_only.ids);
    assert!(res
        .rows
        .unwrap()
        .iter()
        .all(|r| r["campaigns.id"].is_null()));

    // unmatched left row (local FK absent remotely: use campaign_id out of range via custom table)
    let mut small = Table::new(fx.items.schema().clone());
    let d = fx.dict.clone();
    // campaign_id 99 is absent from the remote table
    small
        .insert_row(&[
            Value::U64(1),
            Value::U32(99),
            Value::U32(0),
            Value::U32(0),
            Value::U64(0),
            Value::Tag32(0),
            Value::F64(0.0),
            Value::Bool(true),
            Value::I64(0),
        ])
        .unwrap();
    let mut left = q();
    left.join = Some(left_join(vec![]));
    left.format = OutputFormat::Rows;
    left.select = vec![
        "items.id".into(),
        "campaigns.id".into(),
        "campaigns.name".into(),
    ];
    let res = execute(&small, Some(&fx.campaigns), &d, &left).unwrap();
    assert_eq!(res.ids, vec![0]);
    let row = &res.rows.unwrap()[0];
    assert_eq!(row["items.id"], json!(1));
    assert!(row["campaigns.id"].is_null());
}

#[test]
fn join_limit_offset_ids_only_and_explain() {
    let fx = build_join_fixture(240);
    let local_preds = vec![eqp("active", Value::Bool(true))];
    let remote_preds = vec![eqp("active", Value::Bool(true))];
    let mut query = q();
    query.filters = local_preds.clone();
    query.join = Some(inner_join(remote_preds.clone()));
    let all = execute(&fx.items, Some(&fx.campaigns), &fx.dict, &query).unwrap();
    assert!(all.rows.is_none());
    assert!(!all.ids.is_empty());
    query.offset = 3;
    query.limit = Some(5);
    let res = execute(&fx.items, Some(&fx.campaigns), &fx.dict, &query).unwrap();
    let end = 8.min(all.ids.len());
    assert_eq!(res.ids, all.ids[3..end].to_vec());

    // outer offset/limit slice equals naive join slice (order preserved)
    let want = naive_join(
        &fx.items,
        &fx.campaigns,
        &local_preds,
        &remote_preds,
        "campaign_id",
        "id",
        JoinKind::Inner,
    );
    let want_ids: Vec<RowId> = want.iter().map(|(l, _)| *l).collect();
    assert_eq!(all.ids, want_ids);
    assert_eq!(res.ids, want_ids[3..8.min(want_ids.len())].to_vec());

    query.explain = true;
    let res = execute(&fx.items, Some(&fx.campaigns), &fx.dict, &query).unwrap();
    let ex = res.explain.unwrap();
    let j = ex.join.unwrap();
    assert_eq!(j.table, "campaigns");
    assert_eq!(j.kind, "inner");
    assert!(j
        .on
        .iter()
        .any(|s| s.contains("campaign_id") && s.contains("id")));
    assert_eq!(j.filters.len(), 1);
    assert!(j.filters[0].contains("active"));
    assert!(j.key_types_match);
    assert_eq!(j.table, "campaigns");
}

#[test]
fn composite_join_keys_and_wire_request() {
    let mut dict = Dictionary::new();
    let n1 = dict.intern("north");
    let n2 = dict.intern("south");
    let mut dim = Table::new(
        TableSchema::builder("dim")
            .columns([
                ("k1", ColumnType::U32),
                ("k2", ColumnType::U32),
                ("label", ColumnType::Tag32),
            ])
            .primary_key(["k1", "k2"])
            .build()
            .unwrap(),
    );
    for k1 in 0..3u32 {
        for k2 in 0..2u32 {
            dim.insert_row(&[
                Value::U32(k1),
                Value::U32(k2),
                Value::Tag32(if k1 % 2 == 0 { n1 } else { n2 }),
            ])
            .unwrap();
        }
    }
    let mut fact = Table::new(
        TableSchema::builder("fact")
            .columns([
                ("id", ColumnType::U64),
                ("a", ColumnType::U32),
                ("b", ColumnType::U32),
                ("x", ColumnType::U64),
            ])
            .primary_key(["id"])
            .bitmap_columns(["a", "b"])
            .build()
            .unwrap(),
    );
    for i in 0..20u64 {
        fact.insert_row(&[
            Value::U64(i),
            Value::U32((i % 3) as u32),
            Value::U32(((i / 3) % 2) as u32),
            Value::U64(i * 10),
        ])
        .unwrap();
    }
    let req = r#"{
        "table": "fact",
        "filters": [{"col": "x", "op": "range", "value": [20, 120]}],
        "join": {
            "table": "dim",
            "on": {"fact.a": "dim.k1", "fact.b": "dim.k2"},
            "kind": "left",
            "filters": [{"col": "label", "op": "eq", "value": "north"}]
        },
        "select": ["fact.id", "fact.a", "fact.b", "dim.label"],
        "format": "rows"
    }"#;
    let out = execute_request_json(&fact, Some(&dim), &dict, req).unwrap();
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    // x in [20,120] -> ids 2..=12
    let ids: Vec<u64> = v["ids"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| x.as_u64().unwrap())
        .collect();
    assert_eq!(ids, (2..=12u64).collect::<Vec<_>>());
    let rows = v["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 11);
    for r in rows {
        let id = r["fact.id"].as_u64().unwrap();
        let a = id % 3;
        let b = (id / 3) % 2;
        assert_eq!(r["fact.a"].as_u64().unwrap(), a);
        assert_eq!(r["fact.b"].as_u64().unwrap(), b);
        if a % 2 == 0 {
            assert_eq!(r["dim.label"], json!("north"));
        } else {
            assert!(r["dim.label"].is_null());
        }
    }

    // composite join via programmatic JoinSpec with permuted remote columns
    let mut q = Query::new("fact");
    q.join = Some(JoinSpec {
        table: "dim".into(),
        local_columns: vec!["b".into(), "a".into()],
        remote_columns: vec!["k2".into(), "k1".into()],
        kind: JoinKind::Inner,
        filters: vec![eqp("label", Value::Tag32(n2))],
    });
    q.select = vec!["fact.id".into()];
    q.limit = Some(2);
    let res = execute(&fact, Some(&dim), &dict, &q).unwrap();
    assert!(res.ids.iter().all(|&id| (id % 3) % 2 == 1));
    assert_eq!(res.ids.len(), 2);
}

#[test]
fn join_validation_errors() {
    let fx = build_join_fixture(20);
    // missing remote table
    let mk = |join: JoinSpec| {
        let mut query = q();
        query.join = Some(join);
        query
    };
    let err = execute(&fx.items, None, &fx.dict, &mk(inner_join(vec![]))).unwrap_err();
    assert!(matches!(err, QueryError::UnknownTable(ref t) if t == "campaigns"));

    // wrong remote table name
    let mut bad = inner_join(vec![]);
    bad.table = "nope".into();
    let err = execute(&fx.items, Some(&fx.campaigns), &fx.dict, &mk(bad)).unwrap_err();
    assert!(matches!(err, QueryError::UnknownTable(ref t) if t == "nope"));

    // key type mismatch: join U64 local col to U32 remote pk
    let mut bad = inner_join(vec![]);
    bad.local_columns = vec!["id".into()];
    bad.remote_columns = vec!["id".into()];
    let err = execute(&fx.items, Some(&fx.campaigns), &fx.dict, &mk(bad)).unwrap_err();
    assert!(matches!(
        err,
        QueryError::JoinKeyTypeMismatch {
            local_type: ColumnType::U64,
            remote_type: ColumnType::U32,
            ..
        }
    ));

    // remote column is not the remote primary key
    let mut bad = inner_join(vec![]);
    bad.remote_columns = vec!["budget".into()];
    let err = execute(&fx.items, Some(&fx.campaigns), &fx.dict, &mk(bad)).unwrap_err();
    assert!(matches!(err, QueryError::InvalidQuery(_)));

    // unknown local join column
    let mut bad = inner_join(vec![]);
    bad.local_columns = vec!["missing".into()];
    let err = execute(&fx.items, Some(&fx.campaigns), &fx.dict, &mk(bad)).unwrap_err();
    assert!(matches!(err, QueryError::UnknownColumn(ref c) if c == "missing"));

    // remote filter type error
    let err = execute(
        &fx.items,
        Some(&fx.campaigns),
        &fx.dict,
        &mk(inner_join(vec![eqp("active", Value::U32(1))])),
    )
    .unwrap_err();
    assert!(matches!(err, QueryError::TypeMismatch { .. }));

    // unknown select column in remote table
    let mut query = mk(inner_join(vec![]));
    query.format = OutputFormat::Rows;
    query.select = vec!["campaigns.nope".into()];
    let err = execute(&fx.items, Some(&fx.campaigns), &fx.dict, &query).unwrap_err();
    assert!(matches!(err, QueryError::UnknownColumn(ref c) if c == "nope"));

    // wire join validation: remote table unknown / key mismatch
    let err = execute_request_json(
        &fx.items,
        Some(&fx.campaigns),
        &fx.dict,
        r#"{"table":"items","join":{"table":"campaigns","on":{"items.id":"campaigns.id"}}}"#,
    )
    .unwrap_err();
    assert!(matches!(err, QueryError::JoinKeyTypeMismatch { .. }));

    let err = execute_request_json(
        &fx.items,
        Some(&fx.campaigns),
        &fx.dict,
        r#"{"table":"items","join":{"table":"campaigns","on":{}}}"#,
    )
    .unwrap_err();
    assert!(matches!(err, QueryError::InvalidQuery(_)));
}

#[derive(Debug, Clone)]
enum LocalSpec {
    StatusEq(u32),
    RegionEq(u32),
    BidRange(Option<u64>, Option<u64>, bool, bool),
    ActiveEq(bool),
    TagEq(u32),
    DeltaNeq(i64),
    CampaignEq(u32),
}

fn local_spec_strategy() -> impl Strategy<Value = LocalSpec> {
    prop_oneof![
        (0u32..4).prop_map(LocalSpec::StatusEq),
        (0u32..30).prop_map(LocalSpec::RegionEq),
        (
            prop::option::of(0u64..1100),
            prop::option::of(0u64..1100),
            any::<bool>(),
            any::<bool>()
        )
            .prop_map(|(lo, hi, il, ih)| LocalSpec::BidRange(lo, hi, il, ih)),
        any::<bool>().prop_map(LocalSpec::ActiveEq),
        (0u32..8).prop_map(LocalSpec::TagEq),
        (-12i64..12).prop_map(LocalSpec::DeltaNeq),
        (0u32..13).prop_map(LocalSpec::CampaignEq),
    ]
}

fn local_spec_to_pred(s: &LocalSpec) -> Predicate {
    match s {
        LocalSpec::StatusEq(v) => eqp("status", Value::U32(*v)),
        LocalSpec::RegionEq(v) => eqp("region", Value::U32(*v)),
        LocalSpec::BidRange(lo, hi, il, ih) => {
            rangep("bid", lo.map(Value::U64), hi.map(Value::U64), *il, *ih)
        }
        LocalSpec::ActiveEq(v) => eqp("active", Value::Bool(*v)),
        LocalSpec::TagEq(v) => eqp("tag", Value::Tag32(*v)),
        LocalSpec::DeltaNeq(v) => neqp("delta", Value::I64(*v)),
        LocalSpec::CampaignEq(v) => eqp("campaign_id", Value::U32(*v)),
    }
}

#[derive(Debug, Clone)]
enum RemoteSpec {
    ActiveEq(bool),
    BudgetRange(Option<u64>, Option<u64>, bool, bool),
    IdEq(u32),
    IdIn(Vec<u32>),
}

fn remote_spec_strategy() -> impl Strategy<Value = RemoteSpec> {
    prop_oneof![
        any::<bool>().prop_map(RemoteSpec::ActiveEq),
        (
            prop::option::of(0u64..13000),
            prop::option::of(0u64..13000),
            any::<bool>(),
            any::<bool>()
        )
            .prop_map(|(lo, hi, il, ih)| RemoteSpec::BudgetRange(lo, hi, il, ih)),
        (0u32..12).prop_map(RemoteSpec::IdEq),
        prop::collection::vec(0u32..12, 0..4).prop_map(RemoteSpec::IdIn),
    ]
}

fn remote_spec_to_pred(s: &RemoteSpec) -> Predicate {
    match s {
        RemoteSpec::ActiveEq(v) => eqp("active", Value::Bool(*v)),
        RemoteSpec::BudgetRange(lo, hi, il, ih) => {
            rangep("budget", lo.map(Value::U64), hi.map(Value::U64), *il, *ih)
        }
        RemoteSpec::IdEq(v) => eqp("id", Value::U32(*v)),
        RemoteSpec::IdIn(vs) => Predicate::In {
            col: "id".into(),
            values: vs.iter().map(|&v| Value::U32(v)).collect(),
        },
    }
}

proptest! {
    #![proptest_config(ProptestConfig { cases: crate::proptest_cases(), ..ProptestConfig::default() })]
    #[test]
    fn random_join_matches_nested_loop_oracle(
        local_specs in prop::collection::vec(local_spec_strategy(), 0..5),
        remote_specs in prop::collection::vec(remote_spec_strategy(), 0..3),
        left in any::<bool>(),
        limit in prop::option::of(0usize..20),
        offset in 0usize..10,
    ) {
        let fx = build_join_fixture(80);
        let local_preds: Vec<Predicate> = local_specs.iter().map(local_spec_to_pred).collect();
        let remote_preds: Vec<Predicate> = remote_specs.iter().map(remote_spec_to_pred).collect();
        let kind = if left { JoinKind::Left } else { JoinKind::Inner };
        let mut query = q();
        query.filters = local_preds.clone();
        query.join = Some(JoinSpec {
            table: "campaigns".into(),
            local_columns: vec!["campaign_id".into()],
            remote_columns: vec!["id".into()],
            kind,
            filters: remote_preds.clone(),
        });
        query.limit = limit;
        query.offset = offset;
        query.format = OutputFormat::Rows;
        query.select = vec!["items.id".into(), "campaigns.id".into()];
        let res = execute(&fx.items, Some(&fx.campaigns), &fx.dict, &query).unwrap();
        let want = naive_join(&fx.items, &fx.campaigns, &local_preds, &remote_preds, "campaign_id", "id", kind);
        let start = offset.min(want.len());
        let end = match limit { Some(l) => start.saturating_add(l).min(want.len()), None => want.len() };
        let want_slice = &want[start..end];
        let want_ids: Vec<RowId> = want_slice.iter().map(|(l, _)| *l).collect();
        prop_assert_eq!(res.ids.clone(), want_ids);
        let rows = res.rows.unwrap();
        prop_assert_eq!(rows.len(), want_slice.len());
        for (row, (lid, rid)) in rows.iter().zip(want_slice) {
            prop_assert_eq!(row["items.id"].as_u64(), Some(*lid as u64));
            match rid {
                Some(r) => prop_assert_eq!(row["campaigns.id"].as_u64(), Some(*r as u64)),
                None => prop_assert!(row["campaigns.id"].is_null()),
            }
        }
    }
}

#[test]
fn wire_join_request_from_design_example() {
    let fx = build_join_fixture(240);
    let req = r#"{
        "table": "items",
        "filters": [
            {"col": "status", "op": "eq", "value": 2},
            {"col": "region", "op": "in", "value": [3, 7, 9]},
            {"col": "bid", "op": "range", "value": [100, 500]}
        ],
        "join": {
            "table": "campaigns",
            "on": {"items.campaign_id": "campaigns.id"},
            "kind": "inner",
            "filters": [{"col": "active", "op": "eq", "value": true}]
        },
        "select": ["items.id", "items.bid", "campaigns.name"],
        "limit": 100,
        "explain": true,
        "format": "rows"
    }"#;
    let out = execute_request_json(&fx.items, Some(&fx.campaigns), &fx.dict, req).unwrap();
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    let local_preds = vec![
        eqp("status", Value::U32(2)),
        Predicate::In {
            col: "region".into(),
            values: vec![Value::U32(3), Value::U32(7), Value::U32(9)],
        },
        rangep(
            "bid",
            Some(Value::U64(100)),
            Some(Value::U64(500)),
            true,
            true,
        ),
    ];
    let remote_preds = vec![eqp("active", Value::Bool(true))];
    let want = naive_join(
        &fx.items,
        &fx.campaigns,
        &local_preds,
        &remote_preds,
        "campaign_id",
        "id",
        JoinKind::Inner,
    );
    let want_ids: Vec<u64> = want.iter().take(100).map(|(l, _)| *l as u64).collect();
    let got_ids: Vec<u64> = v["ids"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| x.as_u64().unwrap())
        .collect();
    assert_eq!(got_ids, want_ids);
    assert_eq!(v["explain"]["join"]["table"], "campaigns");
    assert_eq!(v["explain"]["join"]["kind"], "inner");
    assert_eq!(v["explain"]["join"]["key_types_match"], true);
    assert_eq!(v["rows"].as_array().unwrap().len(), got_ids.len());
}
