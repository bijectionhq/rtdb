
//! The guard scenarios of the predicate vectors in `rtdb-typed` (`src/predicate_vectors.json`), judged by a real
//! writer: each scenario commits its steps, then a write-free batch carrying its guard either applies or refuses
//! `AssertFailed`.

mod fixtures;

use rtdb_value::labels::DecisionVisibility;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, atomic::{AtomicI64, Ordering}};

use serde_json::Value as Json;
use fixtures::hosted_cell::HostedCell;
use rtdb_typed::{submit::{self as adapter, Evidence, Guard, Instant, Refusal, Term}, filter::{Column, Compare, Filter, Predicate, ValidSelect}, model::{ColumnDef, ColumnType, TableDef, TableName, ValidTime, Value}};
use rtdb_value::timestamp::Timestamp;
use uuid::Uuid;

const VECTORS: &str = include_str!("../../typed/src/predicate_vectors.json");

fn bytes(json: &Json) -> Vec<u8> {
    json.as_str().expect("a vector string").as_bytes().to_vec()
}

fn table() -> TableName {
    TableName::new("app", "items").expect("the vector table")
}

fn definition(extra: Option<&str>) -> TableDef {
    let column = |name: &str, ty| ColumnDef { name: name.to_owned(), ty, nullable: true, backfill: None };
    let mut columns = vec![column("n", ColumnType::Int64), column("s", ColumnType::Utf8)];
    columns.extend(extra.map(|extra| column(extra, ColumnType::Utf8)));
    TableDef { table: table(), columns, indexes: Vec::new(), valid_mode: true.into(), expires: true, place_by: None, domain: None }
}

fn column(name: &str) -> Column {
    match name {
        "_id" => Column::Id,
        "_expires" => Column::Expires,
        "_valid_from" => Column::ValidFrom,
        "_valid_to" => Column::ValidTo,
        field => Column::Field(field.to_owned()),
    }
}

fn value(column: &Column, json: &Json) -> Value {
    match (column, json) {
        (_, Json::Null) => Value::Null,
        (Column::Id, Json::String(id)) => Value::Id(id.as_bytes().to_vec()),
        (Column::Expires | Column::ValidFrom | Column::ValidTo, json) => Value::Timestamp(instant(json)),
        (_, Json::String(text)) => Value::Utf8(text.clone()),
        (_, json) => Value::Int64(json.as_i64().expect("an integer")),
    }
}

fn filter(json: &Json) -> Filter {
    let (kind, argument) = json.as_object().and_then(|object| object.iter().next()).expect("a filter");
    let compare = |op| {
        let column = column(argument[0].as_str().expect("a column"));
        let value = value(&column, &argument[1]);
        Filter::Compare { column, op, value }
    };
    let expires = |op, at: &Json| Filter::Compare { column: Column::Expires, op, value: Value::Timestamp(instant(at)) };
    match kind.as_str() {
        "eq" => compare(Compare::Eq),
        "ne" => compare(Compare::Ne),
        "lt" => compare(Compare::Lt),
        "le" => compare(Compare::Le),
        "gt" => compare(Compare::Gt),
        "ge" => compare(Compare::Ge),
        "is_null" => Filter::IsNull(column(argument.as_str().expect("a column"))),
        "live_at" => Filter::Or(vec![Filter::IsNull(Column::Expires), expires(Compare::Gt, argument)]),
        "expiring_between" => Filter::And(vec![expires(Compare::Gt, &argument[0]), expires(Compare::Le, &argument[1])]),
        "and" => Filter::And(argument.as_array().expect("terms").iter().map(filter).collect()),
        "or" => Filter::Or(argument.as_array().expect("terms").iter().map(filter).collect()),
        "not" => Filter::Not(Box::new(filter(argument))),
        other => panic!("an unknown vector filter {other}"),
    }
}

/// The vectors count time in small whole numbers. One of them is a second here: a writer may time a write almost a second ahead of
/// the clock, and it must stay before the next step.
const TICK: i64 = 1_000_000;

fn instant(json: &Json) -> i64 { json.as_i64().expect("an instant") * TICK }

fn valid_time(json: &Json) -> ValidTime {
    ValidTime { from: instant(&json[0]), to: Some(&json[1]).filter(|to| !to.is_null()).map(instant) }
}

fn predicate(json: &Json) -> Predicate {
    let set = |key: &str| json[key].as_array().map(|items| items.iter().map(bytes).collect()).unwrap_or_default();
    let valid = match &json["valid"] {
        Json::String(all) if all == "all" => ValidSelect::All,
        Json::Object(object) if object.contains_key("at") => ValidSelect::At(instant(&object["at"])),
        Json::Object(object) => ValidSelect::Overlaps(valid_time(&object["overlaps"])),
        other => panic!("an unknown valid selection {other}"),
    };
    Predicate { table: table(), places: set("places"), families: set("families"), valid, filter: json.get("filter").map(filter) }
}

fn units(json: &Json) -> BTreeSet<Vec<u8>> {
    let home = rtdb_value::unit_digest::HOME_UNIT_PREFIX.to_be_bytes();
    json.as_array().map(|units| units.iter().map(|unit| {
        let name = unit.as_str().expect("a vector unit name");
        [home.as_slice(), name.as_bytes()].concat()
    }).collect()).unwrap_or_default()
}

fn step(json: &Json) -> adapter::Mutation {
    if let Some(delete) = json.get("delete") {
        return adapter::Mutation::Delete { table: table(), place: bytes(&delete["place"]), id: bytes(&delete["id"]), units: Default::default() };
    }
    if let Some(erase) = json.get("erase") {
        return adapter::Mutation::Erase(adapter::EraseUnits { units: units(&erase["units"]), permit: [9; 32], hold: None, requested_at: None });
    }
    if let Some(define) = json.get("define") {
        return adapter::Mutation::Define(definition(define["extra"].as_str()));
    }
    let put = &json["put"];
    let valid = put.get("valid").filter(|valid| !valid.is_null()).map(valid_time);
    let mut columns = BTreeMap::new();
    for name in ["n", "s"] {
        if let Some(cell) = put.get(name) {
            columns.insert(name.to_owned(), Term::Value(value(&column(name), cell)));
        }
    }
    adapter::Mutation::Put {
        table: table(),
        row: adapter::PutRow {
            bound_debits: Default::default(),
            id: bytes(&put["id"]),
            place: bytes(&put["place"]),
            units: units(&put["units"]),
            valid_from: valid.map(|valid| Instant::At(valid.from)),
            valid_to: valid.and_then(|valid| valid.to).map(Instant::At),
            expires: put.get("expires").filter(|expires| !expires.is_null()).map(|expires| Instant::At(instant(expires))),
            columns,
        },
    }
}

#[tokio::test]
async fn every_shared_guard_scenario_is_judged_as_the_reference_store_judges_it() {
    let vectors: Json = serde_json::from_str(VECTORS).expect("the shared vectors parse");
    for (ordinal, case) in vectors["guards"].as_array().expect("guards").iter().enumerate() {
        let name = case["name"].as_str().expect("a scenario name");
        let clock = Arc::new(AtomicI64::new(0));
        let cell = HostedCell::new({
            let clock = Arc::clone(&clock);
            Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
        });
        let db = Uuid::from_u128(0x700 + ordinal as u128);
        cell.create(db).await;
        let writer = cell.writer(db, 1).await;
        let epoch = writer.adapter_writer().await.unwrap().epoch;
        let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
        let submit = |retry: u8, guards: Vec<Guard>, ops: Vec<adapter::Mutation>| adapter::Submit {
            fence_lineage: None, blinding: None,
            database_id, retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual(vec![retry; 16]).unwrap(), guards, ops, alternative: None, within: None,
        };

        let advance = |time: i64| {
            let time = time * TICK;
            clock.store(time, Ordering::SeqCst);
            cell.set_keeper_interval(time, time + 1);
        };
        advance(1);
        let defined = writer.adapter_submit(epoch, [4; 32], submit(1, Vec::new(), vec![adapter::Mutation::Define(definition(None))]),
            None, DecisionVisibility::unrestricted()).await.unwrap().0;
        let mut positions = vec![defined.basis.position()];
        for (index, json) in case["steps"].as_array().expect("steps").iter().enumerate() {
            advance(10 * (index as i64 + 1));
            let receipt = writer.adapter_submit(epoch, [4; 32], submit(2 + index as u8, Vec::new(), vec![step(json)]),
                None, DecisionVisibility::unrestricted()).await.unwrap().0;
            assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "{name}: step {index} applies: {:?}", receipt.adapter);
            positions.push(receipt.basis.position());
        }
        let since = positions[usize::try_from(case["since"].as_i64().expect("a since") + 1).expect("a step")];
        let guard = match (case["guard"].get("unchanged"), case["guard"].get("absent")) {
            (Some(json), _) => Guard::Unchanged { predicate: predicate(json), since },
            (_, Some(json)) => Guard::Absent { predicate: predicate(json) },
            _ => panic!("{name}: a guard is unchanged or absent"),
        };
        advance(case["time"].as_i64().expect("a guard time"));
        let judged = writer.adapter_submit(epoch, [4; 32], submit(200, vec![guard], Vec::new()), None, DecisionVisibility::unrestricted())
            .await.unwrap().0;
        let holds = match judged.adapter {
            Some(Evidence::Validated { branch: adapter::Branch::Primary, fences: None, .. }) => true,
            Some(Evidence::Refused(Refusal::AssertFailed { guard: 0, .. }) | Evidence::Unrecorded(Refusal::AssertFailed { guard: 0, .. })) => false,
            other => panic!("{name}: {other:?}"),
        };
        assert_eq!(holds, case["holds"].as_bool().expect("a verdict"), "{name}");
    }
}

#[tokio::test]
async fn logical_key_guards_reach_the_writing_branch_at_the_ordered_predecessor() {
    use serde_json::json;

    let clock = Arc::new(AtomicI64::new(0));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let db = Uuid::from_u128(0x1600);
    cell.create(db).await;
    let writer = cell.writer(db, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    let write = async |time: i64, guards: Vec<Guard>, op: adapter::Mutation| {
        let time = time * TICK;
        clock.store(time, Ordering::SeqCst);
        cell.set_keeper_interval(time, time + 1);
        let request = adapter::Submit {
            fence_lineage: None, blinding: None, database_id,
            retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual(time.to_be_bytes().to_vec()).unwrap(),
            guards, ops: vec![op], alternative: None, within: None,
        };
        let receipt = writer.adapter_submit(epoch, [4; 32], request,
            None, DecisionVisibility::unrestricted()).await.unwrap().0;
        (receipt.basis.position(), receipt.adapter.unwrap())
    };
    let unchanged = |since, filter: Json| Guard::Unchanged {
        since, predicate: predicate(&json!({"places":["t1","t2"], "valid":{"at":100}, "filter":filter})),
    };
    let key = || json!({"and":[{"eq":["s","journey-1"]},{"eq":["n",0]}]});
    let proposed = || step(&json!({"put":{"id":"new","place":"t1","s":"journey-1","n":0}}));
    let refused = |evidence| assert!(matches!(evidence,
        Evidence::Refused(Refusal::AssertFailed { guard: 0, .. }) |
        Evidence::Unrecorded(Refusal::AssertFailed { guard: 0, .. })), "{evidence:?}");

    assert!(write(1, vec![], adapter::Mutation::Define(definition(None))).await.1.applied_primary());
    let (basis, initial) = write(10, vec![],
        step(&json!({"put":{"id":"old","place":"t2","s":"short","n":0,"expires":50}}))).await;
    assert!(initial.applied_primary());
    assert!(write(20, vec![], step(&json!({"put":{"id":"rival","place":"t2","s":"journey-1","n":0}}))).await.1.applied_primary());
    let (removed, deletion) = write(30, vec![], step(&json!({"delete":{"id":"rival","place":"t2"}}))).await;
    assert!(deletion.applied_primary());
    refused(write(40, vec![unchanged(basis, key())], proposed()).await.1);
    refused(write(60, vec![unchanged(removed, json!({"eq":["s","short"]}))], proposed()).await.1);

    let (other, applied) = write(70, vec![],
        step(&json!({"put":{"id":"other","place":"t1","s":"unrelated","n":0}}))).await;
    assert!(applied.applied_primary());
    refused(write(75, vec![unchanged(basis, key())], proposed()).await.1);
    let physical = unchanged(basis, json!({"eq":["_id","new"]}));
    assert!(write(80, vec![physical, unchanged(removed, key())], proposed()).await.1.applied_primary());
    assert!(write(90, vec![], adapter::Mutation::Define(definition(Some("extra")))).await.1.applied_primary());
    refused(write(100, vec![unchanged(other, json!({"eq":["s","missing"]}))], proposed()).await.1);
}
