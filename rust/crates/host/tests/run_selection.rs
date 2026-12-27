//! Which runs a read at the head takes: a compacted row stays visible to every read while its valid time lasts.
#![recursion_limit = "256"]
use std::{collections::BTreeSet, sync::Arc};

use rtdb_catalog::{Limits, UnpublishedBudget};
use rtdb_fold_persisted::{meta::{CountRange as Range, IndexDefinition}, persisted::{CountRange, ReadKey, prefetch, prefetch_from}};
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_session::{ServingScope, node_runtime::NodeServices};
use rtdb_tx::transact::{CatalogEffect, Declaration, Effects, Guard, GuardedWrite, RowEffect, Version, Window};
use rtdb_tx_contract::transaction_api::settlement::Outcome;
use rtdb_tx_contract::valid_time::{ValidTime, ValidTimeBound};
use {rtdb_value::{error::Result, id::{EntityId, TableRef}, logical::{LogicalType, ScalarType}, ordered::StructFields, timestamp::Timestamp, value::Value}, rtdb_domain::scope::{ScopeGrant, ScopeTagColumn}};
use tokio_util::sync::CancellationToken;

#[path = "support/placed.rs"]
mod placed;
use placed::Placed;

const DAY: i64 = 86_400_000_000;

struct CatalogFixtures;
impl CatalogMetrics for CatalogFixtures { fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> { Ok(CatalogRows::new(Vec::new(), Arc::new(()))) } }
fn services() -> NodeServices { rtdb_engine::node_assembly::local_services(&rtdb_effects::system::effects(), Arc::new(CatalogFixtures)) }
fn table(name: &str) -> TableRef { TableRef::new("public", name) }
fn document(id: i64, value: &str) -> StructFields<Value> {
    [("_id".to_owned(), Value::I64(id)), ("v".to_owned(), Value::Utf8(value.into()))].into_iter().collect()
}
fn valid(from: i64, to: i64) -> Option<ValidTime> {
    Some(ValidTime::new(ValidTimeBound::Instant(Timestamp(from)), ValidTimeBound::Instant(Timestamp(to))).unwrap())
}

async fn write(placed: &Placed, key: u8, requires: Vec<Guard>, then: Effects) -> Outcome {
    let key = rtdb_domain::retry_identity::RetryIdentity::perpetual(vec![key; 24]).unwrap();
    let request = GuardedWrite {
        key, require: Vec::new(), window: Window::default(), guards: Vec::new(), then, otherwise: Effects::default(), requires,
        adapter: None, request_digest: None, request_memory: None, client_admission_tag: None, write_admission: None, anchor: Default::default(),
    };
    placed.serving("rtdb").write().transact(request.into(), &CancellationToken::new()).await.unwrap().outcome
}

async fn scanned(placed: &Placed, table: &str) -> usize {
    let mut session = placed.node.session("rtdb", placed::principal().await).unwrap();
    let mut cursor = session.query_sql(&format!("SELECT _id FROM {table}"), vec![]).await.unwrap();
    let mut rows = 0;
    while let Some(batch) = cursor.next_batch().await.unwrap() { rows += batch.as_record_batch().num_rows(); }
    rows
}

/// The rows `table` shows at the head's cut to a scan, to point reads of `ids`, to a range read and to a count.
async fn shown(placed: &Placed, name: &str, ids: &[i64]) -> [usize; 4] {
    let table = table(name);
    let scan = scanned(placed, name).await;
    let head = placed.head_with_table("rtdb", &table).await;
    let iids: Vec<_> = ids.iter().map(|id| head.snapshot().iids(&table).of(&EntityId::Integer(*id))).collect();
    let count = ReadKey::Count { table: table.clone(), range: CountRange::Present { columns: vec!["_id".into()], valid_at: None } };
    let keys: BTreeSet<_> = iids.iter().map(|&iid| ReadKey::Point { table: table.clone(), iid })
        .chain([ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() }, count.clone()]).collect();
    let budget = UnpublishedBudget::new(Limits { unpublished_bytes: 64 << 20, l0_files_per_table: u32::MAX }).unwrap();
    let at = head.cut();
    let reads = prefetch(&head, &placed.cell.buffers, &keys, at, &mut budget.admit(0, 0).unwrap()).await.unwrap();
    let visible = |events: &[StoredEvent]| events.iter().find(|event| event.valid_time.contains(at.system_time))
        .is_some_and(|event| matches!(event.operation, StoredOperation::Put(_)));
    let points = iids.iter().filter(|&&iid| visible(reads.point(&table, iid).unwrap())).count();
    let ranged = reads.range(&table, &[], &[]).unwrap().iter().filter(|(_, events)| visible(events)).count();
    [scan, points, ranged, reads.count(&count).unwrap() as usize]
}

async fn runs(placed: &Placed, name: &str) -> Vec<String> {
    let table = table(name);
    placed.trie_catalog("rtdb", &table).await.current_tries(&table).iter().map(|trie| trie.key.to_string()).collect()
}

/// The files a present-bounded point read of `id` at the head opens, as an I/O observer of its own counts them.
async fn files_opened(placed: &Placed, name: &str, id: i64) -> u64 {
    let table = table(name);
    let head = placed.head_with_table("rtdb", &table).await;
    let iid = head.snapshot().iids(&table).of(&EntityId::Integer(id));
    let budget = UnpublishedBudget::new(Limits { unpublished_bytes: 64 << 20, l0_files_per_table: u32::MAX }).unwrap();
    let (buffers, io) = placed.cell.buffers.observe_io();
    let cut = head.cut();
    prefetch_from(&head, &buffers, &[ReadKey::Point { table, iid }].into(), cut, cut.system_time, &mut budget.admit(0, 0).unwrap()).await.unwrap();
    io.routed_files()
}

/// Whether a transaction requiring that row 1 of `name` be absent went ahead, as `key`.
async fn found_absent(placed: &Placed, key: u8, name: &str) -> bool {
    let absent = Guard::Version { table: table(name), id: EntityId::Integer(1), valid_at: None, expect: Version::Absent };
    let witness = RowEffect::Put { table: table("witness"), rows: vec![placed::row(document(1, "w"), None)], if_absent: false };
    matches!(write(placed, key, vec![absent], witness.into()).await, Outcome::Then)
}

#[tokio::test]
async fn a_compacted_row_with_a_bounded_valid_time_is_read_by_every_path_until_it_ends() {
    let placed = Placed::start(services()).await;
    let declare = |name: &str, change| Effects::from(CatalogEffect::Declare { table: table(name), change });
    placed.transact("rtdb", vec![declare("sessions", Declaration::Ttl(Some(30 * DAY as u64)))]).await;
    let index = IndexDefinition { name: "one_v".into(), column: "v".into(), additional_columns: Vec::new() };
    placed.transact("rtdb", vec![
        declare("single", Declaration::Index(index)),
        declare("single", Declaration::Constraint { name: "at_most_one".into(), range: Some(Range {
            table: table("single"), index: "one_v".into(), lower: None, upper: None, valid_at: None, n: 1 }) }),
    ]).await;
    placed.put_valid("rtdb", "bounded", vec![document(1, "a")], valid(0, 30 * DAY)).await;
    placed.put_valid("rtdb", "replaced_later", vec![document(1, "old")], valid(0, i64::MAX)).await;
    placed.put_valid("rtdb", "replaced_later", vec![document(1, "new")], valid(30 * DAY, i64::MAX)).await;
    placed.put("rtdb", "unbounded", vec![document(1, "a")]).await;
    placed.put("rtdb", "sessions", vec![document(1, "a")]).await;
    placed.put_valid("rtdb", "single", vec![document(1, "a")], valid(0, 30 * DAY)).await;

    let names = ["bounded", "replaced_later", "unbounded", "sessions", "single"];
    let mut key = 1;
    for (stage, day) in [("live", 0), ("flushed", 0), ("compacted", 0), ("a day before its end", 29)] {
        match stage { "flushed" => placed.flush("rtdb").await, "compacted" => placed.compact_all("rtdb").await, _ => {} }
        if day > 0 { placed.clock.set(day * DAY); placed.put("rtdb", "tick", vec![document(day, "t")]).await; }
        for name in names {
            let runs = runs(&placed, name).await;
            if stage == "compacted" { assert_eq!(runs.iter().any(|run| run.contains("-r19")), name != "unbounded", "{name}: {runs:?}"); }
            assert_eq!(shown(&placed, name, &[1]).await, [1; 4], "scan, point, range and count of {name}, {stage}: {runs:?}");
            assert!(!found_absent(&placed, key, name).await, "{name} exists, {stage}: {runs:?}");
            key += 1;
        }
        let second = RowEffect::Put { table: table("single"), rows: vec![placed::row(document(2, "b"), valid(0, 30 * DAY))], if_absent: false };
        assert!(matches!(write(&placed, key, vec![], second.into()).await, Outcome::Refused { .. }), "the constraint counts the first row, {stage}");
        let again = RowEffect::Put { table: table("bounded"), rows: vec![placed::row(document(1, "b"), None)], if_absent: true };
        assert!(matches!(write(&placed, key + 1, vec![], again.into()).await, Outcome::Refused { .. }), "an insert finds the row, {stage}");
        key += 2;
    }
    placed.clock.set(40 * DAY);
    placed.put("rtdb", "tick", vec![document(40, "t")]).await;
    for (name, rows) in names.into_iter().zip([0, 1, 1, 0, 0]) {
        assert_eq!(shown(&placed, name, &[1]).await, [rows; 4], "{name} once its valid time ended");
    }
    placed.stop().await;
}

#[tokio::test]
async fn a_constraint_counts_no_row_of_a_dropped_table() {
    let placed = Placed::start(services()).await;
    let declare = |name: &str, change| CatalogEffect::Declare { table: table(name), change };
    let columns = || Declaration::Schema(StructFields::from([
        ("_id".to_owned(), LogicalType::Scalar(ScalarType::I64)), ("v".to_owned(), LogicalType::Scalar(ScalarType::Utf8)),
    ]));
    let capacity = |name: &str| [
        declare(name, Declaration::Index(IndexDefinition { name: "one_v".into(), column: "v".into(), additional_columns: Vec::new() })),
        declare(name, Declaration::Constraint { name: "at_most_one".into(), range: Some(Range {
            table: table(name), index: "one_v".into(), lower: None, upper: None, valid_at: None, n: 1 }) }),
    ];
    let put = |name: &str, id: i64| Effects::from(RowEffect::Put { table: table(name), rows: vec![placed::row(document(id, "a"), None)], if_absent: false });
    let mut key = 1;
    for (flushed, one_commit) in [(false, false), (true, false), (false, true), (true, true)] {
        let name = format!("seats_{flushed}_{one_commit}");
        let mut commit = async |effects: Effects| {
            key += 1;
            write(&placed, key, Vec::new(), effects).await
        };
        for effect in [declare(&name, columns())].into_iter().chain(capacity(&name)) {
            assert!(matches!(commit(effect.into()).await, Outcome::Then));
        }
        assert!(matches!(commit(put(&name, 1)).await, Outcome::Then));
        if flushed { placed.flush("rtdb").await; }
        let oid = async || placed.head_with_table("rtdb", &table(&name)).await.snapshot().table_catalog().entry(&table(&name)).unwrap().oid;
        let before = oid().await;
        let again = [declare(&name, Declaration::Drop), declare(&name, columns())].into_iter().chain(capacity(&name));
        if one_commit {
            assert!(matches!(commit(again.collect::<Vec<_>>().into()).await, Outcome::Then));
        } else {
            for effect in again { assert!(matches!(commit(effect.into()).await, Outcome::Then)); }
        }
        assert!(oid().await > before, "what named the dropped table by its oid names no table: {name}");
        let head = placed.head_with_table("rtdb", &table(&name)).await;
        assert_eq!(head.snapshot().index_declarations().filter(|held| held.table == table(&name)).count(), 1, "the catalog has the index of {name}");
        assert!(matches!(commit(put(&name, 2)).await, Outcome::Then), "the row of the dropped table takes no seat of {name}");
        assert!(matches!(commit(put(&name, 3)).await, Outcome::Refused { .. }), "the row of the new table takes the seat of {name}");
    }
    placed.stop().await;
}

#[tokio::test]
async fn an_index_answers_no_read_of_the_rows_of_an_earlier_table() {
    const SECOND: i64 = 1_000_000;
    const BEFORE: &str = "FOR SYSTEM_TIME AS OF TIMESTAMP '1970-01-01T00:00:15Z'";
    let placed = Placed::start(services()).await;
    let declare = |change| Effects::from(CatalogEffect::Declare { table: table("seats"), change });
    let columns = || Declaration::Schema(StructFields::from([
        ("_id".to_owned(), LogicalType::Scalar(ScalarType::I64)), ("v".to_owned(), LogicalType::Scalar(ScalarType::Utf8)),
    ]));
    let index = || Declaration::Index(IndexDefinition { name: "by_v".into(), column: "v".into(), additional_columns: Vec::new() });
    let put = |id| Effects::from(RowEffect::Put { table: table("seats"), rows: vec![placed::row(document(id, "a"), None)], if_absent: false });
    let steps = [
        (10, declare(columns())), (10, declare(index())), (10, put(1)),
        (20, declare(Declaration::Drop)), (20, declare(columns())), (20, declare(index())), (30, put(2)),
    ];
    for (key, (second, effects)) in (1..).zip(steps) {
        placed.clock.set(second * SECOND);
        assert!(matches!(write(&placed, key, Vec::new(), effects).await, Outcome::Then), "step {key}");
    }
    let mut session = placed.node.session("rtdb", placed::eraser().await).unwrap();
    let mut found = async |at: &str, rest: &str| {
        let mut cursor = session.query_sql(&format!("SELECT _id FROM seats {at} {rest}"), vec![]).await.unwrap();
        let mut rows = 0;
        while let Some(batch) = cursor.next_batch().await.unwrap() { rows += batch.as_record_batch().num_rows(); }
        rows
    };
    for rest in ["", "WHERE v = 'a'", "ORDER BY v LIMIT 5", "WHERE v = 'a' ORDER BY v LIMIT 5"] {
        assert_eq!(found("", rest).await, 1, "the later table, {rest}");
        assert_eq!(found(BEFORE, rest).await, 1, "the earlier table, {rest}");
    }
    placed.cell.pass_writes();
    let erase = rtdb_tx_contract::values::TxOp::sql("ERASE FROM seats WHERE v = 'a'".into(), None);
    let mut eraser = placed.node.session("rtdb", placed::eraser().await).unwrap();
    assert!(eraser.state_mut().execute_tx(vec![erase.into()], Default::default()).await.unwrap().committed());
    assert_eq!(found(BEFORE, "").await, 0, "the erase reached the row of the earlier table");
    drop((session, eraser));
    placed.stop().await;
}

#[tokio::test]
async fn a_head_point_read_opens_no_run_whose_date_has_passed() {
    const WEEKS: i64 = 20;
    let placed = Placed::start(services()).await;
    for week in 0..WEEKS {
        if week > 0 { placed.clock.set(week * 7 * DAY); }
        placed.put("rtdb", "busy", vec![document(1, "v")]).await;
        if week == WEEKS - 1 { placed.put_valid("rtdb", "busy", vec![document(2, "v")], valid(0, (WEEKS + 4) * 7 * DAY)).await; }
        placed.flush("rtdb").await;
        placed.compact_all("rtdb").await;
    }
    let runs = runs(&placed, "busy").await;
    let dated = runs.iter().filter(|run| run.contains("-r19")).count();
    let opened = [files_opened(&placed, "busy", 1).await, files_opened(&placed, "busy", 2).await];
    eprintln!("MEASURED {} files, {dated} dated ({} undated, which is all a point read opened before); opened for an unbounded and for a bounded row: {opened:?}", runs.len(), runs.len() - dated);
    assert!(dated as i64 >= WEEKS / 2, "most versions lie in dated runs: {runs:?}");
    // The undated files, the run that holds the bounded row, and the run whose week has not ended yet.
    let most = (runs.len() - dated) as u64 + 2;
    assert!(opened.iter().all(|&files| files <= most), "{opened:?} of {runs:?}");
    assert_eq!(shown(&placed, "busy", &[1, 2]).await, [2; 4]);
    placed.stop().await;
}

#[tokio::test]
async fn aged_compacted_runs_are_read_by_past_guards_if_absent_label_writers_and_visibility_declarations() {
    let placed = Placed::start(services()).await;
    let declare = |name: &str, change| Effects::from(CatalogEffect::Declare { table: table(name), change });
    let labelled_doc = |id: i64, label: &[u8], value: &str| -> StructFields<Value> {
        [
            ("_id".to_owned(), Value::I64(id)),
            ("label".to_owned(), Value::Binary(label.to_vec())),
            ("v".to_owned(), Value::Utf8(value.into())),
        ].into_iter().collect()
    };

    // Declare visibility on `secret` before writing it, then write aged rows (valid [0, 10*DAY)) to `aged` and `secret`.
    placed.transact("rtdb", vec![declare("secret", Declaration::Visibility(ScopeTagColumn { column: "label".into() }))]).await;
    placed.put_valid("rtdb", "aged", vec![document(1, "old")], valid(0, 10 * DAY)).await;
    placed.put_valid("rtdb", "secret", vec![labelled_doc(1, b"top", "classified")], valid(0, 10 * DAY)).await;
    // Also give `secret` row 1 a later `public` version so skipping aged runs would see `{public}` and admit an erase.
    placed.put_valid("rtdb", "secret", vec![labelled_doc(1, b"public", "later")], valid(35 * DAY, 50 * DAY)).await;
    placed.flush("rtdb").await;
    placed.compact_all("rtdb").await;

    // Advance well past the rows' valid time so their dated runs are strictly aged relative to head.system_time.
    placed.clock.set(40 * DAY);
    placed.put("rtdb", "tick", vec![document(40, "t")]).await;
    assert!(runs(&placed, "aged").await.iter().any(|run| run.contains("-r19")));
    assert!(runs(&placed, "secret").await.iter().any(|run| run.contains("-r19")));

    // 1. Past valid-time guard sees the compacted aged row at day 5.
    let witness = RowEffect::Put { table: table("witness"), rows: vec![placed::row(document(1, "w"), None)], if_absent: false };
    let absent_past = Guard::Version { table: table("aged"), id: EntityId::Integer(1), valid_at: Some(Timestamp(5 * DAY)), expect: Version::Absent };
    assert!(matches!(write(&placed, 10, vec![absent_past], witness.clone().into()).await, Outcome::Refused { .. }),
        "past valid-time guard must see the aged compacted row");
    let present_past = Guard::Version { table: table("aged"), id: EntityId::Integer(1), valid_at: Some(Timestamp(5 * DAY)), expect: Version::Present };
    assert!(matches!(write(&placed, 11, vec![present_past], witness.into()).await, Outcome::Then),
        "past valid-time Present guard must succeed against the aged compacted row");

    // 2. Insert-if-absent over a past interval overlapping [0, 10*DAY) is refused ALREADY_PRESENT.
    let overlap_past = RowEffect::Put { table: table("aged"), rows: vec![placed::row(document(1, "dup"), valid(2 * DAY, 8 * DAY))], if_absent: true };
    match write(&placed, 12, vec![], overlap_past.into()).await {
        Outcome::Refused { error } => assert_eq!(error.code, rtdb_tx::errors::ALREADY_PRESENT),
        other => panic!("insert-if-absent over an aged compacted interval must be refused, got {other:?}"),
    }

    // 3. A label-limited writer scoped only to `public` cannot overwrite over a past interval or erase the aged `top` row.
    let public_scope = ServingScope {
        labels: ScopeGrant { read: BTreeSet::from([b"public".to_vec()]), write: BTreeSet::from([b"public".to_vec()]) },
        receipt_namespace: [9; 32],
        hold: None,
    };
    let scoped_write = |key: u8, then: Effects| GuardedWrite {
        key: rtdb_domain::retry_identity::RetryIdentity::perpetual(vec![key; 24]).unwrap(),
        require: Vec::new(), window: Window::default(), guards: Vec::new(), then, otherwise: Effects::default(), requires: Vec::new(),
        adapter: None, request_digest: None, request_memory: None, client_admission_tag: None, write_admission: None, anchor: Default::default(),
    };
    let past_overwrite = RowEffect::Put {
        table: table("secret"),
        rows: vec![placed::row(labelled_doc(1, b"public", "hijack"), valid(2 * DAY, 8 * DAY))],
        if_absent: false,
    };
    match placed.serving("rtdb").write()
        .transact_scoped(scoped_write(13, past_overwrite.into()).into(), public_scope.clone(), &CancellationToken::new())
        .await.unwrap().outcome
    {
        Outcome::Refused { error } => assert_eq!(error.code, rtdb_tx::errors::WRITE_SCOPE),
        other => panic!("label-limited past overwrite over aged `top` row must be refused WRITE_SCOPE, got {other:?}"),
    }
    let erase_aged = RowEffect::Erase { table: table("secret"), ids: vec![EntityId::Integer(1)], permit_digest: None };
    placed.cell.pass_writes();
    match placed.serving("rtdb").write()
        .transact_scoped(scoped_write(14, erase_aged.into()).into(), public_scope, &CancellationToken::new())
        .await.unwrap().outcome
    {
        Outcome::Refused { error } => assert_eq!(error.code, rtdb_tx::errors::WRITE_SCOPE),
        other => panic!("label-limited erase of aged `top` row must be refused WRITE_SCOPE, got {other:?}"),
    }

    // 4. Declaring a visibility column over `aged` (which holds only aged compacted rows) is refused.
    match write(&placed, 15, vec![], declare("aged", Declaration::Visibility(ScopeTagColumn { column: "label".into() }))).await {
        Outcome::Refused { error } => assert_eq!(error.code, rtdb_tx::errors::VISIBILITY_DECLARATION),
        other => panic!("declaring visibility on a table with aged compacted rows must be refused, got {other:?}"),
    }

    placed.stop().await;
}
