#![cfg(feature = "shard")]
#![recursion_limit = "256"]
//! A database written across two shards, read end to end through a placed session (SHARD-v1 §3, §4).

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use rtdb_columnar::read_value;
use rtdb_format::log_record::shard::PlaceRange;
use rtdb_database::read_files::DatabaseFiles;
use rtdb_database::held_read::HeldRead;
use rtdb_database::read_selector::ReadSelector;
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_auth::{AuthUser, AuthUsers};
use rtdb_query::{CatalogSnapshot, PreparedQuery, QueryContext, QueryCursor, QueryOptions};
use rtdb_session::session::AutonomousTxOptions;
use rtdb_database::feeds::{ChangeImages, ChangeKind, ChangeOrder, Changes};
use rtdb_session::node_runtime::NodeServices;
use rtdb_session::serving::Attachment;
use rtdb_tx::TxOp;
use rtdb_tx::transaction_api::TransactionAuthorization;
use rtdb_value::{error::Result, id::{EntityId, Place, TableRef}, value::Value};
use tokio_util::sync::CancellationToken;

#[path = "support/placed.rs"]
mod placed;
use placed::Placed;

struct Authority;
impl TransactionAuthorization for Authority { fn check_role_membership(&self, _: &str, _: Option<&str>) -> Result<()> { Ok(()) } }
struct CatalogFixtures;
impl AuthUsers for CatalogFixtures {
    fn users(&self) -> Result<CatalogRows<AuthUser>> { Ok(CatalogRows::new(Vec::new(), Arc::new(()))) }
    fn is_superuser(&self, _: &str) -> bool { false }
}
impl CatalogMetrics for CatalogFixtures { fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> { Ok(CatalogRows::new(Vec::new(), Arc::new(()))) } }
fn local() -> NodeServices {
    rtdb_host::node_assembly::local_services(Arc::new(Authority), Arc::new(CatalogFixtures), Arc::new(CatalogFixtures))
}

async fn rows(mut cursor: QueryCursor) -> Vec<Vec<Value>> {
    let mut rows = Vec::new();
    while let Some(batch) = cursor.next_batch().await.unwrap() {
        let schema = batch.as_record_batch().schema();
        for row in 0..batch.as_record_batch().num_rows() {
            rows.push(schema.fields().iter().enumerate().map(|(column, field)| read_value(field, batch.as_record_batch().column(column).as_ref(), row).unwrap()).collect());
        }
    }
    rows
}

/// Shard 1 takes prefixes `[0x40, 0x80)`; home keeps the rest.
fn shard_one() -> Vec<PlaceRange> {
    vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }]
}

fn on_shard_one(place: Place) -> bool {
    matches!(place, Place::At([first, ..]) if (0x40..0x80).contains(&first))
}

fn insert(id: i64, customer: i64, note: &str) -> TxOp {
    TxOp::Sql { sql: format!("INSERT INTO orders (_id, customer, note) VALUES ({id}, {customer}, '{note}')"), args: None }
}

fn note(text: &str) -> Vec<Value> { vec![Value::Utf8(text.into())] }

/// The notes `read` reads, in `_id` order, through the engine's database over every shard's part, the statement
/// opening the table it scans.
async fn read_notes(read: HeldRead, files: &DatabaseFiles, placed: &Placed) -> Vec<Vec<Value>> {
    let memory = Arc::clone(&placed.cell.memory);
    let cut = read.cut();
    let snapshot = rtdb_session::admitted_snapshot(read, files).unwrap();
    let catalog = CatalogSnapshot::new("rtdb", [("rtdb".to_owned(), snapshot)].into()).unwrap();
    let prepared = rtdb_sql::prepare_in("SELECT note FROM orders ORDER BY _id", &catalog, &Default::default(), &memory).unwrap();
    let context = QueryContext::new(catalog, Arc::clone(&memory), cut.system_time, "UTC", QueryOptions::default(), &CancellationToken::new())
        .unwrap();
    rows(PreparedQuery::from_prepared(prepared, &memory).unwrap().execute(context, Vec::new()).await.unwrap()).await
}

/// At N = 2 a session writes each placed row on the shard owning its place; a bounded query reads one shard, an
/// unbounded one both, once each; the change feed merges both shards' streams; and a follower folds both shards from
/// home's log and reads where both are complete. Writes spanning shards are [`session_dml_spanning_shards`]'s.
#[tokio::test]
async fn a_full_query_at_two_shards_through_the_session() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let placed = Placed::start(local()).await;
        let node = &placed.node;
        let orders = TableRef::new("public", "orders");
        let mut session = node.session("rtdb", placed::principal()).unwrap();
        let declare = TxOp::Sql { sql: "CREATE TABLE orders (_id BIGINT, customer BIGINT, note TEXT) PLACE BY (customer)".into(), args: None };
        let declared = session.state_mut().execute_tx(vec![declare], AutonomousTxOptions::default()).await.unwrap();
        assert!(declared.committed(), "{:?}", declared.error());

        // A customer whose place shard 1 takes, and one home keeps.
        let keyed = placed.head("rtdb").await.snapshot().row_iids(&orders).unwrap();
        let place = |customer: i64| keyed.place(&EntityId::Integer(customer));
        let far = (1..10_000).find(|customer| on_shard_one(place(*customer))).expect("a customer placed on shard 1");
        let near = (1..10_000).find(|customer| matches!(place(*customer), Place::At(_)) && !on_shard_one(place(*customer)))
            .expect("a customer placed at home");
        drop(session);

        placed.split("rtdb", shard_one()).await;
        let mut session = node.session("rtdb", placed::principal()).unwrap();
        for (id, customer, text) in [(1, far, "far"), (2, near, "near"), (3, far, "far again")] {
            let written = session.state_mut().execute_tx(vec![insert(id, customer, text)], AutonomousTxOptions::default()).await.unwrap();
            assert!(written.committed(), "{text}: {:?}", written.error());
        }
        // Bounded: one shard's part answers. Unbounded: every shard's, each row once.
        let bounded = rows(session.query_sql(&format!("SELECT note FROM orders WHERE customer = {far} ORDER BY _id"), vec![]).await.unwrap()).await;
        assert_eq!(bounded, [note("far"), note("far again")]);
        let unbounded = rows(session.query_sql("SELECT note FROM orders ORDER BY _id", vec![]).await.unwrap()).await;
        assert_eq!(unbounded, [note("far"), note("near"), note("far again")]);
        let counted = rows(session.query_sql("SELECT COUNT(*) FROM orders", vec![]).await.unwrap()).await;
        assert_eq!(counted, [vec![Value::I64(3)]], "a split leaves no row read twice");

        // The change feed merges both shards' streams by version.
        let writer = placed.serving("rtdb");
        let cancellation = CancellationToken::new();
        let page = writer.feed().changes(Changes {
            tables: BTreeSet::from([orders.clone()]), after: None, until: None, order: ChangeOrder::Ascending,
            images: ChangeImages::After, limit: 16, wait: Duration::ZERO,
        }, &cancellation).await.unwrap();
        let opened: Vec<Value> = page.groups.iter().flat_map(|group| &group.rows)
            .filter(|row| matches!(row.kind, ChangeKind::Opened))
            .map(|row| row.after.as_ref().unwrap()["note"].clone()).collect();
        assert_eq!(opened, [Value::Utf8("far".into()), Value::Utf8("near".into()), Value::Utf8("far again".into())]);

        // A follower folds both shards from home's log. Home's last write is below shard 1's, so the follower proves
        // home complete through shard 1's later write only from a Mark of home's that lists shard 1's last grant (V5',
        // SHARD-v2 §3): it refuses that basis Busy until one is durable, and the node that runs home writes it when asked.
        // Once it is in the log, a follower assigned after it reads at the writer's version, every row once.
        let fresh = writer.query().admit(ReadSelector::latest(), node.now(), &cancellation).await.unwrap().cut().basis;
        let reads = writer.placed().handle().shard_reads().await.unwrap().expect("this node writes the database across shards");
        reads.mark(rtdb_value::coord::Version(fresh.position()), None).await.unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let (follower, assigned, view) = loop {
            let follower = Arc::new(Attachment::new(rtdb_database::serving::HostedDatabase::new(
                rtdb_database::DatabaseHandle::follow(std::sync::Arc::new(placed.cell.reader(placed.database_id("rtdb")).await)).await.unwrap(),
                Arc::clone(&placed.cell.memory),
            )));
            let assigned = follower.follower().unwrap();
            match assigned.query(ReadSelector::at_least(fresh), node.now(), false, &cancellation).await {
                Ok((view, _)) => break (follower, assigned, view),
                Err(error) if error.code.name == "rtdb.shard/incomplete" && tokio::time::Instant::now() < deadline => {
                    drop((assigned, follower));
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(error) => panic!("home's Mark proves every shard complete, and the follower reads at the writer's version: {error:?}"),
            }
        };
        let files = follower.placed().handle().files();
        assert!(view.cut().basis.position() >= fresh.position());
        assert_eq!(read_notes(view, &files, &placed).await, [note("far"), note("near"), note("far again")]);
        // Delivery of the writer's version, shard 1's write above home's head, is checked across every shard.
        assigned.placed().check_delivery(fresh, node.now(), &cancellation).await.unwrap();

        // A follower read bounded to shard 1 is complete through shard 1's head, and reads its later row.
        let bounded = format!("SELECT note FROM orders WHERE customer = {far}");
        let view = assigned.query_sql(ReadSelector::latest(), "rtdb", &bounded, node.now(), &cancellation).await.unwrap();
        assert_eq!(view.cut().basis, fresh, "shard 1's write is the writer's latest");
        placed.stop().await;
    }).await.unwrap();
}

/// An idle database writes nothing (SHARD-v2 §3): the writer's head across shards stays shard 1's last write, as a read
/// bounded to shard 1 answers, and a follower `AtLeast` it returns on its first attempt once home's Mark, written when
/// asked, lists shard 1's last grant, without waiting on the idle shards.
#[tokio::test]
async fn an_idle_database_s_head_is_its_last_write_and_a_follower_at_least_it_returns_at_once_after_home_s_mark() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let placed = Placed::start(local()).await;
        let node = &placed.node;
        let orders = TableRef::new("public", "orders");
        let mut session = node.session("rtdb", placed::principal()).unwrap();
        let declare = TxOp::Sql { sql: "CREATE TABLE orders (_id BIGINT, customer BIGINT, note TEXT) PLACE BY (customer)".into(), args: None };
        let declared = session.state_mut().execute_tx(vec![declare], AutonomousTxOptions::default()).await.unwrap();
        assert!(declared.committed(), "{:?}", declared.error());
        let keyed = placed.head("rtdb").await.snapshot().row_iids(&orders).unwrap();
        let place = |customer: i64| keyed.place(&EntityId::Integer(customer));
        let far = (1..10_000).find(|customer| on_shard_one(place(*customer))).expect("a customer placed on shard 1");
        let near = (1..10_000).find(|customer| matches!(place(*customer), Place::At(_)) && !on_shard_one(place(*customer)))
            .expect("a customer placed at home");
        drop(session);

        placed.split("rtdb", shard_one()).await;
        let mut session = node.session("rtdb", placed::principal()).unwrap();
        for (id, customer, text) in [(1, near, "near"), (2, far, "far")] {
            let written = session.state_mut().execute_tx(vec![insert(id, customer, text)], AutonomousTxOptions::default()).await.unwrap();
            assert!(written.committed(), "{text}: {:?}", written.error());
        }
        // Well past the old idle period (100 ms): nothing is appended above shard 1's write while the database is idle.
        tokio::time::sleep(Duration::from_millis(600)).await;

        let writer = placed.serving("rtdb");
        let cancellation = CancellationToken::new();
        let bounded_to_one = format!("SELECT note FROM orders WHERE customer = {far}");
        let last_real = writer.query().admit_sql(ReadSelector::latest(), "rtdb", &bounded_to_one, node.now(), &cancellation).await.unwrap().cut.basis;
        let head = writer.query().admit(ReadSelector::latest(), node.now(), &cancellation).await.unwrap().cut().basis;
        assert_eq!(head, last_real, "the writer's head across shards is shard 1's last write: nothing idle wrote above it");
        let reads = writer.placed().handle().shard_reads().await.unwrap().expect("this node writes the database across shards");
        reads.mark(rtdb_value::coord::Version(head.position()), None).await.unwrap();

        let follower = Arc::new(Attachment::new(rtdb_database::serving::HostedDatabase::new(
            rtdb_database::DatabaseHandle::follow(std::sync::Arc::new(placed.cell.reader(placed.database_id("rtdb")).await)).await.unwrap(),
            Arc::clone(&placed.cell.memory),
        )));
        let assigned = follower.follower().unwrap();
        let (view, _) = tokio::time::timeout(
            Duration::from_secs(5),
            assigned.query(ReadSelector::at_least(head), node.now(), false, &cancellation),
        ).await.expect("a follower AtLeast the head waits for no idle shard").expect("the follower proves every shard complete through the head");
        assert_eq!(view.cut().basis, head, "the follower answers at the writer's head");
        // Delivery of the head is checked across every shard.
        assigned.placed().check_delivery(head, node.now(), &cancellation).await.unwrap();
        placed.stop().await;
    }).await.unwrap();
}

/// A follower opened from a root taken before the split, the one the database was born on, replays home's log past
/// it: the split's `Place` and `Adopted`, shard 1's frames and the root of roots home publishes after them, every frame
/// witnessed by the keepers. It reads the log multiplexed from the split's first frame on, and folds none of the
/// witnesses there, which the writer of shards does not fold either, so the root of roots names the state it applied
/// (SHARD-v1 §0, §8). It used to refuse that root, or shard 1's frame where it stayed aligned.
#[tokio::test]
async fn a_follower_opened_from_a_pre_split_root_reads_past_the_split() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let placed = Placed::start(local()).await;
        let node = &placed.node;
        let orders = TableRef::new("public", "orders");
        let mut session = node.session("rtdb", placed::principal()).unwrap();
        let declare = TxOp::Sql { sql: "CREATE TABLE orders (_id BIGINT, customer BIGINT, note TEXT) PLACE BY (customer)".into(), args: None };
        let declared = session.state_mut().execute_tx(vec![declare], AutonomousTxOptions::default()).await.unwrap();
        assert!(declared.committed(), "{:?}", declared.error());
        let keyed = placed.head("rtdb").await.snapshot().row_iids(&orders).unwrap();
        let place = |customer: i64| keyed.place(&EntityId::Integer(customer));
        let far = (1..10_000).find(|customer| on_shard_one(place(*customer))).expect("a customer placed on shard 1");
        let near = (1..10_000).find(|customer| matches!(place(*customer), Place::At(_)) && !on_shard_one(place(*customer)))
            .expect("a customer placed at home");
        drop(session);

        placed.split("rtdb", shard_one()).await;
        let mut session = node.session("rtdb", placed::principal()).unwrap();
        for (id, customer, text) in [(1, far, "far"), (2, near, "near")] {
            let written = session.state_mut().execute_tx(vec![insert(id, customer, text)], AutonomousTxOptions::default()).await.unwrap();
            assert!(written.committed(), "{text}: {:?}", written.error());
        }

        let follower = placed.cell.logs().reader(placed.database_id("rtdb")).await
            .expect("a follower replays home's log from before the split through every frame after it");
        assert!(follower.applied_head().await.unwrap().catalog().shard_roots().iter().any(|root| root.shard == rtdb_format::log_record::shard::ShardId(1)),
            "the follower applied the root of roots home published after the split");
        placed.stop().await;
    }).await.unwrap();
}

/// Keeper witnesses are physical facts about home's one multiplexed log (SHARD-v1 §0): home's writer folds them on every
/// frame of it, from every stream, as the single writer does, so home's witness floor keeps advancing after a split. A
/// follower opened from a root taken before the split replays the same frames and folds the same floor, so it applies
/// the root of roots home publishes (it refuses a root whose fold metadata differs) and reaches at least home's floor.
#[tokio::test]
async fn home_s_witness_floor_keeps_advancing_after_a_split() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let placed = Placed::start(local()).await;
        let node = &placed.node;
        let orders = TableRef::new("public", "orders");
        let mut session = node.session("rtdb", placed::principal()).unwrap();
        let declare = TxOp::Sql { sql: "CREATE TABLE orders (_id BIGINT, customer BIGINT, note TEXT) PLACE BY (customer)".into(), args: None };
        let declared = session.state_mut().execute_tx(vec![declare], AutonomousTxOptions::default()).await.unwrap();
        assert!(declared.committed(), "{:?}", declared.error());
        let keyed = placed.head("rtdb").await.snapshot().row_iids(&orders).unwrap();
        let place = |customer: i64| keyed.place(&EntityId::Integer(customer));
        let far = (1..10_000).find(|customer| on_shard_one(place(*customer))).expect("a customer placed on shard 1");
        drop(session);

        placed.split("rtdb", shard_one()).await;
        let split_floor = placed.head("rtdb").await.meta.witnessed_lo();
        let mut session = node.session("rtdb", placed::principal()).unwrap();
        for (id, text) in [(1, "first"), (2, "second"), (3, "third")] {
            let written = session.state_mut().execute_tx(vec![insert(id, far, text)], AutonomousTxOptions::default()).await.unwrap();
            assert!(written.committed(), "{text}: {:?}", written.error());
        }
        let follower = placed.cell.logs().reader(placed.database_id("rtdb")).await
            .expect("a follower replays home's log from before the split through the root of roots");
        let follower_head = follower.applied_head().await.unwrap();
        assert!(follower_head.catalog().shard_roots().iter().any(|root| root.shard == rtdb_format::log_record::shard::ShardId(1)),
            "the follower applied the root of roots home published after the split, which names the witness floor home folded");
        let floor = follower_head.meta.witnessed_lo();
        assert!(floor.is_some_and(|floor| split_floor.is_none_or(|before| floor > before)),
            "the witness floor kept advancing past the split: {split_floor:?} then {floor:?}");
        placed.stop().await;
    }).await.unwrap();
}

/// The places home gives away, in turn, to make `shards` shards: `[0x40, 0x80)` to shard 1, `[0x80, 0xc0)` to shard 2
/// and `[0xc0, ..)` to shard 3, the last shard taking every prefix above its start. Home keeps `[0, 0x40)`.
fn splits(shards: u32) -> Vec<Vec<PlaceRange>> {
    (1..shards).map(|shard| {
        let start = [u8::try_from(shard * 0x40).unwrap(), 0, 0, 0];
        let end = (shard + 1 < shards).then(|| [u8::try_from((shard + 1) * 0x40).unwrap(), 0, 0, 0]);
        vec![PlaceRange::Prefixes { start, end }]
    }).collect()
}

/// The shard owning `place` once home gave away [`splits`]`(shards)`.
fn owner(place: Place, shards: u32) -> u32 {
    match place {
        Place::At([first, ..]) => (u32::from(first) / 0x40).min(shards - 1),
        Place::Home => 0,
    }
}

fn sql(text: &str) -> TxOp { TxOp::Sql { sql: text.into(), args: None } }

/// The code a write that does not commit is answered with.
fn refusal(written: Result<rtdb_tx::transaction_result::TransactionResult>) -> String {
    match written {
        Err(error) => error.code.name.to_owned(),
        Ok(result) => result.error().expect("the write does not commit").code.name.to_owned(),
    }
}

/// At `shards` shards a session write whose rows lie on several shards commits as one cross-shard transaction (SHARD-v1
/// §6), resolved against every shard's part of its read as one read: a multi-row insert, an `INSERT … SELECT` reading
/// and writing every shard, one reading home's rows and writing the last shard's, and an update of every shard's rows.
/// An update moving a row to another shard's place moves it there and back, bounded or not; a write spanning shards
/// whose `ASSERT` fails on a row of another shard aborts on every shard, and one whose `ASSERT` holds commits.
async fn session_dml_spanning_shards(shards: u32) {
    tokio::time::timeout(Duration::from_secs(60), async {
        let placed = Placed::start(local()).await;
        let node = &placed.node;
        let orders = TableRef::new("public", "orders");
        let mut session = node.session("rtdb", placed::principal()).unwrap();
        let declare = sql("CREATE TABLE orders (_id BIGINT, customer BIGINT, note TEXT) PLACE BY (customer)");
        let declared = session.state_mut().execute_tx(vec![declare], AutonomousTxOptions::default()).await.unwrap();
        assert!(declared.committed(), "{:?}", declared.error());

        // A customer placed on each shard, home's first.
        let keyed = placed.head("rtdb").await.snapshot().row_iids(&orders).unwrap();
        let customers: Vec<i64> = (0..shards)
            .map(|shard| (1..10_000).find(|customer| owner(keyed.place(&EntityId::Integer(*customer)), shards) == shard)
                .expect("a customer placed on every shard"))
            .collect();
        let (first, last) = (customers[0], customers[customers.len() - 1]);
        drop(session);

        placed.split_into("rtdb", splits(shards)).await;
        let mut session = node.session("rtdb", placed::principal()).unwrap();
        let options = AutonomousTxOptions::default;

        // One insert writing a row on every shard.
        let values: Vec<String> = customers.iter().enumerate().map(|(index, customer)| format!("({}, {customer}, 'first')", index + 1)).collect();
        let inserted = session.state_mut().execute_tx(vec![sql(&format!("INSERT INTO orders (_id, customer, note) VALUES {}", values.join(", ")))], options()).await.unwrap();
        assert!(inserted.committed(), "{:?}", inserted.error());
        for (index, customer) in customers.iter().enumerate() {
            let bounded = rows(session.query_sql(&format!("SELECT _id FROM orders WHERE customer = {customer}"), vec![]).await.unwrap()).await;
            assert_eq!(bounded, [vec![Value::I64(i64::try_from(index + 1).unwrap())]], "the row of shard {index} lies on it");
        }

        // INSERT … SELECT: it reads every shard's rows and writes a copy of each on its own shard.
        let copied = session.state_mut().execute_tx(vec![sql("INSERT INTO orders (_id, customer, note) SELECT _id + 100, customer, 'copy' FROM orders")], options()).await.unwrap();
        assert!(copied.committed(), "{:?}", copied.error());
        let counted = rows(session.query_sql("SELECT COUNT(*) FROM orders", vec![]).await.unwrap()).await;
        assert_eq!(counted, [vec![Value::I64(i64::from(2 * shards))]]);

        // INSERT … SELECT reading home's rows and writing the last shard's.
        let across = session.state_mut().execute_tx(vec![sql(&format!(
            "INSERT INTO orders (_id, customer, note) SELECT _id + 200, {last}, 'across' FROM orders WHERE customer = {first}"))], options()).await.unwrap();
        assert!(across.committed(), "{:?}", across.error());
        let landed = rows(session.query_sql(&format!("SELECT _id FROM orders WHERE customer = {last} AND note = 'across' ORDER BY _id"), vec![]).await.unwrap()).await;
        assert_eq!(landed, [vec![Value::I64(201)], vec![Value::I64(301)]]);

        // An update of every shard's rows.
        let updated = session.state_mut().execute_tx(vec![sql("UPDATE orders SET note = 'updated' WHERE _id < 100")], options()).await.unwrap();
        assert!(updated.committed(), "{:?}", updated.error());
        let notes = rows(session.query_sql("SELECT note FROM orders WHERE _id < 100 ORDER BY _id", vec![]).await.unwrap()).await;
        assert_eq!(notes, vec![note("updated"); customers.len()]);

        // An update moving home's row to the second shard's place moves it there, and a bounded one moves it back.
        for (moving, to) in [(format!("UPDATE orders SET customer = {} WHERE _id = 1", customers[1]), customers[1]),
            (format!("UPDATE orders SET customer = {first} WHERE customer = {} AND _id = 1", customers[1]), first)]
        {
            let moved = session.state_mut().execute_tx(vec![sql(&moving)], options()).await.unwrap();
            assert!(moved.committed(), "{moving}: {:?}", moved.error());
            let at = rows(session.query_sql("SELECT customer FROM orders WHERE _id = 1", vec![]).await.unwrap()).await;
            assert_eq!(at, [vec![Value::I64(to)]], "{moving}: one row, at its new place");
        }
        let counted = rows(session.query_sql("SELECT COUNT(*) FROM orders", vec![]).await.unwrap()).await;
        assert_eq!(counted, [vec![Value::I64(i64::from(2 * shards) + 2)]], "a move leaves no row behind");

        // A write on home and the last shard whose ASSERT reads the second shard's row: it fails, and nothing lands.
        let spanning = sql(&format!("INSERT INTO orders (_id, customer, note) VALUES (900, {first}, 'asserted'), (901, {last}, 'asserted')"));
        let aborted = session.state_mut().execute_tx(vec![spanning.clone(), sql("ASSERT (SELECT COUNT(*) FROM orders WHERE _id = 2) = 0")], options()).await;
        assert_eq!(refusal(aborted), "rtdb.resolve/assert-failed");
        let none = rows(session.query_sql("SELECT COUNT(*) FROM orders WHERE _id >= 900", vec![]).await.unwrap()).await;
        assert_eq!(none, [vec![Value::I64(0)]], "an aborted write spanning shards lands on none");
        let asserted = session.state_mut().execute_tx(vec![spanning, sql("ASSERT (SELECT COUNT(*) FROM orders WHERE _id = 2) = 1")], options()).await.unwrap();
        assert!(asserted.committed(), "{:?}", asserted.error());
        let both = rows(session.query_sql("SELECT COUNT(*) FROM orders WHERE _id >= 900", vec![]).await.unwrap()).await;
        assert_eq!(both, [vec![Value::I64(2)]]);
        placed.stop().await;
    }).await.unwrap();
}

#[tokio::test]
async fn session_dml_spanning_two_shards_commits_as_one_cross_shard_transaction() {
    session_dml_spanning_shards(2).await;
}

#[tokio::test]
async fn session_dml_spanning_four_shards_commits_as_one_cross_shard_transaction() {
    session_dml_spanning_shards(4).await;
}

use rtdb_session::session::Session;

/// Declares `orders` placed by `customer` and splits its database into `shards` shards (none at one shard), and returns a
/// session opened after the split and a customer placed on each shard, home's first.
async fn placed_orders(placed: &Placed, shards: u32) -> (Session, Vec<i64>) {
    let node = &placed.node;
    let orders = TableRef::new("public", "orders");
    let mut session = node.session("rtdb", placed::principal()).unwrap();
    let declare = sql("CREATE TABLE orders (_id BIGINT, customer BIGINT, note TEXT) PLACE BY (customer)");
    let declared = session.state_mut().execute_tx(vec![declare], AutonomousTxOptions::default()).await.unwrap();
    assert!(declared.committed(), "{:?}", declared.error());
    let keyed = placed.head("rtdb").await.snapshot().row_iids(&orders).unwrap();
    let customers: Vec<i64> = (0..shards)
        .map(|shard| (1..10_000).find(|customer| owner(keyed.place(&EntityId::Integer(*customer)), shards) == shard)
            .expect("a customer placed on every shard"))
        .collect();
    if shards == 1 {
        return (session, customers);
    }
    drop(session);
    placed.split_into("rtdb", splits(shards)).await;
    (node.session("rtdb", placed::principal()).unwrap(), customers)
}

/// The one value of a query's one row.
fn single(rows: Vec<Vec<Value>>) -> Value {
    match rows.as_slice() {
        [row] => row[0].clone(),
        _ => panic!("one row: {rows:?}"),
    }
}

/// At `shards` shards a SQL delete of rows of a table placed by a column (SHARD-v1 §7) deletes each row at the place its
/// locality value keys it at, on the shard owning that place: a delete by `_id` alone, one bounded by the locality
/// column, an insert and a delete of one row in one write, and a delete of every row spanning every shard. Before, the
/// writer refused it `rtdb.place/locality` at one shard too.
async fn sql_delete_of_placed_rows(shards: u32) {
    tokio::time::timeout(Duration::from_secs(60), async {
        let placed = Placed::start(local()).await;
        let (mut session, customers) = placed_orders(&placed, shards).await;
        let options = AutonomousTxOptions::default;
        let values: Vec<String> = customers.iter().enumerate()
            .flat_map(|(index, customer)| [format!("({}, {customer}, 'one')", index + 1), format!("({}, {customer}, 'two')", index + 101)])
            .collect();
        let inserted = session.state_mut().execute_tx(vec![sql(&format!("INSERT INTO orders (_id, customer, note) VALUES {}", values.join(", ")))], options()).await.unwrap();
        assert!(inserted.committed(), "{:?}", inserted.error());

        let last = i64::try_from(customers.len()).unwrap();
        let by_id = session.state_mut().execute_tx(vec![sql(&format!("DELETE FROM orders WHERE _id = {last}"))], options()).await.unwrap();
        assert!(by_id.committed(), "{:?}", by_id.error());
        let bounded = session.state_mut().execute_tx(vec![sql(&format!("DELETE FROM orders WHERE customer = {} AND _id = 101", customers[0]))], options()).await.unwrap();
        assert!(bounded.committed(), "{:?}", bounded.error());
        let gone = single(rows(session.query_sql(&format!("SELECT COUNT(*) FROM orders WHERE _id IN ({last}, 101)"), vec![]).await.unwrap()).await);
        assert_eq!(gone, Value::I64(0), "each deleted row is gone from its place");
        let counted = single(rows(session.query_sql("SELECT COUNT(*) FROM orders", vec![]).await.unwrap()).await);
        assert_eq!(counted, Value::I64(2 * last - 2), "every other row stays");

        let customer = customers[customers.len() - 1];
        let inserted_and_deleted = session.state_mut().execute_tx(vec![
            sql(&format!("INSERT INTO orders (_id, customer, note) VALUES (500, {customer}, 'brief')")),
            sql("DELETE FROM orders WHERE _id = 500"),
        ], options()).await.unwrap();
        assert!(inserted_and_deleted.committed(), "{:?}", inserted_and_deleted.error());
        let brief = single(rows(session.query_sql("SELECT COUNT(*) FROM orders WHERE _id = 500", vec![]).await.unwrap()).await);
        assert_eq!(brief, Value::I64(0), "a row put and deleted in one write is not live");

        let every = session.state_mut().execute_tx(vec![sql("DELETE FROM orders")], options()).await.unwrap();
        assert!(every.committed(), "{:?}", every.error());
        let none = single(rows(session.query_sql("SELECT COUNT(*) FROM orders", vec![]).await.unwrap()).await);
        assert_eq!(none, Value::I64(0), "a delete of every row deletes it on every shard");
        drop(session);
        placed.stop().await;
    }).await.unwrap();
}

/// Whether a write committed.
fn landed(written: &Result<rtdb_tx::transaction_result::TransactionResult>) -> bool {
    matches!(written, Ok(result) if result.committed())
}

/// The `customer` and `note` of every row with `_id` `id`.
async fn row_of(session: &mut Session, id: i64) -> Vec<Vec<Value>> {
    rows(session.query_sql(&format!("SELECT customer, note FROM orders WHERE _id = {id}"), vec![]).await.unwrap()).await
}

/// At `shards` shards an update moving rows of a table placed by a column to places on other shards commits as one
/// cross-shard transaction (SHARD-v1 §6, §7): it deletes each row at its old place and puts it at its new one, so one
/// row with its `_id` stays, at its new place; one moving rows from every shard to home's place does the same. A move
/// whose `ASSERT` fails aborts on every shard and leaves the row where it was. A move racing an update of the same row
/// from another session leaves one row: at its new place where the move committed, with the other's note where that
/// committed, and both where both did, in either order. The move is a delete plus an insert: the spec is silent on a
/// row's identity across places, and its iid changes with its place.
async fn cross_shard_moves(shards: u32) {
    tokio::time::timeout(Duration::from_secs(120), async {
        let placed = Placed::start(local()).await;
        let (mut session, customers) = placed_orders(&placed, shards).await;
        let options = AutonomousTxOptions::default;
        let (first, last) = (customers[0], customers[customers.len() - 1]);
        let inserted = session.state_mut().execute_tx(vec![sql(&format!(
            "INSERT INTO orders (_id, customer, note) VALUES (1, {first}, 'one'), (2, {last}, 'two')"))], options()).await.unwrap();
        assert!(inserted.committed(), "{:?}", inserted.error());

        // A move from home's place to the last shard's.
        let moved = session.state_mut().execute_tx(vec![sql(&format!("UPDATE orders SET customer = {last} WHERE _id = 1"))], options()).await.unwrap();
        assert!(moved.committed(), "{:?}", moved.error());
        assert_eq!(row_of(&mut session, 1).await, [vec![Value::I64(last), Value::Utf8("one".into())]]);
        let left = single(rows(session.query_sql(&format!("SELECT COUNT(*) FROM orders WHERE customer = {first}"), vec![]).await.unwrap()).await);
        assert_eq!(left, Value::I64(0), "no row stays live at its old place");

        // A move whose ASSERT fails lands on no shard.
        let aborted = session.state_mut().execute_tx(vec![
            sql(&format!("UPDATE orders SET customer = {first} WHERE _id = 1")),
            sql("ASSERT (SELECT COUNT(*) FROM orders WHERE _id = 2) = 0"),
        ], options()).await;
        assert_eq!(refusal(aborted), "rtdb.resolve/assert-failed");
        assert_eq!(row_of(&mut session, 1).await, [vec![Value::I64(last), Value::Utf8("one".into())]], "an aborted move moves nothing");

        // A move of every row, from every shard, to home's place.
        let gathered = session.state_mut().execute_tx(vec![sql(&format!("UPDATE orders SET customer = {first}"))], options()).await.unwrap();
        assert!(gathered.committed(), "{:?}", gathered.error());
        let at_home = rows(session.query_sql("SELECT _id, customer FROM orders ORDER BY _id", vec![]).await.unwrap()).await;
        assert_eq!(at_home, [vec![Value::I64(1), Value::I64(first)], vec![Value::I64(2), Value::I64(first)]]);

        // A move racing an update of the same row from another session.
        let mut other = placed.node.session("rtdb", placed::principal()).unwrap();
        let (mut at, mut noted) = (first, "one".to_owned());
        for (round, to) in [last, first, last].into_iter().enumerate() {
            let note = format!("raced {round}");
            let moving = sql(&format!("UPDATE orders SET customer = {to} WHERE _id = 1"));
            let noting = sql(&format!("UPDATE orders SET note = '{note}' WHERE _id = 1"));
            let (moved, renoted) = tokio::join!(
                session.state_mut().execute_tx(vec![moving], options()),
                other.state_mut().execute_tx(vec![noting], options()),
            );
            if landed(&moved) {
                at = to;
            }
            if landed(&renoted) {
                noted = note;
            }
            assert_eq!(row_of(&mut session, 1).await, [vec![Value::I64(at), Value::Utf8(noted.clone().into())]],
                "round {round}: one row, as the writes that committed left it ({moved:?}, {renoted:?})");
        }
        let counted = single(rows(session.query_sql("SELECT COUNT(*) FROM orders", vec![]).await.unwrap()).await);
        assert_eq!(counted, Value::I64(2), "no move leaves a row behind");
        drop((session, other));
        placed.stop().await;
    }).await.unwrap();
}

#[tokio::test]
async fn an_update_moving_rows_across_two_shards_commits_as_one_cross_shard_transaction() {
    cross_shard_moves(2).await;
}

#[tokio::test]
async fn an_update_moving_rows_across_four_shards_commits_as_one_cross_shard_transaction() {
    cross_shard_moves(4).await;
}

/// Customers at `count` distinct places of the shard `shard` of `shards`, by `orders`' keys in `placed`'s head.
async fn customers_on(placed: &Placed, shard: u32, shards: u32, count: usize) -> Vec<i64> {
    let keyed = placed.head("rtdb").await.snapshot().row_iids(&TableRef::new("public", "orders")).unwrap();
    let mut places = BTreeSet::new();
    (1..10_000).filter(|customer| {
        let place = keyed.place(&EntityId::Integer(*customer));
        owner(place, shards) == shard && places.insert(place)
    }).take(count).collect()
}

/// At `shards` shards an update assigning a placed row a locality value whose place lies on the shard it already lies
/// on moves the row there: it leaves one row, at its new place, and none at its old one, whether the update is bounded
/// by the locality column or not. Before, the update put the row at its new place and left it live at its old one, at
/// one shard too.
async fn update_moving_a_row_within_one_shard(shards: u32) {
    tokio::time::timeout(Duration::from_secs(60), async {
        let placed = Placed::start(local()).await;
        let (mut session, _) = placed_orders(&placed, shards).await;
        let options = AutonomousTxOptions::default;
        let within = customers_on(&placed, 0, shards, 3).await;
        let inserted = session.state_mut().execute_tx(vec![sql(&format!("INSERT INTO orders (_id, customer, note) VALUES (1, {}, 'moving')", within[0]))], options()).await.unwrap();
        assert!(inserted.committed(), "{:?}", inserted.error());

        for (moving, to) in [
            (format!("UPDATE orders SET customer = {} WHERE _id = 1", within[1]), within[1]),
            (format!("UPDATE orders SET customer = {} WHERE customer = {} AND _id = 1", within[2], within[1]), within[2]),
        ] {
            let moved = session.state_mut().execute_tx(vec![sql(&moving)], options()).await.unwrap();
            assert!(moved.committed(), "{moving}: {:?}", moved.error());
            let rows_of_one = rows(session.query_sql("SELECT customer, note FROM orders WHERE _id = 1", vec![]).await.unwrap()).await;
            assert_eq!(rows_of_one, [vec![Value::I64(to), Value::Utf8("moving".into())]], "{moving}: one row, at its new place");
        }
        for left in &within[..2] {
            let old = single(rows(session.query_sql(&format!("SELECT COUNT(*) FROM orders WHERE customer = {left}"), vec![]).await.unwrap()).await);
            assert_eq!(old, Value::I64(0), "no row stays live at the place {left} keys");
        }
        let counted = single(rows(session.query_sql("SELECT COUNT(*) FROM orders", vec![]).await.unwrap()).await);
        assert_eq!(counted, Value::I64(1));
        drop(session);
        placed.stop().await;
    }).await.unwrap();
}

#[tokio::test]
async fn an_update_moving_a_row_at_one_shard_leaves_no_row_at_its_old_place() {
    update_moving_a_row_within_one_shard(1).await;
}

#[tokio::test]
async fn an_update_moving_a_row_within_one_of_two_shards_leaves_no_row_at_its_old_place() {
    update_moving_a_row_within_one_shard(2).await;
}

#[tokio::test]
async fn a_sql_delete_of_a_placed_row_at_one_shard_deletes_it_at_its_place() {
    sql_delete_of_placed_rows(1).await;
}

#[tokio::test]
async fn a_sql_delete_of_placed_rows_at_two_shards_deletes_each_on_its_shard() {
    sql_delete_of_placed_rows(2).await;
}

#[tokio::test]
async fn a_sql_delete_of_placed_rows_at_four_shards_deletes_each_on_its_shard() {
    sql_delete_of_placed_rows(4).await;
}

#[tokio::test]
async fn placed_sql_index_reads_merge_and_score_both_owners() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let placed = Placed::start(local()).await;
        let (mut session, customers) = placed_orders(&placed, 2).await;
        let index = session.state_mut().execute_tx(vec![
            sql("CREATE SEARCH INDEX orders_note ON orders (note)"),
            sql("CREATE INDEX orders_note_order ON orders (note, _id)"),
        ], AutonomousTxOptions::default()).await.unwrap();
        assert!(index.committed(), "{:?}", index.error());
        for (id, customer, text) in [(1, customers[0], "fox hunt"), (2, customers[1], "fox den"), (3, customers[1], "owl")] {
            let written = session.state_mut().execute_tx(vec![insert(id, customer, text)], AutonomousTxOptions::default()).await.unwrap();
            assert!(written.committed(), "{text}: {:?}", written.error());
        }
        let ordered = "SELECT _id FROM orders ORDER BY note, _id LIMIT 2";
        assert_eq!(rows(session.query_sql(ordered, vec![]).await.unwrap()).await, [
            vec![Value::I64(2)], vec![Value::I64(1)],
        ]);
        let exact = "SELECT _id, SEARCH_SCORE(note, 'fox*') AS score FROM orders
                     WHERE MATCH(note, 'fox*') ORDER BY score DESC, _id LIMIT 2";
        let cursor = session.query_sql(exact, vec![]).await.unwrap();
        assert_eq!(cursor.text_statistics_footprint(), Some(rtdb_query::TextStatisticsFootprint {
            exact_statistics: true, text_statistics_partition_limit: false,
        }));
        let scored = rows(cursor).await;
        let idf = (1.0_f64 + 1.5 / 2.5).ln();
        let expected = idf * 2.2 / (1.0 + 1.2 * (0.25 + 0.75 * 2.0 / (5.0 / 3.0)));
        assert_eq!(scored.len(), 2);
        for (id, row) in (1..=2).zip(&scored) {
            assert!(matches!(row.as_slice(), [Value::I64(actual), Value::F64(score)]
                if *actual == id && (*score - expected).abs() < 1e-12), "{row:?}");
        }
        let literal = "SELECT _id FROM orders ORDER BY SEARCH_SCORE(note, 'fox') DESC, _id LIMIT 2";
        assert_eq!(rows(session.query_sql(literal, vec![]).await.unwrap()).await, [
            vec![Value::I64(1)], vec![Value::I64(2)],
        ]);
        let old = session.query_sql("SELECT _system_from FROM orders WHERE _id = 3", vec![]).await.unwrap();
        let old = single(rows(old).await);
        assert!(session.state_mut().execute_tx(vec![insert(4, customers[0], "fox fox fox")],
            AutonomousTxOptions::default()).await.unwrap().committed());
        let history = "SELECT _id, SEARCH_SCORE(note, 'fox') AS score FROM orders FOR SYSTEM_TIME AS OF ?
                       WHERE MATCH(note, 'fox') ORDER BY score DESC, _id LIMIT 2";
        assert_eq!(rows(session.query_sql(history, vec![old]).await.unwrap()).await, scored);
        placed.stop().await;
    }).await.unwrap();
}

#[tokio::test]
async fn a_session_transaction_scan_of_a_placed_table_reads_every_owner_under_its_pins() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let placed = Placed::start(local()).await;
        let (mut session, customers) = placed_orders(&placed, 2).await;
        let index = session.state_mut().execute_tx(vec![sql("CREATE SEARCH INDEX orders_note ON orders (note)")], AutonomousTxOptions::default()).await.unwrap();
        assert!(index.committed(), "{:?}", index.error());
        for (id, customer, text) in [(1, customers[0], "fox den"), (2, customers[1], "fox hunt")] {
            let written = session.state_mut().execute_tx(vec![insert(id, customer, text)], AutonomousTxOptions::default()).await.unwrap();
            assert!(written.committed(), "{text}: {:?}", written.error());
        }
        let asserted = session.state_mut().execute_tx(
            vec![insert(3, customers[0], "fox trail"),
                 sql("ASSERT (SELECT COUNT(*) FROM orders WHERE SEARCH_SCORE(note, 'fox') > 0) = 3")],
            AutonomousTxOptions::default(),
        ).await.unwrap();
        assert!(asserted.committed(), "a scan in the transaction reads both owners pinned: {:?}", asserted.error());
        placed.stop().await;
    }).await.unwrap();
}

async fn open_ranked_sql(read: HeldRead, files: &DatabaseFiles, placed: &Placed, sql: &str) -> Result<QueryCursor> {
    let memory = &placed.cell.memory;
    let cut = read.cut();
    let snapshot = rtdb_session::admitted_snapshot(read, files)?;
    let catalog = CatalogSnapshot::new("rtdb", [("rtdb".to_owned(), snapshot)].into())?;
    let prepared = rtdb_sql::prepare_in(sql, &catalog, &Default::default(), memory)?;
    let host = rtdb_query::QueryHost { side_indexes: local().side_indexes, ..rtdb_query::QueryHost::detached() };
    let cancellation = CancellationToken::new();
    let context = QueryContext::hosted(catalog, host, rtdb_query::Observation::unobserved(),
        rtdb_query::ReadSettings::at(cut.system_time, "UTC"), Arc::clone(memory), QueryOptions::default(),
        &cancellation, &cancellation)?;
    PreparedQuery::from_prepared(prepared, memory)?.execute(context, Vec::new()).await
}

#[tokio::test]
async fn a_follower_scan_of_a_placed_table_succeeds_under_a_read_lease_and_refuses_without_one() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let placed = Placed::start(local()).await;
        let node = &placed.node;
        let (mut session, customers) = placed_orders(&placed, 2).await;
        let index = session.state_mut().execute_tx(vec![sql("CREATE SEARCH INDEX orders_note ON orders (note)")], AutonomousTxOptions::default()).await.unwrap();
        assert!(index.committed(), "{:?}", index.error());
        for (id, customer, text) in [(1, customers[0], "fox den"), (2, customers[1], "fox hunt")] {
            let written = session.state_mut().execute_tx(vec![insert(id, customer, text)], AutonomousTxOptions::default()).await.unwrap();
            assert!(written.committed(), "{text}: {:?}", written.error());
        }
        let writer = placed.serving("rtdb");
        let cancellation = CancellationToken::new();
        let fresh = writer.query().admit(ReadSelector::latest(), node.now(), &cancellation).await.unwrap().cut().basis;
        let reads = writer.placed().handle().shard_reads().await.unwrap().expect("this node writes the database across shards");
        reads.mark(rtdb_value::coord::Version(fresh.position()), None).await.unwrap();
        let home = reads.readers[&rtdb_format::log_record::shard::ShardId::HOME].port();
        let text = "SELECT COUNT(*) FROM orders WHERE SEARCH_SCORE(note, 'fox') > 0";
        for leased in [true, false] {
            let handle = rtdb_database::DatabaseHandle::follow(std::sync::Arc::new(placed.cell.reader(placed.database_id("rtdb")).await)).await.unwrap();
            let handle = if leased { handle.with_home_port(Arc::clone(&home)) } else { handle };
            let follower = Arc::new(Attachment::new(rtdb_database::serving::HostedDatabase::new(handle, Arc::clone(&placed.cell.memory))));
            let assigned = follower.follower().unwrap();
            let read = assigned.query_sql(ReadSelector::at_least(fresh), "rtdb", text, node.now(), &cancellation).await.unwrap();
            let answered = open_ranked_sql(read, &follower.placed().handle().files(), &placed, text).await;
            if leased {
                assert_eq!(rows(answered.unwrap()).await, [vec![Value::I64(2)]]);
            } else {
                assert_eq!(answered.err().expect("no lease at home, no pin").code.name, "rtdb.shard/pin-missing");
            }
        }
        placed.stop().await;
    }).await.unwrap();
}

/// A read follower's port to home, as a follower process hands it: the stub dials the reads' own port in process.
struct InProcessHome(Arc<dyn rtdb_shard::ShardPort>);

impl rtdb_cell::pool_reads::FollowerHome for InProcessHome {
    fn port_of(&self, _: rtdb_value::coord::DatabaseId) -> Arc<dyn rtdb_shard::ShardPort> { Arc::clone(&self.0) }
}

#[tokio::test]
async fn a_follower_of_a_sharded_database_holds_a_lease_at_home_and_its_placed_scan_succeeds() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let placed = Placed::start(local()).await;
        let node = &placed.node;
        let (mut session, customers) = placed_orders(&placed, 2).await;
        let index = session.state_mut().execute_tx(vec![sql("CREATE SEARCH INDEX orders_note ON orders (note)")], AutonomousTxOptions::default()).await.unwrap();
        assert!(index.committed(), "{:?}", index.error());
        for (id, customer, text) in [(1, customers[0], "fox den"), (2, customers[1], "fox hunt")] {
            let written = session.state_mut().execute_tx(vec![insert(id, customer, text)], AutonomousTxOptions::default()).await.unwrap();
            assert!(written.committed(), "{text}: {:?}", written.error());
        }
        let writer = placed.serving("rtdb");
        let cancellation = CancellationToken::new();
        let fresh = writer.query().admit(ReadSelector::latest(), node.now(), &cancellation).await.unwrap().cut().basis;
        let reads = writer.placed().handle().shard_reads().await.unwrap().expect("this node writes the database across shards");
        reads.mark(rtdb_value::coord::Version(fresh.position()), None).await.unwrap();
        let home: Arc<dyn rtdb_cell::pool_reads::FollowerHome> = Arc::new(InProcessHome(reads.readers[&rtdb_format::log_record::shard::ShardId::HOME].port()));
        let id = placed.database_id("rtdb");
        let handle = rtdb_database::DatabaseHandle::follow(Arc::new(placed.cell.reader(id).await)).await.unwrap();
        let handle = rtdb_cell::pool_reads::attach_home_port(handle, rtdb_value::coord::DatabaseId::from(id), Some(&home)).await.unwrap();
        assert!(handle.home_port().is_some(), "a database with placed shards gives its follower the port to home");
        let follower = Arc::new(Attachment::new(rtdb_database::serving::HostedDatabase::new(handle, Arc::clone(&placed.cell.memory))));
        let text = "SELECT COUNT(*) FROM orders WHERE SEARCH_SCORE(note, 'fox') > 0";
        let read = follower.follower().unwrap().query_sql(ReadSelector::at_least(fresh), "rtdb", text, node.now(), &cancellation).await.unwrap();
        let cursor = open_ranked_sql(read, &follower.placed().handle().files(), &placed, text).await.unwrap();
        assert_eq!(rows(cursor).await, [vec![Value::I64(2)]]);
        placed.stop().await;
    }).await.unwrap();
}

/// SHARD-v2 ix-interface 2 (unrun, guessed fixture): a follower handle opened at N = 1 holds no port to home, and gains one once its
/// database is split, without being reopened, exactly once however many reads race to attach it.
#[tokio::test]
async fn a_follower_handle_opened_at_one_shard_gains_its_port_after_a_split_exactly_once() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let placed = Placed::start(local()).await;
        let node = &placed.node;
        let mut session = node.session("rtdb", placed::principal()).unwrap();
        let declare = TxOp::Sql { sql: "CREATE TABLE orders (_id BIGINT, customer BIGINT, note TEXT) PLACE BY (customer)".into(), args: None };
        let declared = session.state_mut().execute_tx(vec![declare], AutonomousTxOptions::default()).await.unwrap();
        assert!(declared.committed(), "{:?}", declared.error());
        drop(session);

        let id = placed.database_id("rtdb");
        let db_id = rtdb_value::coord::DatabaseId::from(id);
        let none: Arc<dyn rtdb_cell::pool_reads::FollowerHome> = Arc::new(NoPort);
        struct InstalledPorts {
            port: std::sync::OnceLock<Arc<dyn rtdb_shard::ShardPort>>,
            lookups: std::sync::atomic::AtomicUsize,
        }

        impl rtdb_shard::OwnerFeedPorts for InstalledPorts {
            fn port_of(&self, _: rtdb_value::coord::DatabaseId) -> Arc<dyn rtdb_shard::ShardPort> {
                self.lookups.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                self.port.get().expect("Home is installed by the split").clone()
            }
        }

        let ports = Arc::new(InstalledPorts { port: Default::default(), lookups: Default::default() });
        let opener = placed.cell.storage().reattached(|pool_ports| {
            pool_ports.database_runtimes = rtdb_writer::runtime::DatabaseRuntimes::with_placed(Arc::new(
                rtdb_shard::ShardRuntimeFactory::with_owner_feeds(ports.clone()),
            ));
        });
        let log = placed.cell.logs().observer(id).pool();
        let registers = rtdb_store::register::RegisterStore::in_memory();
        let pool_reads = rtdb_cell::pool_reads::PoolReads::new(rtdb_cell::pool_reads::PoolReadsParts {
            cell: rtdb_store::register::Cell::new(log.scope.cell.as_str()),
            pool: rtdb_store::register::Pool::new(log.scope.pool.to_string()),
            registers: rtdb_cell::registers::Registers::new(registers.space().clone()),
            log,
            opener,
            max_followed: 2,
            unprovisioned_access: rtdb_database::serving::UnprovisionedAccess::Deny,
            home: Some(none.clone()),
        });
        let rtdb_database::ReadConsistency::Bounded(read) = rtdb_database::ReadConsistency::of(None, Some(0), None)
            else { unreachable!() };
        let handle = pool_reads.reader(db_id, &read).await.unwrap();
        let base = handle.follower_runtime().unwrap().unwrap();
        assert!(base.read.owner_feed().is_none());
        assert!(base.read.followed_owners().await.unwrap().is_none());
        assert_eq!(ports.lookups.load(std::sync::atomic::Ordering::Relaxed), 0);
        assert!(!rtdb_cell::pool_reads::ensure_home_port(&handle, db_id, Some(&none)), "N = 1: nothing is placed, and no port is asked");
        assert!(handle.home_port().is_none());

        placed.split("rtdb", shard_one()).await;
        handle.follower_progress().await.unwrap();
        let installed = handle.follower_runtime().unwrap().unwrap();
        assert!(base.generation != installed.generation);
        let same_generation = handle.follower_runtime().unwrap().unwrap();
        assert!(installed.generation == same_generation.generation);
        let Err(stale) = base.read.applied_head().await else { panic!("the previous generation still serves") };
        assert!(stale.is(&rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::GenerationEnded)));
        let owners = installed.read.followed_owners().await.unwrap().unwrap();
        assert_eq!(owners.heads.iter().map(|(owner, ..)| owner.0).collect::<Vec<_>>(), vec![0, 1]);
        assert!(owners.epoch.0 > 0);
        let opened = handle.follower_shard_heads().await.unwrap();
        assert_eq!(opened.iter().map(|part| part.shard.0).collect::<Vec<_>>(), vec![0, 1]);
        let reads = placed.serving("rtdb").placed().handle().shard_reads().await.unwrap().expect("the split database writes across shards");
        let port = reads.readers[&rtdb_format::log_record::shard::ShardId::HOME].port();
        assert!(ports.port.set(port.clone()).is_ok());
        let feed = installed.read.owner_feed().unwrap();
        let lease = feed.register().await.unwrap();
        let second_lease = feed.register().await.unwrap();
        assert_eq!(ports.lookups.load(std::sync::atomic::Ordering::Relaxed), 1);
        drop((lease, second_lease));
        let home: Arc<dyn rtdb_cell::pool_reads::FollowerHome> = Arc::new(InProcessHome(port));
        let attached = futures::future::join_all((0..8).map(|_| {
            let (handle, home) = (Arc::clone(&handle), Arc::clone(&home));
            tokio::spawn(async move { rtdb_cell::pool_reads::ensure_home_port(&handle, db_id, Some(&home)) })
        })).await;
        assert_eq!(attached.into_iter().filter(|won| *won.as_ref().unwrap()).count(), 1, "the split attaches one port, however many reads race");
        assert!(handle.home_port().is_some(), "the handle opened before the split gained its port without being reopened");
        placed.stop().await;
    }).await.unwrap();
}

/// The home of a database that placed no shard: no read of N = 1 asks it for a port.
struct NoPort;

impl rtdb_cell::pool_reads::FollowerHome for NoPort {
    fn port_of(&self, _: rtdb_value::coord::DatabaseId) -> Arc<dyn rtdb_shard::ShardPort> { panic!("no port is asked at N = 1") }
}

/// A claim made stale on a peer shard between a session's read and its decision, at the session level (SHARD-v1 §6.2, owed by
/// xshard3; GUESSED: two sessions racing write-skew transactions, which no claim check can order, each read the other's row
/// on another shard and write its own): one writes the row of home's place and asserts the row of the last shard's place is
/// not `on`, the other the reverse. The read of each is claimed at the version it read; the decision of the later one finds
/// the earlier one's write on the other shard above that basis, so its claim fails and its retry reads the row `on` and
/// aborts. Under every interleaving at most one of the two commits, and the rows `on` are exactly the writes that committed.
async fn write_skew_is_refused_across_shards(shards: u32) {
    tokio::time::timeout(Duration::from_secs(120), async {
        let placed = Placed::start(local()).await;
        let (mut one, customers) = placed_orders(&placed, shards).await;
        let mut other = placed.node.session("rtdb", placed::principal()).unwrap();
        let options = AutonomousTxOptions::default;
        let (first, last) = (customers[0], customers[customers.len() - 1]);
        let inserted = one.state_mut().execute_tx(vec![sql(&format!(
            "INSERT INTO orders (_id, customer, note) VALUES (1, {first}, 'off'), (2, {last}, 'off')"))], options()).await.unwrap();
        assert!(inserted.committed(), "{:?}", inserted.error());

        let mut commits = 0;
        for round in 0..8 {
            let (claiming_one, claiming_other) = tokio::join!(
                one.state_mut().execute_tx(vec![
                    sql("UPDATE orders SET note = 'on' WHERE _id = 1"),
                    sql("ASSERT (SELECT COUNT(*) FROM orders WHERE _id = 2 AND note = 'on') = 0"),
                ], options()),
                other.state_mut().execute_tx(vec![
                    sql("UPDATE orders SET note = 'on' WHERE _id = 2"),
                    sql("ASSERT (SELECT COUNT(*) FROM orders WHERE _id = 1 AND note = 'on') = 0"),
                ], options()),
            );
            let landed_now = i64::from(landed(&claiming_one)) + i64::from(landed(&claiming_other));
            let on = single(rows(one.query_sql("SELECT COUNT(*) FROM orders WHERE note = 'on'", vec![]).await.unwrap()).await);
            assert!(landed_now <= 1, "round {round}: both writes committed over each other's stale claim ({claiming_one:?}, {claiming_other:?})");
            assert_eq!(on, Value::I64(landed_now), "round {round}: the rows on are the writes that committed");
            commits += landed_now;
            let reset = one.state_mut().execute_tx(vec![sql("UPDATE orders SET note = 'off'")], options()).await.unwrap();
            assert!(reset.committed(), "round {round}: {:?}", reset.error());
        }
        assert!(commits > 0, "a write that loses the race is retried and the other still commits");
        drop((one, other));
        placed.stop().await;
    }).await.unwrap();
}

#[tokio::test]
async fn a_claim_made_stale_on_a_peer_shard_refuses_the_session_write_at_two_shards() {
    write_skew_is_refused_across_shards(2).await;
}

#[tokio::test]
async fn a_claim_made_stale_on_a_peer_shard_refuses_the_session_write_at_four_shards() {
    write_skew_is_refused_across_shards(4).await;
}
