//! A database written across two shards, read end to end through a placed session (SHARD-v1 §3, §4).

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rtdb_columnar::read_value;
use rtdb_format::log_record::shard::PlaceRange;
use rtdb_log::selection::At;
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_plan::{CatalogUser, CatalogUsers};
use rtdb_query::{CatalogSnapshot, PreparedQuery, QueryContext, QueryCursor, QueryOptions};
use rtdb_session::connection::AutonomousTxOptions;
use rtdb_session::cut::{QuerySource, Reads};
use rtdb_session::feeds::{ChangeImages, ChangeKind, ChangeOrder, Changes};
use rtdb_auth::{DatabaseAccess, SessionIdentity};
use rtdb_session::node_runtime::NodeServices;
use rtdb_session::serving::Attachment;
use rtdb_session::{QueryFiles, QueryView};
use rtdb_tx::TxOp;
use rtdb_tx::transaction_api::TransactionAuthorization;
use rtdb_value::{error::Result, id::{EntityId, Place, TableRef}, timestamp::Timestamp, value::Value};
use tokio_util::sync::CancellationToken;

#[path = "support/placed.rs"]
mod placed;
use placed::Placed;

struct Authority;
impl TransactionAuthorization for Authority { fn check_role_membership(&self, _: &str, _: Option<&str>) -> Result<()> { Ok(()) } }
#[async_trait]
impl SessionIdentity for Authority {
    fn user(&self) -> Option<&str> { Some("xtdb") }
    async fn revalidate(&self, _: Timestamp) -> Result<()> { Ok(()) }
    fn authorize_database(&self, _: &str, _: DatabaseAccess) -> Result<()> { Ok(()) }
}
struct CatalogFixtures;
impl CatalogUsers for CatalogFixtures {
    fn users(&self) -> Result<CatalogRows<CatalogUser>> { Ok(CatalogRows::new(Vec::new(), Arc::new(()))) }
    fn is_superuser(&self, _: &str) -> bool { false }
}
impl CatalogMetrics for CatalogFixtures { fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> { Ok(CatalogRows::new(Vec::new(), Arc::new(()))) } }
fn local() -> NodeServices {
    rtdb_host::node_assembly::local_services(Arc::new(Authority), Arc::new(CatalogFixtures), Arc::new(CatalogFixtures), &rtdb_metrics::ProcessClock)
}

async fn rows(mut cursor: QueryCursor) -> Vec<Vec<Value>> {
    let mut rows = Vec::new();
    while let Some(batch) = cursor.next_batch().await.unwrap() {
        let schema = batch.batch().schema();
        for row in 0..batch.batch().num_rows() {
            rows.push(schema.fields().iter().enumerate().map(|(column, field)| read_value(field, batch.batch().column(column).as_ref(), row).unwrap()).collect());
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

/// The notes `view` reads, in `_id` order, through the engine's snapshot of every shard's part.
async fn view_notes(view: QueryView, files: &QueryFiles, placed: &Placed) -> Vec<Vec<Value>> {
    let memory = Arc::clone(&placed.cell.memory);
    let snapshot = files.snapshot(view.snapshot);
    let catalog = CatalogSnapshot::new("xtdb", [("xtdb".to_owned(), snapshot)].into(), false).unwrap();
    let prepared = rtdb_sql::prepare_in("SELECT note FROM orders ORDER BY _id", &catalog, &Default::default(), &memory).unwrap();
    let context = QueryContext::new(catalog, Arc::clone(&memory), view.cut.system_time, "UTC", QueryOptions::default(), &CancellationToken::new())
        .unwrap();
    rows(PreparedQuery::from_prepared(prepared, &memory).unwrap().execute(context, Vec::new()).await.unwrap()).await
}

/// At N = 2 a session writes each placed row on the shard owning its place and refuses a write spanning both; a
/// bounded query reads one shard, an unbounded one both, once each; the change feed merges both shards' streams;
/// and a follower folds both shards from home's log and reads where both are complete.
#[tokio::test]
async fn a_full_query_at_two_shards_through_the_session() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let placed = Placed::start(local()).await;
        let node = &placed.node;
        let orders = TableRef::new("public", "orders");
        let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
        let declare = TxOp::Sql { sql: "CREATE TABLE orders (_id BIGINT, customer BIGINT, note TEXT) PLACE BY (customer)".into(), args: None };
        let declared = session.state_mut().execute_tx(vec![declare], AutonomousTxOptions::default()).await.unwrap();
        assert!(declared.committed(), "{:?}", declared.error());

        // A customer whose place shard 1 takes, and one home keeps.
        let keyed = placed.head("xtdb").await.snapshot.row_iids(&orders).unwrap();
        let place = |customer: i64| keyed.place(&EntityId::Integer(customer));
        let far = (1..10_000).find(|customer| on_shard_one(place(*customer))).expect("a customer placed on shard 1");
        let near = (1..10_000).find(|customer| matches!(place(*customer), Place::At(_)) && !on_shard_one(place(*customer)))
            .expect("a customer placed at home");
        drop(session);

        placed.split("xtdb", shard_one()).await;
        let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
        for (id, customer, text) in [(1, far, "far"), (2, near, "near"), (3, far, "far again")] {
            let written = session.state_mut().execute_tx(vec![insert(id, customer, text)], AutonomousTxOptions::default()).await.unwrap();
            assert!(written.committed(), "{text}: {:?}", written.error());
        }
        let spanning = session.state_mut().execute_tx(vec![insert(4, far, "both"), insert(5, near, "both")], AutonomousTxOptions::default()).await;
        let code = match spanning {
            Err(error) => error.code,
            Ok(result) => result.error().expect("a write spanning shards does not commit").code.clone(),
        };
        assert_eq!(code, "rtdb.shard/cross-shard");

        // Bounded: one shard's part answers. Unbounded: every shard's, each row once.
        let bounded = rows(session.query_sql(&format!("SELECT note FROM orders WHERE customer = {far} ORDER BY _id"), vec![]).await.unwrap()).await;
        assert_eq!(bounded, [note("far"), note("far again")]);
        let unbounded = rows(session.query_sql("SELECT note FROM orders ORDER BY _id", vec![]).await.unwrap()).await;
        assert_eq!(unbounded, [note("far"), note("near"), note("far again")]);
        let counted = rows(session.query_sql("SELECT COUNT(*) FROM orders", vec![]).await.unwrap()).await;
        assert_eq!(counted, [vec![Value::I64(3)]], "a split leaves no row read twice");

        // The change feed merges both shards' streams by version.
        let writer = placed.serving("xtdb");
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
        // home complete through shard 1's later write only once home's idle writer has covered its stream with a
        // marker frame (V5), and refuses that basis Busy until then. Within the lanes' idle period the marker is in
        // the log, and a follower assigned after it reads at the writer's version, every row once.
        let fresh = writer.query().head(At::Latest, node.now(), &cancellation).await.unwrap().cut.basis;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let (follower, assigned, view) = loop {
            let follower = Arc::new(Attachment::new(
                rtdb_cell::database_handle::DatabaseHandle::open(placed.cell.reader(placed.database_id("xtdb")).await),
                Arc::clone(&placed.cell.memory),
            ));
            let assigned = follower.assign_follower().await.unwrap();
            match assigned.query(QuerySource::new(At::AtLeast(fresh), Reads::Unknown), node.now(), false, &cancellation).await {
                Ok((view, _)) => break (follower, assigned, view),
                Err(error) if error.code == "rtdb.shard/incomplete" && tokio::time::Instant::now() < deadline => {
                    drop((assigned, follower));
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(error) => panic!("an idle home covers its stream, and the follower reads at the writer's version: {error:?}"),
            }
        };
        let files = QueryFiles::from(follower.handle().files());
        assert!(view.cut.basis.position() >= fresh.position());
        assert_eq!(view_notes(view, &files, &placed).await, [note("far"), note("near"), note("far again")]);
        // Delivery of the writer's version, shard 1's write above home's head, is checked across every shard.
        assigned.check_delivery(fresh, node.now(), &cancellation).await.unwrap();

        // A follower read bounded to shard 1 is complete through shard 1's head, and reads its later row.
        let bounded = Reads::Sql { database: "xtdb".into(), sql: format!("SELECT note FROM orders WHERE customer = {far}") };
        let (view, _) = assigned.query(QuerySource::new(At::Latest, bounded), node.now(), false, &cancellation).await.unwrap();
        assert_eq!(view.cut.basis, fresh, "shard 1's write is the writer's latest");
        placed.stop().await;
    }).await.unwrap();
}
