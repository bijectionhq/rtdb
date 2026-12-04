//! A scan split into trie-prefix fragments, each read by `Node::scan_fragment` as another node would, returns the rows a
//! whole scan returns.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, OnceLock, atomic::{AtomicBool, AtomicU64, Ordering}};
use std::time::Duration;

use async_trait::async_trait;
use parking_lot::Mutex;
use rtdb_columnar::read_value;
use rtdb_format::database::proto::DatabaseConfig;
use rtdb_maintenance::CollectionObserver;
use rtdb_node::*;
use rtdb_plan::{CatalogUser, CatalogUsers};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_query::{FragmentDepth, QueryCursor, ScanFragment, ScanFragmenter};
use rtdb_tx::{TransactionAuthorization, TxOp};
use rtdb_tx::transact::Outcome;
use rtdb_types::{Anomaly, EntityId, Result, StructFields, TableRef, Timestamp, Value};
use tokio_util::sync::CancellationToken;

#[path = "support/placed.rs"]
mod placed;
use placed::{Placed, TestClock};

struct Authority;
impl TransactionAuthorization for Authority { fn check_role_membership(&self, _: &str, _: Option<&str>) -> Result<()> { Ok(()) } }
#[async_trait]
impl SessionIdentity for Authority {
    fn user(&self) -> Option<&str> { Some("xtdb") }
    async fn revalidate(&self, _: Timestamp) -> Result<()> { Ok(()) }
    fn authorize_database(&self, _: &str, _: DatabaseAccess) -> Result<()> { Ok(()) }
}
struct Observer;
impl CollectionObserver for Observer { fn table_failed(&self, table: Option<&TableRef>, error: &Anomaly) { panic!("unexpected collection failure for {table:?}: {error}"); } }
struct CatalogFixtures;
impl CatalogUsers for CatalogFixtures {
    fn users(&self) -> Result<CatalogRows<CatalogUser>> { Ok(CatalogRows::new(Vec::new(), Arc::new(()))) }
    fn is_superuser(&self, _: &str) -> bool { false }
}
impl CatalogMetrics for CatalogFixtures { fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> { Ok(CatalogRows::new(Vec::new(), Arc::new(()))) } }
struct LoopbackResources(NativeResources);
const DATABASE: &str = "shop";

#[async_trait]
impl ResourceFactory for LoopbackResources {
    fn lineage_secrets(&self) -> Result<Arc<dyn rtdb_types::LineageSecrets>> { self.0.lineage_secrets() }
    fn validate(&self, name: &str, configuration: &DatabaseConfig) -> Result<()> {
        self.0.validate(name, configuration)
    }

    async fn open_storage(&self, name: &str, configuration: &DatabaseConfig) -> Result<DatabaseStorage> {
        let mut storage = self.0.open_storage(name, configuration).await?;
        storage.fragment_storage = Some(Arc::from("loopback-store"));
        Ok(storage)
    }

    async fn open_logs(&self, name: &str, configuration: &DatabaseConfig, access: LogAccess,
        cancellation: CancellationToken, storage: &DatabaseStorage) -> Result<OpenedLogs> {
        self.0.open_logs(name, configuration, access, cancellation, storage).await
    }

    async fn close(&self) -> Result<()> { self.0.close().await }
}

/// Reads every fragment through the node's own `scan_fragment`, as the node a fragment belongs to would, except those under `failing`.
#[derive(Default)]
struct Loopback {
    node: OnceLock<Node>,
    enabled: AtomicBool,
    failing: Mutex<BTreeSet<String>>,
    read: AtomicU64,
    failed: AtomicU64,
    last: Mutex<Option<ScanFragment>>,
}

#[async_trait]
impl ScanFragmenter for Loopback {
    fn depth(&self, _: &str, _: &TableRef, persisted_bytes: u64) -> Option<FragmentDepth> {
        (self.enabled.load(Ordering::Relaxed) && persisted_bytes > 0).then(|| FragmentDepth::new(2).unwrap())
    }
    async fn dispatch(&self, fragment: &ScanFragment) -> Result<Option<Vec<u8>>> {
        *self.last.lock() = Some(fragment.clone());
        if self.failing.lock().contains(&fragment.prefix.to_string()) { self.failed.fetch_add(1, Ordering::Relaxed); return Err(Anomaly::new(rtdb_types::AnomalyCategory::Unavailable, "test/fragment-node-down", "The fragment's node is down")); }
        let bytes = self.node.get().unwrap().scan_fragment(fragment, Duration::from_secs(1), &CancellationToken::new()).await?;
        self.read.fetch_add(1, Ordering::Relaxed);
        Ok(Some(bytes))
    }
}

async fn start() -> (Placed, Arc<Loopback>) {
    let mut options = Placed::options();
    options.trie = rtdb_trie::TrieConfig::new(16, 32).unwrap();
    let clock = TestClock::starting_at(1_000_000);
    let fragmenter = Arc::new(Loopback::default());
    let resources = LoopbackResources(NativeResources::default().with_lineage_secrets(Arc::new(rtdb_types::TestLineageSecret)));
    let local = NodeServices::local(Arc::new(Authority), Arc::new(Observer), Arc::new(CatalogFixtures), Arc::new(CatalogFixtures));
    let services = NodeServices { resources: Arc::new(resources), scan_fragmenter: Some(fragmenter.clone()), ..Placed::services(clock.clone(), local) };
    let placed = Placed::start_with(options, services, clock).await;
    placed.attach(DATABASE).await;
    let _ = fragmenter.node.set(placed.node.clone());
    (placed, fragmenter)
}

fn order(id: i64) -> StructFields<Value> {
    let mut document = StructFields::from([("_id".to_owned(), Value::I64(id)), ("note".to_owned(), Value::Utf8(format!("order {id}")))]);
    if id % 11 != 0 { document.insert("total".to_owned(), Value::I64(id)); }
    if id % 5 == 0 {
        document.insert("meta".to_owned(), Value::Struct(StructFields::from([("rank".to_owned(), Value::I64(id % 3)), ("tags".to_owned(), Value::list(vec![Value::Utf8("a".into()), Value::Utf8(format!("t{id}"))]))])));
    }
    document
}

fn item(id: i64) -> StructFields<Value> {
    StructFields::from([("_id".to_owned(), Value::Utf8(format!("item-{id}"))), ("order_id".to_owned(), Value::I64(id % 600)), ("qty".to_owned(), Value::I64(id % 9))])
}

fn user(id: i64, name: &str) -> StructFields<Value> {
    StructFields::from([("_id".to_owned(), Value::I64(id)), ("name".to_owned(), Value::Utf8(name.into()))])
}

async fn put(placed: &Placed, table: &str, documents: Vec<StructFields<Value>>) {
    let receipt = placed.put(DATABASE, table, documents).await;
    assert!(matches!(receipt.outcome, Outcome::Then), "{:?}", receipt.outcome);
}

/// Puts the rows of `rows` that `matches` selects back into `table` with `change` applied, as an `UPDATE` does.
async fn update(placed: &Placed, table: &str, rows: &mut BTreeMap<i64, StructFields<Value>>, matches: impl Fn(i64) -> bool, change: impl Fn(&mut StructFields<Value>)) {
    let changed = rows.iter_mut().filter(|(id, _)| matches(**id)).map(|(_, document)| { change(document); document.clone() }).collect();
    put(placed, table, changed).await;
}

/// Deletes the rows of `rows` that `matches` selects from `table`, as a `DELETE` does.
async fn delete(placed: &Placed, table: &str, rows: &mut BTreeMap<i64, StructFields<Value>>, matches: impl Fn(i64) -> bool, id: impl Fn(i64) -> EntityId) {
    let deleted: Vec<i64> = rows.keys().copied().filter(|key| matches(*key)).collect();
    for key in &deleted { rows.remove(key); }
    let receipt = placed.delete(DATABASE, table, deleted.into_iter().map(id).collect(), None).await;
    assert!(matches!(receipt.outcome, Outcome::Then), "{:?}", receipt.outcome);
}

/// The rows `populate` left current in each table, by id.
struct Tables {
    orders: BTreeMap<i64, StructFields<Value>>,
    items: BTreeMap<i64, StructFields<Value>>,
    users: BTreeMap<i64, StructFields<Value>>,
}

/// Three tables whose rows span many trie leaves, part flushed to a block and part in the live index, with history across both.
async fn populate(placed: &Placed) -> Tables {
    let mut orders: BTreeMap<_, _> = (0..600).map(|id| (id, order(id))).collect();
    for chunk in 0..6 { put(placed, "orders", (chunk * 100..(chunk + 1) * 100).map(order).collect()).await; }
    let mut items: BTreeMap<_, _> = (0..400).map(|id| (id, item(id))).collect();
    put(placed, "items", items.values().cloned().collect()).await;
    let users: BTreeMap<_, _> = (0..40).map(|id| (id, user(id, &format!("user {id}")))).collect();
    put(placed, "users", users.values().cloned().collect()).await;
    delete(placed, "orders", &mut orders, |id| id < 20, EntityId::Integer).await;
    update(placed, "orders", &mut orders, |id| (100..=130).contains(&id), |document| { document.insert("total".to_owned(), Value::I64(0)); }).await;
    update(placed, "orders", &mut orders, |id| id % 7 == 0, |document| {
        let total = match document.get("total") { Some(Value::I64(total)) => Value::F64(*total as f64 + 0.5), _ => Value::Null };
        document.insert("total".to_owned(), total);
    }).await;
    placed.flush(DATABASE).await;
    orders.extend((600..700).map(|id| (id, order(id))));
    put(placed, "orders", (600..700).map(order).collect()).await;
    update(placed, "orders", &mut orders, |id| (200..=260).contains(&id), |document| { document.insert("note".to_owned(), Value::Utf8("tail".into())); }).await;
    delete(placed, "items", &mut items, |id| id % 9 == 0, |id| EntityId::String(format!("item-{id}"))).await;
    Tables { orders, items, users }
}

const QUERIES: [&str; 7] = [
    "SELECT * FROM orders",
    "SELECT _id, total FROM orders WHERE total > 300",
    "SELECT note FROM orders WHERE _id = 250",
    "SELECT count(*) AS n, sum(total) AS total, max(note) AS note FROM orders",
    "SELECT _id, _valid_from, _valid_to, _system_from, _system_to, total, note FROM orders FOR ALL SYSTEM_TIME FOR ALL VALID_TIME",
    "SELECT i._id, i.qty, o.total FROM items AS i JOIN orders AS o ON i.order_id = o._id",
    "SELECT name FROM users WHERE _id > 10",
];

async fn rows(mut cursor: QueryCursor) -> Vec<String> {
    let mut rows = Vec::new();
    while let Some(batch) = cursor.next_batch().await.unwrap() {
        let schema = batch.batch().schema();
        for row in 0..batch.batch().num_rows() {
            let values: Vec<Value> = schema.fields().iter().enumerate().map(|(column, field)| read_value(field, batch.batch().column(column).as_ref(), row).unwrap()).collect();
            rows.push(format!("{values:?}"));
        }
    }
    rows.sort();
    rows
}

async fn answers(session: &mut NativeSession) -> Vec<Vec<String>> {
    let mut answers = Vec::new();
    for sql in QUERIES { answers.push(rows(session.query_sql(sql, vec![]).await.unwrap()).await); }
    answers
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_scan_read_as_fragments_returns_the_rows_of_a_whole_scan() {
    let (placed, fragmenter) = start().await;
    let node = &placed.node;
    let mut session = node.session(DATABASE, Arc::new(Authority)).unwrap();
    populate(&placed).await;
    let whole = answers(&mut session).await;
    assert_eq!(fragmenter.read.load(Ordering::Relaxed), 0, "a disabled fragmenter splits nothing");
    assert!(whole[0].len() > 600 && whole[4].len() > whole[0].len() && !whole[5].is_empty(), "the queries read history across the block and the live index");

    fragmenter.enabled.store(true, Ordering::Relaxed);
    let fragmented = answers(&mut session).await;
    for ((sql, whole), fragmented) in QUERIES.iter().zip(&whole).zip(&fragmented) { assert_eq!(fragmented, whole, "{sql}"); }
    assert!(fragmenter.read.load(Ordering::Relaxed) >= 16 * 5, "every whole-table scan was read as its sixteen fragments");
    drop(session);
    placed.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fragment_whose_node_fails_is_read_by_the_coordinator() {
    let (placed, fragmenter) = start().await;
    let node = &placed.node;
    let mut session = node.session(DATABASE, Arc::new(Authority)).unwrap();
    populate(&placed).await;
    let whole = answers(&mut session).await;
    fragmenter.enabled.store(true, Ordering::Relaxed);
    *fragmenter.failing.lock() = BTreeSet::from(["00".to_owned(), "13".to_owned(), "32".to_owned()]);
    let fragmented = answers(&mut session).await;
    for ((sql, whole), fragmented) in QUERIES.iter().zip(&whole).zip(&fragmented) { assert_eq!(fragmented, whole, "{sql}"); }
    assert!(fragmenter.failed.load(Ordering::Relaxed) >= 3 * 5, "each whole-table scan lost three fragments to the failing node");
    drop(session);
    placed.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "multi: session writes refuse rtdb.multi/sql-write on a placed attachment"]
async fn a_fragment_is_served_only_from_its_origin_and_answers_as_of_its_basis_after_later_writes() {
    let (placed, fragmenter) = start().await;
    let node = &placed.node;
    let mut session = node.session(DATABASE, Arc::new(Authority)).unwrap();
    let mut tables = populate(&placed).await;
    fragmenter.enabled.store(true, Ordering::Relaxed);
    let _ = answers(&mut session).await;
    let fragment = fragmenter.last.lock().clone().unwrap();
    let mut other_store = fragment.clone();
    other_store.origin.as_mut().unwrap().storage = Arc::from("other-store");
    let error = node.scan_fragment(&other_store, Duration::ZERO, &CancellationToken::new()).await.unwrap_err();
    assert_eq!(error.code, "rtdb.node/fragment-origin");
    let at_first_basis = node.scan_fragment(&fragment, Duration::ZERO, &CancellationToken::new()).await.unwrap();

    let mut ahead = fragment.clone();
    ahead.basis.tx_id = rtdb_types::TxId(fragment.basis.tx_id.0 + 1);
    let error = node.scan_fragment(&ahead, Duration::from_millis(50), &CancellationToken::new()).await.unwrap_err();
    assert_eq!(error.code, "rtdb.node/fragment-basis", "a basis this node has not reached is waited for, then refused");

    let waiting = tokio::spawn({
        let (node, ahead) = (node.clone(), ahead.clone());
        async move { node.scan_fragment(&ahead, Duration::from_secs(30), &CancellationToken::new()).await }
    });
    put(&placed, "users", vec![user(999, "next")]).await;
    tables.users.insert(999, user(999, "next"));
    let error = tokio::time::timeout(Duration::from_secs(10), waiting).await
        .expect("the wait ends when the basis is applied, not at the catch-up deadline").unwrap().unwrap_err();
    assert_eq!(error.code, "rtdb.query/fragment-basis", "the reader reached the basis and then compared its exact transaction key");
    let displaced = node.scan_fragment(&fragment, Duration::ZERO, &CancellationToken::new()).await.unwrap();
    assert!(displaced == at_first_basis, "a capture the catch-up probe displaced is still read as of its basis");

    let _ = answers(&mut session).await;
    let fragment = fragmenter.last.lock().clone().unwrap();
    let at_basis = node.scan_fragment(&fragment, Duration::ZERO, &CancellationToken::new()).await.unwrap();

    // Every row changes, some are deleted and new ones arrive, after the basis.
    for (table, rows) in [("orders", &mut tables.orders), ("items", &mut tables.items), ("users", &mut tables.users)] {
        update(&placed, table, rows, |_| true, |document| { document.insert("later".to_owned(), Value::I64(1)); }).await;
    }
    delete(&placed, "orders", &mut tables.orders, |id| id % 3 == 0, EntityId::Integer).await;
    delete(&placed, "users", &mut tables.users, |_| true, EntityId::Integer).await;
    put(&placed, "users", vec![user(1000, "later")]).await;
    let _ = rows(session.query_sql("SELECT name FROM users WHERE _id = 1000", vec![]).await.unwrap()).await;
    let replayed = node.scan_fragment(&fragment, Duration::ZERO, &CancellationToken::new()).await.unwrap();
    assert!(replayed == at_basis, "the reader answers as of the fragment's basis after later writes");

    let before = placed.head(DATABASE).await.snapshot.tx_basis().unwrap();
    let aborted = session.state_mut().execute_operation(TxOp::Sql { sql: "ASSERT FALSE".into(), args: None }).await.unwrap_err();
    assert_eq!(aborted.code, "xtdb/assert-failed");
    let aborted = placed.head(DATABASE).await.snapshot.tx_basis().unwrap();
    assert!(aborted.tx_id > before.tx_id, "the aborted transaction advances the basis");
    let _ = answers(&mut session).await;
    let fragment = fragmenter.last.lock().clone().unwrap();
    assert_eq!(fragment.basis, aborted, "a capture's basis may be an aborted transaction");
    let at_aborted = node.scan_fragment(&fragment, Duration::ZERO, &CancellationToken::new()).await.unwrap();
    put(&placed, "users", vec![user(1001, "after")]).await;
    let _ = answers(&mut session).await;
    let replayed = node.scan_fragment(&fragment, Duration::ZERO, &CancellationToken::new()).await.unwrap();
    assert!(replayed == at_aborted, "a basis naming an aborted transaction is read as of it");
    drop(session);
    placed.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_block_flush_past_a_fragments_basis_does_not_refuse_its_replay() {
    let (placed, fragmenter) = start().await;
    let node = &placed.node;
    let mut session = node.session(DATABASE, Arc::new(Authority)).unwrap();
    let mut tables = populate(&placed).await;
    fragmenter.enabled.store(true, Ordering::Relaxed);
    let _ = answers(&mut session).await;
    let fragment = fragmenter.last.lock().clone().unwrap();
    let at_basis = node.scan_fragment(&fragment, Duration::ZERO, &CancellationToken::new()).await.unwrap();

    update(&placed, "orders", &mut tables.orders, |_| true, |document| { document.insert("later".to_owned(), Value::I64(1)); }).await;
    delete(&placed, "users", &mut tables.users, |_| true, EntityId::Integer).await;
    placed.flush(DATABASE).await;
    let replayed = node.scan_fragment(&fragment, Duration::ZERO, &CancellationToken::new()).await.unwrap();
    assert!(replayed == at_basis, "a flush past the basis leaves the replay reading as of it");
    drop(session);
    placed.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fragment_carries_the_predicates_its_reader_evaluates_alike_and_no_others() {
    let (placed, fragmenter) = start().await;
    let node = &placed.node;
    let mut session = node.session(DATABASE, Arc::new(Authority)).unwrap();
    populate(&placed).await;
    fragmenter.enabled.store(true, Ordering::Relaxed);
    let _ = rows(session.query_sql("SELECT _id FROM orders WHERE _id > 500", vec![]).await.unwrap()).await;
    let filtered = fragmenter.last.lock().clone().unwrap();
    assert!(!filtered.scan.predicates.is_empty(), "a literal filter travels with the fragment");
    let mut unfiltered = filtered.clone();
    unfiltered.scan.predicates.clear();
    let read = |fragment: rtdb_query::ScanFragment| { let node = node.clone(); async move { node.scan_fragment(&fragment, Duration::ZERO, &CancellationToken::new()).await.unwrap().len() } };
    assert!(read(filtered).await < read(unfiltered).await, "and the reader returns only the rows that pass it");
    let _ = rows(session.query_sql("SELECT _id FROM orders WHERE _id > ?", vec![Value::I64(500)]).await.unwrap()).await;
    assert!(fragmenter.last.lock().as_ref().unwrap().scan.predicates.is_empty(), "a filter on a parameter stays with the coordinator");
    drop(session);
    placed.stop().await;
}
