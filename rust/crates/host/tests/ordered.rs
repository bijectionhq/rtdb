#![recursion_limit = "256"]

use rtdb_cell::seat::Seat;
use std::{collections::BTreeSet, sync::Arc};

use async_trait::async_trait;
use rtdb_columnar::read_value;
use rtdb_index::section::SectionKey;
use rtdb_session::node_runtime::NodeServices;
use rtdb_history::attachment::placement::AttachmentGeneration;
use rtdb_session::serving::Attachment;
use rtdb_session::session::Session;
use rtdb_session::session::AutonomousTxOptions;
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_query::QueryCursor;
use rtdb_tx_contract::values::TxOp;
use {
    rtdb_value::{error::Result, timestamp::Timestamp},
    rtdb_storage_encoding::{id::TableRef, value::Value},
    rtdb_storage_encoding::object::ObjectName,
};
use uuid::Uuid;

#[path = "support/placed.rs"]
mod placed;
use placed::Placed;

struct CatalogFixtures;
impl CatalogMetrics for CatalogFixtures { fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> { Ok(CatalogRows::new(Vec::new(), Arc::new(()))) } }
fn local() -> NodeServices {
    rtdb_engine::node_assembly::local_services(&rtdb_effects::system::effects(), Arc::new(CatalogFixtures))
}

async fn ids(mut cursor: QueryCursor) -> Vec<i64> {
    let mut ids = Vec::new();
    while let Some(batch) = cursor.next_batch().await.unwrap() {
        let batch = batch.as_record_batch();
        for row in 0..batch.num_rows() {
            match read_value(batch.schema().field(0), batch.column(0).as_ref(), row).unwrap() {
                Value::I64(id) => ids.push(id),
                other => panic!("unexpected id {other:?}"),
            }
        }
    }
    ids
}

async fn commit(session: &mut Session, statement: &str) {
    let op = TxOp::sql(statement.into(), None);
    assert!(session.state_mut().execute_tx(vec![op.into()], AutonomousTxOptions::default()).await.unwrap().committed(), "{statement}");
}

const KEYSET: &str = "SELECT _id FROM orders WHERE customer = 'a' AND (priority > 1 OR (priority = 1 AND _id > 10)) ORDER BY priority, _id LIMIT 2";
const ORDERED: &str = "SELECT _id FROM orders WHERE customer = 'a' ORDER BY priority, _id";

fn orders() -> TableRef { TableRef::new("public", "orders") }

async fn section_names(placed: &Placed, key: &SectionKey) -> BTreeSet<ObjectName> {
    let catalog = placed.trie_catalog("rtdb", &orders()).await;
    catalog.current_tries(&orders()).into_iter().flat_map(|trie| trie.index_sections().runs(key))
        .map(|object| object.name).collect()
}

async fn indexed_orders(placed: &Placed, session: &mut Session) -> SectionKey {
    commit(session, "CREATE INDEX orders_customer_priority ON orders (customer, priority, _id)").await;
    commit(session, "INSERT INTO orders RECORDS {_id: 10, customer: 'a', priority: 1}, {_id: 11, customer: 'a', priority: 1}, {_id: 12, customer: 'a', priority: 3}").await;
    placed.flush("rtdb").await;
    placed.compact_all("rtdb").await;
    let table = orders();
    let head = placed.head_with_table("rtdb", &table).await;
    let definition = head.meta.definition_at(&table, head.cut().system_time).unwrap();
    let declaration = definition.indexes["orders_customer_priority"].declaration(&table, definition.generation);
    rtdb_fold_persisted::index::sql::targets(&declaration, definition.generation)
        .unwrap().into_iter().next().unwrap().key
}

#[tokio::test]
async fn an_ordered_index_built_on_multi_serves_keyset_pages() {
    let placed = Placed::start(local()).await;
    let mut session = placed.node.session("rtdb", placed::principal().await).unwrap();
    let section = indexed_orders(&placed, &mut session).await;
    assert!(!section_names(&placed, &section).await.is_empty(), "the pass published a section through the writer");
    assert_eq!(ids(session.query_sql(KEYSET, vec![]).await.unwrap()).await, [11, 12]);

    commit(&mut session, "INSERT INTO orders RECORDS {_id: 13, customer: 'a', priority: 2}").await;
    placed.flush("rtdb").await;
    placed.compact_all("rtdb").await;
    assert_eq!(ids(session.query_sql(KEYSET, vec![]).await.unwrap()).await, [11, 13]);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn per_owner_ordered_sections_serve_keyset_pages_across_repeated_l0_compaction() {
    let placed = Placed::start(local()).await;
    let mut session = placed.node.session("rtdb", placed::principal().await).unwrap();
    let section = indexed_orders(&placed, &mut session).await;
    assert!(!section_names(&placed, &section).await.is_empty());

    for (id, priority, expected) in [(13, 2, [11, 13]), (14, 1, [11, 14])] {
        commit(&mut session, &format!("INSERT INTO orders RECORDS {{_id: {id}, customer: 'a', priority: {priority}}}")).await;
        placed.flush("rtdb").await;
        placed.compact_all("rtdb").await;

        let catalog = placed.trie_catalog("rtdb", &orders()).await;
        assert!(catalog.current_tries(&orders()).iter().all(|trie| trie.key.level() > 0));
        assert!(!section_names(&placed, &section).await.is_empty());
        assert_eq!(ids(session.query_sql(KEYSET, vec![]).await.unwrap()).await, expected);
    }
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn an_order_reads_only_its_range_and_ranks_a_row_by_its_versions_in_the_range() {
    const AFTER: &str = "SELECT _id FROM orders FOR ALL VALID_TIME WHERE customer > ? ORDER BY customer DESC LIMIT 2";
    let placed = Placed::start(local()).await;
    let mut session = placed.node.session("rtdb", placed::principal().await).unwrap();
    indexed_orders(&placed, &mut session).await;
    commit(&mut session, "INSERT INTO orders RECORDS {_id: 20, customer: 'd', priority: 1}, {_id: 21, customer: 'c', priority: 1}, {_id: 22, customer: 'e', priority: 1}, {_id: 23, priority: 1}").await;
    commit(&mut session, "UPDATE orders FOR PORTION OF VALID_TIME FROM DATE '2100-01-01' SET customer = 'a' WHERE _id = 22").await;
    placed.flush("rtdb").await;
    placed.compact_all("rtdb").await;
    for (after, expected) in [("b", vec![22, 20]), ("d", vec![22]), ("e", vec![])] {
        assert_eq!(ids(session.query_sql(AFTER, vec![Value::Utf8(after.into())]).await.unwrap()).await, expected, "after {after}");
    }
    assert!(ids(session.query_sql(AFTER, vec![Value::Null]).await.unwrap()).await.is_empty());
    const BETWEEN: &str = "SELECT _id FROM orders FOR ALL VALID_TIME WHERE customer > ? AND customer < ? ORDER BY customer DESC LIMIT 2";
    for (after, before, expected) in [("b", "e", vec![20, 21]), ("c", "e", vec![20]), ("d", "z", vec![22]), ("d", "e", vec![]), ("e", "b", vec![])] {
        let bounds = vec![Value::Utf8(after.into()), Value::Utf8(before.into())];
        assert_eq!(ids(session.query_sql(BETWEEN, bounds).await.unwrap()).await, expected, "from {after} to {before}");
    }
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn an_erased_indexed_row_never_appears_through_the_index() {
    let placed = Placed::start(local()).await;
    let mut session = placed.node.session("rtdb", placed::eraser().await).unwrap();
    let section = indexed_orders(&placed, &mut session).await;
    assert_eq!(ids(session.query_sql(ORDERED, vec![]).await.unwrap()).await, [10, 11, 12]);

    placed.cell.pass_writes();
    commit(&mut session, "ERASE FROM orders WHERE _id = 11").await;
    assert_eq!(ids(session.query_sql(KEYSET, vec![]).await.unwrap()).await, [12], "before the index is rebuilt");
    placed.flush("rtdb").await;
    placed.compact_all("rtdb").await;
    assert_eq!(ids(session.query_sql(KEYSET, vec![]).await.unwrap()).await, [12]);
    assert_eq!(ids(session.query_sql(ORDERED, vec![]).await.unwrap()).await, [10, 12]);
    assert!(!section_names(&placed, &section).await.is_empty(), "the index is served again after the erase");
    drop(session);
    placed.stop().await;
}

/// Every other statement finds no row whose lifetime ended. An erase must: a read before the expiry still shows the row.
#[tokio::test]
async fn an_erase_reaches_a_row_whose_lifetime_ended() {
    use rtdb_storage_encoding::{logical::TimeUnit, ordered::StructFields};

    const BEFORE: &str = "SELECT _id FROM orders FOR SYSTEM_TIME AS OF TIMESTAMP '1970-01-01T00:00:20Z' ORDER BY _id";
    let placed = Placed::start(local()).await;
    let mut session = placed.node.session("rtdb", placed::eraser().await).unwrap();
    let order = |id| StructFields::from([("_id".to_owned(), Value::I64(id)), ("customer".to_owned(), Value::Utf8("a".into()))]);
    placed.clock.set(10_000_000);
    let mut expiring = order(1);
    expiring.insert("_expires".into(), Value::instant(30_000_000, TimeUnit::Microsecond, "UTC"));
    placed.put("rtdb", "orders", vec![expiring, order(2)]).await;
    placed.clock.set(40_000_000);
    placed.put("rtdb", "orders", vec![order(3)]).await;

    commit(&mut session, "DELETE FROM orders WHERE _id = 1").await;
    assert_eq!(ids(session.query_sql("SELECT _id FROM orders ORDER BY _id", vec![]).await.unwrap()).await, [2, 3]);
    assert_eq!(ids(session.query_sql(BEFORE, vec![]).await.unwrap()).await, [1, 2]);
    placed.cell.pass_writes();
    commit(&mut session, "ERASE FROM orders WHERE _id = 1").await;
    assert_eq!(ids(session.query_sql(BEFORE, vec![]).await.unwrap()).await, [2]);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_fork_child_reads_its_parents_ordered_index() {
    let placed = Placed::start(local()).await;
    let mut session = placed.node.session("rtdb", placed::principal().await).unwrap();
    let section = indexed_orders(&placed, &mut session).await;
    assert!(!section_names(&placed, &section).await.is_empty());

    let (parent_id, child_id) = (placed.database_id("rtdb"), Uuid::new_v4());
    let (at, root) = {
        let parent = placed.seat("rtdb");
        let (at, root) = parent.maintenance().retained_root(None).await.unwrap();
        (at, root)
    };
    placed.cell.logs().bear_fork(child_id, parent_id, at, root, rtdb_fold_persisted::durable_roots::ForkCut::Head, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).await.unwrap();
    let seat = Seat::new(placed.cell.writer(child_id, 1).await);
    let serving = Arc::new(Attachment::new(rtdb_database::serving::HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&placed.cell.memory)).with_attachment_access(rtdb_history::attachment::access::AttachmentAccess::Open)));
    let permit = placed.node.try_reserve_attachment_open().unwrap().expect("a placed open slot is free");
    let placement = AttachmentGeneration { database: child_id.into(), writer_epoch: 1_000 };
    placed.node.attach_hosted("child".into(), Arc::clone(&serving), placement, permit).await.unwrap();

    let child_head = seat.maintenance().applied_head().await.unwrap().make_resident(&[orders()]).await.unwrap();
    let child_catalog = child_head.snapshot().trie_catalog_ref();
    let inherited = child_catalog.iter_tries(&orders()).any(|trie| trie.index_sections().runs(&section).next().is_some());
    assert!(inherited, "the child's root records its parent's sections");
    let mut child = placed.node.session("child", placed::principal().await).unwrap();
    assert_eq!(ids(child.query_sql(KEYSET, vec![]).await.unwrap()).await, [11, 12]);
    drop((session, child));
    seat.shutdown().await.unwrap();
    placed.stop().await;
}

#[tokio::test]
async fn dropping_an_ordered_index_retires_its_sections() {
    let placed = Placed::start(local()).await;
    let mut session = placed.node.session("rtdb", placed::principal().await).unwrap();
    let section = indexed_orders(&placed, &mut session).await;
    assert!(!section_names(&placed, &section).await.is_empty());

    commit(&mut session, "DROP INDEX orders_customer_priority").await;
    placed.flush("rtdb").await;
    placed.seat("rtdb").maintenance().compact_once(placed.cell.jobs()).await.unwrap();
    assert!(section_names(&placed, &section).await.is_empty(), "no live trie records a section of the dropped index");
    assert_eq!(ids(session.query_sql(KEYSET, vec![]).await.unwrap()).await, [11, 12], "the table still answers by scan");
    drop(session);
    placed.stop().await;
}
