#![recursion_limit = "256"]

use rtdb_cell::seat::Seat;
use std::{collections::BTreeSet, sync::Arc};

use async_trait::async_trait;
use rtdb_columnar::read_value;
const ORDERED_KIND: &str = "ordered-index";
use rtdb_fold_persisted::catalog::Decision;
use rtdb_maintenance::jobs::JobKind;
use rtdb_session::node_runtime::NodeServices;
use rtdb_database::attached::AttachmentAt;
use rtdb_session::serving::Attachment;
use rtdb_session::session::Session;
use rtdb_session::session::AutonomousTxOptions;
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_auth::{AuthUser, AuthUsers};
use rtdb_query::QueryCursor;
use rtdb_tx::transaction_api::TransactionAuthorization;
use rtdb_tx::{TxOp};
use {rtdb_value::{error::Result, id::TableRef, timestamp::Timestamp, value::Value}, rtdb_value::object::ObjectName};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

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
    let op = TxOp::Sql { sql: statement.into(), args: None };
    assert!(session.state_mut().execute_tx(vec![op.into()], AutonomousTxOptions::default()).await.unwrap().committed(), "{statement}");
}

const KEYSET: &str = "SELECT _id FROM orders WHERE customer = 'a' AND (priority > 1 OR (priority = 1 AND _id > 10)) ORDER BY priority, _id LIMIT 2";
const ORDERED: &str = "SELECT _id FROM orders WHERE customer = 'a' ORDER BY priority, _id";

fn orders() -> TableRef { TableRef::new("public", "orders") }

async fn pack_names(placed: &Placed, name: &str) -> BTreeSet<ObjectName> {
    let catalog = placed.trie_catalog(name, &orders()).await;
    catalog.current_tries(&orders()).into_iter().flat_map(|trie| trie.derived_files())
        .filter(|(record, _)| record.kind() == ORDERED_KIND)
        .map(|(_, object)| object.name).collect()
}

async fn packs(placed: &Placed, name: &str) -> usize {
    pack_names(placed, name).await.len()
}

async fn indexed_orders(placed: &Placed, session: &mut Session) {
    commit(session, "CREATE INDEX orders_customer_priority ON orders (customer, priority, _id)").await;
    commit(session, "INSERT INTO orders RECORDS {_id: 10, customer: 'a', priority: 1}, {_id: 11, customer: 'a', priority: 1}, {_id: 12, customer: 'a', priority: 3}").await;
    placed.flush("rtdb").await;
    placed.compact_all("rtdb").await;
}

#[tokio::test]
async fn an_ordered_index_built_on_multi_serves_keyset_pages() {
    let placed = Placed::start(local()).await;
    let mut session = placed.node.session("rtdb", placed::principal().await).unwrap();
    indexed_orders(&placed, &mut session).await;
    assert!(packs(&placed, "rtdb").await > 0, "the pass published a pack through the writer");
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
    indexed_orders(&placed, &mut session).await;
    assert!(!pack_names(&placed, "rtdb").await.is_empty());

    for (id, priority, expected) in [(13, 2, [11, 13]), (14, 1, [11, 14])] {
        commit(&mut session, &format!("INSERT INTO orders RECORDS {{_id: {id}, customer: 'a', priority: {priority}}}")).await;
        placed.flush("rtdb").await;
        placed.compact_all("rtdb").await;

        let catalog = placed.trie_catalog("rtdb", &orders()).await;
        assert!(catalog.current_tries(&orders()).iter().all(|trie| trie.key.level() > 0));
        assert!(!pack_names(&placed, "rtdb").await.is_empty());
        assert_eq!(ids(session.query_sql(KEYSET, vec![]).await.unwrap()).await, expected);
    }
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn an_erased_indexed_row_never_appears_through_the_index() {
    let placed = Placed::start(local()).await;
    let mut session = placed.node.session("rtdb", placed::principal().await).unwrap();
    indexed_orders(&placed, &mut session).await;
    assert_eq!(ids(session.query_sql(ORDERED, vec![]).await.unwrap()).await, [10, 11, 12]);

    commit(&mut session, "ERASE FROM orders WHERE _id = 11").await;
    assert_eq!(ids(session.query_sql(KEYSET, vec![]).await.unwrap()).await, [12], "before the index is rebuilt");
    placed.flush("rtdb").await;
    placed.compact_all("rtdb").await;
    assert_eq!(ids(session.query_sql(KEYSET, vec![]).await.unwrap()).await, [12]);
    assert_eq!(ids(session.query_sql(ORDERED, vec![]).await.unwrap()).await, [10, 12]);
    assert!(packs(&placed, "rtdb").await > 0, "the index is served again after the erase");
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_fork_child_reads_its_parents_ordered_index() {
    let placed = Placed::start(local()).await;
    let mut session = placed.node.session("rtdb", placed::principal().await).unwrap();
    indexed_orders(&placed, &mut session).await;
    assert!(packs(&placed, "rtdb").await > 0);

    let (parent_id, child_id) = (placed.database_id("rtdb"), Uuid::new_v4());
    let (at, root) = {
        let parent = placed.seat("rtdb");
        let (at, root) = parent.maintenance().retained_root(None).await.unwrap();
        parent.maintenance().fork_at(rtdb_value::coord::DatabaseId::from(child_id), at).await.unwrap();
        (at, root)
    };
    placed.cell.logs().bear_fork(child_id, parent_id, at, root, rtdb_fold_persisted::durable_roots::ForkCut::Head, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).await.unwrap();
    let seat = Seat::new(placed.cell.writer(child_id, 1).await);
    let serving = Arc::new(Attachment::new(rtdb_database::serving::HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&placed.cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open)));
    let permit = placed.node.try_reserve_attachment_open().unwrap().expect("a placed open slot is free");
    let placement = AttachmentAt { database: child_id, version: 1_000, segment: 0 };
    placed.node.attach_hosted("child".into(), Arc::clone(&serving), placement, permit).await.unwrap();

    let child_head = seat.maintenance().applied_head().await.unwrap().make_resident(&[orders()]).await.unwrap();
    let child_catalog = child_head.snapshot().trie_catalog_ref();
    let inherited = child_catalog.iter_tries(&orders()).flat_map(|trie| trie.derived_files())
        .any(|(record, _)| record.kind() == ORDERED_KIND);
    assert!(inherited, "the child's root records its parent's packs");
    let mut child = placed.node.session("child", placed::principal().await).unwrap();
    assert_eq!(ids(child.query_sql(KEYSET, vec![]).await.unwrap()).await, [11, 12]);
    drop((session, child));
    seat.shutdown().await.unwrap();
    placed.stop().await;
}

#[tokio::test]
async fn dropping_an_ordered_index_retires_its_packs() {
    let placed = Placed::start(local()).await;
    let mut session = placed.node.session("rtdb", placed::principal().await).unwrap();
    indexed_orders(&placed, &mut session).await;
    assert!(packs(&placed, "rtdb").await > 0);

    commit(&mut session, "DROP INDEX orders_customer_priority").await;
    placed.flush("rtdb").await;
    placed.compact_all("rtdb").await;
    assert_eq!(packs(&placed, "rtdb").await, 0, "no live trie records a pack of the dropped index");
    assert_eq!(ids(session.query_sql(KEYSET, vec![]).await.unwrap()).await, [11, 12], "the table still answers by scan");
    drop(session);
    placed.stop().await;
}
