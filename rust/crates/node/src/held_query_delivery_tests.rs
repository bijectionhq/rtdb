use std::{collections::BTreeSet, sync::Arc};

use rtdb_cell::LocalAttachment;
use rtdb_session::node_runtime::{Database, Node, NodeOptions};
use rtdb_session::serving::{HeldQueryDelivery, Attachment};
use rtdb_testkit::placed::TestCell;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use uuid::Uuid;

struct Placed;
impl rtdb_tx::transaction_api::TransactionAuthorization for Placed { fn check_role_membership(&self, _: &str, _: Option<&str>) -> Result<()> { Ok(()) } }
impl rtdb_maintenance::CollectionObserver for Placed { fn table_failed(&self, _: Option<&rtdb_value::id::TableRef>, _: &Anomaly) {} }
impl rtdb_plan::CatalogUsers for Placed {
    fn users(&self) -> Result<rtdb_observe::CatalogRows<rtdb_plan::CatalogUser>> { Ok(rtdb_observe::CatalogRows::new(Vec::new(), Arc::new(()))) }
    fn is_superuser(&self, _: &str) -> bool { false }
}
impl rtdb_observe::CatalogMetrics for Placed {
    fn metrics(&self) -> Result<rtdb_observe::CatalogRows<rtdb_observe::CatalogMetric>> { Ok(rtdb_observe::CatalogRows::new(Vec::new(), Arc::new(()))) }
}

/// Attaches a reader of `db_id` to `node` as `name`, as the head CAS to `version` installing `segment` placed it.
async fn attach(node: &Node, cell: &TestCell, name: &str, db_id: Uuid, version: u64, segment: u128) -> Arc<Database> {
    let serving = Arc::new(Attachment::new(rtdb_cell::database_handle::DatabaseHandle::open(cell.reader(db_id).await), Arc::clone(&cell.memory)));
    let permit = node.try_reserve_placed_open().unwrap().unwrap();
    let placement = rtdb_cell::PlacementAt { database: db_id, version, segment };
    node.attach_multi(name.into(), serving, placement, permit).await.unwrap()
}

#[tokio::test]
async fn sql_delivery_continues_onto_a_reopened_attachment_and_refuses_one_placed_afresh() {
    let services = rtdb_host::node_assembly::local_services(Arc::new(Placed), Arc::new(Placed), Arc::new(Placed), &rtdb_metrics::ProcessClock);
    let (node, driver) = rtdb_host::node_assembly::open(NodeOptions::default(), services)
        .await.unwrap();
    tokio::spawn(driver.run());
    let cell = TestCell::new(Arc::new(|| Timestamp(10)));
    let db_id = Uuid::from_u128(7);
    cell.create(db_id).await;
    let produced = attach(&node, &cell, "tenant", db_id, 2, 1).await;
    let delivery = |attachment: &Arc<Database>| HeldQueryDelivery::new(
        node.runtime_clock(), Arc::clone(node.catalog()), "tenant".into(), Arc::downgrade(attachment),
        Arc::clone(LocalAttachment::placement_token(attachment.as_ref())), BTreeSet::new(), None,
    );
    let under_a = delivery(&produced);
    assert!(Arc::ptr_eq(&under_a.delivering().await.unwrap(), &produced), "the producing attachment delivers while current");

    let reopened = {
        let _reopen = node.reopen("tenant");
        node.detach_local("tenant".into()).await.unwrap();
        attach(&node, &cell, "tenant", db_id, 3, 2).await
    };
    assert!(Arc::ptr_eq(&under_a.delivering().await.unwrap(), &reopened), "a reopen continues the placement it was produced in");

    node.detach_local("tenant".into()).await.unwrap();
    let placed_afresh = attach(&node, &cell, "tenant", db_id, 4, 3).await;
    assert!(!LocalAttachment::placement_token(placed_afresh.as_ref()).continues(LocalAttachment::placement_token(reopened.as_ref())));
    assert_eq!(under_a.delivering().await.err().map(|error| error.code), Some("rtdb/request-cancelled".into()),
        "an attachment placed afresh, as a park and a wake leave it, does not deliver what the old placement produced");
}

#[tokio::test]
async fn request_admission_expires_when_its_attachment_reopens() {
    use rtdb_auth::{AuthConfig, Authenticator, SystemClock, Verb};
    use rtdb_session::{connection::{Caller, CallerOwner}, admit};
    use tokio_util::sync::CancellationToken;

    let services = rtdb_host::node_assembly::local_services(Arc::new(Placed), Arc::new(Placed), Arc::new(Placed), &rtdb_metrics::ProcessClock);
    let (node, driver) = rtdb_host::node_assembly::open(NodeOptions::default(), services).await.unwrap();
    tokio::spawn(driver.run());
    let cell = TestCell::new(Arc::new(|| Timestamp(10)));
    let id = Uuid::from_u128(7);
    cell.create(id).await;
    let database = attach(&node, &cell, "tenant", id, 2, 1).await;
    let auth = Authenticator::open_native(AuthConfig::default(), Arc::clone(node.memory()), Arc::new(SystemClock),
        std::time::Duration::from_secs(1), 1024).await.unwrap();
    let caller = Caller {
        owner: CallerOwner::Anonymous, principal: auth.authenticate_default_trust().unwrap(), mac: None, verified_credential: false,
    };
    let cancellation = CancellationToken::new();
    let admitted = admit(&caller, &database, Verb::Query, &node, &cancellation).unwrap();
    admitted.check_still_attached().unwrap();

    let source = rtdb_session::cut::QuerySource::new(rtdb_log::selection::At::Latest, rtdb_session::cut::Reads::Unknown);
    let view = admitted.query(source, true, node.now()).await.unwrap();
    assert!(view.claim.is_none());

    let _reopen = node.reopen("tenant");
    node.detach_local("tenant".into()).await.unwrap();
    let next = attach(&node, &cell, "tenant", id, 3, 2).await;
    assert!(admitted.check_still_attached().is_err());
    assert!(admit(&caller, &next, Verb::Query, &node, &cancellation).is_ok());
}
