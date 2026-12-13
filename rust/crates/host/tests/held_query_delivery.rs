#![recursion_limit = "256"]
mod fixtures;

use std::{collections::BTreeSet, sync::Arc};

use rtdb_database::attached::LocalAttachment;
use rtdb_session::node_runtime::{Database, Node, NodeOptions};
use rtdb_session::serving::{HeldQueryDelivery, Attachment};
use fixtures::hosted_cell::HostedCell;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use uuid::Uuid;

struct Placed;
impl rtdb_tx::transaction_api::TransactionAuthorization for Placed { fn check_role_membership(&self, _: &str, _: Option<&str>) -> Result<()> { Ok(()) } }
impl rtdb_auth::AuthUsers for Placed {
    fn users(&self) -> Result<rtdb_observe::CatalogRows<rtdb_auth::AuthUser>> { Ok(rtdb_observe::CatalogRows::new(Vec::new(), Arc::new(()))) }
    fn is_superuser(&self, _: &str) -> bool { false }
}
impl rtdb_observe::CatalogMetrics for Placed {
    fn metrics(&self) -> Result<rtdb_observe::CatalogRows<rtdb_observe::CatalogMetric>> { Ok(rtdb_observe::CatalogRows::new(Vec::new(), Arc::new(()))) }
}

/// Attaches a reader of `db_id` to `node` as `name`, as the head CAS to `version` installing `segment` placed it.
async fn attach(node: &Node, cell: &HostedCell, name: &str, db_id: Uuid, version: u64, segment: u128) -> Arc<Database> {
    let serving = Arc::new(Attachment::new(rtdb_database::serving::HostedDatabase::new(rtdb_database::DatabaseHandle::open(std::sync::Arc::new(cell.reader(db_id).await)), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open)));
    let permit = node.try_reserve_attachment_open().unwrap().unwrap();
    let placement = rtdb_database::attached::AttachmentAt { database: db_id, version, segment };
    node.attach_hosted(name.into(), serving, placement, permit).await.unwrap()
}

#[tokio::test]
async fn sql_delivery_continues_onto_a_reopened_attachment_and_refuses_one_placed_afresh() {
    let services = rtdb_host::node_assembly::local_services(Arc::new(Placed), Arc::new(Placed), Arc::new(Placed));
    let (node, driver) = rtdb_host::node_assembly::open(NodeOptions::default(), services)
        .await.unwrap();
    tokio::spawn(driver.run());
    let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
    let db_id = Uuid::from_u128(7);
    cell.create(db_id).await;
    let produced = attach(&node, &cell, "tenant", db_id, 2, 1).await;
    let delivery = |attachment: &Arc<Database>| HeldQueryDelivery::new(
        node.monotonic(), Arc::clone(node.catalog()), "tenant".into(), Arc::downgrade(attachment),
        Arc::clone(LocalAttachment::attachment_generation(attachment.as_ref())), None,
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
    assert!(!LocalAttachment::attachment_generation(placed_afresh.as_ref()).continues(LocalAttachment::attachment_generation(reopened.as_ref())));
    assert_eq!(under_a.delivering().await.err().map(|error| error.code.name), Some("rtdb/request-cancelled"),
        "an attachment placed afresh, as a park and a wake leave it, does not deliver what the old placement produced");
}

#[tokio::test]
async fn request_admission_expires_when_its_attachment_reopens() {
    use rtdb_auth::{AuthConfig, Authenticator, Right};
    use rtdb_session::{ServiceAdmission, connection::{Caller, CallerOwner}};
    use tokio_util::sync::CancellationToken;

    let services = rtdb_host::node_assembly::local_services(Arc::new(Placed), Arc::new(Placed), Arc::new(Placed));
    let (node, driver) = rtdb_host::node_assembly::open(NodeOptions::default(), services).await.unwrap();
    tokio::spawn(driver.run());
    let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
    let id = Uuid::from_u128(7);
    cell.create(id).await;
    let database = attach(&node, &cell, "tenant", id, 2, 1).await;
    let auth = Authenticator::open(AuthConfig::InsecureLocalRoot, Arc::clone(node.memory()), rtdb_effects::system::monotonic(),
        None).await.unwrap();
    let caller = Caller {
        owner: CallerOwner::Anonymous, principal: auth.authenticate_default_trust().unwrap(), mac: None,
    };
    let cancellation = CancellationToken::new();
    let admission = ServiceAdmission::new(node.clone());
    let admitted = admission.admit_database(&caller, &database, Right::Read, &cancellation).unwrap();
    admitted.check_still_attached().unwrap();

    let query = admitted.query(rtdb_database::read_selector::ReadSelector::latest(), "SELECT 1", true, node.now()).await.unwrap();
    assert!(query.claim.is_none());

    let _reopen = node.reopen("tenant");
    node.detach_local("tenant".into()).await.unwrap();
    let next = attach(&node, &cell, "tenant", id, 3, 2).await;
    assert!(admitted.check_still_attached().is_err());
    assert!(admission.admit_database(&caller, &next, Right::Read, &cancellation).is_ok());
}
