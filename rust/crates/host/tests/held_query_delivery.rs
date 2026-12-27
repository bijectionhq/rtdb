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
impl rtdb_observe::CatalogMetrics for Placed {
    fn metrics(&self) -> Result<rtdb_observe::CatalogRows<rtdb_observe::CatalogMetric>> { Ok(rtdb_observe::CatalogRows::new(Vec::new(), Arc::new(()))) }
}

/// Attaches a reader of `db_id` to `node` as `name`, as a writer of the tenure `writer_epoch` places it.
async fn attach(node: &Node, cell: &HostedCell, name: &str, db_id: Uuid, writer_epoch: u64) -> Arc<Database> {
    let serving = Arc::new(Attachment::new(rtdb_database::serving::HostedDatabase::new(rtdb_database::DatabaseHandle::open(std::sync::Arc::new(cell.reader(db_id).await)), Arc::clone(&cell.memory)).with_attachment_access(rtdb_history::attachment::access::AttachmentAccess::Open)));
    let permit = node.try_reserve_attachment_open().unwrap().unwrap();
    let placement = rtdb_history::attachment::placement::AttachmentGeneration { database: db_id.into(), writer_epoch };
    node.attach_hosted(name.into(), serving, placement, permit).await.unwrap()
}

#[tokio::test]
async fn sql_delivery_continues_onto_a_reopened_attachment_and_refuses_one_placed_afresh() {
    let services = rtdb_engine::node_assembly::local_services(&rtdb_effects::system::effects(), Arc::new(Placed));
    let (node, driver) = rtdb_engine::node_assembly::open(NodeOptions::default(), services)
        .await.unwrap();
    tokio::spawn(driver.run());
    let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
    let db_id = Uuid::from_u128(7);
    cell.create(db_id).await;
    let produced = attach(&node, &cell, "tenant", db_id, 2).await;
    let captured = rtdb_database::read_progress::InflightBasis::of(&produced.serving().placed().applied_head().await.unwrap());
    let delivery = |attachment: &Arc<Database>| HeldQueryDelivery::new(
        node.monotonic(), Arc::clone(node.catalog()), attachment, captured.clone(),
    );
    let under_a = delivery(&produced);
    assert!(Arc::ptr_eq(&under_a.delivering().await.unwrap(), &produced), "the producing attachment delivers while current");

    let reopened = {
        let _reopen = node.reopen("tenant");
        node.detach_local("tenant".into()).await.unwrap();
        attach(&node, &cell, "tenant", db_id, 2).await
    };
    drop(produced);
    assert!(Arc::ptr_eq(&under_a.delivering().await.unwrap(), &reopened), "a reopen in the same tenure continues the placement it was produced in");

    // The claim is still held while this node wins the database back in another tenure: it carries no placement.
    let placed_afresh = {
        let _reopen = node.reopen("tenant");
        node.detach_local("tenant".into()).await.unwrap();
        attach(&node, &cell, "tenant", db_id, 4).await
    };
    assert!(!LocalAttachment::attachment_generation(placed_afresh.as_ref()).continues(LocalAttachment::attachment_generation(reopened.as_ref())));
    assert_eq!(under_a.delivering().await.err().map(|error| error.code.name), Some("rtdb.node/database-not-held"),
        "an attachment placed afresh, as a park and a wake leave it, does not deliver what the old placement produced");
}

#[tokio::test]
async fn request_admission_expires_when_its_attachment_reopens() {
    use rtdb_auth::{AuthConfig, Authenticator, Right};
    use rtdb_session::{ServiceAdmission, connection::{Caller, CallerOwner}};
    use tokio_util::sync::CancellationToken;

    let services = rtdb_engine::node_assembly::local_services(&rtdb_effects::system::effects(), Arc::new(Placed));
    let (node, driver) = rtdb_engine::node_assembly::open(NodeOptions::default(), services).await.unwrap();
    tokio::spawn(driver.run());
    let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
    let id = Uuid::from_u128(7);
    cell.create(id).await;
    let database = attach(&node, &cell, "tenant", id, 2).await;
    let auth = Authenticator::open(AuthConfig::InsecureLocalRoot, Arc::clone(node.memory()), rtdb_effects::system::monotonic(),
        None).await.unwrap();
    let caller = Caller {
        owner: CallerOwner::Anonymous, principal: auth.authenticate_default_trust().unwrap(), mac: None,
    };
    let cancellation = CancellationToken::new();
    let admission = ServiceAdmission::new(node.clone());
    let admitted = admission.admit_database(&caller, &database, Right::Read, &cancellation).unwrap();
    admitted.check_still_attached().unwrap();

    let query = admitted.query(rtdb_history::attachment::read_selector::ReadSelector::latest(), Some(node.now()), node.now()).await.unwrap();
    assert!(query.claim.is_none());

    let _reopen = node.reopen("tenant");
    node.detach_local("tenant".into()).await.unwrap();
    let next = attach(&node, &cell, "tenant", id, 2).await;
    assert!(admitted.check_still_attached().is_err());
    assert!(admission.admit_database(&caller, &next, Right::Read, &cancellation).is_ok());
}

/// A label scoped change page is read once and leaves over many frames. A frame that a slow caller takes after an erase
/// of one of its rows reached its in-flight deadline must be refused, as it is for an unscoped caller.
#[tokio::test]
async fn a_label_scoped_change_page_stops_at_the_deadline_of_an_erase_that_followed_its_read() {
    use std::{collections::BTreeSet, time::Duration};

    use rtdb_auth::{AccountIncarnation, AuthConfig, Authenticator, LocalAccount, Method, MethodRule, PasswordHash, PolicyGrant, Right, RightSet};
    use rtdb_adapter_feeds::feeds::{ChangeImages, ChangeOrder, Changes};
    use rtdb_session::{ServiceAdmission, connection::{Caller, CallerOwner}};
    use rtdb_tx::transact::{CatalogEffect, Cell, Effects, GuardedWrite, Row, RowEffect, Window};
    use {rtdb_value::{id::{EntityId, TableRef}, ordered::StructFields, value::Value}, rtdb_domain::scope::ScopeGrant};
    use tokio_util::sync::CancellationToken;

    const PASSWORD: &str = "noninterference-fixture";
    const PASSWORD_HASH: &str = "$2y$04$yKv7X0d3H3/pNL7DB8mRGunFRdW9xgMm.k6cAkRL0eqZ0fA5afGiu";
    let notes = || TableRef::new("public", "notes");
    let write = |key: u8, then: Effects| GuardedWrite {
        adapter: None, request_digest: None, request_memory: None, client_admission_tag: None, write_admission: None,
        anchor: Default::default(), key: rtdb_domain::retry_identity::RetryIdentity::perpetual(vec![key; 16]).unwrap(),
        require: vec![], window: Window::default(), guards: vec![], requires: vec![], then, otherwise: Effects::default(),
    };

    let services = rtdb_engine::node_assembly::local_services(&rtdb_effects::system::effects(), Arc::new(Placed));
    let (node, driver) = rtdb_engine::node_assembly::open(NodeOptions::default(), services).await.unwrap();
    tokio::spawn(driver.run());
    let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
    let id = Uuid::from_u128(7);
    cell.create(id).await;
    let serving = Arc::new(Attachment::new(rtdb_database::serving::HostedDatabase::new(
        rtdb_database::DatabaseHandle::open(Arc::new(cell.writer(id, 1).await)), Arc::clone(&cell.memory),
    ).with_attachment_access(rtdb_history::attachment::access::AttachmentAccess::Open)));
    let permit = node.try_reserve_attachment_open().unwrap().unwrap();
    let database = node.attach_hosted("tenant".into(), serving,
        rtdb_history::attachment::placement::AttachmentGeneration { database: id.into(), writer_epoch: 1 }, permit).await.unwrap();

    let cancellation = CancellationToken::new();
    let writer = database.serving().write();
    writer.transact(write(1, CatalogEffect::Declare { table: notes(), change: fixtures::fold::label_visibility("label") }.into()).into(), &cancellation)
        .await.unwrap();
    writer.transact(write(2, Effects::rows(vec![RowEffect::Put {
        table: notes(), if_absent: false,
        rows: vec![Row { id: EntityId::Integer(1), valid: None, cells: StructFields::from([
            ("title".into(), Cell::Value(Value::Utf8("erased".into()))),
            ("label".into(), Cell::Value(Value::Binary(vec![1]))),
        ]) }],
    }])).into(), &cancellation).await.unwrap();

    let labels = ScopeGrant { read: BTreeSet::from([vec![1]]), write: BTreeSet::new() };
    let auth = Authenticator::open(AuthConfig::UserList {
        users: [("reader".into(), LocalAccount::new(PasswordHash::BCrypt(PASSWORD_HASH.into()), AccountIncarnation::new([1; 16]).unwrap()))].into(),
        rules: vec![MethodRule::any(Method::Password)],
        grants: [("reader".into(), [("tenant".into(),
            PolicyGrant::scoped(RightSet::only(Right::Read).with(Right::ReadProtected), labels))].into())].into(),
    }, Arc::clone(node.memory()), rtdb_effects::system::monotonic(), None).await.unwrap();
    let caller = Caller {
        owner: CallerOwner::Anonymous, principal: auth.verify_password("reader", PASSWORD).await.unwrap(), mac: None,
    };
    let admission = ServiceAdmission::new(node.clone());
    let admitted = admission.admit_database(&caller, &database, Right::Read, &cancellation).unwrap();
    assert!(admitted.scope().is_some(), "the caller reads a projection");
    let (page, delivery) = admitted.changes(Changes {
        tables: BTreeSet::from([notes()]), after: None, until: None, order: ChangeOrder::Ascending,
        images: ChangeImages::Both, limit: 1, wait: Duration::ZERO,
    }, node.memory()).await.unwrap();
    assert_eq!(page.groups.len(), 1, "the page holds the row");
    delivery.grant().await.expect("nothing has erased the row yet");

    cell.pass_writes();
    let erased = writer.transact(write(3, Effects::rows(vec![RowEffect::Erase {
        table: notes(), ids: vec![EntityId::Integer(1)], permit_digest: None,
    }])).into(), &cancellation).await.unwrap().system_time;
    let cutoff = fixtures::lineage::erase_serve_cutoff(erased);
    cell.set_keeper_interval(cutoff.0 - 1, cutoff.0);
    let refused = delivery.grant().await.err().expect("a frame past the erase's cutoff is refused");
    assert_eq!(refused.code, rtdb_fold_core::errors::ERASED_SINCE_BASIS);
}
