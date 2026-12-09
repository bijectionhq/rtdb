//! A session's settings and transaction state machine, driven through a session a placed node opened (Pass N §3.1,
//! cross-pass X10: a session is reached only through real assembly, never over a mock service).

use std::collections::BTreeMap;
use std::sync::Arc;

use rtdb_auth::{AuthUser, AuthUsers};
use rtdb_format::basis::encode_tx_basis;
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_plan::AccessMode;
use rtdb_session::session::{AccessSettings, OptionUpdate, ReadOnlySettings, ReadWriteSettings, Session, TransactionSettings, TransactionStatus};
use rtdb_session::node_runtime::NodeServices;
use rtdb_tx::TxOp;
use rtdb_tx::transaction_api::TransactionAuthorization;
use rtdb_session::session::TxnState;
use rtdb_session::txn::{CHARACTERISTICS_FIXED, ClientKey, KEYED_READ_ONLY, LATE_KEY};
use rtdb_value::{error::{IncorrectKind, InterruptedKind, Kind, Result}, position::{TxBasis, TxId}, timestamp::Timestamp};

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

async fn opened() -> (Placed, Session) {
    let placed = Placed::start(local()).await;
    let session = placed.node.session("xtdb", placed::principal()).unwrap();
    (placed, session)
}

fn insert() -> TxOp { TxOp::sql("INSERT INTO docs (_id, value) VALUES (1, 1)".into(), None) }
fn read_write() -> TransactionSettings { TransactionSettings { access: Some(AccessSettings::ReadWrite(ReadWriteSettings::default())), ..Default::default() } }

#[tokio::test]
async fn a_bare_begin_pins_its_first_read_and_then_refuses_writes() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    state.begin().unwrap();
    assert_eq!(state.status(), TransactionStatus::Pending);
    let first = state.read_basis().await.unwrap();
    assert_eq!(state.status(), TransactionStatus::Reading);
    assert_eq!(state.read_basis().await.unwrap(), first);
    assert_eq!(state.execute_operation(insert()).await.unwrap_err().code, "rtdb.session/read-only-tx");
    state.commit_tx(None).await.unwrap();
    assert_eq!(state.status(), TransactionStatus::Idle);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_failed_transaction_refuses_work_until_rollback_and_close_ends_the_session() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    state.begin().unwrap();
    state.execute_operation(insert()).await.unwrap();
    state.fail_transaction();
    assert_eq!(state.status(), TransactionStatus::Failed);
    assert_eq!(state.read_basis().await.unwrap_err().code, "rtdb.session/tx-failed");
    assert_eq!(state.execute_operation(insert()).await.unwrap_err().code, "rtdb.session/tx-failed");
    state.rollback_tx().unwrap();
    assert_eq!(state.status(), TransactionStatus::Idle);
    state.begin().unwrap();
    state.execute_operation(insert()).await.unwrap();
    state.close();
    assert_eq!(state.status(), TransactionStatus::Idle);
    assert!(state.last_submitted().is_none());
    let refused = state.execute_operation(insert()).await.unwrap_err();
    assert_eq!(refused.code, "rtdb.session/connection-cancelled");
    assert_eq!(refused.kind, Kind::Interrupted(InterruptedKind::Cancelled));
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn manual_commit_and_rollback_are_refused_in_autocommit_and_session_characteristics_apply_to_begin() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    assert_eq!(state.commit().await.unwrap_err().code, "rtdb.session/commit-in-autocommit");
    assert_eq!(state.rollback().unwrap_err().code, "rtdb.session/rollback-in-autocommit");
    state.set_session_characteristics(Some(AccessMode::ReadOnly)).unwrap();
    state.begin().unwrap();
    assert!(state.is_read_only());
    state.rollback_tx().unwrap();
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_transaction_timezone_reverts_while_a_session_timezone_commits() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    let initial = state.effective_timezone().to_owned();
    state.begin_with(TransactionSettings { timezone: OptionUpdate::Set("Europe/Paris".into()), ..read_write() }).unwrap();
    assert_eq!(state.effective_timezone(), "Europe/Paris");
    state.rollback_tx().unwrap();
    assert_eq!(state.effective_timezone(), initial);
    state.begin().unwrap();
    state.set_timezone("America/New_York").unwrap();
    state.commit_tx(None).await.unwrap();
    assert_eq!(state.effective_timezone(), "America/New_York");
    state.begin().unwrap();
    state.set_timezone("Europe/Paris").unwrap();
    state.rollback_tx().unwrap();
    assert_eq!(state.effective_timezone(), "America/New_York");
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn the_session_timezone_echo_normalizes_fixed_offsets_and_zero() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    state.set_timezone("UTC+1").unwrap();
    assert_eq!(state.parameters().get("timezone"), Some(&Some("UTC+01:00".into())));
    state.set_timezone("-00:00").unwrap();
    assert_eq!(state.effective_timezone(), "Z");
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_refused_begin_leaves_the_session_idle_and_characteristics_are_fixed_after_the_first_statement() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    let invalid = TransactionSettings { access: Some(AccessSettings::ReadOnly(ReadOnlySettings { await_token: OptionUpdate::Set("not-base64".into()), ..Default::default() })), ..Default::default() };
    assert!(state.begin_with(invalid).is_err());
    assert_eq!(state.status(), TransactionStatus::Idle);
    state.begin_with(TransactionSettings { access: Some(AccessSettings::ReadOnly(ReadOnlySettings::default())), ..Default::default() }).unwrap();
    state.read_basis().await.unwrap();
    let fixed = state.set_transaction(read_write()).unwrap_err();
    assert_eq!(fixed.code, CHARACTERISTICS_FIXED.name);
    assert_eq!(fixed.kind, Kind::Incorrect(IncorrectKind::TransactionCharacteristicsFixed));
    state.set_transaction(TransactionSettings::default()).unwrap();
    state.rollback_tx().unwrap();
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_read_only_await_override_shadows_the_connection_token_only_within_its_transaction() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    let token = encode_tx_basis(&TxBasis { databases: BTreeMap::from([("xtdb".into(), vec![TxId(8)])]) });
    let local = encode_tx_basis(&TxBasis { databases: BTreeMap::from([("xtdb".into(), vec![TxId(9)])]) });
    state.set_await_token(Some(token.clone())).unwrap();
    state.begin_with(TransactionSettings { access: Some(AccessSettings::ReadOnly(ReadOnlySettings { await_token: OptionUpdate::Set(local.clone()), ..Default::default() })), ..Default::default() }).unwrap();
    assert_eq!(state.effective_await_token(), Some(local.as_str()));
    state.read_basis().await.unwrap();
    assert_eq!(state.effective_await_token(), Some(local.as_str()));
    state.rollback_tx().unwrap();
    assert_eq!(state.effective_await_token(), Some(token.as_str()));
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn discard_all_clears_the_last_submitted_transaction_with_its_await_token() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    state.execute_operation(insert()).await.unwrap();
    assert!(state.last_submitted().is_some());
    assert!(state.effective_await_token().is_some());
    state.reset().unwrap();
    assert!(state.last_submitted().is_none());
    assert!(state.effective_await_token().is_none());
    drop(session);
    placed.stop().await;
}

fn keyed(nonce: &[u8]) -> TransactionSettings {
    let key = ClientKey::new(nonce.to_vec(), Timestamp(i64::MAX)).unwrap();
    TransactionSettings { access: Some(AccessSettings::ReadWrite(ReadWriteSettings { key: Some(key), ..ReadWriteSettings::default() })), ..Default::default() }
}

fn read_only() -> TransactionSettings { TransactionSettings { access: Some(AccessSettings::ReadOnly(ReadOnlySettings::default())), ..Default::default() } }

#[tokio::test]
async fn a_retry_key_is_held_by_the_writing_transaction_and_fixed_from_its_first_statement() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    state.begin_with(keyed(b"order-1")).unwrap();
    let TxnState::Writing(tx) = state.txn() else { panic!("a keyed transaction writes") };
    assert_eq!(tx.key().unwrap().nonce, b"order-1");
    let refused = state.set_transaction(read_only()).unwrap_err();
    assert_eq!(refused.code, KEYED_READ_ONLY.name);
    assert_eq!(refused.kind, Kind::Incorrect(IncorrectKind::TransactionCharacteristicsFixed));
    assert!(state.is_read_write());
    state.set_transaction(read_write()).unwrap();
    let TxnState::Writing(tx) = state.txn() else { panic!("a keyed transaction writes") };
    assert_eq!(tx.key().unwrap().nonce, b"order-1");
    state.execute_operation(insert()).await.unwrap();
    let late = state.set_transaction(keyed(b"order-2")).unwrap_err();
    assert_eq!(late.code, LATE_KEY.name);
    assert_eq!(late.kind, Kind::Incorrect(IncorrectKind::TransactionCharacteristicsFixed));
    let TxnState::Writing(tx) = state.txn() else { panic!("a refused change leaves the transaction writing") };
    assert_eq!(tx.key().unwrap().nonce, b"order-1");
    state.rollback_tx().unwrap();
    assert!(matches!(state.txn(), TxnState::Idle));
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_failed_transaction_releases_its_buffered_writes_and_refuses_new_characteristics() {
    let (placed, mut session) = opened().await;
    let memory = std::sync::Arc::clone(placed.node.memory());
    let state = session.state_mut();
    state.begin().unwrap();
    let baseline = memory.used_bytes();
    state.execute_operation(TxOp::sql(format!("INSERT INTO docs (_id, value) VALUES (1, '{}')", "x".repeat(64 << 10)), None)).await.unwrap();
    assert!(memory.used_bytes() >= baseline + (64 << 10));
    state.fail_transaction();
    assert!(matches!(state.txn(), TxnState::Failed(_)));
    assert!(memory.used_bytes() < baseline + (64 << 10));
    let refused = state.set_transaction(read_write()).unwrap_err();
    assert_eq!(refused.code, CHARACTERISTICS_FIXED.name);
    state.rollback_tx().unwrap();
    assert_eq!(state.status(), TransactionStatus::Idle);
    drop(session);
    placed.stop().await;
}
