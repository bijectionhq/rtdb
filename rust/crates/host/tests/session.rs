#![recursion_limit = "256"]
//! A session's settings and transaction state machine, driven through a session a placed node opened (Pass N §3.1,
//! cross-pass X10: a session is reached only through real assembly, never over a mock service).

use rtdb_value::error::public;
use std::collections::BTreeMap;
use std::sync::Arc;

use rtdb_wire::basis::encode_tx_basis;
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_schema_vocab::control_modes::{AccessMode, CommitMode};
use rtdb_columnar::read_value;
use rtdb_wire::basis::decode_tx_basis;
use rtdb_observe::{ExecutionError, ExecutionObserver, ExecutionTimer};
use rtdb_query::QueryCursor;
use rtdb_session::session::{AccessSettings, AutonomousTxOptions, CommitResult, OptionUpdate, ReadOnlySettings, ReadWriteSettings, Session, TransactionSettings, TransactionStatus};
use rtdb_tx_contract::values::SqlArguments;
use rtdb_value::{instant_text::Instant, logical::{LogicalType, ScalarType}, value::Value};
use rtdb_session::node_runtime::NodeServices;
use rtdb_tx_contract::values::TxOp;
use rtdb_session::session::TxnState;
use rtdb_session::txn::{CHARACTERISTICS_FIXED, ClientKey, KEYED_READ_ONLY, LATE_KEY};
use rtdb_storage_encoding::position::{TxBasis, TxId};
use rtdb_value::{error::{Kind, OutcomeEffect, Result}, timestamp::Timestamp};

#[path = "support/placed.rs"]
mod placed;
use placed::Placed;
#[path = "support/silent_control.rs"]
mod silent_control;
use silent_control::SilentControl;
#[path = "fixtures/authz.rs"]
mod authz;

struct CatalogFixtures;
impl CatalogMetrics for CatalogFixtures { fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> { Ok(CatalogRows::new(Vec::new(), Arc::new(()))) } }
fn local() -> NodeServices {
    rtdb_engine::node_assembly::local_services(&rtdb_effects::system::effects(), Arc::new(CatalogFixtures))
}

async fn opened() -> (Placed, Session) {
    let placed = Placed::start(local()).await;
    let session = placed.node.session("rtdb", session_principal(&placed).await).unwrap();
    (placed, session)
}

async fn session_principal(placed: &Placed) -> Arc<rtdb_auth::Principal> {
    use rtdb_auth::{PolicyGrant, Right, RightSet};

    let rights = RightSet::only(Right::Read).with(Right::Write).with(Right::ReadProtected);
    authz::configured_principal("rtdb", [("*".into(), PolicyGrant::rights(rights))].into(), placed.node.memory()).await
}

fn insert() -> TxOp { TxOp::sql("INSERT INTO docs (_id, value) VALUES (1, 1)".into(), None) }
fn read_write() -> TransactionSettings { TransactionSettings { access: Some(AccessSettings::ReadWrite(ReadWriteSettings::default())), ..Default::default() } }

#[tokio::test]
async fn unsupported_role_catalogs_are_independent_of_system_database_access() {
    use rtdb_auth::{PolicyGrant, Right, RightSet};
    use rtdb_value::error::UnsupportedKind;

    let node = Placed::start(local()).await;
    node.attach("tenant").await;
    let read = RightSet::only(Right::Read).with(Right::ReadProtected);
    let mut grants = BTreeMap::from([("tenant".into(), PolicyGrant::rights(read))]);
    for system_read in [false, true] {
        if system_read {
            grants.insert("rtdb".into(), PolicyGrant::rights(read));
        }
        let principal = authz::configured_principal("reader", grants.clone(), node.node.memory()).await;
        let mut session = node.node.session("tenant", principal).unwrap();
        for sql in ["SELECT * FROM pg_user", "SELECT * FROM pg_roles"] {
            let error = session.query_sql(sql, vec![]).await.err().expect(sql);
            assert!(error.is(&Kind::Unsupported(UnsupportedKind::Unsupported)));
        }
        let mut members = session.query_sql("SELECT * FROM pg_auth_members", vec![]).await.unwrap();
        assert!(members.next_batch().await.unwrap().is_none());
    }
    node.stop().await;
}

#[tokio::test]
async fn catalog_admission_discloses_only_readable_database_names() {
    use rtdb_auth::{PolicyGrant, Right, RightSet};
    use rtdb_session::ServiceAdmission;
    use tokio_util::sync::CancellationToken;

    let node = Placed::start(local()).await;
    node.attach("private").await;
    let read = PolicyGrant::rights(RightSet::only(Right::Read));
    let grants = [("rtdb".into(), read.clone()), ("absent".into(), read)].into();
    let reader = authz::configured_principal("reader", grants, node.node.memory()).await;
    let cancellation = CancellationToken::new();
    let admission = ServiceAdmission::new(node.node.clone());
    let names = node.node.catalog().database_names().into_iter()
        .filter(|name| admission.resolve_and_check(&reader, name, Right::Read, &cancellation).is_ok())
        .collect::<Vec<_>>();
    assert_eq!(names, ["rtdb"]);

    let catalog_error = |name| admission.resolve_and_check(&reader, name, Right::Read, &cancellation).err().unwrap();
    let session_error = |name| node.node.session(name, Arc::clone(&reader)).err().unwrap();
    let denied = catalog_error("private");
    assert_eq!(denied.code, rtdb_trust::principal::errors::DATABASE_NOT_GRANTED);
    assert_eq!(denied, catalog_error("absent"));
    assert_eq!(denied, session_error("private"));
    assert_eq!(denied, session_error("absent"));
    for name in ["private", "absent"] {
        let error = node.node.wire_query_context(name, &reader, false, &cancellation).await.err().unwrap();
        assert_eq!(denied, error);
    }
    node.stop().await;
}

#[tokio::test]
async fn a_native_put_of_an_absent_row_needs_read_and_a_plain_put_only_write() {
    use rtdb_auth::{PolicyGrant, Right, RightSet};
    use rtdb_session::{NativeWrite, ServiceAdmission, connection::{Caller, CallerOwner}};
    use rtdb_tx_contract::transaction_api::{NativeOutcome, request::{Branch, ClientWrite, Row, RowWrite, Window}};
    use rtdb_value::{id::{EntityId, TableRef}, ordered::StructFields};
    use tokio_util::sync::CancellationToken;

    let placed = Placed::start(local()).await;
    let memory = placed.node.memory();
    let database = placed.node.catalog().database("rtdb").unwrap();
    let admission = ServiceAdmission::new(placed.node.clone());
    let cancellation = CancellationToken::new();
    let put = |key: u8, if_absent| {
        let mut then = Branch::default();
        then.write(RowWrite::Put {
            table: TableRef::new("public", "docs"), if_absent,
            rows: vec![Row { id: EntityId::Integer(1), valid: None, cells: StructFields::default() }],
        });
        let request = ClientWrite {
            key: rtdb_domain::retry_identity::RetryIdentity::perpetual([key; 16]).unwrap(), require: vec![],
            window: Window::default(), requires: vec![], guards: vec![], then, otherwise: Branch::default(),
            anchor: None, 
        };
        NativeWrite::from_request(request, memory.reserve(1024).unwrap()).unwrap()
    };
    let caller = |principal| Caller { owner: CallerOwner::Anonymous, principal, mac: None };
    let write = RightSet::only(Right::Write);
    let blind = caller(authz::configured_principal("blind", [("rtdb".into(), PolicyGrant::rights(write))].into(), memory).await);
    let blind = admission.admit_database(&blind, &database, Right::Write, &cancellation).unwrap();
    assert!(matches!(blind.transact(put(1, false)).await.unwrap().outcome, NativeOutcome::Then));
    let refused = blind.transact(put(2, true)).await.err().unwrap();
    assert_eq!(refused.code, rtdb_trust::principal::errors::DATABASE_NOT_GRANTED, "whether the row is there is not told");

    let seeing = write.with(Right::Read);
    let seeing = caller(authz::configured_principal("seeing", [("rtdb".into(), PolicyGrant::rights(seeing))].into(), memory).await);
    let seeing = admission.admit_database(&seeing, &database, Right::Write, &cancellation).unwrap();
    assert!(matches!(seeing.transact(put(3, true)).await.unwrap().outcome, NativeOutcome::Refused(_)));
    placed.stop().await;
}

#[tokio::test]
async fn a_statement_sent_to_a_database_that_its_user_only_writes_may_not_read_rows() {
    use rtdb_auth::{PolicyGrant, Right, RightSet};

    let placed = Placed::start(local()).await;
    placed.attach("other").await;
    let write = RightSet::only(Right::Write);
    let grants = [("rtdb".into(), PolicyGrant::rights(write.with(Right::Read).with(Right::ReadProtected))), ("other".into(), PolicyGrant::rights(write))].into();
    let principal = authz::configured_principal("writer", grants, placed.node.memory()).await;
    let mut session = placed.node.session("rtdb", principal).unwrap();
    let to_other = || AutonomousTxOptions { database: Some("other".into()), ..Default::default() };
    assert!(session.state_mut().execute_tx(vec![insert()], to_other()).await.unwrap().committed());
    for sql in ["DELETE FROM docs WHERE value = 1", "INSERT INTO docs SELECT 2 AS _id, value FROM docs", "ASSERT EXISTS (SELECT 1 FROM docs)"] {
        let refused = session.state_mut().execute_tx(vec![TxOp::sql(sql.into(), None)], to_other()).await.unwrap_err();
        assert_eq!(refused.code, rtdb_trust::principal::errors::DATABASE_NOT_GRANTED, "{sql}");
    }
    let own = session.state().effective_await_token().unwrap();
    let state = session.state_mut();
    let awaits = |name: &str| encode_tx_basis(&TxBasis { databases: BTreeMap::from([(name.into(), vec![TxId(8)])]) });
    for hidden in ["other", "absent"] {
        state.set_await_token(Some(awaits(hidden))).unwrap();
        assert_eq!(state.effective_await_token().unwrap(), None, "SHOW AWAIT_TOKEN tells nothing of the database {hidden}");
    }
    assert!(own.is_some(), "a session keeps the floor of what it wrote");
    state.set_await_token(Some(awaits("rtdb"))).unwrap();
    assert_eq!(state.effective_await_token().unwrap(), Some(awaits("rtdb")));
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn sql_execution_opens_under_its_bound_clock_without_changing_the_session_clock() {
    let (placed, mut session) = opened().await;
    let value = Value::instant(123_456, rtdb_value::logical::TimeUnit::Microsecond, "UTC");
    let mut cursor = session.query_sql("SETTING CLOCK_TIME = ? SELECT CURRENT_TIMESTAMP", vec![value]).await.unwrap();
    let batch = cursor.next_batch().await.unwrap().unwrap();
    let batch = batch.as_record_batch();
    assert!(matches!(
        read_value(batch.schema().field(0), batch.column(0).as_ref(), 0).unwrap(),
        Value::Timestamp { value: 123_456, unit: rtdb_value::logical::TimeUnit::Microsecond, .. }
    ));
    drop(cursor);

    let cursor = session.query_sql("SELECT CURRENT_TIMESTAMP", vec![]).await.unwrap();
    assert_ne!(cursor.context().current_time.as_micros().unwrap(), Timestamp(123_456));
    drop(cursor);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn prepared_rows_and_columns_open_under_the_same_bound_clock() {
    use arrow_array::{RecordBatch, TimestampMicrosecondArray};
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use rtdb_columnar::FundedBatch;
    use rtdb_session::{BoundSqlArguments, StatementOptions};

    let (placed, mut session) = opened().await;
    let memory = placed.node.memory();
    let timezone = Some("UTC".into());
    let schema = Schema::new(vec![Field::new("clock", DataType::Timestamp(TimeUnit::Microsecond, timezone), false)]);
    let arg = Arc::new(TimestampMicrosecondArray::from(vec![123_456]).with_timezone("UTC"));
    let batch = RecordBatch::try_new(Arc::new(schema), vec![arg]).unwrap();
    let batch = FundedBatch::admit_raw(batch, memory).unwrap();
    let arguments = BoundSqlArguments::from_canonical_row(batch, memory).unwrap();
    let token = session.state().cancellation().child_token();
    let rows = session.admit_statement_read(&token).await.unwrap();
    let plan = rows.binding().prepare(
        StatementOptions::in_public().typed(arguments.types()),
        "SETTING CLOCK_TIME = ? SELECT CURRENT_TIMESTAMP",
        session.shared_plans(),
    ).unwrap();
    let columns = session.admit_statement_read(&token).await.unwrap();
    let rows = rows.execute_rows(&plan, Some(&arguments)).await.unwrap();
    let columns = columns.execute_columns(&plan, Some(&arguments)).await.unwrap();
    for mut cursor in [rows, columns] {
        let batch = cursor.next_batch().await.unwrap().unwrap();
        let batch = batch.as_record_batch();
        assert!(matches!(
            read_value(batch.schema().field(0), batch.column(0).as_ref(), 0).unwrap(),
            Value::Timestamp { value: 123_456, unit: rtdb_value::logical::TimeUnit::Microsecond, .. }
        ));
    }
    let ordinary = session.query_sql("SELECT CURRENT_TIMESTAMP", vec![]).await.unwrap();
    assert_ne!(ordinary.context().current_time.as_micros().unwrap(), Timestamp(123_456));
    drop(ordinary);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_bare_begin_pins_its_first_read_and_then_refuses_writes() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    state.begin().unwrap();
    assert_eq!(state.status(), TransactionStatus::Pending);
    let first = state.read_basis().await.unwrap();
    assert_eq!(state.status(), TransactionStatus::Reading);
    assert_eq!(state.read_basis().await.unwrap(), first);
    assert_eq!(state.execute_operation(insert()).await.unwrap_err().code.name, "rtdb.session/read-only-tx");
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
    assert_eq!(state.read_basis().await.unwrap_err().code.name, "rtdb.session/tx-failed");
    assert_eq!(state.execute_operation(insert()).await.unwrap_err().code.name, "rtdb.session/tx-failed");
    state.rollback_tx().unwrap();
    assert_eq!(state.status(), TransactionStatus::Idle);
    state.begin().unwrap();
    state.execute_operation(insert()).await.unwrap();
    let cancellation = state.cancellation().clone();
    assert!(!cancellation.is_cancelled());
    session.close();
    assert!(cancellation.is_cancelled(), "closing the session cancels the work started under it");
    placed.stop().await;
}

#[tokio::test]
async fn a_failed_write_of_a_cancelled_session_ends_without_a_rollback_error_in_its_place() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    let before = state.effective_timezone().to_owned();
    state.begin().unwrap();
    state.set_timezone("Europe/Paris").unwrap();
    state.execute_operation(insert()).await.unwrap();
    state.cancellation().cancel();
    let refused = state.rollback_tx().unwrap_err();
    assert_eq!(refused.code.name, "rtdb.session/connection-cancelled");
    assert_eq!(refused.effect(), rtdb_value::error::OutcomeEffect::NotApplied);
    assert_ne!(state.status(), TransactionStatus::Idle);
    state.abandon();
    assert_eq!(state.status(), TransactionStatus::Idle);
    assert_eq!(state.effective_timezone(), before);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn manual_commit_and_rollback_are_refused_in_autocommit_and_session_characteristics_apply_to_begin() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    assert_eq!(state.commit().await.unwrap_err().code.name, "rtdb.session/commit-in-autocommit");
    assert_eq!(state.rollback().unwrap_err().code.name, "rtdb.session/rollback-in-autocommit");
    state.set_session_characteristics(Some(AccessMode::ReadOnly)).unwrap();
    state.begin().unwrap();
    assert!(state.is_read_only());
    state.rollback_tx().unwrap();
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_session_that_is_set_to_read_only_writes_only_in_a_transaction_that_asks_for_it() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    state.set_parameter("default_transaction_read_only", Some("on".into())).unwrap();
    let refused = "rtdb.session/read-only-tx";
    assert_eq!(state.execute_operation(insert()).await.unwrap_err().code.name, refused, "a statement by itself");
    assert_eq!(state.execute_tx(vec![insert()], AutonomousTxOptions::default()).await.unwrap_err().code.name, refused);
    assert_eq!(state.begin_lone(rtdb_session::txn::Lone::Writes).unwrap_err().code.name, refused);
    state.set_auto_commit(false).await.unwrap();
    assert_eq!(state.execute_operation(insert()).await.unwrap_err().code.name, refused, "the first statement of a transaction");
    // The zone of a transaction opens it, and says nothing of its access.
    state.set_transaction(TransactionSettings { timezone: OptionUpdate::Set("UTC".into()), ..Default::default() }).unwrap();
    assert!(state.is_read_only());
    assert_eq!(state.execute_operation(insert()).await.unwrap_err().code.name, refused, "a transaction that its zone opened");
    state.rollback_tx().unwrap();
    state.set_auto_commit(true).await.unwrap();
    assert!(state.last_submitted().is_none());
    state.begin_with(read_write()).unwrap();
    state.execute_operation(insert()).await.unwrap();
    assert!(state.commit_tx(None).await.unwrap().committed());
    // A session that is set to read-write may write after it read, also where no BEGIN opened its transaction.
    state.set_session_characteristics(Some(AccessMode::ReadWrite)).unwrap();
    state.set_auto_commit(false).await.unwrap();
    state.read_basis().await.unwrap();
    state.execute_operation(insert()).await.unwrap();
    state.rollback_tx().unwrap();
    state.set_auto_commit(true).await.unwrap();
    state.set_parameter("default_transaction_read_only", None).unwrap();
    assert!(state.execute_operation(insert()).await.unwrap().unwrap().committed());
    drop(session);
    placed.stop().await;
}

/// An operation that nothing prepared is bound by the settings of the session that takes it.
#[tokio::test]
async fn a_native_write_reaches_the_table_that_the_search_path_names() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    let sql = |text: &str| TxOp::sql(text.into(), None);
    for text in ["INSERT INTO app.docs (_id) VALUES (1)", "INSERT INTO public.docs (_id) VALUES (1)"] {
        assert!(state.execute_operation(sql(text)).await.unwrap().unwrap().committed());
    }
    state.set_parameter("search_path", Some("app".into())).unwrap();
    assert!(state.execute_operation(sql("DELETE FROM docs WHERE _id = 1")).await.unwrap().unwrap().committed());
    for text in ["ASSERT NOT EXISTS (SELECT 1 FROM app.docs)", "ASSERT NOT EXISTS (SELECT 1 FROM docs)", "ASSERT EXISTS (SELECT 1 FROM public.docs)"] {
        assert!(state.execute_operation(sql(text)).await.unwrap().unwrap().committed(), "{text}");
    }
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
async fn every_end_of_a_transaction_but_its_commit_puts_back_all_settings() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    state.set_parameter("datestyle", Some("ISO".into())).unwrap();
    let before = state.settings().clone();
    let change = |state: &mut rtdb_session::session::SessionState| {
        state.set_timezone("Europe/Paris").unwrap();
        state.set_application_name("inside").unwrap();
        state.set_session_characteristics(Some(AccessMode::ReadOnly)).unwrap();
        for (name, value) in [("search_path", "app"), ("statement_timeout", "5s"), ("datestyle", "ISO, DMY"), ("custom.tenant", "7")] {
            state.set_parameter(name, Some(value.into())).unwrap();
        }
    };

    state.begin().unwrap();
    change(state);
    assert_eq!(state.effective_timezone(), "Europe/Paris");
    state.rollback_tx().unwrap();
    assert_eq!(state.settings(), &before, "a rollback");

    state.begin().unwrap();
    change(state);
    state.fail_transaction();
    assert!(state.commit_tx(None).await.is_err());
    assert_eq!(state.settings(), &before, "a COMMIT of a failed transaction");

    state.begin_with(read_write()).unwrap();
    state.set_parameter("custom.tenant", Some("7".into())).unwrap();
    let _ = state.execute_operation(failing_assertion()).await;
    assert!(state.commit_tx(None).await.and_then(CommitResult::applied).is_err());
    assert_eq!(state.settings(), &before, "a commit that its writer refuses");

    state.begin_with(read_write()).unwrap();
    state.set_parameter("custom.tenant", Some("7".into())).unwrap();
    state.execute_operation(insert()).await.unwrap();
    state.commit_tx(None).await.unwrap().applied().unwrap();
    assert_eq!(state.settings().user_guc("custom.tenant"), Some("7"));
    state.begin().unwrap();
    change(state);
    state.commit_tx(None).await.unwrap();
    assert_eq!((state.settings().timezone(), state.settings().show("statement_timeout").as_deref()), ("Europe/Paris", Some("5s")));
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn the_session_timezone_echo_normalizes_fixed_offsets_and_zero() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    state.set_timezone("UTC+1").unwrap();
    assert_eq!(state.settings().show("timezone").as_deref(), Some("UTC+01:00"));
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
    assert_eq!(fixed.code, CHARACTERISTICS_FIXED);
    assert_eq!(fixed.code.detail, Some(public::TRANSACTION_CHARACTERISTICS_FIXED));
    state.set_transaction(TransactionSettings::default()).unwrap();
    state.rollback_tx().unwrap();
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn an_await_token_above_the_snapshot_of_a_transaction_asks_for_a_new_transaction() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    let above = encode_tx_basis(&TxBasis { databases: BTreeMap::from([("rtdb".into(), vec![TxId(1_000_000)])]) });
    for access in [TransactionSettings { access: Some(AccessSettings::ReadOnly(ReadOnlySettings::default())), ..Default::default() }, read_write()] {
        state.set_await_token(None).unwrap();
        state.begin_with(access).unwrap();
        state.read_basis().await.unwrap();
        state.set_await_token(Some(above.clone())).unwrap();
        for refused in [state.read_basis().await.unwrap_err(), state.prepare_basis().await.unwrap_err()] {
            assert_eq!(refused.code, rtdb_session::errors::SERIALIZATION_FAILURE);
        }
        state.set_await_token(None).unwrap();
        state.read_basis().await.unwrap();
        state.rollback_tx().unwrap();
    }
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_write_that_is_stopped_half_way_fails_its_transaction() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    let mut stopped = 0;
    for polls in 1.. {
        state.begin().unwrap();
        let staged = {
            let mut write = std::pin::pin!(state.execute_operation(insert()));
            let mut staged = false;
            for _ in 0..polls {
                if futures::poll!(write.as_mut()).is_ready() { staged = true; break; }
                tokio::task::yield_now().await;
            }
            staged
        };
        if staged { break; }
        match state.status() {
            TransactionStatus::Pending => state.rollback_tx().unwrap(),
            TransactionStatus::Failed => {
                stopped += 1;
                assert_eq!(state.commit_tx(None).await.unwrap_err().code.name, "rtdb.session/tx-failed", "a commit answers for no write that may be missing");
            }
            status => panic!("the write is neither staged nor given up: {status:?}"),
        }
    }
    assert!(stopped > 0, "no write was stopped half way");
    state.commit_tx(None).await.unwrap().applied().unwrap();
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_first_write_that_is_refused_fails_its_transaction_and_a_begin_there_says_so() {
    use rtdb_auth::{PolicyGrant, Right, RightSet};

    let placed = Placed::start(local()).await;
    let grants = [("rtdb".into(), PolicyGrant::rights(RightSet::only(Right::Read)))].into();
    let reader = authz::configured_principal("reader", grants, placed.node.memory()).await;
    let mut session = placed.node.session("rtdb", reader).unwrap();
    let state = session.state_mut();
    for settings in [TransactionSettings::default(), read_write()] {
        state.begin_with(settings).unwrap();
        assert_eq!(state.begin().unwrap_err().code.name, "rtdb.session/tx-already-open");
        assert_eq!(state.execute_operation(insert()).await.unwrap_err().code, rtdb_trust::principal::errors::DATABASE_NOT_GRANTED);
        assert_eq!(state.status(), TransactionStatus::Failed);
        assert_eq!(state.begin().unwrap_err().code.name, "rtdb.session/tx-failed");
        assert_eq!(state.commit_tx(None).await.unwrap_err().code.name, "rtdb.session/tx-failed", "a commit answers for no write that is missing");
        assert_eq!(state.status(), TransactionStatus::Idle);
    }
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_transport_can_judge_the_read_of_a_transaction_while_a_statement_runs() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    let watch = state.held_watch();
    assert!(!watch.holds());
    for access in [TransactionSettings { access: Some(AccessSettings::ReadOnly(ReadOnlySettings::default())), ..Default::default() }, read_write()] {
        state.renew_work();
        state.begin_with(access).unwrap();
        state.read_basis().await.unwrap();
        assert!(watch.holds());
        watch.judge().await.unwrap();
        watch.stop();
        assert!(state.work().is_cancelled());
        state.rollback_tx().unwrap();
        assert!(!watch.holds());
    }
    state.renew_work();
    state.execute_operation(rtdb_tx_contract::values::TxOp::sql("INSERT INTO docs (_id) VALUES (1)".into(), None)).await.unwrap();
    watch.stop();
    assert!(!state.work().is_cancelled(), "nothing stops a write that its writer has");
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_read_only_await_override_shadows_the_connection_token_only_within_its_transaction() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    let token = encode_tx_basis(&TxBasis { databases: BTreeMap::from([("rtdb".into(), vec![TxId(8)])]) });
    let local = encode_tx_basis(&TxBasis { databases: BTreeMap::from([("rtdb".into(), vec![TxId(9)])]) });
    state.set_await_token(Some(token.clone())).unwrap();
    state.begin_with(TransactionSettings { access: Some(AccessSettings::ReadOnly(ReadOnlySettings { await_token: OptionUpdate::Set(local.clone()), ..Default::default() })), ..Default::default() }).unwrap();
    assert_eq!(state.effective_await_token().unwrap().as_deref(), Some(local.as_str()));
    state.read_basis().await.unwrap();
    assert_eq!(state.effective_await_token().unwrap().as_deref(), Some(local.as_str()));
    state.rollback_tx().unwrap();
    assert_eq!(state.effective_await_token().unwrap().as_deref(), Some(token.as_str()));
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn discard_all_clears_the_last_submitted_transaction_with_its_await_token() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    state.execute_operation(insert()).await.unwrap();
    assert!(state.last_submitted().is_some());
    assert!(state.effective_await_token().unwrap().is_some());
    state.reset().unwrap();
    assert!(state.last_submitted().is_none());
    assert!(state.effective_await_token().unwrap().is_none());
    drop(session);
    placed.stop().await;
}

/// The client key of the order `name`, valid until `not_after`.
fn order_key(name: &[u8], not_after: Timestamp) -> ClientKey {
    let mut nonce = [0; 16];
    nonce[..name.len()].copy_from_slice(name);
    ClientKey::until(not_after, &nonce).unwrap()
}

fn keyed(name: &[u8]) -> TransactionSettings {
    let key = order_key(name, Timestamp::MAX);
    TransactionSettings { access: Some(AccessSettings::ReadWrite(ReadWriteSettings { key: Some(key), ..ReadWriteSettings::default() })), ..Default::default() }
}

fn read_only() -> TransactionSettings { TransactionSettings { access: Some(AccessSettings::ReadOnly(ReadOnlySettings::default())), ..Default::default() } }

#[tokio::test]
async fn a_retry_key_is_held_by_the_writing_transaction_and_fixed_from_its_first_statement() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    state.begin_with(keyed(b"order-1")).unwrap();
    let TxnState::Writing(tx) = state.txn() else { panic!("a keyed transaction writes") };
    assert_eq!(*tx.key().unwrap(), order_key(b"order-1", Timestamp::MAX));
    let refused = state.set_transaction(read_only()).unwrap_err();
    assert_eq!(refused.code, KEYED_READ_ONLY);
    assert_eq!(refused.code.detail, Some(public::TRANSACTION_CHARACTERISTICS_FIXED));
    assert!(state.is_read_write());
    state.set_transaction(read_write()).unwrap();
    let TxnState::Writing(tx) = state.txn() else { panic!("a keyed transaction writes") };
    assert_eq!(*tx.key().unwrap(), order_key(b"order-1", Timestamp::MAX));
    state.execute_operation(insert()).await.unwrap();
    let late = state.set_transaction(keyed(b"order-2")).unwrap_err();
    assert_eq!(late.code, LATE_KEY);
    assert_eq!(late.code.detail, Some(public::TRANSACTION_CHARACTERISTICS_FIXED));
    let TxnState::Writing(tx) = state.txn() else { panic!("a refused change leaves the transaction writing") };
    assert_eq!(*tx.key().unwrap(), order_key(b"order-1", Timestamp::MAX));
    state.rollback_tx().unwrap();
    assert!(matches!(state.txn(), TxnState::Idle));
    drop(session);
    placed.stop().await;
}

fn keyed_until(name: &[u8], not_after: Timestamp) -> TransactionSettings {
    let key = order_key(name, not_after);
    TransactionSettings { access: Some(AccessSettings::ReadWrite(ReadWriteSettings { key: Some(key), ..ReadWriteSettings::default() })), ..Default::default() }
}

/// The first send may have been applied, so no refusal of the second one says that nothing was.
#[tokio::test]
async fn a_refusal_before_the_commit_leaves_the_client_key_open() {
    let (placed, mut session) = opened().await;
    let not_after = in_ten_minutes();
    assert!(commit_keyed(&mut session, b"order-11", not_after, insert()).await.committed());
    let broken = || TxOp::sql("INSERT INTO".into(), None);
    // The failure of a write has the key looked up, so a key that nobody used says that nothing was applied.
    for (settings, effect) in [
        (keyed_until(b"order-11", not_after), OutcomeEffect::MayHaveApplied), (keyed_until(b"order-12", not_after), OutcomeEffect::NotApplied),
        (read_write(), OutcomeEffect::NotApplied),
    ] {
        let state = session.state_mut();
        state.begin_with(settings).unwrap();
        let failed = state.execute_operation(broken()).await.unwrap_err();
        assert_eq!(failed.effect(), effect, "a write that is not staged");
        assert_eq!(failed.context.contains_key("recorded-tx-id"), effect == OutcomeEffect::MayHaveApplied, "the transaction that stands");
        assert_eq!(state.execute_operation(insert()).await.unwrap_err().effect(), effect, "a write after the failure");
        assert_eq!(state.failure_is_told(), effect == OutcomeEffect::NotApplied);
        assert_eq!(state.commit_tx(None).await.unwrap_err().effect(), effect, "the commit of a failed transaction");
    }
    let state = session.state_mut();
    state.begin_with(keyed_until(b"order-12", not_after)).unwrap();
    assert_eq!(state.set_transaction(read_only()).unwrap_err().effect(), OutcomeEffect::MayHaveApplied, "nobody has looked the key up");
    assert_eq!(state.begin_with(keyed_until(b"order-13", not_after)).unwrap_err().effect(), OutcomeEffect::MayHaveApplied);
    let lost = rtdb_value::error::Anomaly::from_code(rtdb_session::errors::STATEMENT_KIND, "a read");
    assert_eq!(state.of_transaction(lost).effect(), OutcomeEffect::MayHaveApplied, "a read that fails in the transaction");
    state.abandon();
    assert_eq!(ids(&mut session, "docs").await, [Value::I64(1)]);
    drop(session);
    placed.stop().await;
}

/// Ten minutes past the placed node's clock start, within the writer's retry window.
fn in_ten_minutes() -> Timestamp { Timestamp(1_000_000 + 600_000_000) }

async fn commit_keyed(session: &mut Session, name: &[u8], not_after: Timestamp, operation: TxOp) -> rtdb_tx_contract::transaction_result::TransactionResult {
    let state = session.state_mut();
    state.begin_with(keyed_until(name, not_after)).unwrap();
    state.execute_operation(operation).await.unwrap();
    match state.commit_tx(None).await.unwrap() {
        CommitResult::Executed(result) => result,
        other => panic!("a keyed commit is executed: {other:?}"),
    }
}

#[tokio::test]
async fn a_keyed_commit_resent_under_its_key_is_answered_its_decision_and_another_body_is_refused() {
    let (placed, mut session) = opened().await;
    let not_after = in_ten_minutes();
    let first = commit_keyed(&mut session, b"order-9", not_after, insert()).await;
    assert!(first.committed());
    let again = commit_keyed(&mut session, b"order-9", not_after, insert()).await;
    assert!(again.committed());
    assert_eq!(again.tx_key(), first.tx_key(), "the resend reaches the writer under the same key and is answered its decision");
    let other = commit_keyed(&mut session, b"order-9", not_after, TxOp::sql("INSERT INTO docs (_id, value) VALUES (2, 2)".into(), None)).await;
    assert!(!other.committed());
    assert_eq!(other.error().unwrap().code.name, "rtdb/idempotency-conflict");
    assert_eq!(other.tx_key(), first.tx_key(), "the refusal names the decided transaction");
    assert_eq!(ids(&mut session, "docs").await, [Value::I64(1)]);
    let fresh = commit_keyed(&mut session, b"order-10", not_after, TxOp::sql("INSERT INTO docs (_id, value) VALUES (3, 3)".into(), None)).await;
    assert!(fresh.committed());
    assert_ne!(fresh.tx_key(), first.tx_key());
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn while_control_is_silent_a_keyed_commit_gets_only_the_receipt_of_its_own_request() {
    use rtdb_auth::{PolicyGrant, Right, RightSet};
    use rtdb_value::error::UnavailableKind;

    let placed = Placed::start(local()).await;
    let control = Arc::new(SilentControl::default());
    let node = placed.node.clone().with_key_births(Arc::clone(&control) as Arc<dyn rtdb_session::key_births::KeyBirths>);
    let owner = session_principal(&placed).await;
    let not_after = in_ten_minutes();
    let mut session = node.session("rtdb", Arc::clone(&owner)).unwrap();
    let first = commit_keyed(&mut session, b"order-9", not_after, insert()).await;
    assert!(first.committed());

    control.answers(false);
    let again = commit_keyed(&mut session, b"order-9", not_after, insert()).await;
    assert!(again.committed());
    assert_eq!(again.tx_key(), first.tx_key());

    let rights = RightSet::only(Right::Read).with(Right::Write).with(Right::ReadProtected);
    let stranger = authz::configured_principal("other", [("*".into(), PolicyGrant::rights(rights))].into(), placed.node.memory()).await;
    let second = || TxOp::sql("INSERT INTO docs (_id, value) VALUES (2, 2)".into(), None);
    for (principal, name, operation) in [(&owner, b"order-9".as_slice(), second()), (&owner, b"order-10".as_slice(), second()), (&stranger, b"order-9".as_slice(), insert())] {
        let mut session = node.session("rtdb", Arc::clone(principal)).unwrap();
        let state = session.state_mut();
        state.begin_with(keyed_until(name, not_after)).unwrap();
        state.execute_operation(operation).await.unwrap();
        let refused = state.commit_tx(None).await.err().expect("another request, a new key or another caller");
        assert_eq!(refused.kind, Kind::Unavailable(UnavailableKind::Unavailable));
        assert!(refused.prior_use_unknown());
    }
    let state = session.state_mut();
    assert!(state.last_submitted().is_some());
    state.begin_with(keyed_until(b"order-10", not_after)).unwrap();
    state.execute_operation(second()).await.unwrap();
    assert!(state.commit_tx(None).await.err().expect("a new key").prior_use_unknown());
    assert!(state.last_submitted().is_none(), "the decision of an earlier transaction is no answer for one of unknown outcome");
    assert_eq!(ids(&mut session, "docs").await, [Value::I64(1)]);
    drop(session);
    drop(node);
    placed.stop().await;
}

/// Key bindings whose bind lasts longer than the proof of the account that asks, which the provider then answers for.
struct SlowBirths {
    issuer: Arc<rtdb_auth::test_issuer::TestIssuer>,
    then: rtdb_auth::test_issuer::IssuerAnswer,
    lasts: std::time::Duration,
    binds: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl rtdb_session::key_births::KeyBirths for SlowBirths {
    async fn bind(&self, _: &rtdb_auth::Principal, _: &rtdb_domain::retry_identity::RetryIdentity, _: [u8; 16], _: Option<&rtdb_tx_contract::transaction_api::request::Anchor>) -> Result<rtdb_session::key_births::KeyOrigin> {
        self.binds.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.issuer.answers(self.then);
        tokio::time::sleep(self.lasts).await;
        Ok(rtdb_session::key_births::KeyOrigin::Current)
    }

    async fn resolve(&self, _: &rtdb_auth::Principal, _: &rtdb_domain::retry_identity::RetryIdentity, _: [u8; 16], _: Option<&rtdb_tx_contract::transaction_api::request::Anchor>) -> Result<rtdb_session::key_births::KeyOrigin> {
        panic!("a commit binds its key")
    }

    async fn original_receipt(&self, _: &rtdb_auth::Principal, _: &rtdb_domain::retry_identity::RetryIdentity, _: rtdb_storage_encoding::coord::DatabaseId) -> Result<rtdb_session::key_births::OriginalReceipt> {
        panic!("no key is rebound")
    }
}

#[tokio::test]
async fn a_keyed_commit_whose_bind_outlives_the_account_applies_nothing() {
    use rtdb_auth::test_issuer::{IssuerAnswer, TestIssuer};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    for (then, applied) in [(IssuerAnswer::Vouches, true), (IssuerAnswer::Refuses, false)] {
        let (placed, mut owner) = opened().await;
        let kept = TxOp::sql("INSERT INTO docs (_id, value) VALUES (0, 0)".into(), None);
        assert!(owner.state_mut().execute_tx(vec![kept], AutonomousTxOptions::default()).await.unwrap().committed());
        let proof_age = Duration::from_secs(1);
        let (issuer, account) = TestIssuer::login(rtdb_effects::system::monotonic(), rtdb_effects::system::wall(), proof_age).await;
        let births = Arc::new(SlowBirths { issuer, then, lasts: proof_age + Duration::from_millis(100), binds: AtomicUsize::new(0) });
        let node = placed.node.clone().with_key_births(Arc::clone(&births) as Arc<dyn rtdb_session::key_births::KeyBirths>);
        let mut session = node.session("rtdb", account).unwrap();
        let state = session.state_mut();
        state.begin_with(keyed_until(b"order-9", in_ten_minutes())).unwrap();
        state.execute_operation(insert()).await.unwrap();
        let answer = state.commit_tx(None).await;
        assert_eq!(births.binds.load(Ordering::Relaxed), 1, "{then:?}");
        if applied {
            assert!(matches!(answer.unwrap(), CommitResult::Executed(result) if result.committed()));
            assert_eq!(ids(&mut owner, "docs").await, [Value::I64(0), Value::I64(1)]);
        } else {
            let refused = answer.err().expect("the account ended while its key was bound");
            assert_eq!(refused.code, rtdb_auth::errors::REFRESH_FAILED);
            assert_eq!(ids(&mut owner, "docs").await, [Value::I64(0)]);
        }
        drop((session, owner));
        drop(node);
        placed.stop().await;
    }
}

#[tokio::test]
async fn a_key_past_the_writer_s_window_is_refused_and_applies_nothing() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    state.begin_with(keyed(b"order-11")).unwrap();
    state.execute_operation(insert()).await.unwrap();
    let refused = state.commit_tx(None).await.unwrap_err();
    assert_eq!(refused.code.name, "rtdb/key-window-too-long");
    assert!(matches!(session.state().txn(), TxnState::Idle));
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn the_commit_of_a_failed_transaction_is_refused_and_leaves_the_session_usable() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    state.begin().unwrap();
    state.execute_operation(insert()).await.unwrap();
    state.fail_transaction();
    let refused = state.commit_tx(None).await.unwrap_err();
    assert_eq!(refused.code.name, "rtdb.session/tx-failed");
    assert_eq!(state.status(), TransactionStatus::Idle);
    assert!(state.last_submitted().is_none());
    state.execute_operation(TxOp::sql("INSERT INTO docs (_id, value) VALUES (2, 2)".into(), None)).await.unwrap();
    assert_eq!(ids(&mut session, "docs").await, [Value::I64(2)]);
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
    assert_eq!(refused.code, CHARACTERISTICS_FIXED);
    state.rollback_tx().unwrap();
    assert_eq!(state.status(), TransactionStatus::Idle);
    drop(session);
    placed.stop().await;
}

#[derive(Default)]
struct Metrics { durations: parking_lot::Mutex<Vec<ExecutionTimer>>, errors: parking_lot::Mutex<Vec<ExecutionError>> }
impl ExecutionObserver for Metrics {
    fn record_duration(&self, timer: ExecutionTimer, _: std::time::Duration) { self.durations.lock().push(timer); }
    fn record_error(&self, error: ExecutionError) { self.errors.lock().push(error); }
}

impl Metrics {
    fn transactions(&self) -> Vec<ExecutionTimer> {
        self.durations.lock().iter().copied()
            .filter(|timer| matches!(timer, ExecutionTimer::TxSubmit | ExecutionTimer::TxExecute)).collect()
    }
    fn transaction_errors(&self) -> usize { self.errors.lock().iter().filter(|error| **error == ExecutionError::Transaction).count() }
}

/// Holds all but `headroom` bytes of `memory`, so that a session's next larger charge is refused.
fn squeeze(memory: &Arc<rtdb_budget::memory::MemoryBudget>, headroom: usize) -> Arc<rtdb_budget::memory::MemoryReservation> {
    memory.reserve(memory.limit_bytes() - memory.used_bytes() - headroom).unwrap()
}

fn failing_assertion() -> TxOp { TxOp::sql("ASSERT FALSE".into(), None) }

async fn ids(session: &mut Session, table: &str) -> Vec<Value> {
    let mut cursor: QueryCursor = session.query_sql(&format!("SELECT _id FROM {table} ORDER BY _id"), vec![]).await.unwrap();
    let mut ids = Vec::new();
    while let Some(batch) = cursor.next_batch().await.unwrap() {
        let batch = batch.as_record_batch();
        for row in 0..batch.num_rows() { ids.push(read_value(batch.schema().field(0), batch.column(0).as_ref(), row).unwrap()); }
    }
    ids
}

#[tokio::test]
async fn the_inspection_basis_of_a_declared_read_only_transaction_is_fresh_until_its_first_read_pins_it() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    state.submit_tx(vec![insert()], AutonomousTxOptions::default()).await.unwrap();
    state.begin_with(read_only()).unwrap();
    let first = state.inspection_basis().unwrap();
    assert_eq!(state.status(), TransactionStatus::Pending);
    assert_ne!(state.inspection_basis().unwrap(), first);
    let pinned = state.read_basis().await.unwrap();
    assert_eq!(state.inspection_basis().unwrap(), pinned);
    assert_eq!(state.status(), TransactionStatus::Reading);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn transaction_metrics_distinguish_asynchronous_submission_and_failed_execution() {
    let metrics = Arc::new(Metrics::default());
    let placed = Placed::start(NodeServices { execution_observer: Some(metrics.clone()), ..local() }).await;
    let mut session = placed.node.session("rtdb", placed::principal().await).unwrap();
    let state = session.state_mut();
    state.submit_tx(vec![insert()], AutonomousTxOptions::default()).await.unwrap();
    assert_eq!(metrics.transactions(), [ExecutionTimer::TxSubmit]);
    let failure = state.execute_tx(vec![failing_assertion()], AutonomousTxOptions::default()).await.unwrap_err();
    assert_eq!(failure.code.name, "rtdb.resolve/assert-failed");
    assert!(state.last_submitted().unwrap().committed());
    assert_eq!(metrics.transactions(), [ExecutionTimer::TxSubmit, ExecutionTimer::TxExecute]);
    assert_eq!(metrics.transaction_errors(), 1);
    state.begin().unwrap();
    state.execute_operation(insert()).await.unwrap();
    state.rollback_tx().unwrap();
    assert_eq!(metrics.transactions().len(), 2);
    assert_eq!(metrics.transaction_errors(), 1);
    drop(session);
    placed.stop().await;
}

/// A successor may have defined a table that this node's catalog lacks, so no statement is prepared against that catalog.
#[tokio::test]
async fn a_deposed_writer_prepares_no_statement_against_its_old_catalog() {
    let (placed, mut session) = opened().await;
    session.state_mut().prepare_basis().await.unwrap();
    let _successor = placed.cell.writer(placed.database_id("rtdb"), 2).await;
    // The session waits for its database to come back, and no longer than this test needs.
    let prepared = tokio::time::timeout(std::time::Duration::from_secs(2), session.state_mut().prepare_basis()).await;
    assert!(!matches!(prepared, Ok(Ok(_))), "the old writer prepared a statement");
    drop(session);
}

#[tokio::test]
async fn preparation_and_unchecked_reads_leave_an_undeclared_transaction_unpinned() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    state.begin().unwrap();
    let prepared = state.prepare_basis().await.unwrap();
    assert_eq!(state.status(), TransactionStatus::Pending);
    let unchecked = state.unchecked_read_basis().await.unwrap();
    assert_ne!(prepared, unchecked);
    assert_eq!(state.status(), TransactionStatus::Pending);
    state.execute_operation(insert()).await.unwrap();
    assert_eq!(state.status(), TransactionStatus::Writing);
    assert!(state.unchecked_read_basis().await.is_ok());
    assert!(state.read_basis().await.is_ok());
    state.rollback_tx().unwrap();
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn unchecked_reads_pin_a_declared_read_only_transaction_but_preparation_does_not() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    state.begin_with(read_only()).unwrap();
    state.prepare_basis().await.unwrap();
    assert_eq!(state.status(), TransactionStatus::Pending);
    let first = state.unchecked_read_basis().await.unwrap();
    assert_eq!(state.status(), TransactionStatus::Reading);
    placed.clock.advance(std::time::Duration::from_secs(1));
    assert_eq!(state.unchecked_read_basis().await.unwrap(), first);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn an_autonomous_transaction_writes_its_target_database_and_keeps_the_session_database() {
    let (placed, mut session) = opened().await;
    placed.attach("other").await;
    let state = session.state_mut();
    let tx = state.submit_tx(vec![insert()], AutonomousTxOptions { database: Some("other".into()), ..Default::default() }).await.unwrap();
    assert_eq!(state.database(), "rtdb");
    let basis = decode_tx_basis(&state.effective_await_token().unwrap().unwrap()).unwrap();
    assert_eq!(basis.databases, BTreeMap::from([("other".into(), vec![tx.tx_id()])]));
    let missing = session.query_sql("SELECT _id FROM docs", vec![]).await.err().expect("no write created docs");
    assert_eq!(missing.code.name, "rtdb.plan/table-not-found");
    session.state_mut().set_database("other").unwrap();
    assert_eq!(ids(&mut session, "docs").await, [Value::I64(1)]);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn autonomous_execution_refuses_a_false_assertion_and_an_open_transaction() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    let failure = state.execute_tx(vec![failing_assertion()], AutonomousTxOptions::default()).await.unwrap_err();
    assert_eq!(failure.code.name, "rtdb.resolve/assert-failed");
    assert!(state.last_submitted().is_none());
    state.begin().unwrap();
    assert_eq!(state.submit_tx(vec![insert()], AutonomousTxOptions::default()).await.unwrap_err().code.name, "rtdb.session/tx-already-in-progress");
    state.rollback_tx().unwrap();
    let missing = session.query_sql("SELECT _id FROM docs", vec![]).await.err().expect("no write created docs");
    assert_eq!(missing.code.name, "rtdb.plan/table-not-found");
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn manual_mode_pins_each_transaction_at_its_first_read_while_autocommit_reads_are_fresh() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    state.set_auto_commit(false).await.unwrap();
    assert_eq!(state.status(), TransactionStatus::Idle);
    let first = state.read_basis().await.unwrap();
    placed.clock.advance(std::time::Duration::from_secs(1));
    assert_eq!(state.read_basis().await.unwrap(), first);
    state.rollback().unwrap();
    state.set_auto_commit(true).await.unwrap();
    let second = state.read_basis().await.unwrap();
    placed.clock.advance(std::time::Duration::from_secs(1));
    assert_ne!(state.read_basis().await.unwrap(), second);
    assert_eq!(state.status(), TransactionStatus::Idle);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn turning_autocommit_on_refuses_when_the_open_transaction_aborts() {
    let (placed, mut session) = opened().await;
    let not_after = in_ten_minutes();
    assert!(commit_keyed(&mut session, b"order-9", not_after, insert()).await.committed());
    let state = session.state_mut();
    state.set_auto_commit(false).await.unwrap();
    state.begin_with(keyed_until(b"order-9", not_after)).unwrap();
    state.execute_operation(TxOp::sql("INSERT INTO docs (_id, value) VALUES (2, 2)".into(), None)).await.unwrap();
    let refused = state.set_auto_commit(true).await.unwrap_err();
    assert_eq!(refused.code.name, "rtdb/idempotency-conflict");
    assert_eq!((state.auto_commit(), state.status()), (false, TransactionStatus::Idle));
    state.set_auto_commit(true).await.unwrap();
    assert_eq!(ids(&mut session, "docs").await, [Value::I64(1)]);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn an_asynchronous_commit_refuses_a_transaction_that_its_writer_aborted_and_keeps_the_floor() {
    let (placed, mut session) = opened().await;
    let not_after = in_ten_minutes();
    assert!(commit_keyed(&mut session, b"order-9", not_after, insert()).await.committed());
    let state = session.state_mut();
    state.submit_tx(vec![TxOp::sql("INSERT INTO docs (_id, value) VALUES (3, 3)".into(), None)], AutonomousTxOptions::default()).await.unwrap();
    let floor = state.effective_read_floor().cloned();
    state.begin_with(keyed_until(b"order-9", not_after)).unwrap();
    state.execute_operation(TxOp::sql("INSERT INTO docs (_id, value) VALUES (2, 2)".into(), None)).await.unwrap();
    let refused = state.commit_tx(Some(CommitMode::Async)).await.unwrap().applied().unwrap_err();
    assert_eq!(refused.code.name, "rtdb/idempotency-conflict");
    assert_eq!(state.effective_read_floor().cloned(), floor, "the refusal names an earlier transaction");
    assert_eq!(ids(&mut session, "docs").await, [Value::I64(1), Value::I64(3)]);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn an_explicit_begin_buffers_its_writes_until_commit_even_in_autocommit() {
    let (placed, mut session) = opened().await;
    session.state_mut().begin().unwrap();
    session.state_mut().execute_operation(insert()).await.unwrap();
    assert!(session.state().auto_commit());
    assert!(session.state().last_submitted().is_none());
    session.state_mut().commit_tx(None).await.unwrap();
    assert!(session.state().last_submitted().unwrap().committed());
    assert_eq!(ids(&mut session, "docs").await, [Value::I64(1)]);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn an_empty_read_write_commit_submits_but_undeclared_and_read_only_commits_do_not() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    state.begin().unwrap();
    state.commit_tx(None).await.unwrap();
    state.begin_with(read_only()).unwrap();
    state.read_basis().await.unwrap();
    state.commit_tx(None).await.unwrap();
    assert!(state.last_submitted().is_none());
    state.begin_with(read_write()).unwrap();
    state.commit_tx(None).await.unwrap();
    assert!(state.last_submitted().unwrap().committed());
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn consecutive_sql_argument_batches_commit_every_row_and_an_empty_batch_writes_none() {
    let (placed, mut session) = opened().await;
    let memory = Arc::clone(placed.node.memory());
    let sql = "INSERT INTO foo (_id) VALUES (?)".to_owned();
    session.state_mut().begin().unwrap();
    for value in [1, 2] {
        let arguments = SqlArguments::from_rows(vec![vec![Value::I64(value)]], &memory).unwrap();
        session.state_mut().execute_operation(TxOp::sql(sql.clone(), Some(arguments))).await.unwrap();
    }
    session.state_mut().execute_operation(TxOp::sql("INSERT INTO foo (_id) VALUES (3)".into(), None)).await.unwrap();
    let empty = SqlArguments::new(vec![LogicalType::Scalar(ScalarType::I64)], vec![], &memory).unwrap();
    session.state_mut().execute_operation(TxOp::sql(sql, Some(empty))).await.unwrap();
    session.state_mut().commit_tx(None).await.unwrap();
    assert_eq!(ids(&mut session, "foo").await, [Value::I64(1), Value::I64(2), Value::I64(3)]);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn awaited_writes_merge_await_tokens_across_database_changes() {
    let (placed, mut session) = opened().await;
    placed.attach("other").await;
    let state = session.state_mut();
    state.execute_operation(insert()).await.unwrap();
    let first = state.last_submitted().unwrap().tx_key().tx_id;
    state.set_database("other").unwrap();
    state.execute_operation(insert()).await.unwrap();
    let second = state.last_submitted().unwrap().tx_key().tx_id;
    let token = decode_tx_basis(&state.effective_await_token().unwrap().unwrap()).unwrap();
    assert_eq!(token.databases, BTreeMap::from([("rtdb".into(), vec![first]), ("other".into(), vec![second])]));
    assert_eq!(ids(&mut session, "docs").await, [Value::I64(1)]);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_session_whose_commit_a_restore_undid_is_told_once_and_then_reads_the_restored_history() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    state.execute_operation(insert()).await.unwrap();
    let kept = state.last_submitted().unwrap().tx_key().system_time;
    let standing = state.effective_read_floor().cloned();
    state.execute_operation(TxOp::sql("INSERT INTO docs (_id, value) VALUES (2, 2)".into(), None)).await.unwrap();
    let undone = state.effective_read_floor().cloned();
    placed.seat("rtdb").maintenance().restore_to(kept).await.unwrap();

    let refusal = session.query_sql("SELECT _id FROM docs", vec![]).await.err().unwrap();
    assert_eq!(refusal.code.name, rtdb_value::error::CUT_UNDONE);
    assert_eq!(session.state().effective_read_floor(), None);
    assert_eq!(ids(&mut session, "docs").await, [Value::I64(1)]);

    session.state_mut().set_read_floor(undone.clone()).unwrap();
    assert_eq!(session.state_mut().prepare_basis().await.unwrap_err().code.name, rtdb_value::error::CUT_UNDONE);
    assert!(session.state_mut().prepare_basis().await.is_ok());
    session.state_mut().set_read_floor(undone).unwrap();
    assert_eq!(session.state_mut().handed_read_floor().await.unwrap_err().code.name, rtdb_value::error::CUT_UNDONE);
    assert_eq!(session.state_mut().handed_read_floor().await.unwrap(), None);

    session.state_mut().set_read_floor(standing.clone()).unwrap();
    assert_eq!(ids(&mut session, "docs").await, [Value::I64(1)]);
    assert_eq!(session.state().effective_read_floor().cloned(), standing, "the restored cut itself stands");
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_commit_mode_override_selects_submission_or_execution() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    let asynchronous = TransactionSettings { access: Some(AccessSettings::ReadWrite(ReadWriteSettings { asynchronous: OptionUpdate::Set(true), ..Default::default() })), ..Default::default() };
    state.begin_with(asynchronous.clone()).unwrap();
    state.execute_operation(insert()).await.unwrap();
    assert!(matches!(state.commit_tx(Some(CommitMode::Sync)).await.unwrap(), CommitResult::Executed(_)));
    state.begin_with(asynchronous).unwrap();
    let CommitResult::Submitted(submitted) = state.commit_tx(None).await.unwrap() else { panic!("the commit did not submit") };
    assert_eq!(state.last_submitted(), Some(&submitted.result));
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn an_over_budget_parameter_update_is_refused_and_leaves_the_parameter_and_charge() {
    let (placed, mut session) = opened().await;
    let memory = Arc::clone(placed.node.memory());
    let state = session.state_mut();
    state.set_parameter("application_name", Some("client".into())).unwrap();
    let retained = memory.used_bytes();
    let held = squeeze(&memory, 16 << 10);
    assert!(state.set_parameter("application_name", Some("x".repeat(64 << 10))).is_err());
    assert_eq!(state.settings().application_name(), Some("client"));
    drop(held);
    assert_eq!(memory.used_bytes(), retained);
    state.reset().unwrap();
    assert_eq!(state.application_name(), "client");
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn buffered_sql_holds_its_charge_until_rollback_or_commit_and_an_over_budget_statement_is_refused() {
    let (placed, mut session) = opened().await;
    let memory = Arc::clone(placed.node.memory());
    let state = session.state_mut();
    state.set_auto_commit(false).await.unwrap();
    let baseline = memory.used_bytes();
    state.execute_operation(TxOp::sql(format!("INSERT INTO docs (_id, value) VALUES (1, '{}')", "x".repeat(64 << 10)), None)).await.unwrap();
    assert!(memory.used_bytes() >= baseline + (64 << 10));
    let held = squeeze(&memory, 16 << 10);
    let oversized = TxOp::sql(format!("INSERT INTO docs (_id, value) VALUES (2, '{}')", "x".repeat(64 << 10)), None);
    assert!(state.execute_operation(oversized).await.is_err());
    drop(held);
    state.rollback_tx().unwrap();
    assert!(memory.used_bytes() < baseline + (64 << 10));
    state.execute_operation(insert()).await.unwrap();
    state.commit_tx(None).await.unwrap();
    assert!(state.effective_await_token().unwrap().is_some());
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_pinned_read_basis_and_its_transaction_token_release_their_charge_on_rollback() {
    let (placed, mut session) = opened().await;
    let memory = Arc::clone(placed.node.memory());
    let state = session.state_mut();
    let baseline = memory.used_bytes();
    let snapshot = "rtdb-snapshot:".to_owned() + &"0".repeat(64 << 10);
    state.begin_with(TransactionSettings { access: Some(AccessSettings::ReadOnly(ReadOnlySettings {
        snapshot_token: OptionUpdate::Set(snapshot), ..Default::default()
    })), ..Default::default() }).unwrap();
    assert!(memory.used_bytes() >= baseline + (64 << 10));
    state.rollback_tx().unwrap();
    assert!(memory.used_bytes() < baseline + (64 << 10));
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_pinned_clock_keeps_sub_microseconds_and_the_writer_assigns_system_time() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    let clock = Instant::new(1, 999).unwrap();
    state.begin_with(TransactionSettings { access: Some(AccessSettings::ReadOnly(ReadOnlySettings { clock_time: OptionUpdate::Set(clock), ..Default::default() })), ..Default::default() }).unwrap();
    let basis = state.read_basis().await.unwrap();
    assert_eq!(basis.current_time, clock);
    placed.clock.advance(std::time::Duration::from_secs(1));
    assert_eq!(state.read_basis().await.unwrap(), basis);
    state.rollback_tx().unwrap();
    let before = placed.head("rtdb").await.applied_version();
    let requested = AutonomousTxOptions { system_time: Some(Timestamp(60_000_000)), ..Default::default() };
    let error = state.execute_tx(vec![insert()], requested).await.unwrap_err();
    assert_eq!(error.code, rtdb_resolve::errors::SYSTEM_TIME);
    assert_eq!(placed.head("rtdb").await.applied_version(), before);

    let writer_time = Timestamp(12_345_678);
    placed.cell.set_keeper_interval(writer_time.0 - 1, writer_time.0);
    placed.clock.set(writer_time.0);
    placed.clock.hold(true);
    let result = state.execute_tx(vec![insert()], AutonomousTxOptions::default()).await.unwrap();
    assert!(result.committed());
    assert_eq!(result.tx_key().system_time, writer_time);
    assert_eq!(ids(&mut session, "docs").await, [Value::I64(1)]);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn autocommit_reads_take_a_fresh_clock_reading_while_a_read_only_transaction_keeps_its_pinned_one() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    let fresh = state.read_basis().await.unwrap().current_time;
    assert_ne!(state.read_basis().await.unwrap().current_time, fresh);
    state.begin_with(read_only()).unwrap();
    let pinned = state.read_basis().await.unwrap();
    placed.clock.advance(std::time::Duration::from_secs(1));
    assert_eq!(state.read_basis().await.unwrap(), pinned);
    state.rollback_tx().unwrap();
    assert_ne!(state.read_basis().await.unwrap().current_time, pinned.current_time);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_statement_timeout_bounds_a_commit_and_a_commit_past_it_is_not_applied() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    assert_eq!(state.settings().statement_timeout(), None);
    state.set_parameter("statement_timeout", Some("1ms".into())).unwrap();
    assert_eq!(state.settings().statement_timeout(), Some(std::time::Duration::from_millis(1)));
    let lapsed = state.execute_operation(insert()).await.unwrap_err();
    assert_eq!(lapsed.kind, Kind::Interrupted(rtdb_value::error::InterruptedKind::DeadlineExceeded));
    assert!(state.last_submitted().is_none());
    state.set_parameter("statement_timeout", None).unwrap();
    assert_eq!(state.settings().statement_timeout(), None);
    state.execute_operation(insert()).await.unwrap();
    assert!(state.last_submitted().is_some());
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn settings_are_replaced_whole_and_an_unchanged_set_keeps_their_identity() {
    let (placed, mut session) = opened().await;
    let handle = session.state().settings_handle();
    let state = session.state_mut();
    state.set_parameter("search_path", Some("public".into())).unwrap();
    assert!(handle.matches(state), "setting a value the session already holds replaces nothing");
    state.set_parameter("datestyle", Some("ISO".into())).unwrap();
    assert!(!handle.matches(state));
    assert_eq!(state.settings().user_guc("datestyle"), Some("ISO"));
    state.set_parameter("datestyle", None).unwrap();
    assert_eq!(state.settings().user_guc("datestyle"), None);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn an_image_carries_settings_and_read_floor_into_a_restored_session_and_never_an_open_transaction() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    state.set_timezone("Europe/Paris").unwrap();
    state.set_parameter("search_path", Some("app, public".into())).unwrap();
    state.set_parameter("statement_timeout", Some("5s".into())).unwrap();
    state.set_parameter("datestyle", Some("ISO".into())).unwrap();
    state.set_application_name("client").unwrap();
    state.execute_operation(insert()).await.unwrap();
    let written = state.last_submitted().unwrap().tx_key().tx_id;
    let image = state.image().unwrap();
    assert_eq!(image.read_floor.basis_for(&placed.node.database_id("rtdb").unwrap()).unwrap().position(), u64::try_from(written.0).unwrap());
    state.begin().unwrap();
    assert_eq!(state.image().unwrap_err().code.name, "rtdb.session/image-requires-idle");
    state.rollback_tx().unwrap();

    let mut restored = placed.node.session("rtdb", session_principal(&placed).await).unwrap();
    restored.state_mut().restore(image.clone()).unwrap();
    assert_eq!(restored.state().settings(), session.state().settings());
    assert_eq!(restored.state().effective_timezone(), "Europe/Paris");
    let token = decode_tx_basis(&restored.state().effective_await_token().unwrap().unwrap()).unwrap();
    assert_eq!(token.databases, BTreeMap::from([("rtdb".into(), vec![written])]));
    assert_eq!(restored.state().image().unwrap(), image);
    restored.state_mut().begin().unwrap();
    assert_eq!(restored.state_mut().restore(image).unwrap_err().code.name, "rtdb.session/image-requires-idle");
    drop((session, restored));
    placed.stop().await;
}

#[tokio::test]
async fn handoff_retains_the_floors_of_unattached_databases() {
    let (placed, mut session) = opened().await;
    let state = session.state_mut();
    state.execute_operation(insert()).await.unwrap();
    let local = placed.node.database_id("rtdb").unwrap();
    let unattached = [0xff; 16];
    assert_ne!(unattached, local);
    let mut image = state.image().unwrap();
    let acknowledged = image.read_floor.basis_for(&local).unwrap();
    let floor = rtdb_storage_encoding::coord::Cut::new(unattached, 42);
    image.read_floor = Default::default();
    image.read_floor.advance(rtdb_storage_encoding::coord::Cut::new(local, 0));
    image.read_floor.advance(floor);

    state.restore(image).unwrap();

    let restored = state.image().unwrap();
    assert_eq!(restored.read_floor.basis_for(&local), Some(acknowledged));
    assert_eq!(restored.read_floor.basis_for(&unattached), Some(floor));
    let token = state.effective_await_token().unwrap().unwrap();
    let basis = decode_tx_basis(&token).unwrap();
    assert_eq!(basis.databases, BTreeMap::from([("rtdb".into(), vec![state.last_submitted().unwrap().tx_key().tx_id])]));
    drop(session);
    placed.stop().await;
}
