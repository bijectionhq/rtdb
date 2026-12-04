use rtdb_types::StructFields;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, atomic::{AtomicBool, AtomicI64, Ordering}};
use std::time::Duration;

use async_trait::async_trait;
use futures::FutureExt;
use rtdb_columnar::read_value;
use rtdb_format::database::proto::DatabaseConfig;
use rtdb_maintenance::CollectionObserver;
use rtdb_node::*;
use rtdb_plan::{CatalogUser, CatalogUsers};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_query::QueryCursor;
use rtdb_tx::{Documents, SqlArguments, TransactionAuthorization, TxOp};
use rtdb_types::{Anomaly, EntityId, Result, TableRef, Timestamp, TxBasis, TxId, Value};
use tokio::sync::Semaphore;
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
/// The identities, observer and catalog providers every placed node here runs under.
fn local() -> NodeServices {
    NodeServices::local(Arc::new(Authority), Arc::new(Observer), Arc::new(CatalogFixtures), Arc::new(CatalogFixtures))
}
/// A placed node with `xtdb` attached.
async fn placed() -> Placed { Placed::start(local()).await }

#[tokio::test]
async fn waiting_for_a_local_detach_resolves_when_its_teardown_finishes() {
    let placed = Placed::empty(local()).await;
    let node = &placed.node;
    tokio::time::timeout(Duration::from_secs(5), node.catalog().detached("shop")).await.unwrap();
    placed.attach("shop").await;

    node.detach_local("shop".into()).await.unwrap();
    let catalog = Arc::clone(node.catalog());
    let waiter = tokio::spawn(async move { catalog.detached("shop").await });
    tokio::time::timeout(Duration::from_secs(5), waiter).await.unwrap().unwrap();
    assert!(!node.catalog().is_draining("shop"));
    placed.attach("shop").await;
    placed.stop().await;
}

#[tokio::test]
async fn a_placed_session_cannot_reopen_a_replaced_database() {
    let placed = Placed::empty(local()).await;
    let node = &placed.node;
    placed.attach("shop").await;
    let mut original = node.session("shop", Arc::new(Authority)).unwrap();
    let result = original.query_sql("SELECT 1", vec![]).await.unwrap();
    assert_eq!(rows(result).await, [vec![Value::I64(1)]]);

    node.detach_local("shop".into()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while node.catalog().is_draining("shop") { tokio::task::yield_now().await; }
    }).await.unwrap();
    placed.attach("shop").await;
    let mut replacement = node.session("shop", Arc::new(Authority)).unwrap();
    assert_eq!(rows(replacement.query_sql("SELECT 2", vec![]).await.unwrap()).await, [vec![Value::I64(2)]]);
    let Err(error) = original.query_sql("SELECT 3", vec![]).await else {
        panic!("the stale session opened a query on the replacement");
    };
    assert_eq!(error.code, rtdb_types::NOT_HELD);
    let error = original.state_mut().submit_tx(Vec::new(), Default::default()).await.unwrap_err();
    assert_eq!(error.code, rtdb_types::NOT_HELD);
    drop((original, replacement));
    placed.stop().await;
}

#[tokio::test]
async fn a_placed_session_waits_for_its_own_await_basis() {
    let placed = Placed::empty(local()).await;
    let node = &placed.node;
    for name in ["shop", "other"] {
        placed.attach(name).await;
    }
    let mut session = node.session("shop", Arc::new(Authority)).unwrap();
    let other_basis = rtdb_format::basis::encode_tx_basis(&TxBasis {
        databases: BTreeMap::from([("other".into(), vec![TxId(1_000_000)])]),
    });
    session.state_mut().set_await_token(Some(other_basis)).unwrap();
    let query = tokio::time::timeout(Duration::from_secs(1), session.query_sql("SELECT 1", vec![])).await.unwrap().unwrap();
    assert_eq!(rows(query).await, [vec![Value::I64(1)]]);
    for sql in ["SHOW latest_completed_txs", "SHOW latest_submitted_msg_ids", "SHOW latest_processed_msg_ids"] {
        let statement = rtdb_sql::parse_control(sql, &Default::default()).unwrap().unwrap();
        let token = session.state().cancellation().child_token();
        let ControlResult::Rows(result) = session.execute_control(&statement, &[], &token).await.unwrap() else {
            panic!("expected transaction status for {sql}");
        };
        let reported = rows(result).await;
        assert_eq!(reported.len(), 1);
        assert_eq!(reported[0][0], Value::Utf8("shop".into()));
    }
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn database_metric_provider_uses_current_catalog_without_retaining_node_lifetime() {
    let placed = placed().await;
    let provider = placed.node.metrics_provider().unwrap();
    let snapshot = provider.metrics().unwrap();
    assert!(snapshot.rows().iter().any(|metric| matches!(metric, CatalogMetric::Gauge { name, tags, value, .. } if name == "node.tx.latestCompletedTxId" && *value == -1.0 && tags.get("db").is_some_and(|name| name == "xtdb"))));
    assert!(snapshot.rows().iter().any(|metric| matches!(metric, CatalogMetric::Gauge { name, value, .. } if name == "xtdb.block.last_upload_time" && *value == 0.0)));
    placed.stop().await;
    assert!(provider.metrics().unwrap().rows().is_empty());
    assert!(!snapshot.rows().is_empty());
}

#[cfg(feature = "checkpoint-bench")]
#[tokio::test]
async fn checkpoint_bench_reports_distinct_database_execution_reservations() {
    let placed = placed().await;
    let node = &placed.node;
    placed.attach("other").await;
    for (name, id) in [("xtdb", 1), ("other", 2)] {
        let mut session = node.session(name, Arc::new(Authority)).unwrap();
        let transaction = session.state_mut().execute_tx(vec![put(&node, id, 42)], AutonomousTxOptions::default()).await.unwrap();
        assert!(transaction.committed());
    }

    let provider = node.metrics_provider().unwrap();
    let execution = || -> BTreeMap<_, _> {
        let snapshot = provider.metrics().unwrap();
        snapshot.rows().iter().filter_map(|metric| match metric {
            CatalogMetric::Gauge { name, tags, value, .. }
                if name == "xtdb.allocator.memory.allocated" && tags.get("allocator").is_some_and(|allocator| allocator == "database-execution") =>
                Some((tags.get("database").unwrap().clone(), *value)),
            _ => None,
        }).collect()
    };
    let before = execution();
    assert_eq!(before.keys().map(String::as_str).collect::<Vec<_>>(), ["other", "xtdb"]);
    assert!(before.values().all(|bytes| *bytes > 0.0));

    let mut session = node.session("other", Arc::new(Authority)).unwrap();
    let transaction = session.state_mut().execute_tx(vec![put(&node, 3, 43)], AutonomousTxOptions::default()).await.unwrap();
    assert!(transaction.committed());
    let after = execution();
    assert_eq!(after["xtdb"], before["xtdb"]);
    assert_ne!(after["other"], before["other"]);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn prepared_read_cache_metrics_count_repeat_preparations_and_charge_bytes() {
    let placed = placed().await;
    let node = &placed.node;
    let provider = node.metrics_provider().unwrap();
    let source = "SELECT 1 AS one";
    for _ in 0..2 {
        let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
        let cancellation = session.state().cancellation().child_token();
        let context = session.prepare_context(&cancellation).await.unwrap();
        PreparedSql::prepare(source, &context, Default::default(), ResultSignaturePolicy::Dynamic).unwrap();
    }
    let snapshot = provider.metrics().unwrap();
    let counter = |expected| snapshot.rows().iter().find_map(|metric| match metric {
        CatalogMetric::Counter { name, tags, count } if name == expected && tags.is_empty() => Some(*count),
        _ => None,
    });
    let bytes = |expected| snapshot.rows().iter().find_map(|metric| match metric {
        CatalogMetric::Gauge { name, tags, unit: Some(rtdb_observe::CatalogMetricUnit::Bytes), value }
            if name == expected && tags.is_empty() => Some(*value),
        _ => None,
    });
    assert_eq!(counter("rtdb.query.cache.read.preparations"), Some(2.0));
    assert_eq!(counter("rtdb.query.cache.plan.misses"), Some(1.0));
    assert_eq!(counter("rtdb.query.cache.syntax.hits"), Some(1.0));
    assert_eq!(counter("rtdb.query.cache.syntax.misses"), Some(1.0));
    assert!(bytes("rtdb.query.cache.plan.charged.bytes").unwrap() > 0.0);
    assert!(bytes("rtdb.query.cache.syntax.retained.bytes").unwrap() > 0.0);
    placed.stop().await;
}

fn put(node: &Node, id: i64, value: i64) -> TxOp {
    TxOp::PutDocs { table: TableRef::new("public", "docs"), documents: Documents::new(vec![StructFields::from([("_id".into(), Value::I64(id)), ("value".into(), Value::I64(value))])], node.memory()).unwrap(), valid_from: None, valid_to: None }
}

#[tokio::test]
async fn hosted_source_barrier_requires_an_authoritative_multi_writer() {
    let placed = placed().await;
    let node = &placed.node;
    let mut reader = node.session("xtdb", Arc::new(Authority)).unwrap();
    let token = reader.state().cancellation().child_token();
    let statement = rtdb_sql::parse_control("SHOW rtdb_hosted_source_barrier", &Default::default()).unwrap().unwrap();
    let Err(error) = reader.execute_control(&statement, &[], &token).await else { panic!("standalone node certified a hosted history"); };
    assert_eq!(error.code, "rtdb.node/hosted-source-unavailable");
    placed.stop().await;
}

#[tokio::test]
async fn read_transaction_pinned_before_ingestion_retains_a_null_partition_time() {
    let placed = placed().await;
    let node = &placed.node;
    let mut reader = node.session("xtdb", Arc::new(Authority)).unwrap();
    reader.state_mut().set_auto_commit(false).await.unwrap();
    assert_eq!(rows(reader.query_sql("SELECT 1", vec![]).await.unwrap()).await, [vec![Value::I64(1)]]);
    let basis = reader.state_mut().read_basis().await.unwrap();
    assert_eq!(basis.snapshot.databases["xtdb"], vec![None]);
    placed.put("xtdb", "docs", vec![StructFields::from([("_id".into(), Value::I64(1)), ("value".into(), Value::I64(10))])]).await;
    assert_eq!(rows(reader.query_sql("SELECT value FROM docs FOR ALL VALID_TIME", vec![]).await.unwrap()).await, [vec![Value::I64(10)]]);
    assert_eq!(reader.state_mut().read_basis().await.unwrap().snapshot, basis.snapshot);
    reader.state_mut().rollback_tx().unwrap();
    placed.stop().await;
}

#[tokio::test]
async fn native_query_admits_syntax_after_the_reached_read_basis() {
    let placed = placed().await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    let memory = node.memory();
    let baseline = memory.used_bytes();
    let context = session.query_context().await.unwrap();
    let context_bytes = memory.used_bytes() - baseline;
    assert!(context_bytes > 0);
    drop(context);
    assert_eq!(memory.used_bytes(), baseline);

    let source = format!("SELECT '{}'; SELECT @", "é".repeat(64));
    let syntax_bytes = rtdb_sql::statement_syntax_estimate(source.len()).unwrap();
    let expected = rtdb_sql::parse_in(&source, memory).unwrap_err();
    assert_eq!(expected.code, "xtdb/sql-error");

    let pressure = memory.reserve(memory.limit_bytes() - baseline - context_bytes - syntax_bytes + 1).unwrap();
    let Err(error) = session.query_sql(&source, Vec::new()).await else { panic!("syntax reservation must be refused"); };
    assert_eq!(error.code, "rtdb/memory-budget-exceeded");
    let retained_at_parse = baseline + pressure.bytes() + context_bytes;
    let message = format!("Cannot reserve {syntax_bytes} bytes from budget {} with {retained_at_parse} retained", memory.limit_bytes());
    assert_eq!(error.message.as_deref(), Some(message.as_str()));
    assert_eq!(memory.used_bytes(), baseline + pressure.bytes());
    drop(pressure);

    let pressure = memory.reserve(memory.limit_bytes() - baseline - context_bytes - syntax_bytes).unwrap();
    let Err(error) = session.query_sql(&source, Vec::new()).await else { panic!("malformed source must be rejected"); };
    assert_eq!(error, expected);
    assert_eq!(memory.used_bytes(), baseline + pressure.bytes());

    session.state().cancellation().cancel();
    let Err(error) = session.query_sql(&source, Vec::new()).await else { panic!("cancelled session must be rejected"); };
    assert_eq!(error.code, "xtdb/connection-cancelled");
    assert_eq!(memory.used_bytes(), baseline + pressure.bytes());
    drop(pressure);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn native_sql_and_xtql_admit_unsigned_external_parameters_before_binding() {
    let placed = placed().await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    assert_eq!(rows(session.query_sql("SELECT STR(?) AS v", vec![Value::U64(u64::MAX)]).await.unwrap()).await, [vec![Value::Utf8("-1".into())]]);
    assert_eq!(rows(session.query_xtql("#(rel [{:v %}] [v])", vec![Value::U8(u8::MAX)]).await.unwrap()).await, [vec![Value::I8(-1)]]);
    placed.stop().await;
}

#[tokio::test]
async fn native_logical_queries_execute_bound_relations_with_named_arguments() {
    let placed = placed().await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    let token = session.state().cancellation().child_token();
    let empty_columns = "[:select {:predicate (== ?ap_n 2)} [:table {:rows [{} {} {}]}]]";
    let arguments = BTreeMap::from([("ap-n".into(), Value::I64(2))]);
    let cursor = session.query_ra(empty_columns, arguments.into(), &token).await.unwrap();
    assert_eq!(rows(cursor).await, [vec![], vec![], vec![]]);

    let ordered = "[:sort {:order-specs [[a {:direction :desc :null-ordering :nulls-last}]] :skip 1 :limit 1} [:table {:rows [{:a 7} {} {:a 2}]}]]";
    let cursor = session.query_ra(ordered, StructFields::new(), &token).await.unwrap();
    assert_eq!(rows(cursor).await, [vec![Value::I64(2)]]);
    placed.stop().await;
}

#[tokio::test]
async fn native_logical_table_scan_and_sort_preserve_their_root_pages() {
    let mut config = Placed::options();
    config.query.batch_rows = 1;
    let clock = TestClock::starting_at(1_000_000);
    let placed = Placed::start_with(config, Placed::services(clock.clone(), local()), clock).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    let token = session.state().cancellation().child_token();
    placed.put("xtdb", "docs", vec![StructFields::from([("_id".into(), Value::I64(1)), ("value".into(), Value::I64(10))]), StructFields::from([("_id".into(), Value::I64(2)), ("value".into(), Value::I64(20))])]).await;
    let scan = "[:scan {:db-name \"xtdb\" :table #xt/table docs :columns [value]}]";
    let mut cursor = session.query_ra(scan, StructFields::new(), &token).await.unwrap();
    let batch = cursor.next_batch().await.unwrap().unwrap();
    let column = batch.batch().column(0).as_any().downcast_ref::<arrow_array::Int64Array>().unwrap();
    let mut values = column.values().to_vec();
    values.sort_unstable();
    assert_eq!(values, [10, 20]);
    assert!(cursor.next_batch().await.unwrap().is_none());

    let order = format!("[:sort {{:order-specs [[value {{:direction :desc}}]]}} {scan}]");
    let mut cursor = session.query_ra(&order, StructFields::new(), &token).await.unwrap();
    let batch = cursor.next_batch().await.unwrap().unwrap();
    let column = batch.batch().column(0).as_any().downcast_ref::<arrow_array::Int64Array>().unwrap();
    assert_eq!(column.values().as_ref(), &[20, 10]);
    assert!(cursor.next_batch().await.unwrap().is_none());
    placed.stop().await;
}

#[tokio::test]
async fn native_logical_query_checks_named_argument_admission_before_binding() {
    let placed = placed().await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    let operation = session.state().cancellation().child_token();
    let memory = node.memory();
    let baseline = memory.used_bytes();
    let context = session.query_context_for("xtdb", &operation).await.unwrap();
    let context_bytes = memory.used_bytes() - baseline;
    drop(context);
    assert_eq!(memory.used_bytes(), baseline);

    let arguments = || BTreeMap::from([("param".into(), Value::Utf8("x".repeat(64 << 10)))]);
    let pressure = memory.reserve(memory.limit_bytes() - baseline - context_bytes - (256 << 10)).unwrap();
    let Err(error) = session.query_ra("@", arguments().into(), &operation).await else {
        panic!("expected a failed parameter reservation");
    };
    assert_eq!(error.code, "rtdb/memory-budget-exceeded");
    assert_eq!(memory.used_bytes(), baseline + pressure.bytes());
    drop(pressure);

    let source = "[:table {:rows [{:value 1}]}]";
    let cursor = session.query_ra(source, arguments().into(), &operation).await.unwrap();
    assert_eq!(rows(cursor).await, [vec![Value::I64(1)]]);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn native_logical_queries_preserve_explicit_page_boundaries() {
    let placed = placed().await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    let token = session.state().cancellation().child_token();
    let plan = "[:literal-pages {:pages [[{:a 1}] [] [{:a 2} {:a 3}]]}]";
    let mut cursor = session.query_ra(plan, StructFields::new(), &token).await.unwrap();
    for expected in [1, 0, 2] {
        let page = cursor.next_batch().await.unwrap().unwrap();
        assert_eq!(page.batch().num_rows(), expected);
    }
    assert!(cursor.next_batch().await.unwrap().is_none());
    placed.stop().await;
}

#[tokio::test]
async fn typed_table_declarations_survive_a_block_without_application_rows() {
    let placed = placed().await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    let declare = TxOp::Sql {
        sql: "CREATE TABLE invoices (_id TEXT, body TEXT, effective TIMESTAMPTZ, amount BIGINT, extra)".into(),
        args: None,
    };
    let committed = session.state_mut().execute_tx(vec![declare], AutonomousTxOptions::default()).await.unwrap();
    assert!(committed.committed(), "{:?}", committed.error());

    let table = TableRef::new("public", "invoices");
    let declared = |head: rtdb_index::head::HeadState| head.meta.table(&table).expect("the table is declared").schema.columns();
    let original = declared(placed.head("xtdb").await);
    use rtdb_types::{LogicalType, ScalarType, TimeUnit};
    let expected = [
        ("body", LogicalType::Scalar(ScalarType::Utf8)),
        ("effective", LogicalType::Scalar(ScalarType::Timestamp { timezone: Some("UTC".into()), unit: TimeUnit::Microsecond })),
        ("amount", LogicalType::Scalar(ScalarType::I64)),
    ];
    for (name, ty) in expected {
        assert!(original[name].legs().contains(&ty), "{name}: {:?}", original[name]);
    }
    assert!(original.contains_key("extra"), "an untyped column is declared too");
    assert!(rows(session.query_sql("SELECT body, effective, amount, extra FROM invoices", vec![]).await.unwrap()).await.is_empty());

    placed.flush("xtdb").await;
    assert_eq!(declared(placed.head("xtdb").await), original, "the declaration is the fold metadata's, which a flush keeps");
    assert!(rows(session.query_sql("SELECT body, effective, amount, extra FROM invoices", vec![]).await.unwrap()).await.is_empty());
    placed.stop().await;
}

#[tokio::test]
async fn shared_show_controls_pin_snapshot_reads_and_keep_generic_show_unresolved() {
    use rtdb_types::{LogicalType, ScalarType};

    let placed = placed().await;

    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    let token = session.state().cancellation().child_token();
    let parse = |sql| rtdb_sql::parse_control(sql, &Default::default()).unwrap().unwrap();
    session.execute_control(&parse("SET \"Clock_Time\" = 'session value'"), &[], &token).await.unwrap();
    session.execute_control(&parse("BEGIN"), &[], &token).await.unwrap();
    session.prepare_context(&token).await.unwrap();
    assert_eq!(session.state().status(), TransactionStatus::Pending);
    let ControlResult::Rows(show) = session.execute_control(&parse("SHOW latest_submitted_tx"), &[], &token).await.unwrap() else { panic!() };
    assert!(rows(show).await.is_empty()); assert_eq!(session.state().status(), TransactionStatus::Pending);
    for (sql, expected) in [
        ("SHOW \"Clock_Time\"", Value::Utf8("session value".into())),
        ("SHOW \"Snapshot_Token\"", Value::Null),
        ("SHOW \"TimeZone\"", Value::Utf8(session.state().effective_timezone().into())),
    ] {
        let statement = parse(sql);
        let schema = rtdb_node::control_schema(&statement).unwrap().unwrap();
        assert_eq!(schema.fields()[0].data_type, LogicalType::Scalar(ScalarType::Utf8).maybe());
        let ControlResult::Rows(show) = session.execute_control(&statement, &[], &token).await.unwrap() else { panic!("{sql}"); };
        assert_eq!(show.schema(), &schema);
        assert_eq!(rows(show).await, [vec![expected]]);
        assert_eq!(session.state().status(), TransactionStatus::Pending);
    }
    let ControlResult::Rows(show) = session.execute_control(&parse("SHOW snapshot_token"), &[], &token).await.unwrap() else { panic!() };
    assert_eq!(rows(show).await.len(), 1); assert_eq!(session.state().status(), TransactionStatus::Reading);
    session.execute_control(&parse("ROLLBACK"), &[], &token).await.unwrap();
    let error = match session.execute_control_with(&parse("BEGIN"), &[], &token, ControlExecutionOptions { frontend: ControlFrontend::Adbc, ..Default::default() }).await { Ok(_) => panic!(), Err(error) => error };
    assert_eq!(error.code, "xtdb.adbc/tx-control-as-sql");
    token.cancel(); assert!(session.prepare_context(&token).await.is_err());
    assert!(!session.state().cancellation().is_cancelled());
    placed.stop().await;
}

#[tokio::test]
async fn pgwire_timezone_controls_have_distinct_tags_and_rollback_together() {
    let placed = placed().await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    let token = session.state().cancellation().child_token();
    let options = ControlExecutionOptions { frontend: ControlFrontend::PostgreSql, ..Default::default() };
    let parse = |sql| rtdb_sql::parse_control(sql, &Default::default()).unwrap().unwrap();
    let initial_zone = session.state().effective_timezone().to_owned();
    session.execute_control_with(&parse("BEGIN"), &[], &token, options).await.unwrap();
    for (sql, expected_tag, zone) in [
        ("SET TIME ZONE 'Europe/Paris'", "SET TIME ZONE", "Europe/Paris"),
        ("SET SESSION \"TIMEZONE\" TO 'America/New_York'", "SET", "America/New_York"),
    ] {
        let result = session.execute_control_with(&parse(sql), &[], &token, options).await.unwrap();
        let ControlResult::Command { tag, parameter_status, .. } = result else { panic!("{sql}"); };
        assert_eq!(tag, expected_tag);
        assert_eq!(parameter_status, Some(("TimeZone".into(), zone.into())));
        assert_eq!(session.state().effective_timezone(), zone);
    }
    let invalid = parse("SET TIME ZONE 'Mars/Olympus'");
    let Err(error) = session.execute_control_with(&invalid, &[], &token, options).await else { panic!("unknown zone accepted"); };
    assert_eq!(error.category, rtdb_types::AnomalyCategory::Fault);
    assert_eq!(error.code, "xtdb/invalid-timezone");
    assert_eq!(error.message.as_deref(), Some("Unknown time-zone ID: Mars/Olympus"));
    assert_eq!(session.state().effective_timezone(), "America/New_York");
    session.execute_control_with(&parse("ROLLBACK"), &[], &token, options).await.unwrap();
    assert_eq!(session.state().effective_timezone(), initial_zone);
    placed.stop().await;
}

#[tokio::test(flavor = "current_thread")]
async fn cancelled_sleep_in_begin_options_does_not_publish_a_partial_transaction() {
    let placed = placed().await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    let token = session.state().cancellation().child_token();
    let statement = rtdb_sql::parse_control("BEGIN READ WRITE WITH (METADATA PG_SLEEP(60.0))", &Default::default()).unwrap().unwrap();
    let (result, ()) = tokio::join!(session.execute_control(&statement, &[], &token), async { tokio::task::yield_now().await; token.cancel(); });
    assert!(result.is_err());
    assert_eq!(session.state().status(), TransactionStatus::Idle);
    assert!(!session.state().cancellation().is_cancelled());
    let token = session.state().cancellation().child_token();
    let statement = rtdb_sql::parse_control("BEGIN", &Default::default()).unwrap().unwrap();
    drop(session.execute_control(&statement, &[], &token).await.unwrap());
    assert_eq!(session.state().status(), TransactionStatus::Pending);
    session.state_mut().rollback_tx().unwrap();
    placed.stop().await;
}

#[tokio::test]
async fn sql_snapshot_tokens_are_xtdb_time_bases_read_at_the_redeeming_clock() {
    let placed = placed().await;
    let node = &placed.node;
    let mut reader = node.session("xtdb", Arc::new(Authority)).unwrap();
    let empty = rtdb_format::basis::encode_time_basis(&rtdb_types::TimeBasis {
        databases: BTreeMap::from([("xtdb".to_owned(), vec![None])]),
    });
    let initial = rows(reader.query_sql("SELECT SNAPSHOT_TOKEN", vec![]).await.unwrap()).await;
    assert_eq!(initial, [vec![Value::Utf8(empty)]]);
    let first = placed.put("xtdb", "docs", vec![StructFields::from([("_id".into(), Value::I64(1)), ("value".into(), Value::I64(10))])]).await;
    let original = rows(reader.query_sql("SELECT value, SNAPSHOT_TOKEN FROM docs FOR ALL VALID_TIME", vec![]).await.unwrap()).await;
    let Value::Utf8(token) = original[0][1].clone() else { panic!("expected a snapshot token"); };
    let expected = rtdb_format::basis::encode_time_basis(&rtdb_types::TimeBasis {
        databases: BTreeMap::from([("xtdb".to_owned(), vec![Some(first.system_time.into())])]),
    });
    assert_eq!(token, expected, "the token is XTDB's base64 protobuf TimeBasis");
    let next = placed.put("xtdb", "docs", vec![StructFields::from([("_id".into(), Value::I64(1)), ("value".into(), Value::I64(20))])]).await;
    // A time basis names system times only, as XTDB's, so the reopened read needs the second transaction later.
    assert!(next.system_time > first.system_time);
    let live = rows(reader.query_sql("SELECT value FROM docs", vec![]).await.unwrap()).await;
    assert_eq!(live, [vec![Value::I64(20)]]);
    let reopened = rows(reader.query_sql(
        "SETTING SNAPSHOT_TOKEN=? SELECT value, SNAPSHOT_TOKEN FROM docs FOR ALL VALID_TIME",
        vec![Value::Utf8(token.clone())],
    ).await.unwrap()).await;
    assert_eq!(reopened, original);
    let invalid = match reader.query_sql("SETTING SNAPSHOT_TOKEN=? SELECT value FROM docs", vec![Value::Utf8("rtdb-snapshot-v3:e30".into())]).await {
        Ok(cursor) => rows_result(cursor).await.unwrap_err(),
        Err(error) => error,
    };
    assert_eq!((invalid.category, invalid.code.as_str()), (rtdb_types::AnomalyCategory::Incorrect, "xtdb.basis/invalid-basis"));
    reader.state_mut().begin_with(TransactionSettings {
        access: Some(AccessSettings::ReadOnly(ReadOnlySettings { snapshot_token: OptionUpdate::Set(token), ..Default::default() })),
        ..Default::default()
    }).unwrap();
    let reopened = rows(reader.query_sql("SELECT value, SNAPSHOT_TOKEN, CURRENT_TIMESTAMP FROM docs FOR ALL VALID_TIME", vec![]).await.unwrap()).await;
    assert_eq!(reopened.iter().map(|row| row[..2].to_vec()).collect::<Vec<_>>(), original);
    assert_ne!(reopened[0][2], Value::Null, "the clock comes from the redeeming session, not the token");
    placed.stop().await;
}

#[tokio::test]
async fn capping_a_portable_snapshot_token_preserves_sparse_entries_and_nanoseconds() {
    use rtdb_format::basis::encode_time_basis;
    use rtdb_java_date::Instant;
    use rtdb_types::TimeBasis;

    let clock = TestClock::starting_at(1_000_010);
    let placed = Placed::start_with(Placed::options(), Placed::services(clock.clone(), local()), clock).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    let head = placed.put("xtdb", "docs", vec![StructFields::from([("_id".into(), Value::I64(1)), ("value".into(), Value::I64(20))])]).await;
    let requested = Instant::new(1, 5_999).unwrap();
    assert!(requested < Instant::from(head.system_time));
    let cap = Instant::new(1, 5_123).unwrap();
    let token = encode_time_basis(&TimeBasis {
        databases: BTreeMap::from([
            ("xtdb".to_owned(), vec![Some(requested)]),
            ("another_database".to_owned(), vec![None]),
        ]),
    });
    let expected = encode_time_basis(&TimeBasis {
        databases: BTreeMap::from([
            ("xtdb".to_owned(), vec![Some(cap)]),
            ("another_database".to_owned(), vec![Some(cap)]),
        ]),
    });
    let actual = rows(session.query_sql(
        "SETTING SNAPSHOT_TOKEN=?, SNAPSHOT_TIME=TIMESTAMP '1970-01-01T00:00:01.000005123Z' SELECT SNAPSHOT_TOKEN",
        vec![Value::Utf8(token)],
    ).await.unwrap()).await;
    assert_eq!(actual, [vec![Value::Utf8(expected)]]);

    let omitted = encode_time_basis(&TimeBasis::default());
    let visible = rows(session.query_sql(
        "SETTING SNAPSHOT_TOKEN=?, SNAPSHOT_TIME=TIMESTAMP '1970-01-01T00:00:00Z' SELECT value, SNAPSHOT_TOKEN FROM docs FOR ALL VALID_TIME",
        vec![Value::Utf8(omitted.clone())],
    ).await.unwrap()).await;
    assert_eq!(visible, [vec![Value::I64(20), Value::Utf8(omitted)]]);

    let older = encode_time_basis(&TimeBasis { databases: BTreeMap::from([("xtdb".to_owned(), vec![Some(requested)])]) });
    session.state_mut().begin_with(TransactionSettings {
        access: Some(AccessSettings::ReadOnly(ReadOnlySettings { snapshot_token: OptionUpdate::Set(older), ..Default::default() })),
        ..Default::default()
    }).unwrap();
    let fallback = rows(session.query_sql("SETTING SNAPSHOT_TOKEN=NULL SELECT value FROM docs FOR ALL VALID_TIME", vec![]).await.unwrap()).await;
    assert_eq!(fallback, [vec![Value::I64(20)]]);
    let pinned = rows(session.query_sql("SELECT value FROM docs FOR ALL VALID_TIME", vec![]).await.unwrap()).await;
    assert!(pinned.is_empty());
    session.state_mut().rollback_tx().unwrap();
    placed.stop().await;
}

#[tokio::test]
async fn transactions_in_one_microsecond_get_distinct_system_times_that_tokens_name_unambiguously() {
    let placed = placed().await;
    let node = &placed.node;
    placed.clock.hold(true);
    let first = placed.put("xtdb", "docs", vec![StructFields::from([("_id".into(), Value::I64(1)), ("value".into(), Value::I64(10))])]).await;
    let mut reader = node.session("xtdb", Arc::new(Authority)).unwrap();
    let original = rows(reader.query_sql("SELECT value, SNAPSHOT_TOKEN FROM docs", vec![]).await.unwrap()).await;
    let Value::Utf8(token) = original[0][1].clone() else { panic!("expected a snapshot token"); };
    // As XTDB's TxResolver: the frozen log's second transaction steps one microsecond past the first.
    let next = placed.put("xtdb", "docs", vec![StructFields::from([("_id".into(), Value::I64(1)), ("value".into(), Value::I64(20))])]).await;
    assert_eq!(next.system_time, Timestamp(first.system_time.0 + 1));
    let reopened = rows(reader.query_sql(
        "SETTING SNAPSHOT_TOKEN=? SELECT value FROM docs", vec![Value::Utf8(token)],
    ).await.unwrap()).await;
    assert_eq!(reopened, [vec![Value::I64(10)]], "the first transaction's token never reads its successor");
    assert_eq!(rows(reader.query_sql("SELECT value FROM docs", vec![]).await.unwrap()).await, [vec![Value::I64(20)]]);
    placed.stop().await;
}

#[tokio::test]
async fn sql_snapshot_tokens_combine_with_snapshot_time_await_token_and_clock_time() {
    let placed = placed().await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    let tx1 = session.state_mut().execute_operation(put(node, 1, 10)).await.unwrap().unwrap().tx_key();
    let tx2 = session.state_mut().execute_operation(put(node, 1, 20)).await.unwrap().unwrap().tx_key();
    let tx3 = session.state_mut().execute_operation(put(node, 1, 30)).await.unwrap().unwrap().tx_key();
    let tok1 = rtdb_format::basis::encode_time_basis(&rtdb_types::TimeBasis {
        databases: BTreeMap::from([("xtdb".to_owned(), vec![Some(tx1.system_time.into())])]),
    });
    let tok2 = rtdb_format::basis::encode_time_basis(&rtdb_types::TimeBasis {
        databases: BTreeMap::from([("xtdb".to_owned(), vec![Some(tx2.system_time.into())])]),
    });
    let await_token = session.state().effective_await_token().expect("prior writes set an await token").to_owned();
    assert!(tx1.system_time < tx2.system_time && tx2.system_time < tx3.system_time);

    // SETTING SNAPSHOT_TOKEN combined with CLOCK_TIME on a session that already carries an await token.
    let combined_clock = rows(session.query_sql(
        "SETTING SNAPSHOT_TOKEN=?, CLOCK_TIME=TIMESTAMP '2025-01-02T03:04:05Z' SELECT value, CURRENT_TIMESTAMP, SNAPSHOT_TOKEN FROM docs FOR ALL VALID_TIME",
        vec![Value::Utf8(tok1.clone())],
    ).await.unwrap()).await;
    assert_eq!(combined_clock.len(), 1);
    assert_eq!(combined_clock[0][0], Value::I64(10));
    assert_eq!(combined_clock[0][1], Value::Timestamp {
        value: rtdb_java_date::parse_sql_timestamp_instant("2025-01-02T03:04:05Z", "UTC").unwrap().as_micros().unwrap().0,
        unit: rtdb_types::TimeUnit::Microsecond,
        timezone: Some("UTC".into()),
    });
    assert_eq!(combined_clock[0][2], Value::Utf8(tok1.clone()));

    // SETTING SNAPSHOT_TOKEN combined with SNAPSHOT_TIME lowers the effective snapshot and re-encodes the token.
    let capped_setting = rows(session.query_sql(
        "SETTING SNAPSHOT_TOKEN=?, SNAPSHOT_TIME=? SELECT value, SNAPSHOT_TOKEN FROM docs FOR ALL VALID_TIME",
        vec![
            Value::Utf8(tok2.clone()),
            Value::Timestamp { value: tx1.system_time.0, unit: rtdb_types::TimeUnit::Microsecond, timezone: Some("UTC".into()) },
        ],
    ).await.unwrap()).await;
    assert_eq!(capped_setting, vec![vec![Value::I64(10), Value::Utf8(tok1.clone())]]);

    // BEGIN READ ONLY combining SNAPSHOT_TOKEN, AWAIT_TOKEN, and SNAPSHOT_TIME.
    session.state_mut().begin_with(TransactionSettings {
        access: Some(AccessSettings::ReadOnly(ReadOnlySettings {
            snapshot_token: OptionUpdate::Set(tok2.clone()),
            snapshot_time: OptionUpdate::Set(tx1.system_time),
            await_token: OptionUpdate::Set(await_token),
            ..Default::default()
        })),
        ..Default::default()
    }).unwrap();
    let cancel = session.state().cancellation().child_token();
    let show_stmt = rtdb_sql::parse_control("SHOW snapshot_token", &Default::default()).unwrap().unwrap();
    let ControlResult::Rows(show) = session.execute_control(&show_stmt, &[], &cancel).await.unwrap() else { panic!() };
    assert_eq!(rows(show).await, vec![vec![Value::Utf8(tok1.clone())]]);
    let tx_rows = rows(session.query_sql("SELECT value, SNAPSHOT_TOKEN FROM docs FOR ALL VALID_TIME", vec![]).await.unwrap()).await;
    assert_eq!(tx_rows, vec![vec![Value::I64(10), Value::Utf8(tok1.clone())]]);
    // SETTING CLOCK_TIME inside a SNAPSHOT_TOKEN transaction also overrides the query clock.
    let overridden_clock = rows(session.query_sql(
        "SETTING CLOCK_TIME=TIMESTAMP '2026-06-07T08:09:10Z' SELECT value, CURRENT_TIMESTAMP FROM docs FOR ALL VALID_TIME",
        vec![],
    ).await.unwrap()).await;
    assert_eq!(overridden_clock, vec![vec![
        Value::I64(10),
        Value::Timestamp {
            value: rtdb_java_date::parse_sql_timestamp_instant("2026-06-07T08:09:10Z", "UTC").unwrap().as_micros().unwrap().0,
            unit: rtdb_types::TimeUnit::Microsecond,
            timezone: Some("UTC".into()),
        },
    ]]);
    session.state_mut().rollback_tx().unwrap();

    // BEGIN READ ONLY with SNAPSHOT_TOKEN + AWAIT_TOKEN without SNAPSHOT_TIME sees tok2's data.
    session.state_mut().begin_with(TransactionSettings {
        access: Some(AccessSettings::ReadOnly(ReadOnlySettings {
            snapshot_token: OptionUpdate::Set(tok2.clone()),
            ..Default::default()
        })),
        ..Default::default()
    }).unwrap();
    let tx2_rows = rows(session.query_sql("SELECT value, SNAPSHOT_TOKEN FROM docs FOR ALL VALID_TIME", vec![]).await.unwrap()).await;
    assert_eq!(tx2_rows, vec![vec![Value::I64(20), Value::Utf8(tok2)]]);
    // Query-level SETTING SNAPSHOT_TOKEN overrides transaction-level SNAPSHOT_TOKEN.
    let overridden_tok = rows(session.query_sql(
        "SETTING SNAPSHOT_TOKEN=? SELECT value, SNAPSHOT_TOKEN FROM docs FOR ALL VALID_TIME",
        vec![Value::Utf8(tok1.clone())],
    ).await.unwrap()).await;
    assert_eq!(overridden_tok, vec![vec![Value::I64(10), Value::Utf8(tok1)]]);
    session.state_mut().rollback_tx().unwrap();
    placed.stop().await;
}

async fn rows_result(mut cursor: QueryCursor) -> Result<()> {
    while cursor.next_batch().await?.is_some() {}
    Ok(())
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

#[tokio::test]
async fn native_sessions_execute_data_dependent_writes_and_keep_historical_reads() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let placed = placed().await;
        let node = &placed.node;
        let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
        let first = session.state_mut().execute_tx(vec![put(node, 1, 10)], AutonomousTxOptions::default()).await.unwrap();
        assert!(first.committed());
        assert_eq!(rows(session.query_sql("SELECT value FROM docs WHERE _id = 1", vec![]).await.unwrap()).await, vec![vec![Value::I64(10)]]);
        let update = TxOp::Sql { sql: "UPDATE docs SET value = value + ? WHERE _id = 1".into(), args: Some(SqlArguments::from_rows(vec![vec![Value::I64(5)]], node.memory()).unwrap()) };
        let updated = session.state_mut().execute_tx(vec![update], AutonomousTxOptions::default()).await.unwrap();
        assert!(updated.committed(), "{:?}", updated.error());
        assert_eq!(rows(session.query_sql("SELECT value FROM docs WHERE _id = 1", vec![]).await.unwrap()).await, vec![vec![Value::I64(15)]]);
        assert_eq!(rows(session.query_sql("SELECT value FROM docs FOR ALL SYSTEM_TIME WHERE _id = 1 ORDER BY _system_from", vec![]).await.unwrap()).await, vec![vec![Value::I64(10)], vec![Value::I64(15)]]);
        placed.stop().await;
    }).await.unwrap();
}

#[tokio::test]
async fn control_result_retains_allocation_during_pending_write_and_releases_on_drop() {
    use tokio::io::AsyncWriteExt;
    let placed = placed().await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    let statement = rtdb_plan::ControlStatement::Prepare { name: "large".into(), source: "x".repeat(100_000) };
    let cancellation = session.state().cancellation().child_token();
    let result = session.execute_control(&statement, &[], &cancellation).await.unwrap();
    let memory = Arc::clone(node.memory());
    let (mut writer, _reader) = tokio::io::duplex(64);
    let mut write = Box::pin(async move {
        let ControlResult::Prepare { source, allocation, .. } = result else { panic!("prepare") };
        writer.write_all(source.as_bytes()).await.unwrap();
        drop(source); drop(allocation);
    });
    assert!(write.as_mut().now_or_never().is_none());
    drop(session); placed.stop().await;
    assert!(memory.used_bytes() >= 100_000);
    drop(write);
    assert_eq!(memory.used_bytes(), 0);
}

#[tokio::test]
async fn control_and_resolver_text_casts_share_captured_relation_names() {
    use rtdb_plan::{CastTarget, ControlStatement, Expr};
    use rtdb_types::{LogicalType, ScalarType};

    let placed = placed().await;

    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    let token = session.state().cancellation().child_token();
    let relation = Expr::Cast {
        expr: Box::new(Expr::Literal(Value::Utf8("pg_class".into()))),
        target: CastTarget::fixed(LogicalType::Scalar(ScalarType::RegClass)),
    };
    let statement = ControlStatement::SetParameter {
        name: "application_name".into(),
        value: Expr::Cast {
            expr: Box::new(relation),
            target: CastTarget::fixed(LogicalType::Scalar(ScalarType::Utf8)),
        },
    };
    drop(session.execute_control(&statement, &[], &token).await.unwrap());
    assert_eq!(session.state().parameter("application_name"), Some("pg_class"));
    let statement = TxOp::Sql { sql: "INSERT INTO docs (_id,value) VALUES (1,CAST(CAST('pg_class' AS REGCLASS) AS TEXT))".into(), args: None };
    let result = session.state_mut().execute_tx(vec![statement], AutonomousTxOptions::default()).await.unwrap();
    assert!(result.committed(), "{:?}", result.error());
    assert_eq!(rows(session.query_sql("SELECT value FROM docs", vec![]).await.unwrap()).await, [vec![Value::Utf8("pg_class".into())]]);
    drop(session); placed.stop().await;
}

#[tokio::test]
async fn asynchronous_submission_is_recorded_before_application_and_read_awaits_the_token() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let placed = placed().await;
        let node = &placed.node;
        let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
        let submitted = session.state_mut().submit_tx(vec![put(node, 1, 42)], AutonomousTxOptions::default()).await.unwrap();
        assert_eq!(session.state().last_submitted().unwrap().tx_id(), submitted.tx_id);
        assert_eq!(rows(session.query_sql("SELECT value FROM docs", vec![]).await.unwrap()).await, vec![vec![Value::I64(42)]]);
        placed.stop().await;
    }).await.unwrap();
}

#[tokio::test]
async fn tables_with_colliding_escaped_names_keep_separate_rows_after_restart() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let placed = placed().await;
        placed.put("xtdb", "a$b", vec![StructFields::from([("_id".into(), Value::I64(2)), ("value".into(), Value::I64(22))])]).await;
        placed.put("xtdb", "a$b~1", vec![StructFields::from([("_id".into(), Value::I64(3)), ("value".into(), Value::I64(33))])]).await;
        placed.flush("xtdb").await;

        placed.put("xtdb", "a.b", vec![StructFields::from([("_id".into(), Value::I64(1)), ("value".into(), Value::I64(11))])]).await;
        placed.flush("xtdb").await;

        placed.restart("xtdb").await;
        let mut session = placed.node.session("xtdb", Arc::new(Authority)).unwrap();
        for (statement, expected) in [
            (r#"SELECT value FROM "a.b""#, 11),
            (r#"SELECT value FROM "a$b""#, 22),
            (r#"SELECT value FROM "a$b~1""#, 33),
        ] {
            assert_eq!(rows(session.query_sql(statement, vec![]).await.unwrap()).await, vec![vec![Value::I64(expected)]]);
        }
        drop(session);
        placed.stop().await;
    }).await.unwrap();
}

#[tokio::test]
async fn local_recovery_reads_flushed_and_unflushed_transactions_and_retained_batches_survive_shutdown() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let placed = placed().await;
        let node = &placed.node;
        let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
        placed.put("xtdb", "docs", vec![StructFields::from([("_id".into(), Value::I64(1)), ("value".into(), Value::I64(10))])]).await;
        placed.flush("xtdb").await;
        placed.compact_all("xtdb").await;
        placed.put("xtdb", "docs", vec![StructFields::from([("_id".into(), Value::I64(2)), ("value".into(), Value::I64(20))])]).await;
        let mut cursor = session.query_sql("SELECT _id, value FROM docs ORDER BY _id", vec![]).await.unwrap();
        let retained = cursor.next_batch().await.unwrap().unwrap();
        drop(cursor);
        drop(session);
        placed.restart("xtdb").await;
        assert_eq!(retained.batch().num_rows(), 2);
        assert_eq!(read_value(retained.batch().schema().field(1), retained.batch().column(1).as_ref(), 1).unwrap(), Value::I64(20));
        let mut session = placed.node.session("xtdb", Arc::new(Authority)).unwrap();
        assert_eq!(rows(session.query_sql("SELECT _id, value FROM docs ORDER BY _id", vec![]).await.unwrap()).await, vec![vec![Value::I64(1), Value::I64(10)], vec![Value::I64(2), Value::I64(20)]]);
        drop(session);
        placed.stop().await;
    }).await.unwrap();
}

#[tokio::test]
async fn bitemporal_sql_matches_ordered_history_through_flush_compaction_and_restart() {
    use rtdb_tx::transact::{Op, ValidTime, ValidTimeBound};

    #[derive(Clone, Copy)]
    enum Mutation { Put(i64), Delete, Erase }

    struct Event { id: i64, from: i64, to: i64, mutation: Mutation }

    impl Event {
        fn operation(&self) -> Op {
            let table = TableRef::new("public", "docs");
            let valid = Some(ValidTime::new(ValidTimeBound::Instant(Timestamp(self.from)), ValidTimeBound::Instant(Timestamp(self.to))).unwrap());
            let ids = vec![EntityId::Integer(self.id)];
            match self.mutation {
                Mutation::Put(value) => {
                    let document = StructFields::from([("_id".into(), Value::I64(self.id)), ("value".into(), Value::I64(value))]);
                    Op::Put { table, rows: vec![placed::row(document, valid)], if_absent: false }
                }
                Mutation::Delete => Op::Delete { table, ids, valid },
                Mutation::Erase => Op::Erase { table, ids, permit_digest: None },
            }
        }
    }

    fn literal(micros: i64) -> String {
        let seconds = micros / 1_000_000;
        format!("1970-01-01 {:02}:{:02}:{:02}.{:06}+00:00", seconds / 3600, seconds / 60 % 60, seconds % 60, micros % 1_000_000)
    }

    /// Reads `history`, committed at `systems`, just before, at and after each commit.
    async fn check(session: &mut NativeSession, history: &[Event], systems: &[i64], phase: &str) {
        let probes = systems.iter().flat_map(|&system| [system - 1, system, system + 1]);
        for system in probes {
            for valid in [0, 100_000, 199_999, 200_000, 399_999, 400_000, 500_000, 600_000] {
                let mut visible = BTreeMap::new();
                for (event, &committed) in history.iter().zip(systems) {
                    let covers = committed <= system && event.from <= valid && valid < event.to;
                    match event.mutation {
                        Mutation::Erase => { visible.remove(&event.id); }
                        Mutation::Put(value) if covers => { visible.insert(event.id, value); }
                        Mutation::Delete if covers => { visible.remove(&event.id); }
                        _ => {}
                    }
                }
                for minimum in [None, Some(10)] {
                    let predicate = minimum.map_or("", |_| " WHERE value >= 10");
                    let sql = format!(
                        "SELECT _id, value FROM docs FOR VALID_TIME AS OF TIMESTAMP '{}' \
                         FOR SYSTEM_TIME AS OF TIMESTAMP '{}'{predicate} ORDER BY _id", literal(valid), literal(system)
                    );
                    let expected: Vec<_> = visible.iter()
                        .filter(|(_, value)| minimum.is_none_or(|lower| **value >= lower))
                        .map(|(&id, &value)| vec![Value::I64(id), Value::I64(value)])
                        .collect();
                    let cursor = session.query_sql(&sql, vec![]).await.unwrap();
                    assert_eq!(rows(cursor).await, expected, "{phase}: {sql}");
                }
            }
        }
    }

    let events = [
        Event { id: 1, from: 0, to: 600_000, mutation: Mutation::Put(12) },
        Event { id: 1, from: 200_000, to: 400_000, mutation: Mutation::Put(9) },
        Event { id: 1, from: 400_000, to: 500_000, mutation: Mutation::Delete },
        Event { id: 2, from: 0, to: 600_000, mutation: Mutation::Put(20) },
        Event { id: 2, from: 0, to: 600_000, mutation: Mutation::Erase },
        Event { id: 3, from: 150_000, to: 650_000, mutation: Mutation::Put(30) },
    ];

    for bypass in [false, true] {
        let mut settings = Placed::options();
        settings.query.bypass_temporal_pruning = bypass;
        let clock = TestClock::starting_at(1_000_000);
        let placed = Placed::start_with(settings, Placed::services(clock.clone(), local()), clock).await;
        let mut session = placed.node.session("xtdb", Arc::new(Authority)).unwrap();
        let mut systems = Vec::new();
        for (index, event) in events.iter().enumerate() {
            systems.push(placed.transact("xtdb", vec![event.operation()]).await.system_time.0);
            let prefix = &events[..=index];
            if index == 2 { check(&mut session, prefix, &systems, "live").await; }
            if index == 2 || index == 4 {
                placed.flush("xtdb").await;
            }
            if index == 4 {
                check(&mut session, prefix, &systems, "flushed").await;
                placed.compact_all("xtdb").await;
                check(&mut session, prefix, &systems, "compacted").await;
            }
        }
        check(&mut session, &events, &systems, "compacted with live tail").await;
        drop(session);

        placed.restart("xtdb").await;
        let mut session = placed.node.session("xtdb", Arc::new(Authority)).unwrap();
        check(&mut session, &events, &systems, "restarted").await;
        drop(session);
        placed.stop().await;
    }
}
async fn placed_with(options: NodeOptions) -> Placed {
    let clock = TestClock::starting_at(1_000_000);
    Placed::start_with(options, Placed::services(clock.clone(), local()), clock).await
}

struct PendingIdentity { entered: Semaphore, released: Arc<AtomicBool> }
struct ReleaseFlag(Arc<AtomicBool>);
impl Drop for ReleaseFlag { fn drop(&mut self) { self.0.store(true, Ordering::Release); } }
#[async_trait]
impl SessionIdentity for PendingIdentity {
    fn user(&self) -> Option<&str> { Some("subject") }
    async fn revalidate(&self, _: Timestamp) -> Result<()> {
        let _release = ReleaseFlag(Arc::clone(&self.released));
        self.entered.add_permits(1);
        futures::future::pending().await
    }
    fn authorize_database(&self, _: &str, _: DatabaseAccess) -> Result<()> { Ok(()) }
}

#[tokio::test]
async fn caller_or_node_cancellation_drops_inflight_identity_refresh_before_query_admission() {
    tokio::time::timeout(Duration::from_secs(20), async {
        for cancel_node in [false, true] {
            let placed = placed().await;
            let node = &placed.node;
            let identity = Arc::new(PendingIdentity { entered: Semaphore::new(0), released: Arc::new(AtomicBool::new(false)) });
            let cancellation = CancellationToken::new();
            let request = {
                let node = node.clone(); let identity = Arc::clone(&identity); let cancellation = cancellation.clone();
                tokio::spawn(async move {
                    let basis = QueryBasis { snapshot: node.snapshot_basis()?, capture: None, resume_token: None, has_await_floor: false, snapshot_time: None, current_time: node.query_instant(), timezone: "UTC".into() };
                    node.query_context("xtdb", &basis, identity.as_ref(), &cancellation).await
                })
            };
            identity.entered.acquire().await.unwrap().forget();
            if cancel_node { node.shutdown(); } else { cancellation.cancel(); }
            assert_eq!(request.await.unwrap().err().unwrap().category, rtdb_types::AnomalyCategory::Interrupted);
            assert!(identity.released.load(Ordering::Acquire));
            placed.stop().await;
        }
    }).await.unwrap();
}

#[tokio::test]
async fn retained_prepared_statements_charge_only_their_own_bytes_after_their_queries_close() {
    let placed = placed().await;
    let node = &placed.node;
    let cancellation = CancellationToken::new();
    // The statements' own budget: the query budget each context reserves from. Its used bytes exclude the idle credit its
    // thread shards hold, which the node root counts as used and which depends on the shard count and thread placement.
    let keeper = node.query_memory();
    let before = keeper.used_bytes();
    let mut retained = Vec::new();
    for index in 0..200 {
        let basis = QueryBasis { snapshot: node.snapshot_basis().unwrap(), capture: None, resume_token: None, has_await_floor: false, snapshot_time: None, current_time: node.query_instant(), timezone: "UTC".into() };
        let context = node.query_context("xtdb", &basis, &Authority, &cancellation).await.unwrap();
        assert!(Arc::ptr_eq(&context.memory, &keeper), "a direct query context reserves from the node's query budget");
        let prepared = PreparedSql::prepare(&format!("SELECT {index} AS n"), &context, Default::default(), ResultSignaturePolicy::Dynamic).unwrap();
        let cursor = prepared.open_query(context, Vec::new()).await.unwrap();
        assert_eq!(rows(cursor).await.len(), 1);
        retained.push(prepared);
    }
    let per_statement = keeper.used_bytes().saturating_sub(before) / retained.len();
    assert!(per_statement < 32 << 10, "a retained statement pins {per_statement} bytes, not a query's credit");
    drop(retained);
    placed.stop().await;
}

#[tokio::test]
async fn node_shutdown_cancels_direct_query_contexts_with_independent_caller_tokens() {
    let placed = placed().await;
    let node = &placed.node;
    let cancellation = CancellationToken::new();
    let basis = QueryBasis { snapshot: node.snapshot_basis().unwrap(), capture: None, resume_token: None, has_await_floor: false, snapshot_time: None, current_time: node.query_instant(), timezone: "UTC".into() };
    let context = node.query_context("xtdb", &basis, &Authority, &cancellation).await.unwrap();
    let prepared = PreparedSql::prepare("SELECT 1", &context, Default::default(), ResultSignaturePolicy::Dynamic).unwrap();
    let mut cursor = prepared.open_query(context, Vec::new()).await.unwrap();
    placed.stop().await;
    assert!(!cancellation.is_cancelled());
    assert_eq!(cursor.next_batch().await.unwrap_err().category, rtdb_types::AnomalyCategory::Interrupted);
}

#[tokio::test]
async fn a_session_charges_the_shared_node_memory_until_it_is_dropped() {
    let placed = placed().await;
    let memory = Arc::clone(placed.node.memory());
    let baseline = memory.used_bytes();
    let session = placed.node.session("xtdb", Arc::new(Authority)).unwrap();
    assert!(memory.used_bytes() > baseline);
    drop(session);
    assert_eq!(memory.used_bytes(), baseline);
    placed.stop().await;
}

#[tokio::test]
async fn a_uri_reads_back_as_its_stored_text() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let placed = placed().await;
        let node = &placed.node;
        let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
        let original = "HTTP://host/e\u{301}";
        let operation = TxOp::PutDocs { table: TableRef::new("public","docs"), documents: Documents::new(vec![StructFields::from([
            ("_id".into(),Value::I64(1)),("uri".into(),Value::Uri(original.into())),
        ])],node.memory()).unwrap(),valid_from: None,valid_to: None };
        session.state_mut().execute_operation(operation).await.unwrap();
        assert_eq!(rows(session.query_sql("SELECT CAST(uri AS VARCHAR) FROM docs",vec![]).await.unwrap()).await,[vec![Value::Utf8(original.into())]]);
        drop(session);
        placed.stop().await;
    }).await.unwrap();
}

#[tokio::test]
async fn a_read_basis_after_the_latest_completed_tx_names_both_instants() {
    let placed = placed().await;
    let node = &placed.node;
    let cancellation = CancellationToken::new();
    let basis_at = |micros: i64| QueryBasis {
        snapshot: rtdb_types::TimeBasis { databases: BTreeMap::from([("xtdb".into(), vec![Some(rtdb_java_date::Instant::from(Timestamp(micros)))])]) },
        capture: None,
        resume_token: None,
        has_await_floor: false,
        snapshot_time: None, current_time: node.query_instant(), timezone: "UTC".into() };
    let error = node.query_context("xtdb", &basis_at(1_577_836_800_000_000), &Authority, &cancellation).await.err().unwrap();
    assert_eq!((error.code.as_str(), error.message.as_deref()), ("xtdb/unindexed-tx", Some("system-time (2020-01-01T00:00:00Z) is after the latest completed tx (nil)")));
    assert_eq!(serde_json::Value::Object(error.context.clone().into_iter().collect()), serde_json::json!({
        "latest-completed-tx": rtdb_types::transit_value::to_json_value(&rtdb_types::transit_value::TransitValue::Null).unwrap(),
        "system-time": rtdb_types::transit_value::to_json_value(&rtdb_types::transit_value::TransitValue::instant(rtdb_java_date::Instant::from(Timestamp(1_577_836_800_000_000))).unwrap()).unwrap(),
    }));
    placed.put("xtdb", "docs", vec![StructFields::from([("_id".into(), Value::I64(1)), ("value".into(), Value::I64(10))])]).await;
    let error = node.query_context("xtdb", &basis_at(1_609_459_200_000_000), &Authority, &cancellation).await.err().unwrap();
    let message = error.message.unwrap();
    assert!(message.starts_with("system-time (2021-01-01T00:00:00Z) is after the latest completed tx (#xt/tx-key {:tx-id 0, :system-time #xt/instant \"1970-01-01T00:00:"), "{message}");
    placed.stop().await;
}

#[tokio::test]
async fn clock_time_is_shown_in_the_session_zone_and_database_controls_report_their_target() {
    let placed = placed().await;
    let mut session = placed.node.session("xtdb", Arc::new(Authority)).unwrap();
    let token = session.state().cancellation().child_token();
    let parse = |sql| rtdb_sql::parse_control(sql, &Default::default()).unwrap().unwrap();
    session.state_mut().set_timezone("Europe/Paris").unwrap();
    let ControlResult::Rows(show) = session.execute_control(&parse("SHOW CLOCK_TIME"), &[], &token).await.unwrap() else { panic!() };
    let shown = rows(show).await;
    assert!(matches!(&shown[0][0], Value::Timestamp { timezone: Some(zone), .. } if zone == "Europe/Paris"), "{shown:?}");

    let error = match session.execute_control(&parse("ATTACH DATABASE new_db WITH $$ somethingElse: $$ "), &[], &token).await { Ok(_) => panic!(), Err(error) => error };
    assert_eq!(error.message.as_deref(), Some("Invalid database config in `ATTACH DATABASE`: Unknown property 'somethingElse'. Known properties are: critical, externalSource, log, mode, partitions, storage"));
    assert_eq!(error.context["sql"], "ATTACH DATABASE new_db WITH $$ somethingElse: $$");

    session.execute_control(&parse("BEGIN"), &[], &token).await.unwrap();
    for (sql, code, name) in [("ATTACH DATABASE new_db", "xtdb.pgwire/attach-db-in-tx", "new_db"), ("DETACH DATABASE old_db", "xtdb.pgwire/detach-db-in-tx", "old_db")] {
        let error = match session.execute_control(&parse(sql), &[], &token).await { Ok(_) => panic!(), Err(error) => error };
        assert_eq!((error.code.as_str(), &error.context["db-name"]), (code, &serde_json::json!(name)));
    }
    session.execute_control(&parse("ROLLBACK"), &[], &token).await.unwrap();
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn bijection_at_selects_read_validity_and_refuses_writes_until_cleared() {
    let placed = placed().await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    index_sql(&mut session, "INSERT INTO docs (_id, value, _valid_from, _valid_to)
        VALUES (1, 10, TIMESTAMP '2027-01-01T00:00:00Z', TIMESTAMP '2027-02-01T00:00:00Z')").await;
    let token = session.state().cancellation().child_token();
    let parse = |sql| rtdb_sql::parse_control(sql, &Default::default()).unwrap().unwrap();
    session.execute_control(&parse("SET bijection.at = TIMESTAMP '2027-01-15T00:00:00Z'"), &[], &token).await.unwrap();
    let result = rows(session.query_sql("SELECT value, CURRENT_TIMESTAMP FROM docs", vec![]).await.unwrap()).await;
    assert_eq!(result[0][0], Value::I64(10));
    let fixed = rtdb_java_date::parse_sql_timestamp_instant("2027-01-15T00:00:00Z", "UTC").unwrap().as_micros().unwrap();
    assert_eq!(rtdb_expr::timestamp_micros(&result[0][1], "UTC").unwrap(), fixed);
    assert!(session.execute_control(&parse("BEGIN READ WRITE"), &[], &token).await.is_err());
    let refused = session.state_mut().execute_tx(vec![put(node, 2, 20)], AutonomousTxOptions::default()).await.unwrap_err();
    assert_eq!(refused.code, "xtdb/read-only-tx");

    session.execute_control(&parse("SET bijection.at = NULL"), &[], &token).await.unwrap();
    assert!(rows(session.query_sql("SELECT value FROM docs", vec![]).await.unwrap()).await.is_empty());
    assert!(session.state_mut().execute_tx(vec![put(node, 2, 20)], AutonomousTxOptions::default()).await.unwrap().committed());
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn system_time_as_of_after_the_basis_reads_as_of_the_basis() {
    let placed = placed().await;
    let mut session = placed.node.session("xtdb", Arc::new(Authority)).unwrap();
    for value in [1, 2] { placed.put("xtdb", "docs", vec![StructFields::from([("_id".into(), Value::I64(1)), ("value".into(), Value::I64(value))])]).await; }
    let query = "SELECT value FROM docs FOR ALL VALID_TIME FOR SYSTEM_TIME AS OF TIMESTAMP '3002-01-01 00:00:00+00:00' ORDER BY value";
    assert_eq!(rows(session.query_sql(query, vec![]).await.unwrap()).await, [vec![Value::I64(1)], vec![Value::I64(2)]]);
    let past = "SELECT value FROM docs FOR ALL VALID_TIME FOR SYSTEM_TIME AS OF TIMESTAMP '1960-01-01 00:00:00+00:00'";
    assert!(rows(session.query_sql(past, vec![]).await.unwrap()).await.is_empty());
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_write_to_a_database_attached_only_to_read_is_refused_for_want_of_a_writer() {
    let placed = placed().await;
    let node = &placed.node;
    let db_id = uuid::Uuid::new_v4();
    placed.cell.create(db_id).await;
    let reader = Arc::new(MultiServing::new(placed.cell.reader(db_id).await, Arc::clone(&placed.cell.memory)));
    let permit = node.try_reserve_placed_open().unwrap().unwrap();
    let placement = ApplicationPlacement { installation: db_id, directory_epoch: 1, segment: 0 };
    node.attach_multi("ro_db".into(), reader, placement, permit).await.unwrap();
    let mut session = node.session("ro_db", Arc::new(Authority)).unwrap();
    let error = match session.state_mut().execute_tx(vec![put(node, 1, 1)], AutonomousTxOptions::default()).await { Ok(result) => result.error().cloned().expect("rejected"), Err(error) => error };
    assert!(error.is(rtdb_types::AnomalyKind::NoWriter), "a reader attachment with no route to a writer refuses the write: {error:?}");
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_table_of_wide_heterogeneous_documents_stays_queryable_within_its_budget() {
    let mut options = Placed::options();
    options.execution_memory_bytes = 64 * 1024 * 1024;
    let placed = placed_with(options).await;
    let mut session = placed.node.session("xtdb", Arc::new(Authority)).unwrap();
    let leaf = |i: i64| match i % 6 {
        0 => Value::I64(i), 1 => Value::Utf8(format!("s{i}")), 2 => Value::F64(i as f64 / 3.0), 3 => Value::Bool(i % 4 == 0),
        4 => Value::Timestamp { value: i * 1_000_000, unit: rtdb_types::TimeUnit::Microsecond, timezone: Some(format!("+{:02}:00", i % 12)) },
        _ => Value::Keyword(rtdb_types::Keyword::from_name(&format!("k{i}"))),
    };
    for i in 0..60 {
        let nested = Value::Struct(StructFields::from([(format!("f{}", i % 7), leaf(i)), ("l".into(), Value::list((0..(i % 5)).map(|j| leaf(i + j)).collect()))]));
        let document = BTreeMap::from([("_id".into(), Value::I64(1)), (format!("c{}", i % 9), Value::list(vec![nested, leaf(i + 1)]))]);
        placed.put("xtdb", "docs", vec![document.into()]).await;
    }
    assert_eq!(rows(session.query_sql("SELECT * FROM docs FOR VALID_TIME ALL", vec![]).await.unwrap()).await.len(), 60);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn now_in_an_xtql_temporal_filter_is_the_query_time() {
    let placed = placed().await;
    let mut session = placed.node.session("xtdb", Arc::new(Authority)).unwrap();
    placed.put("xtdb", "docs", vec![StructFields::from([("_id".into(), Value::I64(1)), ("value".into(), Value::I64(7))])]).await;
    let current = "(from :docs {:bind [value] :for-valid-time (in :now nil)})";
    assert_eq!(rows(session.query_xtql(current, vec![]).await.unwrap()).await, [vec![Value::I64(7)]]);
    let at_now = "(from :docs {:bind [value] :for-valid-time (at :now)})";
    assert_eq!(rows(session.query_xtql(at_now, vec![]).await.unwrap()).await, [vec![Value::I64(7)]]);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_left_join_through_an_argument_subquery_takes_the_dependent_binding() {
    let placed = placed().await;
    let mut session = placed.node.session("xtdb", Arc::new(Authority)).unwrap();
    for (id, b) in [(1, 1), (2, 3), (3, 0)] {
        let document = BTreeMap::from([("_id".into(), Value::I64(id)), ("a".into(), Value::I64(2)), ("b".into(), Value::I64(b))]);
        placed.put("xtdb", "docs", vec![document.into()]).await;
    }
    let query = "(-> (unify (from :docs [{:xt/id id} a b]) (left-join [(fn [a] (rel [{:b a}] [b])) (+ a 1)] [b])) (order-by id) (return id b))";
    assert_eq!(rows(session.query_xtql(query, vec![]).await.unwrap()).await, [vec![Value::I64(1), Value::Null], vec![Value::I64(2), Value::I64(3)], vec![Value::I64(3), Value::Null]]);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn xtql_projections_keep_their_written_column_order() {
    let placed = placed().await;
    let mut session = placed.node.session("xtdb", Arc::new(Authority)).unwrap();
    for (query, expected) in [
        ("(-> (rel [{:x 1 :y 2}] [x y]) (return y x))", vec!["y", "x"]),
        ("(-> (rel [{:x 1 :y 2}] [x y]) (with {:b 3} {:a 4}))", vec!["x", "y", "b", "a"]),
    ] {
        let cursor = session.query_xtql(query, vec![]).await.unwrap();
        assert_eq!(cursor.schema().fields().iter().map(|field| field.name.as_str()).collect::<Vec<_>>(), expected, "{query}");
    }
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn source_document_slices_fit_the_transaction_budget() {
    for (count, extra_fields) in [(100, 10), (2000, 0)] {
        let mut options = Placed::options();
        options.execution_memory_bytes = 256 * 1024 * 1024;
        let placed = placed_with(options).await;
        let node = &placed.node;
        let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
        let table = TableRef::new("public", "docs");
        let writes = (0..count).map(|id| {
            let mut document = StructFields::from([("_id".into(), Value::I64(id))]);
            for field in 0..extra_fields {
                document.insert(format!("field_{id}_{field}"), Value::Utf8(format!("value_{id}_{field}")));
            }
            TxOp::PutDocs {
                table: table.clone(), documents: Documents::new(vec![document], node.memory()).unwrap(),
                valid_from: None, valid_to: None,
            }
        }).collect();
        let result = session.state_mut().execute_tx(writes, AutonomousTxOptions::default()).await.unwrap();
        assert!(result.committed(), "{count} operations: {:?}", result.error());
        let projected = rows(session.query_sql("SELECT _id FROM docs", vec![]).await.unwrap()).await;
        assert_eq!(projected.len(), count as usize);
        drop(session);
        placed.stop().await;
    }
}

#[tokio::test]
async fn wide_heterogeneous_documents_flush_and_delete_across_blocks() {
    let mut options = Placed::options();
    options.execution_memory_bytes = 128 * 1024 * 1024;
    let placed = placed_with(options).await;
    let mut session = placed.node.session("xtdb", Arc::new(Authority)).unwrap();
    let leaf = |i: i64| match i % 5 {
        0 => Value::I64(i), 1 => Value::Utf8(format!("s{i}")), 2 => Value::F64(i as f64 / 3.0), 3 => Value::Bool(i % 4 == 0),
        _ => Value::Timestamp { value: i * 1_000_000, unit: rtdb_types::TimeUnit::Microsecond, timezone: Some(format!("+{:02}:00", i % 12)) },
    };
    let nested = |i: i64| (0..3).fold(leaf(i), |inner, depth| Value::Struct(StructFields::from([(format!("f{i}_{depth}"), inner), (format!("g{i}_{depth}"), Value::list(vec![leaf(i + depth), leaf(i + depth + 1)]))])));
    let documents = (0..80).map(|i| StructFields::from([
        ("_id".into(), Value::I64(i)),
        (format!("c{i}"), Value::list(vec![nested(i), leaf(i + 1)])),
    ])).collect::<Vec<_>>();
    placed.put("xtdb", "docs", documents).await;
    placed.flush("xtdb").await;
    placed.delete("xtdb", "docs", (0..80).map(EntityId::Integer).collect(), None).await;
    placed.flush("xtdb").await;
    assert!(rows(session.query_sql("SELECT * FROM docs", vec![]).await.unwrap()).await.is_empty());
    assert_eq!(rows(session.query_sql("SELECT * FROM docs FOR ALL VALID_TIME", vec![]).await.unwrap()).await.len(), 80);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_left_join_without_arguments_keeps_the_outer_binding() {
    let placed = placed().await;
    let mut session = placed.node.session("xtdb", Arc::new(Authority)).unwrap();
    for (id, parent) in [(1, None), (2, Some(1))] {
        let mut document = BTreeMap::from([("_id".into(), Value::I64(id))]);
        if let Some(parent) = parent { document.insert("parent".into(), Value::I64(parent)); }
        placed.put("xtdb", "docs", vec![document.into()]).await;
    }
    let query = "(-> (unify (from :docs [{:xt/id e}]) (left-join (from :docs [{:xt/id c :parent e}]) [e c])) (order-by e c) (return e c))";
    assert_eq!(rows(session.query_xtql(query, vec![]).await.unwrap()).await, [vec![Value::I64(1), Value::I64(2)], vec![Value::I64(2), Value::Null]]);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_put_error_names_its_table_and_a_patch_error_does_not() {
    let placed = placed().await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    let TxOp::PutDocs { table, documents, .. } = put(node, 1, 10) else { unreachable!() };
    let inverted = TxOp::PutDocs { table: table.clone(), documents, valid_from: Some(rtdb_types::Timestamp(2_000)), valid_to: Some(rtdb_types::Timestamp(1_000)) };
    let error = session.state_mut().execute_tx(vec![inverted], AutonomousTxOptions::default()).await.unwrap_err();
    assert_eq!(error.code, "xtdb.indexer/invalid-valid-times");
    assert_eq!(rtdb_format::transit::from_json_value(&error.context["table"]).unwrap(), rtdb_format::transit::TransitValue::table_ref(&table));
    let TxOp::PutDocs { table, documents, .. } = put(node, 1, 10) else { unreachable!() };
    let patch = TxOp::PatchDocs { table, documents, valid_from: Some(rtdb_types::Timestamp(2_000)), valid_to: Some(rtdb_types::Timestamp(1_000)) };
    let error = session.state_mut().execute_tx(vec![patch], AutonomousTxOptions::default()).await.unwrap_err();
    assert_eq!(error.code, "xtdb.indexer/invalid-valid-times");
    assert!(!error.context.contains_key("table"), "the reference's patch path adds no table: {:?}", error.context);
    drop(session); placed.stop().await;
}

#[tokio::test]
async fn a_replayed_patch_preserves_a_null_override_and_fills_both_valid_time_gaps() {
    use rtdb_types::Timestamp;

    let placed = placed().await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    let table = TableRef::new("public", "patch_segments");
    let documents = Documents::new(vec![StructFields::from([
        ("_id".into(), Value::I64(1)), ("retained".into(), Value::I64(11)),
    ])], node.memory()).unwrap();
    let put = TxOp::PutDocs {
        table: table.clone(), documents, valid_from: Some(Timestamp(10)), valid_to: Some(Timestamp(20)),
    };
    assert!(session.state_mut().execute_tx(vec![put], AutonomousTxOptions::default()).await.unwrap().committed());
    let documents = Documents::new(vec![StructFields::from([
        ("_id".into(), Value::I64(1)), ("retained".into(), Value::Null), ("revised".into(), Value::I64(42)),
    ])], node.memory()).unwrap();
    let patch = TxOp::PatchDocs {
        table, documents, valid_from: Some(Timestamp(5)), valid_to: Some(Timestamp(25)),
    };
    let result = session.state_mut().execute_tx(vec![patch], AutonomousTxOptions::default()).await.unwrap();
    assert!(result.committed(), "{:?}", result.error());
    let cursor = session.query_sql("SELECT retained, revised FROM patch_segments FOR ALL VALID_TIME ORDER BY _valid_from", vec![]).await.unwrap();
    assert_eq!(rows(cursor).await, [
        vec![Value::Null, Value::I64(42)],
        vec![Value::I64(11), Value::I64(42)],
        vec![Value::Null, Value::I64(42)],
    ]);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_stored_struct_reads_back_with_its_fields_in_written_order() {
    let placed = placed().await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    let data = Value::Struct(StructFields::from([("foo".into(), Value::I64(1)), ("bar".into(), Value::I64(2))]));
    let documents = Documents::new(vec![StructFields::from([("_id".into(), Value::I64(1)), ("data".into(), data.clone())])], node.memory()).unwrap();
    let put = TxOp::PutDocs { table: TableRef::new("public", "docs"), documents, valid_from: None, valid_to: None };
    assert!(session.state_mut().execute_tx(vec![put], AutonomousTxOptions::default()).await.unwrap().committed());
    let insert = TxOp::Sql { sql: "INSERT INTO sql_docs (_id, data) VALUES (1, OBJECT(foo: 1, bar: 2))".into(), args: None };
    assert!(session.state_mut().execute_tx(vec![insert], AutonomousTxOptions::default()).await.unwrap().committed());
    for table in ["docs", "sql_docs"] {
        let cursor = session.query_sql(&format!("SELECT data FROM {table}"), vec![]).await.unwrap();
        let Value::Struct(fields) = &rows(cursor).await[0][0] else { panic!("Expected a struct") };
        assert_eq!(fields.keys().collect::<Vec<_>>(), ["foo", "bar"], "{table}");
    }
    let equal = rows(session.query_sql("SELECT OBJECT(a: 1, b: 2) = OBJECT(b: 2, a: 1), OBJECT(a: 1) = OBJECT(a: 1, b: 2)", vec![]).await.unwrap()).await;
    assert_eq!(equal, [vec![Value::Bool(true), Value::Bool(false)]], "structs compare as maps whatever their field order");
    drop(session); placed.stop().await;
}

#[tokio::test]
async fn a_placed_catalog_starts_empty_and_holds_exactly_what_is_attached_and_detached_locally() {
    let placed = Placed::empty(local()).await;
    let node = &placed.node;
    assert!(node.catalog().database_names().is_empty(), "nothing starts open, not even a primary");
    assert!(node.catalog().secondary_databases().is_empty());
    assert_eq!(node.catalog().check_attach("shop", &DatabaseConfig::default()).unwrap_err().code, "xtdb/fixed-database-catalog", "log-borne instructions are refused");

    placed.attach("shop").await;
    placed.put("shop", "docs", vec![StructFields::from([("_id".into(), Value::I64(1)), ("value".into(), Value::I64(10))])]).await;
    let mut session = node.session("shop", Arc::new(Authority)).unwrap();
    assert_eq!(rows(session.query_sql("SELECT value FROM docs", vec![]).await.unwrap()).await, [vec![Value::I64(10)]]);
    drop(session);

    node.detach_local("shop".into()).await.unwrap();
    assert!(node.catalog().database("shop").is_err(), "a detached database no longer resolves");
    tokio::time::timeout(Duration::from_secs(10), async {
        while node.catalog().is_draining("shop") { tokio::task::yield_now().await; }
    }).await.expect("the detach drains");
    placed.attach("shop").await;
    placed.stop().await;
}

#[tokio::test]
async fn every_reader_of_one_catalog_version_shares_its_open_databases_until_membership_changes() {
    let placed = Placed::empty(local()).await;
    let node = &placed.node;
    placed.attach("shop").await;
    let first = node.catalog().open_database_map();
    assert!(Arc::ptr_eq(&first, &node.catalog().open_database_map()), "readers of one version share its open databases");
    assert_eq!(first.keys().cloned().collect::<Vec<_>>(), ["shop"]);

    placed.attach("blog").await;
    let attached = node.catalog().open_database_map();
    assert_eq!(attached.keys().cloned().collect::<Vec<_>>(), ["blog", "shop"]);
    assert_eq!(first.keys().cloned().collect::<Vec<_>>(), ["shop"], "an earlier reader keeps the version it read");

    node.detach_local("shop".into()).await.unwrap();
    assert_eq!(node.catalog().open_database_map().keys().cloned().collect::<Vec<_>>(), ["blog"]);
    assert_eq!(node.catalog().open_databases().keys().cloned().collect::<Vec<_>>(), ["blog"]);
    drop((first, attached));
    placed.stop().await;
}

#[tokio::test]
async fn queries_share_one_credited_budget_that_never_holds_back_the_node_limit() {
    let placed = placed().await;
    let node = &placed.node;
    assert!(Arc::ptr_eq(&node.query_memory(), &node.query_memory()));
    placed.put("xtdb", "docs", vec![StructFields::from([("_id".into(), Value::I64(1)), ("value".into(), Value::I64(10))])]).await;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    for _ in 0..50 {
        assert_eq!(rows(session.query_sql("SELECT value FROM docs", vec![]).await.unwrap()).await, [vec![Value::I64(10)]]);
    }
    let available = node.memory().available_bytes();
    let whole = node.memory().reserve(available).expect("unspent query credit is reclaimed for a reservation that fits");
    assert!(node.memory().reserve(1).is_err());
    drop(whole);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_session_on_a_placed_node_sees_its_own_database_and_no_other() {
    let placed = Placed::empty(local()).await;
    let node = &placed.node;
    for name in ["shop", "blog"] { placed.attach(name).await; }
    placed.put("blog", "docs", vec![StructFields::from([("_id".into(), Value::I64(1)), ("value".into(), Value::I64(10))])]).await;
    placed.put("shop", "docs", vec![StructFields::from([("_id".into(), Value::I64(1)), ("value".into(), Value::I64(20))])]).await;
    let mut blog = node.session("blog", Arc::new(Authority)).unwrap();
    let mut shop = node.session("shop", Arc::new(Authority)).unwrap();
    assert_eq!(rows(shop.query_sql("SELECT value FROM docs", vec![]).await.unwrap()).await, [vec![Value::I64(20)]]);
    let reached = match shop.query_sql("SELECT value FROM blog.public.docs", vec![]).await { Ok(cursor) => Some(rows(cursor).await), Err(_) => None };
    assert!(reached.as_ref().is_none_or(|rows| rows.is_empty()), "another tenant's table is not reachable by name: {reached:?}");
    assert_eq!(rows(blog.query_sql("SELECT value FROM blog.public.docs", vec![]).await.unwrap()).await, [vec![Value::I64(10)]], "a session still names its own database");
    shop.state_mut().set_auto_commit(false).await.unwrap();
    let basis = shop.state_mut().read_basis().await.unwrap();
    assert_eq!(basis.snapshot.databases.keys().cloned().collect::<Vec<_>>(), ["shop"], "a session's basis names no other tenant");
    shop.state_mut().rollback_tx().unwrap();
    drop((shop, blog));
    placed.stop().await;
}

#[tokio::test]
async fn concurrent_transactions_with_one_idempotency_key_commit_once_and_both_report_it() {
    let placed = placed().await;
    let node = &placed.node;
    let metadata = || {
        let mut options = AutonomousTxOptions::default();
        options.user_metadata = Some(rtdb_tx::UserMetadata::new(Value::Struct(StructFields::from([("idempotency_key".into(), Value::Utf8("charge-7".into()))])), node.memory()).unwrap());
        options
    };
    let mut first = node.session("xtdb", Arc::new(Authority)).unwrap();
    let mut second = node.session("xtdb", Arc::new(Authority)).unwrap();
    let (a, b) = tokio::join!(
        first.state_mut().execute_tx(vec![put(node, 1, 10)], metadata()),
        second.state_mut().execute_tx(vec![put(node, 1, 10)], metadata()),
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    assert!(a.committed() && b.committed(), "both callers are told the keyed transaction committed");
    assert_eq!(a.tx_key(), b.tx_key(), "and both are told it is the same transaction");
    assert_eq!(rows(first.query_sql("SELECT COUNT(*) FROM docs", vec![]).await.unwrap()).await, [vec![Value::I64(1)]], "only one of them ran");
    let different = first.state_mut().execute_tx(vec![put(node, 2, 20)], metadata()).await.unwrap();
    assert_eq!(different.error().map(|error| error.code.as_str()), Some("rtdb/idempotency-conflict"), "the key cannot name a different transaction");
    assert_eq!(rows(first.query_sql("SELECT COUNT(*) FROM docs", vec![]).await.unwrap()).await, [vec![Value::I64(1)]]);
    drop((first, second));
    placed.stop().await;
}

#[tokio::test]
async fn a_command_resent_under_its_session_key_on_a_new_session_writes_nothing_again() {
    let placed = placed().await;
    let node = &placed.node;
    let command = |key: &'static str, ids: [i64; 2]| {
        let node = node.clone();
        async move {
            let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
            session.state_mut().set_parameter(rtdb_node::IDEMPOTENCY_KEY_PARAMETER, Some(key.into())).unwrap();
            for id in ids { assert!(session.state_mut().execute_tx(vec![put(node, id, id)], AutonomousTxOptions::default()).await.unwrap().committed()); }
        }
    };
    command("first", [1, 2]).await;
    command("first", [1, 2]).await;
    command("second", [5, 6]).await;
    let mut altered = node.session("xtdb", Arc::new(Authority)).unwrap();
    altered.state_mut().set_parameter(rtdb_node::IDEMPOTENCY_KEY_PARAMETER, Some("first".into())).unwrap();
    let refused = altered.state_mut().execute_tx(vec![put(node, 3, 3)], AutonomousTxOptions::default()).await.unwrap();
    assert_eq!(refused.error().map(|error| error.code.as_str()), Some("rtdb/idempotency-conflict"), "a resend that changes a transaction is refused");
    drop(altered);
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    assert_eq!(rows(session.query_sql("SELECT _id FROM docs ORDER BY _id", vec![]).await.unwrap()).await, [[Value::I64(1)], [Value::I64(2)], [Value::I64(5)], [Value::I64(6)]].map(Vec::from),
        "the resent command's transactions take the keys the first run's did, in order, and run no more");
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn each_argument_row_of_a_batched_update_reads_what_the_rows_before_it_wrote() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let placed = placed().await;
        let node = &placed.node;
        let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
        let insert = TxOp::Sql { sql: "INSERT INTO docs (_id, value) VALUES (?, ?)".into(), args: Some(SqlArguments::from_rows(vec![vec![Value::I64(1), Value::I64(10)], vec![Value::I64(2), Value::I64(20)]], node.memory()).unwrap()) };
        assert!(session.state_mut().execute_tx(vec![insert], AutonomousTxOptions::default()).await.unwrap().committed());
        let arguments = vec![vec![Value::I64(5), Value::I64(1)], vec![Value::I64(7), Value::I64(2)], vec![Value::I64(100), Value::I64(1)]];
        let update = TxOp::Sql { sql: "UPDATE docs SET added = ?, value = value + 1 WHERE _id = ?".into(), args: Some(SqlArguments::from_rows(arguments, node.memory()).unwrap()) };
        let updated = session.state_mut().execute_tx(vec![update], AutonomousTxOptions::default()).await.unwrap();
        assert!(updated.committed(), "{:?}", updated.error());
        assert_eq!(rows(session.query_sql("SELECT _id, value, added FROM docs ORDER BY _id", vec![]).await.unwrap()).await,
            vec![vec![Value::I64(1), Value::I64(12), Value::I64(100)], vec![Value::I64(2), Value::I64(21), Value::I64(7)]]);
        drop(session);
        placed.stop().await;
    }).await.unwrap();
}

fn put_rows(node: &Node, table: &str, documents: Vec<StructFields<Value>>, valid_from: Option<Timestamp>, valid_to: Option<Timestamp>) -> TxOp {
    TxOp::PutDocs { table: TableRef::new("public", table), documents: Documents::new(documents, node.memory()).unwrap(), valid_from, valid_to }
}
fn sql(node: &Node, sql: &str, arguments: Vec<Value>) -> TxOp {
    TxOp::Sql { sql: sql.into(), args: (!arguments.is_empty()).then(|| SqlArguments::from_rows(vec![arguments], node.memory()).unwrap()) }
}

#[tokio::test]
async fn a_set_based_update_rewrites_exactly_the_rows_whose_assigned_values_differ() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let placed = placed().await;
        let node = &placed.node;
        let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
        let instant = |micros: i64| Value::Timestamp { value: micros, unit: rtdb_types::TimeUnit::Microsecond, timezone: Some("UTC".into()) };
        let row = |id: i64, f: Value, t: Value, n: Value, ts: Value, d: Value| StructFields::from([("_id".into(), Value::I64(id)), ("f".into(), f), ("t".into(), t), ("n".into(), n), ("ts".into(), ts), ("d".into(), d)]);
        let documents = vec![
            row(1, Value::F64(1.5), Value::Utf8("a".into()), Value::I64(1), instant(1_000), Value::DateDay(18_000)),
            row(2, Value::F64(f64::NAN), Value::Null, Value::Null, Value::Null, Value::Null),
            row(3, Value::F64(0.0), Value::Utf8(String::new()), Value::I64(2), instant(-1), Value::DateDay(-1)),
            row(4, Value::Null, Value::Utf8("b".into()), Value::I64(3), instant(i64::MAX - 1), Value::DateDay(0)),
        ];
        assert!(session.state_mut().execute_tx(vec![put_rows(node, "items", documents, None, None)], AutonomousTxOptions::default()).await.unwrap().committed());
        for (statement, arguments) in [
            // Only NaN differs from itself; a null equals a null.
            ("UPDATE items SET f = f", vec![]),
            // -0.0 equals 0.0, so the stored 0.0 keeps its sign.
            ("UPDATE items SET f = ? WHERE _id = 3", vec![Value::F64(-0.0)]),
            ("UPDATE items SET t = t, ts = ts, d = d", vec![]),
            ("UPDATE items SET n = n + 1", vec![]),
            ("UPDATE items SET f = f * 1.01 WHERE n < 100", vec![]),
        ] {
            let result = session.state_mut().execute_tx(vec![sql(node, statement, arguments)], AutonomousTxOptions::default()).await.unwrap();
            assert!(result.committed(), "{statement}: {:?}", result.error());
        }
        let versions = rows(session.query_sql("SELECT _id, COUNT(*) AS versions FROM items FOR ALL SYSTEM_TIME GROUP BY _id ORDER BY _id", vec![]).await.unwrap()).await;
        assert_eq!(versions, [1, 2, 3, 4].into_iter().zip([3, 2, 2, 2]).map(|(id, count)| vec![Value::I64(id), Value::I64(count)]).collect::<Vec<_>>());
        let current = rows(session.query_sql("SELECT _id, f, t, n, ts, d FROM items ORDER BY _id", vec![]).await.unwrap()).await;
        let f = |row: usize| match current[row][1] { Value::F64(value) => Some(value.to_bits()), Value::Null => None, ref other => panic!("{other:?}") };
        assert_eq!([f(0), f(2), f(3)], [Some((1.5f64 * 1.01).to_bits()), Some(0.0f64.to_bits()), None]);
        assert!(f64::from_bits(f(1).unwrap()).is_nan());
        assert_eq!(current.iter().map(|row| row[3].clone()).collect::<Vec<_>>(), [Value::I64(2), Value::Null, Value::I64(3), Value::I64(4)]);
        assert_eq!(current.iter().map(|row| (row[2].clone(), row[4].clone(), row[5].clone())).collect::<Vec<_>>(), [
            (Value::Utf8("a".into()), instant(1_000), Value::DateDay(18_000)), (Value::Null, Value::Null, Value::Null),
            (Value::Utf8(String::new()), instant(-1), Value::DateDay(-1)), (Value::Utf8("b".into()), instant(i64::MAX - 1), Value::DateDay(0)),
        ]);
        drop(session);
        placed.stop().await;
    }).await.unwrap();
}

#[tokio::test]
async fn an_updated_row_is_valid_from_the_transaction_time_to_the_end_of_the_version_it_replaces() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let placed = placed().await;
        let node = &placed.node;
        let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
        let instant = |time: Timestamp| Value::Timestamp { value: time.0, unit: rtdb_types::TimeUnit::Microsecond, timezone: Some("UTC".into()) };
        let row = |id: i64, value: i64| StructFields::from([("_id".into(), Value::I64(id)), ("v".into(), Value::I64(value))]);
        let (start, end) = (Timestamp(500), Timestamp(10_000_000_000));
        let bounded = session.state_mut().execute_tx(vec![put_rows(node, "spans", vec![row(1, 10)], Some(start), Some(end))], AutonomousTxOptions::default()).await.unwrap();
        let open = session.state_mut().execute_tx(vec![put_rows(node, "spans", vec![row(2, 20)], None, None)], AutonomousTxOptions::default()).await.unwrap();
        assert!(bounded.committed() && open.committed());
        let updated = session.state_mut().execute_tx(vec![sql(node, "UPDATE spans SET v = v + 1", vec![])], AutonomousTxOptions::default()).await.unwrap();
        assert!(updated.committed(), "{:?}", updated.error());
        let now = updated.tx_key().system_time;
        let history = rows(session.query_sql("SELECT _id, v, _valid_from, _valid_to FROM spans FOR ALL VALID_TIME ORDER BY _id, _valid_from", vec![]).await.unwrap()).await;
        assert_eq!(history, vec![
            vec![Value::I64(1), Value::I64(10), instant(start), instant(now)],
            vec![Value::I64(1), Value::I64(11), instant(now), instant(end)],
            vec![Value::I64(2), Value::I64(20), instant(open.tx_key().system_time), instant(now)],
            vec![Value::I64(2), Value::I64(21), instant(now), Value::Null],
        ]);
        drop(session);
        placed.stop().await;
    }).await.unwrap();
}

#[derive(Default)]
struct OrderedIndexReads(std::sync::Mutex<Vec<Option<usize>>>);

#[async_trait]
impl rtdb_query::ScanAccelerator for OrderedIndexReads {
    async fn candidate_iids(&self, request: &rtdb_query::ScanRequest<'_>) -> Result<Option<BTreeSet<rtdb_types::Iid>>> {
        if request.scan.table.name.table == TableRef::new("public", "orders") {
            self.0.lock().unwrap().push(request.scan.iids.as_ref().map(BTreeSet::len));
        }
        Ok(None)
    }
}

impl OrderedIndexReads {
    fn take(&self) -> Vec<Option<usize>> { std::mem::take(&mut *self.0.lock().unwrap()) }
}

async fn index_sql(session: &mut NativeSession, statement: &str) -> rtdb_types::Timestamp {
    let result = session.state_mut().execute_tx(
        vec![TxOp::Sql { sql: statement.into(), args: None }], AutonomousTxOptions::default(),
    ).await.unwrap();
    assert!(result.committed(), "{statement}: {result:?}");
    result.tx_key().system_time
}

async fn index_flush(placed: &Placed, name: &str) {
    placed.flush(name).await;
}

#[derive(Clone, Default)]
struct BatchSortTrace(Arc<std::sync::Mutex<BTreeMap<String, u64>>>);

impl rtdb_observe::Tracer for BatchSortTrace {
    fn query_enabled(&self) -> bool { true }
    fn transaction_enabled(&self) -> bool { false }
    fn start(&self, _: Option<rtdb_observe::SpanContext>, _: &str, _: &[(&str, rtdb_observe::TraceValue<'_>)]) -> Option<Box<dyn rtdb_observe::TraceSpan>> {
        Some(Box::new(self.clone()))
    }
}

impl rtdb_observe::TraceSpan for BatchSortTrace {
    fn context(&self) -> rtdb_observe::SpanContext {
        rtdb_observe::SpanContext { trace_id: [1; 16], span_id: [1; 8] }
    }
    fn attribute(&mut self, name: &str, value: rtdb_observe::TraceValue<'_>) {
        let value = match value {
            rtdb_observe::TraceValue::Unsigned(value) => value,
            rtdb_observe::TraceValue::Boolean(value) => u64::from(value),
            _ => return,
        };
        let mut trace = self.0.lock().unwrap();
        trace.entry(name.into()).and_modify(|old| *old = (*old).max(value)).or_insert(value);
    }
    fn end_at(&mut self, _: std::time::SystemTime) {}
}

#[tokio::test]
async fn arrow_probe_unions_sort_stably_in_memory_and_in_spill_runs() {
    for (sort_memory_bytes, spills) in [(1 << 20, 0), (1, 1)] {
        let trace = BatchSortTrace::default();
        let clock = TestClock::starting_at(1_000_000);
        let mut services = Placed::services(clock.clone(), local());
        services.tracer = Some(Arc::new(trace.clone()));
        let mut config = Placed::options();
        config.query.sort_memory_bytes = sort_memory_bytes;
        config.query.batch_rows = 2;
        let placed = Placed::start_with(config, services, clock).await;
        let node = &placed.node;
        let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
        let history = |id: i64, world: i64, key: &str, value: u8| StructFields::from([
            ("_id".into(), Value::I64(id)), ("world".into(), Value::I64(world)), ("key".into(), Value::Utf8(key.into())),
            ("idx".into(), Value::I64(0)), ("value".into(), Value::Binary(vec![value])),
        ]);
        placed.put("xtdb", "histories", vec![history(1, 1, "b", 0x42), history(2, 1, "a", 0x4c), history(3, 2, "a", 0x52), history(4, 2, "b", 0x4e)]).await;
        let payloads = "SELECT key, value FROM (
            SELECT 0::BIGINT AS probe, key, value, _system_from, idx FROM histories WHERE world = 1
            UNION ALL
            SELECT 0::BIGINT AS probe, key, value, _system_from, idx FROM histories WHERE world = 2
        ) AS worldstore_probes ORDER BY probe, key, _system_from DESC, idx DESC";
        let context = session.query_context().await.unwrap();
        let prepared = PreparedSql::prepare(payloads, &context, Default::default(), ResultSignaturePolicy::Dynamic).unwrap();
        let result = rows(prepared.open_query_columns_typed(context.clone(), vec![], &[]).await.unwrap()).await;
        assert_eq!(result, [("a", b'L'), ("a", b'R'), ("b", b'B'), ("b", b'N')]
            .map(|(key, payload)| vec![Value::Utf8(key.into()), Value::Binary(vec![payload])]));
        assert_eq!(context.spill_bytes(), 0);
        {
            let mut trace = trace.0.lock().unwrap();
            assert_eq!(trace.get("sort_columnar"), Some(&1));
            assert_eq!(trace.get("sort_arrow_keys"), Some(&1));
            assert_eq!(trace.get("union_all_columnar"), Some(&1));
            assert_eq!(trace.get("sort_columnar_spill"), Some(&spills));
            trace.clear();
        }

        let keys = "SELECT * FROM (
            SELECT 0::BIGINT AS probe, a.key FROM (
                SELECT DISTINCT key FROM histories WHERE world = 1 ORDER BY key ASC LIMIT 1) AS a
            UNION ALL
            SELECT 1::BIGINT AS probe, b.key FROM (
                SELECT DISTINCT key FROM histories WHERE world = 2 ORDER BY key DESC LIMIT 1) AS b
        ) AS worldstore_probes ORDER BY probe, key";
        let prepared = PreparedSql::prepare(keys, &context, Default::default(), ResultSignaturePolicy::Dynamic).unwrap();
        assert_eq!(rows(prepared.open_query_columns_typed(context, vec![], &[]).await.unwrap()).await, [
            vec![Value::I64(0), Value::Utf8("a".into())],
            vec![Value::I64(1), Value::Utf8("b".into())],
        ]);
        assert_eq!(trace.0.lock().unwrap().get("union_all_columnar"), Some(&1));
        drop(session);
        placed.stop().await;
    }
}

#[tokio::test]
async fn columnar_sort_spills_for_buffers_held_by_selected_payloads() {
    let trace = BatchSortTrace::default();
    let clock = TestClock::starting_at(1_000_000);
    let mut services = Placed::services(clock.clone(), local());
    services.tracer = Some(Arc::new(trace.clone()));
    let mut config = Placed::options();
    config.query.sort_memory_bytes = 32 * 1024;
    config.query.batch_rows = 2;
    let placed = Placed::start_with(config, services, clock).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    let payload = |id| Value::FixedSizeList(vec![Value::I64(id)].into());
    for id in [3, 1, 2] {
        placed.put("xtdb", "loads", vec![StructFields::from([
            ("_id".into(), Value::I64(id)), ("cost".into(), Value::I64(4 - id)), ("payload".into(), payload(id)),
            ("unprojected".into(), Value::Binary(vec![id as u8; 64 * 1024])),
        ])]).await;
        index_flush(&placed, "xtdb").await;
    }
    let context = session.query_context().await.unwrap();
    let prepared = PreparedSql::prepare(
        "SELECT _id, payload FROM loads ORDER BY cost", &context, Default::default(), ResultSignaturePolicy::Dynamic,
    ).unwrap();

    let result = rows(prepared.open_query_columns_typed(context, vec![], &[]).await.unwrap()).await;

    assert_eq!(result, [3, 2, 1].map(|id| vec![Value::I64(id), payload(id)]));
    let reported_spill = trace.0.lock().unwrap().get("sort_columnar_spill").copied();
    assert_eq!(reported_spill, Some(1));
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn ordered_index_declaration_if_not_exists_preserves_the_definition() {
    let placed = placed().await;
    let mut session = placed.node.session("xtdb", Arc::new(Authority)).unwrap();
    index_sql(&mut session, "CREATE INDEX IF NOT EXISTS orders_key ON orders (priority, _id)").await;
    let query = "SELECT columns, version FROM xt.ordered_indexes WHERE _id = 'orders_key'";
    let original = rows(session.query_sql(query, vec![]).await.unwrap()).await;
    assert_eq!(original.len(), 1);
    index_sql(&mut session, "CREATE INDEX IF NOT EXISTS orders_key ON orders (_id)").await;
    assert_eq!(rows(session.query_sql(query, vec![]).await.unwrap()).await, original);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn ordered_index_publishes_its_own_roots_and_seeks_both_directions_at_a_basis() {
    let observer = Arc::new(OrderedIndexReads::default());
    let placed = placed_observing(observer.clone()).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    index_sql(&mut session, "CREATE INDEX orders_by_customer ON orders (customer, priority, _id)").await;

    index_sql(&mut session, "INSERT INTO orders RECORDS {_id: 1, customer: 'a', priority: 1}, {_id: 2, customer: 'a', priority: 2}, {_id: 3, customer: 'b', priority: 0}").await;
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;
    let past = index_sql(&mut session, "INSERT INTO orders RECORDS {_id: 4, customer: 'a', priority: 2}, {_id: 5, customer: 'a', priority: 3}, {_id: 6, customer: 'a', priority: 5}").await;
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;

    let measured = rows(session.query_sql(
        "SELECT index_name, definition_version, through_block, file_bytes \
         FROM xt.live_ordered_index_storage WHERE schema_name = 'public' AND table_name = 'orders'",
        vec![],
    ).await.unwrap()).await;
    let [entry] = measured.as_slice() else { panic!("Expected exactly one published index: {measured:?}"); };
    let [Value::Utf8(name), Value::I64(version), Value::I64(through), Value::I64(bytes)] = entry.as_slice()
    else { panic!("Expected one published index's metadata: {entry:?}"); };
    assert_eq!(name, "orders_by_customer");
    assert!(*version >= 0);
    assert!(*through >= 0);
    assert!(*bytes > 0);
    assert!(placed.head("xtdb").await.snapshot.trie_entries(&TableRef::new("public", "orders")).iter().all(|trie| trie.key.level() == 0));

    let warm = "SELECT _id FROM orders WHERE customer = 'a' ORDER BY priority, _id LIMIT 1";
    assert_eq!(rows(session.query_sql(warm, vec![]).await.unwrap()).await, [vec![Value::I64(1)]]);
    assert!(observer.take().is_empty());

    let bounded = "SELECT _id FROM orders WHERE customer = 'a' ORDER BY priority, _id LIMIT ? OFFSET ?";
    assert_eq!(rows(session.query_sql(bounded, vec![Value::I64(2), Value::I64(1)]).await.unwrap()).await,
        [vec![Value::I64(2)], vec![Value::I64(4)]]);
    assert!(observer.take().is_empty());

    index_sql(&mut session, "UPDATE orders SET priority = 9 WHERE _id = 1").await;
    index_sql(&mut session, "DELETE FROM orders WHERE _id = 2").await;
    index_sql(&mut session, "INSERT INTO orders RECORDS {_id: 7, customer: 'a', priority: 2}").await;
    let current = "SELECT _id FROM orders WHERE customer = 'a' AND priority >= 2 ORDER BY priority, _id LIMIT 2";
    observer.take();
    assert_eq!(rows(session.query_sql(current, vec![]).await.unwrap()).await, [vec![Value::I64(4)], vec![Value::I64(7)]]);
    assert!(observer.take().is_empty());

    let next = "SELECT _id FROM orders WHERE customer = 'a' AND (priority > 2 OR (priority = 2 AND _id > 4)) ORDER BY priority, _id LIMIT 2";
    assert_eq!(rows(session.query_sql(next, vec![]).await.unwrap()).await, [vec![Value::I64(7)], vec![Value::I64(5)]]);
    assert!(observer.take().is_empty());

    let offset = "SELECT _id FROM orders WHERE customer = 'a' ORDER BY priority, _id LIMIT 2 OFFSET 1";
    assert_eq!(rows(session.query_sql(offset, vec![]).await.unwrap()).await, [vec![Value::I64(7)], vec![Value::I64(5)]]);
    assert!(observer.take().is_empty());

    let reverse = "SELECT _id FROM orders WHERE customer = 'a' ORDER BY priority DESC, _id DESC LIMIT 2";
    assert_eq!(rows(session.query_sql(reverse, vec![]).await.unwrap()).await, [vec![Value::I64(1)], vec![Value::I64(6)]]);
    assert!(observer.take().is_empty());

    let old = "SELECT _id FROM orders FOR SYSTEM_TIME AS OF ? WHERE customer = 'a' ORDER BY priority, _id LIMIT 2";
    let at = Value::Timestamp { value: past.0, unit: rtdb_types::TimeUnit::Microsecond, timezone: Some("UTC".into()) };
    assert_eq!(rows(session.query_sql(old, vec![at]).await.unwrap()).await, [vec![Value::I64(1)], vec![Value::I64(2)]]);
    assert!(observer.take().is_empty());

    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn ordered_index_pages_zoned_instants_at_head_and_at_a_retained_system_time() {
    let observer = Arc::new(OrderedIndexReads::default());
    let placed = placed_observing(observer.clone()).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    index_sql(
        &mut session,
        "CREATE INDEX orders_effective ON orders (effective, _id)",
    )
    .await;

    let instant = |value, zone: &str| Value::Timestamp {
        value,
        unit: rtdb_types::TimeUnit::Microsecond,
        timezone: Some(zone.into()),
    };
    let row = |id, micros| {
        StructFields::from([
            ("_id".into(), Value::I64(id)),
            ("effective".into(), instant(micros, "UTC")),
        ])
    };
    let past = session
        .state_mut()
        .execute_tx(
            vec![put_rows(
                node,
                "orders",
                vec![row(1, -1), row(2, 0), row(3, 0), row(4, 2)],
                None,
                None,
            )],
            AutonomousTxOptions::default(),
        )
        .await
        .unwrap();
    assert!(past.committed());
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;

    let revised = session
        .state_mut()
        .execute_tx(
            vec![put_rows(node, "orders", vec![row(1, 3)], None, None)],
            AutonomousTxOptions::default(),
        )
        .await
        .unwrap();
    assert!(revised.committed());
    observer.take();

    let current = "SELECT _id, effective FROM orders ORDER BY effective DESC, _id DESC LIMIT 2";
    assert_eq!(
        rows(session.query_sql(current, vec![]).await.unwrap()).await,
        [
            vec![Value::I64(1), instant(3, "UTC")],
            vec![Value::I64(4), instant(2, "UTC")],
        ]
    );
    assert!(observer.take().is_empty());

    let old = "SELECT _id, effective FROM orders FOR SYSTEM_TIME AS OF ?
               WHERE effective >= ? ORDER BY effective, _id LIMIT 1";
    let basis = instant(past.tx_key().system_time.0, "UTC");
    assert_eq!(
        rows(
            session
                .query_sql(old, vec![basis.clone(), instant(-1, "+01:00")])
                .await
                .unwrap()
        )
        .await,
        [vec![Value::I64(1), instant(-1, "UTC")],]
    );
    assert!(observer.take().is_empty());

    let continuation = "SELECT _id FROM orders FOR SYSTEM_TIME AS OF ?
                        WHERE effective > ? OR (effective = ? AND _id > 2)
                        ORDER BY effective, _id LIMIT 2";
    let boundary = instant(0, "+01:00");
    assert_eq!(
        rows(
            session
                .query_sql(continuation, vec![basis, boundary.clone(), boundary])
                .await
                .unwrap()
        )
        .await,
        [vec![Value::I64(3)], vec![Value::I64(4)],]
    );
    assert!(observer.take().is_empty());
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn ordered_float_keys_sort_signed_zeros_and_keep_nan_out_of_comparisons() {
    let observer = Arc::new(OrderedIndexReads::default());
    let placed = placed_observing(observer.clone()).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    index_sql(&mut session, "CREATE INDEX orders_amount ON orders (amount, _id)").await;
    let input = [
        (1, 0.0), (2, -0.0), (3, f64::NAN), (4, -f64::NAN),
        (5, 0.5), (6, f64::NEG_INFINITY), (7, f64::INFINITY),
    ].into_iter().map(|(id, amount)| StructFields::from([
        ("_id".into(), Value::I64(id)), ("amount".into(), Value::F64(amount)),
    ])).collect();
    let commit = session.state_mut().execute_tx(
        vec![put_rows(node, "orders", input, None, None)],
        AutonomousTxOptions::default(),
    ).await.unwrap();
    assert!(commit.committed());
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;
    let ids = |ids: &[i64]| ids.iter().map(|&id| vec![Value::I64(id)]).collect::<Vec<_>>();
    let all = "SELECT _id FROM orders ORDER BY amount, _id LIMIT 7";
    assert_eq!(rows(session.query_sql(all, vec![]).await.unwrap()).await, ids(&[6, 2, 1, 5, 7, 3, 4]));
    assert!(observer.take().is_empty(), "the ordered seek should select the rows");

    let above = "SELECT _id FROM orders WHERE amount > ? ORDER BY amount DESC, _id DESC LIMIT 1";
    assert_eq!(rows(session.query_sql(above, vec![Value::F64(0.25)]).await.unwrap()).await, ids(&[7]));
    assert!(observer.take().is_empty(), "NaN cannot occupy an indexed limit slot");

    let zeros = "SELECT _id FROM orders WHERE amount = ? ORDER BY amount, _id LIMIT 2";
    assert_eq!(rows(session.query_sql(zeros, vec![Value::F64(0.0)]).await.unwrap()).await, ids(&[2, 1]));
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn ordered_index_gathers_projected_table_columns_at_the_original_basis() {
    let observer = Arc::new(OrderedIndexReads::default());
    let placed = placed_observing(observer.clone()).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    index_sql(&mut session, "CREATE INDEX orders_key ON orders (customer, priority, _id)").await;
    index_sql(&mut session,
        "INSERT INTO orders RECORDS {_id: 1, customer: 'a', priority: 3, payload: 'third', detail: {a: 3}},
         {_id: 2, customer: 'a', priority: 1, payload: 'first', detail: {a: 1}}").await;
    placed.flush("xtdb").await;
    let past = index_sql(&mut session,
        "INSERT INTO orders RECORDS {_id: 3, customer: 'a', priority: 2, payload: 'second', detail: {b: 2}},
         {_id: 4, customer: 'a', priority: 4}").await;
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;
    index_sql(&mut session, "UPDATE orders SET payload = 'changed' WHERE _id = 3").await;

    observer.take();
    let query = "SELECT payload, _id FROM orders FOR SYSTEM_TIME AS OF ? WHERE customer = 'a'
                 ORDER BY priority, _id LIMIT 3 OFFSET 1";
    let at = Value::Timestamp { value: past.0, unit: rtdb_types::TimeUnit::Microsecond, timezone: Some("UTC".into()) };
    assert_eq!(rows(session.query_sql(query, vec![at]).await.unwrap()).await, [
        vec![Value::Utf8("second".into()), Value::I64(3)],
        vec![Value::Utf8("third".into()), Value::I64(1)],
        vec![Value::Null, Value::I64(4)],
    ]);
    assert!(observer.take().is_empty(), "the index selected IIDs before reading table payload");
    let query = "SELECT payload, _id FROM orders FOR SYSTEM_TIME AS OF ? WHERE customer = 'a'
                 AND payload <> 'second' ORDER BY priority, _id LIMIT 1 OFFSET 1";
    let at = Value::Timestamp { value: past.0, unit: rtdb_types::TimeUnit::Microsecond, timezone: Some("UTC".into()) };
    assert_eq!(rows(session.query_sql(query, vec![at]).await.unwrap()).await,
        [vec![Value::Utf8("third".into()), Value::I64(1)]]);
    assert!(observer.take().is_empty(), "the index feeds the columnar residual filter");
    let query = "SELECT detail, _id FROM orders FOR SYSTEM_TIME AS OF ? WHERE customer = 'a'
                 ORDER BY priority, _id LIMIT 3 OFFSET 1";
    let at = Value::Timestamp { value: past.0, unit: rtdb_types::TimeUnit::Microsecond, timezone: Some("UTC".into()) };
    let record = |a, b| Value::Struct(StructFields::from([("a".into(), a), ("b".into(), b)]));
    assert_eq!(rows(session.query_sql(query, vec![at]).await.unwrap()).await, [
        vec![record(Value::Null, Value::I64(2)), Value::I64(3)],
        vec![record(Value::I64(3), Value::Null), Value::I64(1)],
        vec![Value::Null, Value::I64(4)],
    ]);
    assert!(observer.take().is_empty(), "the ordered seek supplied the nested payload rows");
    let input = (10..310).map(|id| StructFields::from([
        ("_id".into(), Value::I64(id)), ("customer".into(), Value::Utf8("batch".into())),
        ("priority".into(), Value::I64(id)),
        ("payload".into(), Value::Utf8(if id % 3 == 0 { "skip" } else { "keep" }.into())),
    ])).collect();
    let commit = session.state_mut().execute_tx(
        vec![put_rows(node, "orders", input, None, None)],
        AutonomousTxOptions::default(),
    ).await.unwrap();
    assert!(commit.committed());
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;
    observer.take();
    let query = "SELECT payload, _id FROM orders WHERE customer = 'batch' AND payload <> 'skip'
                 ORDER BY priority, _id LIMIT 140 OFFSET 20";
    let expected = (10..310).filter(|id| id % 3 != 0).skip(20).take(140)
        .map(|id| vec![Value::Utf8("keep".into()), Value::I64(id)]).collect::<Vec<_>>();
    assert_eq!(rows(session.query_sql(query, vec![]).await.unwrap()).await, expected);
    assert!(observer.take().is_empty(), "the ordered payload cursor supplied multiple candidate batches");
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn ordered_index_limits_distinct_visible_keys_in_both_directions() {
    let observer = Arc::new(OrderedIndexReads::default());
    let placed = placed_observing(observer.clone()).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();

    let index = "CREATE INDEX IF NOT EXISTS orders_candidates ON orders (world, key, label)";
    index_sql(&mut session, index).await;
    index_sql(&mut session, index).await;
    index_sql(&mut session, "INSERT INTO orders RECORDS
        {_id: 1, world: 4, key: 'a', label: 'hidden'},
        {_id: 2, world: 4, key: 'b', label: 'public'},
        {_id: 3, world: 4, key: 'b', label: 'low'},
        {_id: 4, world: 4, key: 'c', label: 'low'},
        {_id: 5, world: 4, key: 'c', label: 'public'},
        {_id: 6, world: 8, key: 'd', label: 'public'}").await;
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;

    for (direction, expected) in [("ASC", ["b", "c"]), ("DESC", ["c", "b"])] {
        let query = format!("SELECT DISTINCT key FROM orders WHERE world = 4
            AND (label = 'low' OR label = 'public') ORDER BY key {direction} LIMIT 2");
        assert_eq!(rows(session.query_sql(&query, vec![]).await.unwrap()).await,
            expected.map(|key| vec![Value::Utf8(key.into())]));
        assert!(observer.take().is_empty(), "the ordered index answered without opening a candidate scan");
    }

    let query = "SELECT DISTINCT key FROM orders WHERE world = 4 AND key > 'b'
        AND (label = 'low' OR label = 'public') ORDER BY key LIMIT 1";
    assert_eq!(rows(session.query_sql(query, vec![]).await.unwrap()).await, [vec![Value::Utf8("c".into())]]);
    assert!(observer.take().is_empty(), "the ordered index answered the continuation");
    let offset = "SELECT DISTINCT key FROM orders WHERE world = 4 AND (label = 'low' OR label = 'public')
        ORDER BY key ASC LIMIT 1 OFFSET 1";
    assert_eq!(rows(session.query_sql(offset, vec![]).await.unwrap()).await, [vec![Value::Utf8("c".into())]]);
    assert!(observer.take().is_empty());
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn ordered_distinct_compound_prefix_pages_without_table_payloads() {
    let observer = Arc::new(OrderedIndexReads::default());
    let placed = placed_observing(observer.clone()).await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    index_sql(
        &mut session,
        "CREATE INDEX history_order ON orders (world, tick, document, audience)",
    ).await;
    index_sql(&mut session, "INSERT INTO orders RECORDS
        {_id: 1, world: 1, tick: 10, document: 'a', audience: 'hidden'},
        {_id: 2, world: 1, tick: 10, document: 'b', audience: 'public'},
        {_id: 3, world: 1, tick: 10, document: 'b', audience: 'public'},
        {_id: 4, world: 1, tick: 10, document: 'c', audience: 'public'},
        {_id: 5, world: 1, tick: 11, document: 'b', audience: 'public'},
        {_id: 6, world: 1, tick: 11, document: NULL, audience: 'public'},
        {_id: 7, world: 2, tick: 10, document: 'a', audience: 'public'}").await;
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;

    let query = "SELECT DISTINCT tick, document FROM orders WHERE world = 1
        AND document IS NOT NULL AND audience = 'public'
        AND (tick > 10 OR (tick = 10 AND document >= 'b'))
        ORDER BY tick, document LIMIT 2";
    let pair = |tick, id: &str| vec![Value::I64(tick), Value::Utf8(id.into())];
    assert_eq!(rows(session.query_sql(query, vec![]).await.unwrap()).await,
        [pair(10, "b"), pair(10, "c")]);
    let reverse = "SELECT DISTINCT tick, document FROM orders WHERE world = 1
        AND document IS NOT NULL AND audience = 'public'
        ORDER BY tick DESC, document DESC LIMIT 1 OFFSET 1";
    assert_eq!(rows(session.query_sql(reverse, vec![]).await.unwrap()).await,
        [pair(10, "c")]);
    assert!(observer.take().is_empty(), "compound pages were served from index postings");
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn ordered_index_retires_erased_keys_and_a_dropped_and_recreated_index_serves_the_same_rows() {
    let placed = placed().await;
    let mut session = placed.node.session("xtdb", Arc::new(Authority)).unwrap();
    index_sql(&mut session, "CREATE INDEX orders_key ON orders (customer, _id)").await;
    let original = index_sql(&mut session, "INSERT INTO orders RECORDS {_id: 1, customer: 'erased-index-value'}, {_id: 2, customer: 'retained'}").await;
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;

    let erasure = session.state_mut().execute_tx(
        ["INSERT INTO orders RECORDS {_id: 1, customer: 'erased-in-revision'}",
         "ERASE FROM orders WHERE _id = 1",
         "INSERT INTO orders RECORDS {_id: 1, customer: 'z-reinserted'}"]
            .into_iter().map(|sql| TxOp::Sql { sql: sql.into(), args: None }).collect(),
        AutonomousTxOptions::default(),
    ).await.unwrap();
    assert!(erasure.committed());
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;
    let query = "SELECT _id FROM orders WHERE customer >= 'a' ORDER BY customer, _id LIMIT 2";
    let retained = [vec![Value::I64(2)], vec![Value::I64(1)]];
    assert_eq!(rows(session.query_sql(query, vec![]).await.unwrap()).await, retained);
    let history = "SELECT _id FROM orders FOR SYSTEM_TIME AS OF ? WHERE customer >= 'a' ORDER BY customer, _id LIMIT 2";
    let at = Value::Timestamp { value: original.0, unit: rtdb_types::TimeUnit::Microsecond, timezone: Some("UTC".into()) };
    assert_eq!(rows(session.query_sql(history, vec![at]).await.unwrap()).await, [vec![Value::I64(2)]]);

    index_sql(&mut session, "DROP INDEX orders_key").await;
    placed.compact_all("xtdb").await;
    index_sql(&mut session, "CREATE INDEX orders_key ON orders (customer, _id)").await;
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;
    assert_eq!(rows(session.query_sql(query, vec![]).await.unwrap()).await, retained);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn ordered_index_survives_a_restart_and_covers_flushed_lag() {
    let observer = Arc::new(OrderedIndexReads::default());
    let placed = placed_observing(observer.clone()).await;
    let mut session = placed.node.session("xtdb", Arc::new(Authority)).unwrap();
    index_sql(&mut session, "CREATE INDEX orders_key ON orders (priority, _id)").await;
    index_sql(&mut session, "INSERT INTO orders RECORDS {_id: 1, priority: 5}, {_id: 2, priority: 7}").await;
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;
    index_sql(&mut session, "INSERT INTO orders RECORDS {_id: 3, priority: 6}").await;
    index_sql(&mut session, "UPDATE orders SET priority = 10 WHERE _id = 2").await;
    index_sql(&mut session, "DELETE FROM orders WHERE _id = 3").await;
    index_sql(&mut session, "INSERT INTO orders RECORDS {_id: 4, priority: 8}").await;
    placed.flush("xtdb").await;
    drop(session);

    placed.restart("xtdb").await;
    let mut session = placed.node.session("xtdb", Arc::new(Authority)).unwrap();
    observer.take();
    let query = "SELECT _id FROM orders WHERE priority > 5 ORDER BY priority, _id LIMIT 1";
    assert_eq!(rows(session.query_sql(query, vec![]).await.unwrap()).await, [vec![Value::I64(4)]]);
    assert!(observer.take().is_empty());
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn ordered_index_serves_later_pages_after_independent_data_compaction() {
    let observer = Arc::new(OrderedIndexReads::default());
    let placed = placed_observing(observer.clone()).await;
    let mut session = placed.node.session("xtdb", Arc::new(Authority)).unwrap();
    index_sql(&mut session, "CREATE INDEX orders_key ON orders (priority, _id)").await;
    let records = (0..540).map(|id| format!("{{_id: {id}, priority: {id}}}")).collect::<Vec<_>>().join(", ");
    index_sql(&mut session, &format!("INSERT INTO orders RECORDS {records}")).await;
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;

    let query = "SELECT _id FROM orders WHERE priority >= 520 ORDER BY priority, _id LIMIT 2";
    assert_eq!(rows(session.query_sql(query, vec![]).await.unwrap()).await, [vec![Value::I64(520)], vec![Value::I64(521)]]);
    assert!(observer.take().is_empty());

    let reverse = "SELECT _id FROM orders WHERE priority < 520 ORDER BY priority DESC, _id DESC LIMIT 2";
    assert_eq!(rows(session.query_sql(reverse, vec![]).await.unwrap()).await, [vec![Value::I64(519)], vec![Value::I64(518)]]);
    assert!(observer.take().is_empty());

    let gap = "SELECT _id FROM orders WHERE priority > 519 AND priority < 520 ORDER BY priority, _id LIMIT 1";
    assert!(rows(session.query_sql(gap, vec![]).await.unwrap()).await.is_empty());
    assert!(observer.take().is_empty());
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn cosine_distance_ranks_the_versions_that_pass_the_filter_at_each_valid_point() {
    use rtdb_tx::transact::{ValidTime, ValidTimeBound};

    let placed = placed().await;
    let mut session = placed.node.session("xtdb", Arc::new(Authority)).unwrap();
    let valid = |from, to| Some(ValidTime::new(ValidTimeBound::Instant(Timestamp(from)), ValidTimeBound::Instant(Timestamp(to))).unwrap());
    let embedding = |x, y| Value::FixedSizeList(vec![Value::F32(x), Value::F32(y)].into());
    let document = |id, status: &str, vector| StructFields::from([
        ("_id".into(), Value::I64(id)),
        ("status".into(), Value::Utf8(status.into())),
        ("embedding".into(), vector),
    ]);
    placed.put_valid("xtdb", "vectors", vec![
        document(1, "open", embedding(1.0, 0.0)),
        document(2, "open", embedding(0.0, 1.0)),
        document(3, "closed", embedding(1.0, 0.0)),
    ], valid(0, i64::MAX)).await;
    placed.put_valid("xtdb", "vectors", vec![
        document(1, "open", embedding(-1.0, 0.0)),
    ], valid(2_000_000, 3_000_000)).await;

    for (second, expected) in [(1, 1), (2, 2), (3, 1)] {
        let query = format!("SELECT _id FROM vectors FOR VALID_TIME AS OF TIMESTAMP '1970-01-01T00:00:0{second}Z' WHERE status = 'open' ORDER BY COSINE_DISTANCE(embedding, $1), _id LIMIT 1");
        let result = session.query_sql(&query, vec![embedding(1.0, 0.0)]).await.unwrap();
        assert_eq!(rows(result).await, [vec![Value::I64(expected)]]);
    }
    placed.stop().await;
}

#[tokio::test]
async fn guarded_cosine_leaves_disabled_zero_norm_vectors_unread() {
    use rtdb_tx::transact::{ValidTime, ValidTimeBound};

    let placed = placed().await;
    let mut session = placed.node.session("xtdb", Arc::new(Authority)).unwrap();
    let embedding = |x, y| Value::FixedSizeList(vec![Value::F32(x), Value::F32(y)].into());
    let document = |id, enabled, vector| StructFields::from([
        ("_id".into(), Value::I64(id)),
        ("enabled".into(), enabled),
        ("embedding".into(), vector),
    ]);
    let from_epoch = ValidTime::new(ValidTimeBound::Instant(Timestamp(0)), ValidTimeBound::Instant(Timestamp::MAX)).unwrap();
    placed.put_valid("xtdb", "vectors", vec![
        document(1, Value::Bool(true), embedding(1.0, 0.0)),
        document(2, Value::Bool(false), embedding(0.0, 0.0)),
        document(3, Value::Null, embedding(0.0, 0.0)),
    ], Some(from_epoch)).await;

    let by_row = "SELECT CASE WHEN enabled THEN COSINE_DISTANCE(embedding, $1) ELSE NULL END AS distance FROM vectors ORDER BY _id";
    let result = session.query_sql(by_row, vec![embedding(1.0, 0.0)]).await.unwrap();
    assert_eq!(rows(result).await, [vec![Value::F64(0.0)], vec![Value::Null], vec![Value::Null]]);

    let by_argument = "SELECT CASE WHEN $2 THEN COSINE_DISTANCE(embedding, $1) ELSE NULL END AS distance FROM vectors ORDER BY _id";
    let result = session.query_sql(by_argument, vec![embedding(0.0, 0.0), Value::Bool(false)]).await.unwrap();
    assert_eq!(rows(result).await, [vec![Value::Null], vec![Value::Null], vec![Value::Null]]);
    let invalid = session.query_sql(by_argument, vec![embedding(1.0, 0.0), Value::Bool(true)]).await;
    let error = match invalid {
        Ok(mut result) => loop {
            match result.next_batch().await {
                Ok(Some(_)) => continue,
                Ok(None) => break None,
                Err(error) => break Some(error),
            }
        },
        Err(error) => Some(error),
    }.expect("the selected zero vector cannot be scored");
    assert_eq!(error.code, "rtdb.vector/zero-norm");
    placed.stop().await;
}

#[tokio::test]
async fn show_transaction_isolation_reads_session_parameter_distinct_from_isolation_level() {
    let placed = placed().await;
    let node = &placed.node;
    let mut session = node.session("xtdb", Arc::new(Authority)).unwrap();
    let token = session.state().cancellation().child_token();
    let parse = |sql: &str| rtdb_sql::parse_control(sql, &Default::default()).unwrap().unwrap();

    session.state_mut().begin().unwrap();
    let ControlResult::Rows(cursor) = session.execute_control(&parse("SHOW transaction_isolation"), &[], &token).await.unwrap() else {
        panic!("expected rows from SHOW transaction_isolation");
    };
    assert_eq!(rows(cursor).await, [vec![Value::Null]]);
    assert!(!session.state().is_read_only());

    drop(session.execute_control(&parse("SET transaction_isolation = 'serializable'"), &[], &token).await.unwrap());
    let ControlResult::Rows(cursor) = session.execute_control(&parse("SHOW transaction_isolation"), &[], &token).await.unwrap() else {
        panic!("expected rows from SHOW transaction_isolation after SET");
    };
    assert_eq!(rows(cursor).await, [vec![Value::Utf8("serializable".into())]]);
    assert!(!session.state().is_read_only());

    let ControlResult::Rows(cursor) = session.execute_control(&parse("SHOW TRANSACTION ISOLATION LEVEL"), &[], &token).await.unwrap() else {
        panic!("expected rows from SHOW TRANSACTION ISOLATION LEVEL");
    };
    assert_eq!(rows(cursor).await, [vec![Value::Utf8("read committed".into())]]);
    assert!(session.state().is_read_only());

    drop(session);
    placed.stop().await;
}

/// A placed node with `xtdb` attached, whose scans report each candidate read of `orders` to `observer`.
async fn placed_observing(observer: Arc<OrderedIndexReads>) -> Placed {
    let clock = TestClock::starting_at(1_000_000);
    let mut services = Placed::services(clock.clone(), local());
    services.scan_accelerators.push(observer);
    Placed::start_with(Placed::options(), services, clock).await
}
