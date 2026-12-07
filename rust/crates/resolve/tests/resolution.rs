use rtdb_tx::transaction_api::TransactionAuthorization;

use rtdb_store::ObjectStore as _;
use rtdb_value::ordered::StructFields;
use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_format::data::StoredOperation;
use rtdb_fold_persisted::{PartitionState};
use rtdb_testkit::snapshot::over_bare_snapshot;
use rtdb_query::QueryOptions;
use rtdb_testkit::memory_store::MemoryStore;
use rtdb_unit_store::cache::BufferPool;
use rtdb_resolve::{ResolveContext, SqlResolve, prepare_submission};
use rtdb_tx::*;
use rtdb_tx::transaction_api::submission::{BOUNDED_RETRY_METADATA_KEY, SubmitOptions, UserMetadata};
use rtdb_testkit::replica::{ReplayedTransaction, decode_replica};
use rtdb_tx::source::{SourceGuard, SourceTransaction};
use rtdb_tx::resolved_tx::ResolvedTx;
use rtdb_tx::writer::{TransactionWriter, WriteTransaction, WriterPublication, WriterResult};
use {rtdb_value::{error::{Anomaly, Result}, time::Interval, id::TableRef, timestamp::Timestamp, value::Value}, rtdb_budget::position::SourcePosition};
use tokio_util::sync::CancellationToken;

struct Denied;
impl TransactionAuthorization for Denied {
    fn check_role_membership(&self, _: &str, _: Option<&str>) -> Result<()> { Err(Anomaly::new(rtdb_value::error::AnomalyCategory::Forbidden, "xtdb/forbidden", "Not authorized")) }
}
fn context() -> ResolveContext {
    ResolveContext { footprint_grants: Default::default(), decision_clock: None, owned_witness_scope: None, database: "xtdb".into(), storage: Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock)), memory: MemoryBudget::new(1 << 29), query_options: QueryOptions { batch_rows: 1, ..Default::default() }, indexes: Default::default(), cancellation: CancellationToken::new(), default_tz: "UTC".into(), authorization: Arc::new(Denied), execution_observer: None, tracer: None }
}
fn table() -> TableRef { TableRef::new("public", "docs") }
fn document(value: i64) -> StructFields<Value> { StructFields::from([("_id".into(), Value::I64(1)), ("v".into(), Value::I64(value)), ("keep".into(), Value::Utf8("retained".into()))]) }
fn request(ops: Vec<TxOp>, context: &ResolveContext) -> SourceTransaction { SourceTransaction::new(ops, SubmitOptions::default(), &context.memory).unwrap() }
fn put(context: &ResolveContext, value: i64, from: i64, to: i64) -> TxOp { TxOp::PutDocs { table: table(), documents: Documents::new(vec![document(value)], &context.memory).unwrap(), valid_from: Some(Timestamp(from)), valid_to: Some(Timestamp(to)) } }
fn sql(text: &str) -> TxOp { TxOp::Sql { sql: text.into(), args: None } }

fn placed_source(source: SourceTransaction, scope: rtdb_format::PlacedAttemptScope) -> SourceTransaction {
    use rtdb_format::{PlacedAttemptSeed, envelope::{SourceBody, SourceMessage}};

    let encoded = source.encode().unwrap();
    let Some(SourceMessage::Protobuf(SourceBody::Tx(mut frame))) = SourceMessage::decode(encoded.as_slice()).unwrap() else {
        panic!("Expected a structured source transaction");
    };
    let seed = PlacedAttemptSeed::from_nonce(scope, [1; 16]).unwrap();
    frame.placed_attempt_seed = Some(seed.encode().to_vec().into());
    SourceTransaction::decode(&SourceMessage::Protobuf(SourceBody::Tx(frame)), source.memory()).unwrap()
}

#[derive(Default)]
struct QueryRuns(std::sync::atomic::AtomicUsize);
impl rtdb_observe::Tracer for QueryRuns {
    fn query_enabled(&self) -> bool { true }
    fn transaction_enabled(&self) -> bool { false }
    fn start(&self, _: Option<rtdb_observe::SpanContext>, name: &str, _: &[(&str, rtdb_observe::TraceValue<'_>)])
        -> Option<Box<dyn rtdb_observe::TraceSpan>> {
        if name == "xtdb.query" { self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed); }
        None
    }
}

#[tokio::test]
async fn resolved_insert_assigns_an_event_origin_without_side_indexes() {
    let context = context();
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let source = request(vec![put(&context, 8, 1, 200)], &context);
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let resolved = resolver.resolve_source(
        over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(0),
        SourcePosition(0), Timestamp(100), source,
    ).await.unwrap();
    assert!(resolved.result().committed());
    let event = resolved.writes().tables().get(&table()).unwrap().batch().unwrap().view();
    assert_eq!(event.len(), 1);
    assert_eq!(event.origin(0).unwrap().unwrap().source(), rtdb_value::coord::Version(0));
}

#[tokio::test]
async fn a_static_insert_preserves_interleaved_assertion_order_for_one_identity() {
    use rtdb_format::envelope::SourceMessage;

    let context = context();
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let source = prepare_submission(vec![
        sql("INSERT INTO docs (_id, v, _valid_from, _valid_to) VALUES
            (1, 10, TIMESTAMP '2020-01-01Z', TIMESTAMP '2020-04-01Z'),
            (1, 20, TIMESTAMP '2020-02-01Z', TIMESTAMP '2020-03-01Z'),
            (1, 30, TIMESTAMP '2020-01-01Z', TIMESTAMP '2020-04-01Z')"),
        sql("ASSERT (SELECT v FROM docs FOR VALID_TIME AS OF TIMESTAMP '2020-02-02Z' WHERE _id = 1) = 30"),
    ], SubmitOptions::default(), "xtdb", &context.memory).unwrap();
    let encoded = source.encode().unwrap();
    let message = SourceMessage::decode(encoded.as_slice()).unwrap().unwrap();
    let decoded = SourceTransaction::decode(&message, &context.memory).unwrap();
    let resolved = resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(100), decoded).await.unwrap();
    assert!(resolved.result().committed(), "{:?}", resolved.result().error());
}

#[tokio::test]
async fn ordinary_sql_asserts_the_ordered_ceiling_and_places_offsets_from_the_same_time() {
    use rtdb_format::envelope::SourceMessage;

    let context = context();
    let source = prepare_submission(vec![
        sql("ASSERT CURRENT_TIMESTAMP < TIMESTAMP '1970-01-01T00:00:00.000102Z'"),
        sql("INSERT INTO docs (_id, v, _valid_from, _valid_to)
            VALUES ('at-' || CAST(CURRENT_TIMESTAMP + INTERVAL '1' SECOND AS VARCHAR),
                    CURRENT_TIMESTAMP + INTERVAL '1' SECOND,
                    CURRENT_TIMESTAMP + INTERVAL '2' SECOND,
                    CURRENT_TIMESTAMP + INTERVAL '3' SECOND)"),
    ], SubmitOptions::default(), "xtdb", &context.memory).unwrap();
    let encoded = source.encode().unwrap();
    let message = SourceMessage::decode(encoded.as_slice()).unwrap().unwrap();
    let replay = || SourceTransaction::decode(&message, &context.memory).unwrap();

    for previous in [100, 101] {
        let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
        let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
        resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(previous), request(vec![], &context)).await.unwrap();
        state.apply(resolver.take_head().unwrap().writes()).unwrap();
        let result = resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(1), SourcePosition(1), Timestamp(90), replay()).await.unwrap();
        assert_eq!(result.result().tx_key().system_time, Timestamp(previous + 1));
        if previous == 101 {
            assert_eq!(result.result().error().unwrap().code, "xtdb/assert-failed");
            assert!(!result.writes().tables().contains_key(&table()));
            continue;
        }
        assert!(result.result().committed(), "{:?}", result.result().error());
        let event = result.writes().tables()[&table()].batch().unwrap().view().read_event(0).unwrap();
        assert_eq!(event.valid_time, Interval::from_micros(2_000_101, 3_000_101).unwrap());
        let StoredOperation::Put(row) = event.operation else { panic!("Expected a put"); };
        let Value::Utf8(id) = &row["_id"] else { panic!("Expected an encoded key"); };
        let expected = Timestamp(1_000_101);
        assert_eq!(rtdb_value::sql_time::parse_sql_timestamp_instant(id.strip_prefix("at-").unwrap(), "UTC").unwrap().as_micros().unwrap(), expected);
        assert_eq!(rtdb_expr::timestamp_micros(&row["v"], "UTC").unwrap(), expected);
    }
}

#[tokio::test]
async fn supplied_time_is_strict_bounded_and_aborts_at_the_automatic_time() {
    use rtdb_format::envelope::SourceMessage;

    let context = context();
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone())))
        .unwrap()
        .with_system_time_lead(800);
    let at = |value, time: Option<i64>| {
        let source = SourceTransaction::new(vec![put(&context, value, 0, i64::MAX)], SubmitOptions { system_time: time.map(Timestamp), ..Default::default() }, &context.memory).unwrap();
        let encoded = source.encode().unwrap();
        SourceTransaction::decode(&SourceMessage::decode(encoded.as_slice()).unwrap().unwrap(), &context.memory).unwrap()
    };
    let mut predecessor = None;
    for (position, appended, requested, outcome, system_time) in [
        (0, 100, Some(50), None, 50),
        (1, 100, Some(60), None, 60),
        (2, 100, Some(60), Some("invalid-system-time"), 100),
        (3, 150, Some(99), Some("invalid-system-time"), 150),
        (4, 200, Some(1_000), None, 1_000),
        (5, 250, Some(1_000), Some("invalid-system-time"), 1_001),
        (6, 300, None, None, 1_002),
        (7, 350, Some(1_151), Some("rtdb/system-time-lead"), 1_003),
        (8, 2_000, None, None, 2_000),
        (9, i64::MAX - 2, Some(i64::MAX), Some("xtdb/time-overflow"), i64::MAX - 2),
        (10, i64::MAX, Some(i64::MAX - 1), None, i64::MAX - 1),
    ] {
        let resolved = resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(u64::try_from(position).unwrap()), SourcePosition(position), Timestamp(appended), at(position, requested)).await.unwrap();
        assert_eq!(resolved.result().error().map(|error| error.code.as_str()), outcome, "position {position}");
        if outcome == Some("invalid-system-time") {
            let error = resolved.result().error().unwrap();
            let reported = error.context.get("predecessor-system-time-micros").and_then(serde_json::Value::as_i64);
            assert_eq!(reported, predecessor);
        }
        assert_eq!(resolved.result().tx_key().system_time, Timestamp(system_time), "position {position}");
        assert_eq!(resolved.writes().tables().contains_key(&table()), outcome.is_none(), "position {position}");
        state.apply(resolved.writes()).unwrap();
        resolver.take_head().unwrap();
        predecessor = Some(system_time);
    }
}

#[tokio::test]
async fn supplied_time_hint_is_clamped_before_stepping_past_the_predecessor() {
    struct Commit;
    #[async_trait::async_trait]
    impl TransactionWriter for Commit {
        async fn write(&mut self, _: &mut dyn WriteTransaction) -> Result<WriterResult> { Ok(WriterResult::Committed { user_metadata: None }) }
    }

    let context = context();
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    for (now, requested, system_time) in [
        (100, Some(50), 50),
        (100, Some(50), 51),
        (100, Some(40), 52),
        (100, Some(500), 100),
        (100, Some(500), 101),
        (200, None, 200),
        (600, None, 600),
    ] {
        let resolved = resolver.resolve_external(over_bare_snapshot(state.value().snapshot()), resolver.next_position().unwrap(), Timestamp(now), requested.map(Timestamp), None, &mut Commit).await.unwrap();
        assert!(resolved.result().committed(), "{:?}", resolved.result());
        assert_eq!(resolved.result().tx_key().system_time, Timestamp(system_time));
        state.apply(resolved.writes()).unwrap();
        resolver.take_head().unwrap();
    }
}

#[tokio::test]
async fn sql_source_replay_keeps_unreached_parameter_cells_in_arrow() {
    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use rtdb_columnar::OwnedBatch;
    use rtdb_format::envelope::SourceMessage;

    let context = context();
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false), Field::new("payload", DataType::Utf8, false)]));
    let text = "x".repeat(1 << 21);
    let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2])), Arc::new(StringArray::from(vec![text.as_str(), text.as_str()]))]).unwrap();
    let arguments = SqlArguments::from_arrow(OwnedBatch::new(batch, &context.memory).unwrap(), &context.memory).unwrap();
    let source = request(vec![TxOp::Sql {
        sql: "INSERT INTO docs (_id, v) SELECT $1, CASE WHEN $1 < 0 THEN CAST(CHAR_LENGTH($2) AS BIGINT) ELSE $1 END".into(),
        args: Some(arguments),
    }], &context);
    let encoded = source.encode().unwrap();
    let message = SourceMessage::decode(encoded.as_slice()).unwrap().unwrap();
    let decoded = SourceTransaction::decode(&message, &context.memory).unwrap();
    drop((source, encoded, message));
    let headroom = 1 << 20;
    let _pressure = context.memory.reserve(context.memory.limit_bytes() - context.memory.used_bytes() - headroom).unwrap();

    let resolved = resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(100), decoded).await.unwrap();
    assert!(resolved.result().committed(), "{:?}", resolved.result().error());
    let writes = resolved.writes().tables();
    let docs = writes.get(&table()).unwrap().batch().unwrap().view();
    let values = (0..docs.len()).map(|row| {
        let event = docs.read_event(row).unwrap();
        let StoredOperation::Put(document) = event.operation else { panic!("Expected a put"); };
        document["v"].clone()
    }).collect::<Vec<_>>();
    assert_eq!(values, [Value::I64(1), Value::I64(2)]);
}

#[tokio::test]
async fn sql_source_replay_validates_an_unreached_uri_before_evaluation() {
    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use rtdb_columnar::{OwnedBatch, to_field};
    use rtdb_value::logical::{LogicalType, ScalarType};

    let context = context();
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let fields = vec![Field::new("id", DataType::Int64, false), to_field("payload", &LogicalType::Scalar(ScalarType::Uri)).unwrap()];
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), vec![Arc::new(Int64Array::from(vec![1])), Arc::new(StringArray::from(vec!["http://["]))]).unwrap();
    let arguments = SqlArguments::from_arrow(OwnedBatch::new(batch, &context.memory).unwrap(), &context.memory).unwrap();
    let statement = "INSERT INTO docs (_id, v) SELECT $1, CASE WHEN $1 < 0 THEN $2 IS NOT NULL ELSE TRUE END";
    let source = request(vec![TxOp::Sql {
        sql: statement.into(),
        args: Some(arguments),
    }], &context);
    let encoded = source.encode().unwrap();
    let message = rtdb_format::envelope::SourceMessage::decode(encoded.as_slice()).unwrap().unwrap();
    let decoded = SourceTransaction::decode(&message, &context.memory).unwrap();

    let result = resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(100), decoded).await.unwrap();
    let error = result.result().error().unwrap();
    assert_eq!(error.code, "xtdb/invalid-uri");
    assert_eq!(error.context["sql"], statement);
    assert_eq!(error.context["tx-op-idx"], 0);
    assert!(error.context.get("arg-idx").is_none());
}

#[tokio::test]
async fn the_typed_replay_guard_returns_the_original_without_reapplying_effects() {
    use rtdb_format::envelope::SourceMessage;
    use rtdb_tx::replay_submission::ReplaySubmission;

    let context = context();
    let key = "00112233445566778899aabbccddeeff/0";
    let permit = ReplaySubmission::admit(key, Timestamp(100), Timestamp(400)).unwrap();
    let mut source = request(vec![put(&context, 7, 0, i64::MAX)], &context);
    source.guard = Some(SourceGuard::Replay(permit));
    let encoded = source.encode().unwrap();
    let command = SourceMessage::decode(encoded.as_slice()).unwrap().unwrap();
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let mut resolve = async |position| {
        let request = SourceTransaction::decode(&command, &context.memory).unwrap();
        let resolved = resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(u64::try_from(position).unwrap()), SourcePosition(position), Timestamp(100 + position), request).await.unwrap();
        state.apply(resolver.take_head().unwrap().writes()).unwrap();
        resolved
    };
    let first = resolve(0).await;
    assert!(first.result().committed());
    assert!(first.writes().tables().contains_key(&table()));
    let duplicate = resolve(1).await;
    let error = duplicate.result().error().unwrap();
    assert_eq!(error.code, "rtdb.tx/private-replay-duplicate");
    assert_eq!(error.context["original-tx-id"], first.result().tx_key().tx_id.0);
    assert_eq!(error.context["original-system-time-micros"], first.result().tx_key().system_time.0);
    assert_eq!(duplicate.writes().tables().keys().collect::<Vec<_>>(), [&TableRef::new("xt", "txs")]);
}

#[tokio::test]
async fn external_writer_query_admits_sql_and_reads_its_own_staged_rows() {
    struct ReadBackWriter(Arc<MemoryBudget>);

    #[async_trait::async_trait]
    impl TransactionWriter for ReadBackWriter {
        async fn write(&mut self, transaction: &mut dyn WriteTransaction) -> Result<WriterResult> {
            let baseline = self.0.used_bytes();
            let malformed = format!("SELECT '{}'; SELECT @", "é".repeat(64));
            let expected = rtdb_sql::parse_in(&malformed, &self.0).unwrap_err();
            assert_eq!(expected.code, "xtdb/sql-error");
            let held = self.0.reserve(self.0.limit_bytes() - baseline)?;
            let error = transaction.open_query(&malformed, Vec::new()).await.err().unwrap();
            let retained = baseline + held.bytes();
            assert_eq!(error.code, "rtdb/memory-budget-exceeded");
            assert_eq!(self.0.used_bytes(), retained);
            drop(held);
            assert_eq!(transaction.open_query(&malformed, Vec::new()).await.err().unwrap(), expected);
            assert_eq!(self.0.used_bytes(), baseline);

            transaction.append(table(), rtdb_format::data::StoredEvent { position: None,
                origin: None,
                commit_position: 0,
                entity_key: None,
                iid: transaction.iids(&table()).of(&Value::I64(1).entity_id()?), system_from: transaction.tx_key().system_time,
                valid_time: Interval::ALL, operation: StoredOperation::Put(document(7)), recency: None,
            })?;
            let staged = self.0.used_bytes();
            let mut query = transaction.open_query("SELECT v FROM docs", Vec::new()).await?;
            let page = query.next_batch().await?.unwrap();
            let batch = page.batch();
            assert_eq!(batch.num_rows(), 1);
            assert_eq!(rtdb_columnar::read_value(batch.schema().field(0), batch.column(0).as_ref(), 0)?, Value::I64(7));
            drop(page);
            assert!(query.next_batch().await?.is_none());
            drop(query);
            let cached = self.0.used_bytes();
            assert!(cached >= staged, "the transaction keeps the segment its reads see");
            let mut again = transaction.open_query("SELECT v FROM docs", Vec::new()).await?;
            while again.next_batch().await?.is_some() {}
            drop(again);
            assert_eq!(self.0.used_bytes(), cached, "a second read of unchanged writes retains nothing more");
            Ok(WriterResult::Committed { user_metadata: None })
        }
    }

    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let context = context();
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let mut writer = ReadBackWriter(Arc::clone(&context.memory));
    let resolved = resolver.resolve_external(over_bare_snapshot(state.value().snapshot()), resolver.next_position().unwrap(), Timestamp(100), None, Some(vec![42]), &mut writer).await.unwrap();
    assert!(resolved.result().committed());
    assert_eq!(resolved.external_token(), Some(&[42_u8][..]));
    assert_eq!(resolved.writes().tables()[&table()].batch().unwrap().len(), 1);
    assert!(!state.value().snapshot().tables().contains(&table()));
}

#[tokio::test]
async fn insert_queries_build_independent_subqueries_before_probing_an_empty_input() {
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let context = context();
    for source in [
        "INSERT INTO docs (_id, v) SELECT 1, (SELECT 1 / 0) WHERE FALSE",
        "INSERT INTO docs (_id, v) SELECT 2, ARRAY(SELECT 1 / 0) WHERE FALSE",
    ] {
        let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
        let resolved = resolver.resolve_source(
            over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(100), request(vec![sql(source)], &context),
        ).await.unwrap();
        assert_eq!(resolved.result().error().unwrap().code, "xtdb.expression/division-by-zero", "{source}");
        assert!(!resolved.writes().tables().contains_key(&table()), "{source}");
    }
}

#[tokio::test]
async fn replayed_unsigned_argument_payloads_bind_signed_and_keep_source_bytes() {
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let context = context();
    let args = SqlArguments::new(vec![rtdb_value::logical::LogicalType::Scalar(rtdb_value::logical::ScalarType::U64)], vec![vec![Value::U64(u64::MAX)]], &context.memory).unwrap();
    let source = request(vec![TxOp::Sql { sql: "INSERT INTO docs (_id, v) SELECT 1, ? + 2".into(), args: Some(args) }], &context);
    let encoded = source.encode().unwrap();
    let message = rtdb_format::envelope::SourceMessage::decode(encoded.as_slice()).unwrap().unwrap();
    let decoded = SourceTransaction::decode(&message, &context.memory).unwrap();
    assert_eq!(decoded.encode().unwrap().as_slice(), encoded.as_slice());
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let resolved = resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(100), decoded).await.unwrap();
    assert!(resolved.result().committed(), "{:?}", resolved.result());
    let batch = resolved.writes().tables()[&table()].batch().unwrap();
    let StoredOperation::Put(document) = batch.view().read_event(0).unwrap().operation else { panic!("Expected put") };
    assert_eq!(document["v"], Value::I64(1));
    let body = resolved.to_replica_body(&context.memory).unwrap();
    let rtdb_format::envelope::ReplicaBody::ResolvedTx(body) = body.body() else { panic!("Expected resolved payload") };
    let ReplayedTransaction { writes: replica, .. } = decode_replica(body, None, &context.memory, &rtdb_testkit::keys::lineage_keys()).unwrap();
    assert_eq!(replica.tables()[&table()].batch().unwrap().view().read_event(0).unwrap().operation, StoredOperation::Put(document));
}

#[tokio::test]
async fn transaction_trace_counts_sql_operations_and_reports_zero_for_a_source_abort() {
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let mut context = context();
    let (tracer, mut receiver) = rtdb_testkit::node::trace_recording(Arc::clone(&context.memory), 16, false, true).unwrap();
    context.tracer = Some(tracer.clone());
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let arguments = SqlArguments::from_rows(vec![vec![Value::Bool(true)], vec![Value::Bool(true)]], &context.memory).unwrap();
    let request = request(vec![TxOp::Sql { sql: "ASSERT ?".into(), args: Some(arguments) }], &context);
    assert!(resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(100), request).await.unwrap().result().committed());
    resolver.resolve_source_abort(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(1), SourcePosition(1), Timestamp(101), None,
        Anomaly::fault("rtdb.test/source-abort", "Source record aborted"), false).await.unwrap();
    tracer.close();
    let mut spans = Vec::new(); while let Some(span) = receiver.next().await { spans.push(span); }
    assert_eq!(spans.len(), 3);
    let sql = spans.iter().find(|span| span.name == "xtdb.transaction.sql").unwrap();
    let transaction = spans.iter().find(|span| span.attributes().any(|attribute| attribute == ("operations.count", "1"))).unwrap();
    assert_eq!(sql.parent, Some(transaction.context));
    assert!(sql.attributes().any(|attribute| attribute == ("query.text", "ASSERT ?")));
    assert!(spans.iter().any(|span| span.attributes().any(|attribute| attribute == ("operations.count", "0"))));
}

#[derive(Default)]
struct Metrics(std::sync::atomic::AtomicUsize);
impl rtdb_observe::ExecutionObserver for Metrics {
    fn timer_instant(&self) -> std::time::Instant { std::time::Instant::now() }

    fn record_duration(&self, _: rtdb_observe::ExecutionTimer, _: std::time::Duration) {}
    fn record_error(&self, error: rtdb_observe::ExecutionError) { assert_eq!(error, rtdb_observe::ExecutionError::Transaction); self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed); }
}

#[tokio::test]
async fn ingestion_metrics_count_operation_aborts() {
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let metrics = Arc::new(Metrics::default()); let mut context = context(); context.execution_observer = Some(metrics.clone());
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(100), request(vec![sql("ASSERT FALSE")], &context)).await.unwrap();
    resolver.resolve_source_abort(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(1), SourcePosition(1), Timestamp(101), None,
        Anomaly::fault("rtdb.test/source-abort", "Source record aborted"), false).await.unwrap();
    resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(2), SourcePosition(2), Timestamp(102), request(vec![sql("ASSERT FALSE")], &context)).await.unwrap();
    assert_eq!(metrics.0.load(std::sync::atomic::Ordering::Relaxed), 2);
}

#[tokio::test]
async fn source_abort_stages_only_its_aborted_row_and_smooths_time() {
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let context = context();
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let first = resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(100), request(vec![put(&context, 9, 0, i64::MAX)], &context)).await.unwrap();
    let aborted = resolver.resolve_source_abort(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(1), SourcePosition(1), Timestamp(50), None,
        Anomaly::fault("rtdb.test/source-abort", "Source record aborted"), false).await.unwrap();
    assert_eq!(aborted.result().error().unwrap().code, "rtdb.test/source-abort");
    assert_eq!(aborted.result().tx_key().system_time, Timestamp(101));
    assert_eq!(aborted.writes().tables().keys().collect::<Vec<_>>(), [&TableRef::new("xt", "txs")]);
    assert_eq!(resolver.source_position(), SourcePosition(1));
    assert_eq!(state.value().live().latest_completed_tx(), None);
    assert_eq!(resolver.take_head().unwrap().result().tx_key(), first.result().tx_key());
    state.apply(first.writes()).unwrap();
    assert_eq!(resolver.take_head().unwrap().result().tx_key(), aborted.result().tx_key());
    state.apply(aborted.writes()).unwrap();
    assert_eq!(state.value().live().latest_completed_tx(), Some(aborted.result().tx_key()));
}

#[tokio::test]
async fn staged_txs_read_your_writes_across_a_batch_and_each_argument_row() {
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let context = context();
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let first = resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(100), request(vec![put(&context, 1, 0, i64::MAX)], &context)).await.unwrap();
    assert!(first.result().committed());
    assert!(!state.value().snapshot().tables().contains(&table()));
    let args = SqlArguments::from_rows(vec![vec![Value::I64(2)], vec![Value::I64(3)]], &context.memory).unwrap();
    let second = resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(1), SourcePosition(1), Timestamp(101), request(vec![TxOp::Sql { sql: "UPDATE docs SET v = v + ?".into(), args: Some(args) }], &context)).await.unwrap();
    assert!(second.result().committed(), "{:?}", second.result());
    let batch = second.writes().tables()[&table()].batch().unwrap();
    let values: Vec<_> = (0..batch.len()).map(|row| match batch.view().read_event(row).unwrap().operation { StoredOperation::Put(document) => (document["v"].clone(), document["keep"].clone()), _ => panic!("Expected put") }).collect();
    assert_eq!(values, [(Value::I64(3), Value::Utf8("retained".into())), (Value::I64(6), Value::Utf8("retained".into()))]);
    assert_eq!(resolver.take_head().unwrap().result().tx_key(), first.result().tx_key());
    state.apply(first.writes()).unwrap();
    assert_eq!(resolver.resolving_read(over_bare_snapshot(state.value().snapshot())).unwrap().tx_basis(), Some(second.result().tx_key()));
}

#[tokio::test]
async fn create_only_insert_checks_staged_intervals_and_replays_atomic_outcomes() {
    use rtdb_format::envelope::{ReplicaBody, SourceMessage};

    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let context = context();
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let insert = |id, from, to| TxOp::InsertDocs {
        table: table(),
        documents: Documents::new(vec![StructFields::from([
            ("_id".into(), Value::I64(id)), ("v".into(), Value::I64(id)),
            ("_valid_from".into(), Value::Null),
        ])], &context.memory).unwrap(),
        valid_from: Some(Timestamp(from)),
        valid_to: Some(Timestamp(to)),
    };
    let logged = |operations| {
        let bytes = request(operations, &context).encode().unwrap();
        let message = SourceMessage::decode(bytes.as_slice()).unwrap().unwrap();
        SourceTransaction::decode(&message, &context.memory).unwrap()
    };

    let first = resolver.resolve_source(
        over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(100), logged(vec![insert(1, 10, 20)]),
    ).await.unwrap();
    assert!(first.result().committed());
    let adjacent = resolver.resolve_source(
        over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(1), SourcePosition(1), Timestamp(101), logged(vec![insert(1, 20, 30)]),
    ).await.unwrap();
    assert!(adjacent.result().committed());
    let overlapping = resolver.resolve_source(
        over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(2), SourcePosition(2), Timestamp(102), logged(vec![insert(2, 10, 20), insert(1, 19, 21)]),
    ).await.unwrap();
    assert_eq!(overlapping.result().error().unwrap().code, "rtdb.tx/exists");
    assert!(!overlapping.writes().tables().contains_key(&table()));

    let intra_transaction = resolver.resolve_source(
        over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(3), SourcePosition(3), Timestamp(103), logged(vec![insert(3, 10, 20), insert(3, 11, 12)]),
    ).await.unwrap();
    assert_eq!(intra_transaction.result().error().unwrap().code, "rtdb.tx/exists");
    assert!(!intra_transaction.writes().tables().contains_key(&table()));

    let same_operation = TxOp::InsertDocs {
        table: table(),
        documents: Documents::new(vec![document(4), document(4)], &context.memory).unwrap(),
        valid_from: Some(Timestamp(10)),
        valid_to: Some(Timestamp(20)),
    };
    let intra_batch = resolver.resolve_source(
        over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(4), SourcePosition(4), Timestamp(104), logged(vec![same_operation]),
    ).await.unwrap();
    assert_eq!(intra_batch.result().error().unwrap().code, "rtdb.tx/exists");
    assert!(!intra_batch.writes().tables().contains_key(&table()));

    let follower = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    for resolved in [first, adjacent, overlapping, intra_transaction, intra_batch] {
        let body = resolved.to_replica_body(&context.memory).unwrap();
        let ReplicaBody::ResolvedTx(body) = body.body() else { panic!("expected resolved payload"); };
        let snapshot = follower.snapshot();
        let replayed = decode_replica(body, snapshot.tx_basis(), &context.memory, &rtdb_testkit::keys::lineage_keys()).unwrap();
        assert_eq!(&replayed.result, resolved.result());
        follower.apply(&replayed.writes).unwrap();
    }
    let snapshot = follower.snapshot();
    let events = snapshot.segments(&table()).iter().flat_map(|segment| segment.batches()).map(|batch| batch.len()).sum::<usize>();
    assert_eq!(events, 2);
}

#[tokio::test]
async fn arrow_replay_insert_batches_keep_replica_bytes_and_first_failure() {
    use rtdb_format::{envelope::SourceMessage, ipc::write_stream};

    let mut context = context();
    let runs = Arc::new(QueryRuns::default());
    context.tracer = Some(runs.clone());
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let timestamp = |value| Value::Timestamp {
        value, unit: rtdb_value::logical::TimeUnit::Microsecond, timezone: Some("UTC".into()),
    };
    let row = |id, from, to, bits: Option<u64>| StructFields::from([
        ("_id".into(), Value::I64(id)),
        ("_valid_from".into(), timestamp(from)),
        ("_valid_to".into(), timestamp(to)),
        ("reading".into(), bits.map(|bits| Value::F64(f64::from_bits(bits))).unwrap_or(Value::Null)),
    ]);
    let insert = |rows| TxOp::InsertDocs {
        table: table(), documents: Documents::new(rows, &context.memory).unwrap(), valid_from: None, valid_to: None,
    };
    let replay = |operations| {
        let bytes = request(operations, &context).encode().unwrap();
        let message = SourceMessage::decode(bytes.as_slice()).unwrap().unwrap();
        SourceTransaction::decode(&message, &context.memory).unwrap()
    };
    let existing = insert(vec![row(1, 20, 30, Some(0))]);
    let rows = vec![row(1, 30, 40, Some(1 << 63)), row(2, 10, 45, Some(0x7ff8000000000123)), row(1, 10, 20, None)];
    let replica_bytes = |resolved: &ResolvedTx| {
        let batch = resolved.writes().tables()[&table()].batch().unwrap().arrow();
        write_stream(batch.schema_ref(), std::slice::from_ref(batch)).unwrap()
    };
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let mut reference = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let one_at_a_time = std::iter::once(existing.clone()).chain(rows.iter().cloned().map(|row| insert(vec![row]))).collect();
    let expected = reference.resolve_source(over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(100), replay(one_at_a_time)).await.unwrap();
    runs.0.store(0, std::sync::atomic::Ordering::Relaxed);
    let grouped = resolver.resolve_source(over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(100), replay(vec![existing, insert(rows)])).await.unwrap();
    assert!(grouped.result().committed(), "{:?}", grouped.result().error());
    assert_eq!(runs.0.load(std::sync::atomic::Ordering::Relaxed), 1);
    assert_eq!(replica_bytes(&grouped), replica_bytes(&expected));

    for (position, rows, code) in [
        (1, vec![row(1, 25, 26, None), row(2, 60, 50, None)], "rtdb.tx/exists"),
        (2, vec![row(2, 60, 50, None), row(1, 25, 26, None)], "xtdb.indexer/invalid-valid-times"),
        (3, vec![row(3, 15, 16, None), row(1, 25, 26, None)], "rtdb.tx/exists"),
    ] {
        let result = resolver.resolve_source(over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(u64::try_from(position).unwrap()), SourcePosition(position), Timestamp(100 + position), replay(vec![insert(rows)])).await.unwrap();
        assert_eq!(result.result().error().unwrap().code, code);
        assert!(!result.writes().tables().contains_key(&table()));
    }
}

#[tokio::test]
async fn later_argument_rows_resolve_relation_names_against_the_transactions_own_tables() {
    let context = context();
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let rows = vec![vec![Value::I64(1)], vec![Value::I64(2)], vec![Value::I64(3)]];
    let insert = TxOp::Sql {
        sql: "INSERT INTO docs (_id, made) VALUES (?, 'made_here'::regclass)".into(),
        args: Some(SqlArguments::from_rows(rows, &context.memory).unwrap()),
    };
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let resolved = resolver.resolve_source(over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(100), request(vec![
        sql("INSERT INTO made_here (_id) VALUES (1)"),
        insert,
        sql("ASSERT (SELECT COUNT(*) FROM docs WHERE made = 'made_here'::regclass) = 3"),
    ], &context)).await.unwrap();
    assert!(resolved.result().committed(), "{:?}", resolved.result().error());
}

#[tokio::test]
async fn arrow_replay_dynamic_insert_batches_independent_bindings_without_changing_replica_bytes() {
    use rtdb_format::{envelope::SourceMessage, ipc::write_stream};

    let mut context = context();
    let runs = Arc::new(QueryRuns::default());
    context.tracer = Some(runs.clone());
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let rows = vec![
        vec![Value::I64(7), Value::F64(-0.0)],
        vec![Value::I64(7), Value::F64(f64::from_bits(0x7ff8000000000123))],
        vec![Value::I64(2), Value::F64(1.5)],
    ];
    let bound = |sql: &str, rows| TxOp::Sql {
        sql: sql.into(), args: Some(SqlArguments::from_rows(rows, &context.memory).unwrap()),
    };
    let replay = |operations| {
        let source = prepare_submission(operations, SubmitOptions::default(), "xtdb", &context.memory).unwrap();
        let encoded = source.encode().unwrap();
        let message = SourceMessage::decode(encoded.as_slice()).unwrap().unwrap();
        let replay = SourceTransaction::decode(&message, &context.memory).unwrap();
        assert_eq!(encoded.as_slice(), replay.encode().unwrap().as_slice());
        replay
    };
    let mut serial = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let mut grouped = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let insert = "INSERT INTO docs (_id, v) SELECT $1 + 0, CASE WHEN $1 < 0 THEN -$2 ELSE $2 END";
    let expected = serial.resolve_source(over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(100), replay(rows.iter().cloned().map(|row| bound(insert, vec![row])).collect())).await.unwrap();
    runs.0.store(0, std::sync::atomic::Ordering::Relaxed);
    let actual = grouped.resolve_source(over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(100), replay(vec![bound(insert, rows)])).await.unwrap();
    assert!(actual.result().committed(), "{:?}", actual.result().error());
    assert_eq!(runs.0.load(std::sync::atomic::Ordering::Relaxed), 1);
    let replica_bytes = |resolved: &ResolvedTx| {
        let batch = resolved.writes().tables()[&table()].batch().unwrap().arrow();
        write_stream(batch.schema_ref(), std::slice::from_ref(batch)).unwrap()
    };
    assert_eq!(replica_bytes(&actual), replica_bytes(&expected));

    let invalid = "INSERT INTO docs (_id, v) SELECT $1, 100 / $1";
    let args = vec![vec![Value::I64(2)], vec![Value::I64(0)], vec![Value::I64(1)]];
    let result = grouped.resolve_source(over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(1), SourcePosition(1), Timestamp(101), replay(vec![bound(invalid, args)])).await.unwrap();
    let error = result.result().error().unwrap();
    assert_eq!(error.context["arg-idx"], 1);
    assert!(!result.writes().tables().contains_key(&table()));

    let update = "UPDATE docs SET v = v + $1 WHERE _id = 2";
    let args = vec![vec![Value::F64(3.0)], vec![Value::F64(10.0)]];
    let result = grouped.resolve_source(over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(2), SourcePosition(2), Timestamp(102), replay(vec![bound(update, args), sql("ASSERT (SELECT v FROM docs WHERE _id = 2) = 14.5")])).await.unwrap();
    assert!(result.result().committed(), "{:?}", result.result().error());
}




#[tokio::test]
async fn staged_snapshot_requires_the_predecessor_of_each_overlay() {
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let captured = state.value().snapshot();
    let context = context();
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let first = resolver.resolve_source(over_bare_snapshot(captured.clone()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(100),
        request(vec![put(&context, 10, 0, i64::MAX)], &context)).await.unwrap();
    let second = resolver.resolve_source(over_bare_snapshot(captured.clone()), rtdb_value::coord::Version(1), SourcePosition(1), Timestamp(101),
        request(vec![put(&context, 20, 0, i64::MAX)], &context)).await.unwrap();

    let reversed = [Arc::clone(second.writes()), Arc::clone(first.writes())];
    assert!(matches!(captured.with_staged(&reversed), Err(error) if error.code == "rtdb.index/overlay-order"));

    let before_apply = resolver.resolving_read(over_bare_snapshot(captured.clone())).unwrap();
    assert_eq!(before_apply.tx_basis(), Some(second.result().tx_key()));
    assert_eq!(before_apply.iter_segments(&table()).count(), 2);
    assert_eq!(captured.tx_basis(), None);
    assert!(!captured.contains_table(&table()));

    state.apply(resolver.take_head().unwrap().writes()).unwrap();
    let after_apply = resolver.resolving_read(over_bare_snapshot(state.value().snapshot())).unwrap();
    assert_eq!(after_apply.tx_basis(), before_apply.tx_basis());
    assert_eq!(after_apply.iter_segments(&table()).count(), 2);
    assert!(Arc::ptr_eq(&before_apply.segments(&table())[0], &after_apply.segments(&table())[0]));
    assert_eq!(state.value().snapshot().tx_basis(), Some(first.result().tx_key()));
    assert!(!captured.contains_table(&table()));
}

#[tokio::test]
async fn indexer_cleans_up_aborted_transactions_2489_and_advances_the_clock() {
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let context = context();
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let aborted = resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(100), request(vec![put(&context, 1, 0, i64::MAX), sql("ASSERT FALSE")], &context)).await.unwrap();
    assert_eq!(aborted.result().error().unwrap().code, "xtdb/assert-failed");
    assert_eq!(aborted.writes().tables().keys().collect::<Vec<_>>(), [&TableRef::new("xt", "txs")]);
    let next = resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(1), SourcePosition(1), Timestamp(50), request(vec![], &context)).await.unwrap();
    assert_eq!(next.result().tx_key().system_time, Timestamp(101));
    let following = resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(2), SourcePosition(2), Timestamp(50), request(vec![], &context)).await.unwrap();
    assert!(following.result().committed());
    assert_eq!(following.result().tx_key().system_time, Timestamp(102));
}

#[tokio::test]
async fn patch_operator_3879_fills_both_gaps_and_preserves_null_rhs_fields() {
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let context = context();
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(100), request(vec![put(&context, 7, 10, 20)], &context)).await.unwrap();
    let patch = TxOp::PatchDocs { table: table(), documents: Documents::new(vec![StructFields::from([("_id".into(), Value::I64(1)), ("v".into(), Value::Null), ("added".into(), Value::Bool(true))])], &context.memory).unwrap(), valid_from: Some(Timestamp(0)), valid_to: Some(Timestamp(30)) };
    let resolved = resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(1), SourcePosition(1), Timestamp(101), request(vec![patch], &context)).await.unwrap();
    assert!(resolved.result().committed(), "{:?}", resolved.result());
    let batch = resolved.writes().tables()[&table()].batch().unwrap();
    let mut events = (0..batch.len()).map(|row| batch.view().read_event(row).unwrap()).collect::<Vec<_>>();
    events.sort_by_key(|event| event.valid_time.lower());
    assert_eq!(events.iter().map(|event| event.valid_time).collect::<Vec<_>>(), [Interval::from_micros(0, 10).unwrap(), Interval::from_micros(10, 20).unwrap(), Interval::from_micros(20, 30).unwrap()]);
    for (index, event) in events.iter().enumerate() {
        let StoredOperation::Put(document) = &event.operation else { panic!("Expected patch put") };
        assert_eq!(document["added"], Value::Bool(true));
        assert_eq!(document["v"], if index == 1 { Value::I64(7) } else { Value::Null });
    }
}

#[tokio::test]
async fn staged_empty_create_table_visible_across_a_batch_5507() {
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let context = context();
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let declared = resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(100), request(vec![sql("CREATE TABLE empty_table (_id, v)")], &context)).await.unwrap();
    assert!(declared.result().committed(), "{:?}", declared.result());
    let empty = TableRef::new("public", "empty_table");
    assert_eq!(declared.writes().tables()[&empty].row_count(), 0);
    let next = resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(1), SourcePosition(1), Timestamp(101), request(vec![sql("INSERT INTO untouched (_id, v) SELECT _id, v FROM empty_table")], &context)).await.unwrap();
    assert!(next.result().committed(), "{:?}", next.result());
    assert!(!next.writes().tables().contains_key(&TableRef::new("public", "untouched")));
    let body = declared.to_replica_body(&context.memory).unwrap();
    let rtdb_format::envelope::ReplicaBody::ResolvedTx(body) = body.body() else { panic!("Expected resolved payload") };
    let ReplayedTransaction { writes: decoded, result, .. } = decode_replica(body, None, &context.memory, &rtdb_testkit::keys::lineage_keys()).unwrap();
    assert_eq!(&result, declared.result());
    assert_eq!(decoded.tables()[&empty].column_types(), declared.writes().tables()[&empty].column_types());
}

#[tokio::test]
async fn explicit_empty_sql_batch_executes_zero_times_and_absent_arguments_abort() {
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let context = context();
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let args = SqlArguments::new(vec![rtdb_value::logical::LogicalType::Scalar(rtdb_value::logical::ScalarType::I64)], vec![], &context.memory).unwrap();
    let empty = resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(100), request(vec![TxOp::Sql { sql: "INSERT INTO docs (_id) VALUES (?)".into(), args: Some(args) }], &context)).await.unwrap();
    assert!(empty.result().committed());
    assert!(!empty.writes().tables().contains_key(&table()));
    let missing = resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(1), SourcePosition(1), Timestamp(101), request(vec![sql("INSERT INTO docs (_id) VALUES (?)")], &context)).await.unwrap();
    assert_eq!(missing.result().error().unwrap().code, "xtdb.indexer/missing-sql-args");
}

#[tokio::test]
async fn grant_and_revoke_require_explicit_authorization() {
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let context = context();
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let denied = resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(100), request(vec![sql("GRANT reader TO alice")], &context)).await.unwrap();
    assert_eq!(denied.result().error().unwrap().category, rtdb_value::error::AnomalyCategory::Forbidden);
    assert!(!denied.writes().tables().contains_key(&TableRef::new("xt", "role_membership")));
}

#[tokio::test]
async fn raw_decimal_cells_survive_source_replay_resolution_sum_and_replica_staging() {
    use rtdb_value::decimal_text::DecimalValue;
    for precision in [-1, 1, 256, i32::MAX] {
        let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
        let context = context();
        let value = Value::Decimal(DecimalValue::new(18i128.to_be_bytes().to_vec(), precision, 129, 128).unwrap());
        let documents = Documents::new([1, 2].into_iter().map(|id| StructFields::from([("_id".into(), Value::I64(id)), ("v".into(), value.clone())])).collect(), &context.memory).unwrap();
        let source = request(vec![
            TxOp::PutDocs { table: table(), documents, valid_from: None, valid_to: None },
            sql("INSERT INTO sums (_id, v) SELECT 1, SUM(v) FROM docs"),
        ], &context);
        let encoded = source.encode().unwrap();
        let message = rtdb_format::envelope::SourceMessage::decode(encoded.as_slice()).unwrap().unwrap();
        let decoded = SourceTransaction::decode(&message, &context.memory).unwrap();
        let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
        let resolved = resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(100), decoded).await.unwrap();
        assert!(resolved.result().committed(), "{:?}", resolved.result());
        let docs = resolved.writes().tables()[&table()].batch().unwrap();
        assert_eq!(docs.len(), 2);
        for row in 0..docs.len() {
            let StoredOperation::Put(document) = docs.view().read_event(row).unwrap().operation else { panic!("Expected put") };
            assert_eq!(document["v"], value);
        }
        let sums = TableRef::new("public", "sums");
        let total = resolved.writes().tables()[&sums].batch().unwrap();
        let StoredOperation::Put(document) = total.view().read_event(0).unwrap().operation else { panic!("Expected sum put") };
        assert_eq!(document["v"], Value::Decimal(DecimalValue::new(36i128.to_be_bytes().to_vec(), precision, 129, 128).unwrap()));
        let body = resolved.to_replica_body(&context.memory).unwrap();
        let rtdb_format::envelope::ReplicaBody::ResolvedTx(body) = body.body() else { panic!("Expected resolved payload") };
        let ReplayedTransaction { writes: replica, result, .. } = decode_replica(body, None, &context.memory, &rtdb_testkit::keys::lineage_keys()).unwrap();
        assert_eq!(&result, resolved.result());
        for table in [table(), sums] {
            let expected = resolved.writes().tables()[&table].batch().unwrap();
            let actual = replica.tables()[&table].batch().unwrap();
            assert_eq!(actual.put_types(), expected.put_types());
            for row in 0..expected.len() { assert_eq!(actual.view().read_event(row).unwrap(), expected.view().read_event(row).unwrap()); }
            let events = (0..actual.len()).map(|row| actual.view().read_event(row).unwrap()).collect::<Vec<_>>();
            let flushed = rtdb_fold_persisted::live::IndexBatch::copy_events_with_put_schema(&events, actual.put_types(), &context.memory).unwrap();
            for row in 0..actual.len() { assert_eq!(flushed.view().read_event(row).unwrap(), actual.view().read_event(row).unwrap()); }
        }
        state.apply(&replica).unwrap();
        assert!(state.value().snapshot().tables().contains(&TableRef::new("public", "sums")));
    }
}

#[tokio::test]
async fn compiled_values_rejects_raw_decimal_arguments_at_the_expression_writer() {
    for precision in [-1, 0, 1] {
        let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
        let context = context();
        let value = Value::Decimal(rtdb_value::decimal_text::DecimalValue::new(18i128.to_be_bytes().to_vec(), precision, 129, 128).unwrap());
        let arguments = SqlArguments::new(vec![value.logical_type()], vec![vec![value]], &context.memory).unwrap();
        let source = request(vec![TxOp::Sql { sql: "INSERT INTO docs (_id, v) VALUES (2, ?)".into(), args: Some(arguments) }], &context);
        let encoded = source.encode().unwrap();
        let message = rtdb_format::envelope::SourceMessage::decode(encoded.as_slice()).unwrap().unwrap();
        let decoded = SourceTransaction::decode(&message, &context.memory).unwrap();
        let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
        let resolved = resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(100), decoded).await.unwrap();
        assert_eq!(resolved.result().error().unwrap().code, "rtdb/decimal-precision");
        assert!(!resolved.writes().tables().contains_key(&table()));
    }
}

#[tokio::test]
async fn resolved_series_dml_uses_the_resolving_nodes_endpoint_policy() {
    for end_exclusive in [false,true] {
        let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
        let mut context = context();
        context.query_options.generate_series_end_exclusive = end_exclusive;
        let source = request(vec![sql("INSERT INTO docs (_id,v) SELECT 1,GENERATE_SERIES(1,3)")],&context);
        let mut resolver = TxResolver::new(None,SourcePosition(-1),None,&context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
        let resolved = resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(0),SourcePosition(0),Timestamp(100),source).await.unwrap();
        assert!(resolved.result().committed(),"{:?}",resolved.result());
        let batch = resolved.writes().tables()[&table()].batch().unwrap();
        let StoredOperation::Put(document) = batch.view().read_event(0).unwrap().operation else { panic!("put") };
        assert_eq!(document["v"],Value::list((1..if end_exclusive {3} else {4}).map(Value::I64).collect()));
    }
}


#[test]
fn replay_rejects_an_omitted_bounded_retry_guard() {
    use rtdb_format::envelope::{SourceBody, SourceMessage};

    let context = context();
    let metadata = UserMetadata::new(Value::Struct(StructFields::from([
        ("rtdb_retry_v1".into(), Value::Struct(StructFields::from([
            ("nonce".into(), Value::Utf8("a0000000000000000000000000000001".into())),
            ("not_after_micros".into(), Value::I64(200)),
        ]))),
    ])), &context.memory).unwrap();
    let source = SourceTransaction::new(vec![put(&context, 7, 0, i64::MAX)], SubmitOptions {
        user_metadata: Some(metadata), ..Default::default()
    }, &context.memory).unwrap();
    let bytes = source.encode().unwrap();
    let SourceMessage::Protobuf(SourceBody::Tx(mut command)) = SourceMessage::decode(bytes.as_slice()).unwrap().unwrap() else {
        panic!("expected a source transaction");
    };
    assert!(command.bounded_retry.take().is_some());
    let error = SourceTransaction::decode(&SourceMessage::Protobuf(SourceBody::Tx(command)), &context.memory)
        .err().expect("replay must reject bounded retry metadata without the guard");
    assert_eq!(error.code, "rtdb.tx/invalid-source-transaction");
    assert_eq!(error.message.as_deref(), Some("Bounded retry metadata requires its recorded guard"));
}

#[tokio::test]
async fn a_bounded_identity_survives_a_writer_epoch_change_but_is_local_to_its_placed_history() {
    use rtdb_format::PlacedAttemptScope;

    let context = context();
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let metadata = UserMetadata::new(Value::Struct(StructFields::from([
        ("rtdb_retry_v1".into(), Value::Struct(StructFields::from([
            ("nonce".into(), Value::Utf8("a0000000000000000000000000000001".into())),
            ("not_after_micros".into(), Value::I64(200)),
        ]))),
    ])), &context.memory).unwrap();
    let request = |history, epoch| {
        let source = SourceTransaction::new(vec![put(&context, 42, 0, i64::MAX)], SubmitOptions {
            user: Some("alice".into()), user_metadata: Some(metadata.clone()), ..Default::default()
        }, &context.memory).unwrap();
        placed_source(source, PlacedAttemptScope::new(history, epoch).unwrap())
    };
    let mut resolve = async |position, source| {
        let resolved = resolver.resolve_source(over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(u64::try_from(position).unwrap()), SourcePosition(position), Timestamp(100), source).await.unwrap();
        state.apply(resolver.take_head().unwrap().writes()).unwrap();
        resolved
    };
    let original = resolve(0, request("original/history", 1)).await;
    assert!(original.result().committed());
    let duplicate = resolve(1, request("original/history", 2)).await;
    let error = duplicate.result().error().unwrap();
    let key = original.result().tx_key();
    assert_eq!(error.code, "rtdb/idempotency-bounded-duplicate");
    assert_eq!(error.context["original-tx-id"], key.tx_id.0);
    assert_eq!(error.context["original-system-time-micros"], key.system_time.0);
    let fork = resolve(2, request("fork/history", 1)).await;
    assert!(fork.result().committed());
}

#[tokio::test]
async fn historical_union_tags_distinguish_retry_bodies_after_replica_replay() {
    use arrow_array::{Array, ArrayRef, Int64Array, ListArray, RecordBatch, StringArray, UnionArray};
    use arrow_buffer::OffsetBuffer;
    use arrow_schema::{DataType, Field, UnionFields};
    use rtdb_columnar::OwnedBatch;
    use rtdb_format::envelope::{ReplicaBody, ReplicaEnvelope, SourceMessage};
    use rtdb_format::term::{Term, TermSequence};

    let context = context();
    for bounded in [false, true] {
        let metadata = if bounded {
            (BOUNDED_RETRY_METADATA_KEY, Value::Struct(StructFields::from([
                ("nonce".into(), Value::Utf8("a0000000000000000000000000000001".into())),
                ("not_after_micros".into(), Value::I64(200)),
            ])))
        } else {
            ("idempotency_key", Value::Utf8("historical-union".into()))
        };
        let metadata = UserMetadata::new(Value::Struct(StructFields::from([
            (metadata.0.into(), metadata.1),
        ])), &context.memory).unwrap();
        let source = |ids: [i8; 2]| {
            let legs = UnionFields::try_new(ids, [
                Field::new("i64", DataType::Int64, false),
                Field::new("utf8", DataType::Utf8, false),
            ]).unwrap();
            let items = UnionArray::try_new(legs, ids.to_vec().into(), Some(vec![0, 0].into()), vec![
                Arc::new(Int64Array::from(vec![7])),
                Arc::new(StringArray::from(vec!["tag"])),
            ]).unwrap();
            let item = Arc::new(Field::new("item", items.data_type().clone(), true));
            let list = ListArray::new(item, OffsetBuffer::new(vec![0, 2].into()), Arc::new(items), None);
            let page = RecordBatch::try_from_iter([
                ("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
                ("payload", Arc::new(list)),
            ]).unwrap();
            let page = OwnedBatch::new(page, &context.memory).unwrap();
            let arguments = SqlArguments::from_arrow(page, &context.memory).unwrap();
            SourceTransaction::new(vec![TxOp::Sql {
                sql: "INSERT INTO docs (_id, v) SELECT $1, CARDINALITY($2)".into(), args: Some(arguments),
            }], SubmitOptions { user_metadata: Some(metadata.clone()), ..Default::default() }, &context.memory).unwrap()
        };
        let custom = [42, 3];
        let ordinal = [0, 1];
        assert_eq!(source(custom).check_classic_sql_argument_normalization().unwrap_err().code,
            "rtdb.tx/sql-argument-normalization");
        assert!(source(ordinal).check_classic_sql_argument_normalization().is_ok());
        let readback = |ids| {
            let bytes = source(ids).encode().unwrap().into_bytes();
            let message = SourceMessage::decode_bytes(bytes).unwrap().unwrap();
            SourceTransaction::decode(&message, &context.memory).unwrap()
        };

        for (original, alternative) in [(custom, ordinal), (ordinal, custom)] {
            let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
            let mut leader = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
            let first = leader.resolve_source(over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(100), readback(original)).await.unwrap();
            assert!(first.result().committed(), "{:?}", first.result().error());
            let write = first.writes().tables()[&table()].batch().unwrap();
            let StoredOperation::Put(row) = write.view().read_event(0).unwrap().operation else { panic!("expected a put"); };
            assert_eq!(row["v"], Value::I32(2));

            let replica = first.to_replica_body(&context.memory).unwrap();
            let wire = ReplicaEnvelope { term: Term(1), term_sequence: Some(TermSequence(1)), message: replica.body().clone() }.encode();
            let ReplicaBody::ResolvedTx(frame) = ReplicaEnvelope::decode(&wire).unwrap().unwrap().message else {
                panic!("expected a resolved transaction");
            };
            let replayed = decode_replica(&frame, None, &context.memory, &rtdb_testkit::keys::lineage_keys()).unwrap();
            let key = replayed.result.tx_key();
            assert_eq!(key, first.result().tx_key());
            state.apply(&replayed.writes).unwrap();
            let mut successor = TxResolver::new(Some(key), SourcePosition(0), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
            let mut retry = async |position, time, ids| {
                let resolved = successor.resolve_source(over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(u64::try_from(position).unwrap()), SourcePosition(position), Timestamp(time), readback(ids)).await.unwrap();
                state.apply(successor.take_head().unwrap().writes()).unwrap();
                assert!(!resolved.writes().tables().contains_key(&table()));
                resolved
            };

            let different = retry(1, 101, alternative).await;
            assert_eq!(different.result().error().unwrap().code, "rtdb/idempotency-conflict");
            let duplicate = retry(2, 102, original).await;
            let error = duplicate.result().error().unwrap();
            if bounded {
                assert_eq!(error.code, "rtdb/idempotency-bounded-duplicate");
                for (position, time) in [(3, 200), (4, 103)] {
                    let expired = retry(position, time, original).await;
                    assert_eq!(expired.result().error().unwrap().code, "rtdb/idempotency-expired");
                }
            } else {
                assert_eq!(error.code, "rtdb/idempotency-duplicate");
            }
            assert_eq!(error.context["original-tx-id"], key.tx_id.0);
            assert_eq!(error.context["original-system-time-micros"], key.system_time.0);
        }
    }
}

#[tokio::test]
async fn redacted_receipts_refuse_matching_and_different_bodies_without_effects() -> Result<()> {
    use rtdb_fold_persisted::live::TransactionBuffer;
    use rtdb_value::position::{TransactionKey, TxId};

    for bounded in [false, true] {
        let context = context();
        let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys())?;
        let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone())))?;
        let metadata = if bounded {
            StructFields::from([(
                rtdb_tx::transaction_api::submission::BOUNDED_RETRY_METADATA_KEY.into(),
                Value::Struct(StructFields::from([
                    (
                        "nonce".into(),
                        Value::Utf8("0123456789abcdef0123456789abcdef".into()),
                    ),
                    ("not_after_micros".into(), Value::I64(1000)),
                ])),
            )])
        } else {
            StructFields::from([(
                "idempotency_key".into(),
                Value::Utf8("redacted-retry".into()),
            )])
        };
        let request = |body| {
            let options = SubmitOptions {
                user: Some("alice".into()),
                user_metadata: Some(UserMetadata::new(
                    Value::Struct(metadata.clone()),
                    &context.memory,
                )?),
                ..Default::default()
            };
            SourceTransaction::new(
                vec![put(&context, body, 0, i64::MAX)],
                options,
                &context.memory,
            )
        };
        let original = resolver
            .resolve_source(
                over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(0),
                SourcePosition(0),
                Timestamp(100),
                request(1)?,
            )
            .await?;
        assert!(original.result().committed());
        state.apply(resolver.take_head().unwrap().writes())?;

        let receipts = TableRef::new(
            "xt",
            if bounded {
                "bounded_retry_receipts"
            } else {
                "idempotency_receipts"
            },
        );
        let receipt_event = original.writes().tables()[&receipts]
            .batch()
            .unwrap()
            .view()
            .read_event(0)?;
        let StoredOperation::Put(mut row) = receipt_event.operation else {
            panic!("expected an applied receipt");
        };
        row.insert("digest".into(), Value::Null);
        let redaction = TransactionKey {
            tx_id: TxId(1),
            system_time: Timestamp(101),
        };
        let mut redact =
            TransactionBuffer::new(state.snapshot(), redaction, Arc::clone(&context.memory))?;
        redact.put(receipts, row, receipt_event.valid_time)?;
        state.apply(&redact.stage()?)?;
        let mut successor =
            TxResolver::new(Some(redaction), SourcePosition(1), None, &context.memory, Arc::new(SqlResolve::new(context.clone())))?;

        for (position, body) in [(2, 1), (3, 2)] {
            let retry = successor
                .resolve_source(
                    over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(u64::try_from(position).unwrap()),
                    SourcePosition(position),
                    Timestamp(102),
                    request(body)?,
                )
                .await?;
            let refusal = retry.result().error().unwrap();
            assert_eq!(refusal.code, "rtdb/retry-unverifiable");
            assert_eq!(
                refusal.context["position"],
                original.result().tx_key().tx_id.0
            );
            assert!(!retry.writes().tables().contains_key(&table()));
            state.apply(successor.take_head().unwrap().writes())?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn supplied_time_retries_use_the_receipt_before_assigning_a_new_time() -> Result<()> {
    for (bounded, apply_first) in [(false, false), (false, true), (true, false), (true, true)] {
        let context = context();
        let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys())?;
        let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone())))?;
        let metadata = if bounded {
            StructFields::from([(BOUNDED_RETRY_METADATA_KEY.into(), Value::Struct(StructFields::from([
                ("nonce".into(), Value::Utf8("00112233445566778899aabbccddeeff".into())),
                ("not_after_micros".into(), Value::I64(1_000)),
            ])))])
        } else {
            StructFields::from([("idempotency_key".into(), Value::Utf8("timed-retry".into()))])
        };
        let source = || SourceTransaction::new(
            vec![put(&context, 1, 0, i64::MAX)],
            SubmitOptions {
                system_time: Some(Timestamp(100)),
                user_metadata: Some(UserMetadata::new(Value::Struct(metadata.clone()), &context.memory)?),
                ..Default::default()
            },
            &context.memory,
        );
        let first = resolver.resolve_source(over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(100), source()?).await?;
        assert!(first.result().committed());
        if apply_first {
            state.apply(resolver.take_head().unwrap().writes())?;
        }
        let retry = resolver.resolve_source(over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(1), SourcePosition(1), Timestamp(100), source()?).await?;
        let refusal = retry.result().error().unwrap();
        if bounded {
            let key = first.result().tx_key();
            assert_eq!(refusal.code, "rtdb/idempotency-bounded-duplicate");
            assert_eq!(refusal.context["original-tx-id"], key.tx_id.0);
            assert_eq!(refusal.context["original-system-time-micros"], key.system_time.0);
        } else {
            assert_eq!(refusal.code, "rtdb/idempotency-duplicate");
            assert_eq!(refusal.context["original-system-time-micros"], 100);
        }
        assert_eq!(retry.result().tx_key().system_time, Timestamp(101));
        assert!(!retry.writes().tables().contains_key(&table()));
    }
    Ok(())
}

#[tokio::test]
async fn bounded_retry_binds_an_assertion_abort_and_classic_retry_can_try_again() -> Result<()> {
    for (metadata, expected_code) in [
        (
            StructFields::from([(BOUNDED_RETRY_METADATA_KEY.into(), Value::Struct(StructFields::from([
                ("nonce".into(), Value::Utf8("00112233445566778899aabbccddeeff".into())),
                ("not_after_micros".into(), Value::I64(1_000)),
            ])))]),
            "rtdb/idempotency-bounded-duplicate",
        ),
        (
            StructFields::from([("idempotency_key".into(), Value::Utf8("assertion-abort".into()))]),
            "xtdb/assert-failed",
        ),
    ] {
        let context = context();
        let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys())?;
        let port = Arc::new(SqlResolve::new(context.clone()));
        let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, port)?;
        let seed = SourceTransaction::new(
            vec![TxOp::Sql { sql: "ASSERT TRUE".into(), args: None }],
            SubmitOptions {
                user_metadata: Some(UserMetadata::new(Value::Struct(StructFields::from([
                    ("idempotency_key".into(), Value::Utf8("committed-before-abort".into())),
                ])), &context.memory)?),
                ..Default::default()
            },
            &context.memory,
        )?;
        let committed = resolver.resolve_source(
            over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(0), SourcePosition(0),
            Timestamp(99), seed,
        ).await?;
        assert!(committed.result().committed());
        state.apply(resolver.take_head().unwrap().writes())?;

        let source = || SourceTransaction::new(
            vec![TxOp::Sql { sql: "ASSERT FALSE".into(), args: None }],
            SubmitOptions {
                user_metadata: Some(UserMetadata::new(Value::Struct(metadata.clone()), &context.memory)?),
                ..Default::default()
            },
            &context.memory,
        );
        let first = resolver.resolve_source(
            over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(1), SourcePosition(1),
            Timestamp(100), source()?,
        ).await?;
        assert_eq!(first.result().error().unwrap().code, "xtdb/assert-failed");
        state.apply(resolver.take_head().unwrap().writes())?;

        let second = resolver.resolve_source(
            over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(2), SourcePosition(2),
            Timestamp(101), source()?,
        ).await?;
        assert_eq!(second.result().error().unwrap().code, expected_code);
    }
    Ok(())
}

#[tokio::test]
async fn a_retry_identity_answers_its_own_body_and_refuses_another_within_its_window() {
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let context = context();
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let keyed = |user: &str, id: i64| {
        let metadata = UserMetadata::new(Value::Struct(StructFields::from([("idempotency_key".into(), Value::Utf8("order-1".into()))])), &context.memory).unwrap();
        SourceTransaction::new(vec![put(&context, id, 0, i64::MAX)], SubmitOptions { user: Some(user.into()), user_metadata: Some(metadata), ..Default::default() }, &context.memory).unwrap()
    };
    let mut position = 0;
    let mut resolve = async |request: SourceTransaction, log_time: i64| {
        let resolved = resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(u64::try_from(position).unwrap()), SourcePosition(position), Timestamp(log_time), request).await.unwrap();
        position += 1;
        state.apply(resolver.take_head().unwrap().writes()).unwrap();
        resolved
    };

    assert!(resolve(request(vec![], &context), 100).await.result().committed());
    let original = resolve(keyed("alice", 1), 100).await;
    assert!(original.result().committed());
    assert_eq!(original.result().tx_key().system_time, Timestamp(101));
    let duplicate = resolve(keyed("alice", 1), 100).await;
    let error = duplicate.result().error().unwrap();
    assert_eq!(error.code, "rtdb/idempotency-duplicate");
    assert_eq!(error.context["original-tx-id"], original.result().tx_key().tx_id.0);
    assert_eq!(duplicate.writes().tables().keys().collect::<Vec<_>>(), [&TableRef::new("xt", "idempotency_receipts"), &TableRef::new("xt", "txs")], "a duplicate writes only its own outcome and expiring metadata");
    let conflict = resolve(keyed("alice", 2), RECEIPT_WINDOW_MICROS).await;
    assert_eq!(conflict.result().error().unwrap().code, "rtdb/idempotency-conflict");
    assert!(resolve(keyed("bob", 2), 400).await.result().committed(), "another principal's identity is independent");
    let regressed = resolve(keyed("alice", 1), 99).await;
    assert_eq!(regressed.result().error().unwrap().code, "rtdb/idempotency-duplicate");
    let cut = resolve(request(vec![], &context), 100 + RECEIPT_WINDOW_MICROS).await;
    assert!(cut.result().committed());
    let after = resolve(keyed("alice", 3), 99).await;
    assert!(after.result().committed(), "the identity is free again once the window has passed");
    let retried_after_regression = resolve(keyed("alice", 3), 99).await;
    let error = retried_after_regression.result().error().unwrap();
    assert_eq!(error.code, "rtdb/idempotency-duplicate");
    assert_eq!(error.context["original-tx-id"], after.result().tx_key().tx_id.0);
}

#[tokio::test]
async fn external_event_writer_cannot_erase_private_replay_markers() {
    struct ExternalWriter;

    #[async_trait::async_trait]
    impl TransactionWriter for ExternalWriter {
        async fn write(&mut self, transaction: &mut dyn WriteTransaction) -> Result<WriterResult> {
            let error = transaction.append(TableRef::new("xt", "rtdb_replay_keys"), rtdb_format::data::StoredEvent { position: None,
                origin: None,
                commit_position: 0,
                entity_key: None,
                iid: transaction.iids(&TableRef::new("xt", "rtdb_replay_keys")).of(&Value::Utf8("00112233445566778899aabbccddeeff/0".into()).entity_id()?),
                system_from: transaction.tx_key().system_time,
                valid_time: Interval::ALL,
                operation: StoredOperation::Erase,
                recency: None,
            }).unwrap_err();
            Ok(WriterResult::Aborted { error, user_metadata: None })
        }
    }

    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let context = context();
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let resolved = resolver.resolve_external(over_bare_snapshot(state.value().snapshot()), resolver.next_position().unwrap(), Timestamp(100), None, None, &mut ExternalWriter).await.unwrap();
    assert_eq!(resolved.result().error().unwrap().code, "xtdb/forbidden-table");
    assert!(!resolved.writes().tables().contains_key(&TableRef::new("xt", "rtdb_replay_keys")));
}









struct ExternalCommit;

#[async_trait::async_trait]
impl TransactionWriter for ExternalCommit {
    async fn write(&mut self, _: &mut dyn WriteTransaction) -> Result<WriterResult> {
        Ok(WriterResult::Committed { user_metadata: None })
    }
}

#[tokio::test]
async fn an_external_successor_cannot_reopen_an_expired_bounded_retry() {
    let context = context();
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let metadata = Value::Struct(StructFields::from([(
        "rtdb_retry_v1".into(), Value::Struct(StructFields::from([
            ("nonce".into(), Value::Utf8("00112233445566778899aabbccddeeff".into())),
            ("not_after_micros".into(), Value::I64(1_000_000)),
        ])),
    )]));
    let source = || SourceTransaction::new(vec![put(&context, 1, 0, i64::MAX)], SubmitOptions {
        user_metadata: Some(UserMetadata::new(metadata.clone(), &context.memory).unwrap()),
        ..Default::default()
    }, &context.memory).unwrap();
    let original = resolver.resolve_source(over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(100), source()).await.unwrap();
    assert!(original.result().committed());
    state.apply(resolver.take_head().unwrap().writes()).unwrap();
    let cut = resolver.resolve_source(over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(1), SourcePosition(1), Timestamp(1_000_000), request(vec![], &context)).await.unwrap();
    let receipts = &cut.writes().tables()[&TableRef::new("xt", "bounded_retry_receipts")];
    assert!(matches!(receipts.batch().unwrap().view().read_event(0).unwrap().operation, StoredOperation::Erase));
    state.apply(resolver.take_head().unwrap().writes()).unwrap();
    let external = resolver.resolve_external(over_bare_snapshot(state.snapshot()), resolver.next_position().unwrap(), Timestamp(1_000_001), None, None, &mut ExternalCommit).await.unwrap();
    let history = &external.writes().tables()[&TableRef::new("xt", "txs")];
    let StoredOperation::Put(history) = history.batch().unwrap().view().read_event(0).unwrap().operation else {
        panic!("expected external transaction history");
    };
    assert_eq!(history.get("source_log_time"), Some(&Value::Null));
    assert!(matches!(history.get("receipt_time"), Some(Value::Timestamp { value: 1_000_001, .. })));
    state.apply(resolver.take_head().unwrap().writes()).unwrap();

    let mut reopened = TxResolver::new(Some(external.result().tx_key()), SourcePosition(2), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let retry = reopened.resolve_source(over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(3), SourcePosition(3), Timestamp(99), source()).await.unwrap();
    assert_eq!(retry.result().error().unwrap().code, "rtdb/idempotency-expired");
}

#[tokio::test]
async fn recovery_refuses_a_result_without_a_receipt_clock() -> Result<()> {
    use rtdb_format::envelope::ReplicaBody;
    use rtdb_fold_persisted::live::TransactionBuffer;
    use rtdb_value::{logical::TimeUnit, position::{TransactionKey, TxId}};

    let context = context();
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys())?;
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone())))?;
    let first = resolver.resolve_source(over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(100), request(vec![], &context)).await?;
    state.apply(first.writes())?;
    let latest = TransactionKey { tx_id: TxId(1), system_time: Timestamp(150) };
    let results = TableRef::new("xt", "txs");
    let mut transaction = TransactionBuffer::new(state.snapshot(), latest, Arc::clone(&context.memory))?;
    transaction.put(results.clone(), StructFields::from([
        ("_id".into(), Value::I64(latest.tx_id.0)),
        ("system_time".into(), Value::Timestamp { value: latest.system_time.0, unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) }),
        ("committed".into(), Value::Bool(true)),
    ]), Interval::ALL)?;
    let without_clock = transaction.stage()?;

    let original = first.to_replica_body(&context.memory)?;
    let ReplicaBody::ResolvedTx(mut frame) = original.body().clone() else { panic!("expected a resolved transaction"); };
    frame.tx_id = Some(latest.tx_id.0);
    frame.src_msg_id = frame.tx_id;
    frame.system_time_micros = Some(latest.system_time.0);
    let batch = without_clock.tables()[&results].batch().unwrap().arrow();
    frame.table_data.insert(results.schema_and_table(),
        rtdb_format::ipc::write_stream(batch.schema_ref(), std::slice::from_ref(batch))?.into());
    let error = decode_replica(&frame, Some(first.result().tx_key()), &context.memory, &rtdb_testkit::keys::lineage_keys())
        .err().expect("replica recovery must refuse a result without a clock");
    assert_eq!(error.code, "rtdb.tx/invalid-replica-transaction");

    state.apply(&without_clock)?;
    let resolver = SqlResolve::new(context);
    let relocated = TransactionKey { tx_id: TxId(2), ..latest };
    for head in [latest, relocated] {
        assert_eq!(resolver.head_receipt_time(over_bare_snapshot(state.snapshot()), head).await.unwrap_err().code, "rtdb.tx/retention-clock");
    }
    Ok(())
}

#[tokio::test]
async fn erasing_a_record_retires_only_metadata_bound_to_that_record() {
    use rtdb_value::id::EntityId;

    let context = context();
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let bound = |entity| {
        let metadata = Value::Struct(StructFields::from([(
            "rtdb_erasure_unit_v1".into(), Value::Struct(StructFields::from([
                ("table".into(), Value::Utf8("public.docs".into())),
                ("id".into(), Value::I64(entity)),
            ])),
        )]));
        SourceTransaction::new(vec![put(&context, 42, 0, i64::MAX)], SubmitOptions {
            user_metadata: Some(UserMetadata::new(metadata, &context.memory).unwrap()),
            ..Default::default()
        }, &context.memory).unwrap()
    };
    let sidecar = TableRef::new("xt", "idempotency_receipts");
    for (position, request, retained) in [(0, bound(1), true), (1, bound(2), false)] {
        let accepted = resolver.resolve_source(over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(u64::try_from(position).unwrap()), SourcePosition(position), Timestamp(100), request).await.unwrap();
        assert!(accepted.result().committed(), "{:?}", accepted.result().error());
        assert_eq!(accepted.writes().tables().contains_key(&sidecar), retained);
        state.apply(resolver.take_head().unwrap().writes()).unwrap();
    }
    let erase = request(vec![sql("ERASE FROM docs WHERE _id = 1")], &context);
    let erased = resolver.resolve_source(over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(2), SourcePosition(2), Timestamp(101), erase).await.unwrap();
    assert!(erased.result().committed(), "{:?}", erased.result().error());
    let events = erased.writes().tables()[&sidecar].batch().unwrap();
    assert_eq!(events.len(), 1);
    let event = events.view().read_event(0).unwrap();
    assert_eq!(event.iid, rtdb_testkit::keys::lineage_keys().table(&sidecar).of(&EntityId::Integer(0)));
    assert!(matches!(event.operation, StoredOperation::Erase));
    let tombstone = erased.writes().tables()[&table()].batch().unwrap().header(0).unwrap();
    assert!(tombstone.position.unwrap().ordinal < event.position.unwrap().ordinal);
}

#[tokio::test]
async fn retiring_a_legacy_receipt_uses_the_id_hash_even_with_a_noncanonical_stored_iid() -> Result<()> {
    use rtdb_format::data::StoredEvent;
    use rtdb_fold_persisted::live::TransactionBuffer;
    use rtdb_value::{id::{EntityId, Iid}, position::{TransactionKey, TxId}};

    let context = context();
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys())?;
    let predecessor = TransactionKey { tx_id: TxId(63), system_time: Timestamp(100) };
    let receipts = TableRef::new("xt", "idempotency_receipts");
    let id = EntityId::String("historical/reçu".into());
    let stored_iid = Iid([0x5a; 16]);
    let mut legacy = TransactionBuffer::new(state.snapshot(), predecessor, Arc::clone(&context.memory))?;
    legacy.append(receipts.clone(), StoredEvent {
        position: None, origin: None, commit_position: 0, entity_key: None,
        iid: stored_iid, system_from: predecessor.system_time, valid_time: Interval::from_micros(0, 90)?,
        operation: StoredOperation::Put(StructFields::from([("_id".into(), id.as_value())])), recency: None,
    })?;
    state.apply(&legacy.stage()?)?;

    let mut resolver = TxResolver::new(Some(predecessor), SourcePosition(63), None, &context.memory, Arc::new(SqlResolve::new(context.clone())))?;
    let retired = resolver.resolve_source(over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(64), SourcePosition(64), Timestamp(110), request(vec![], &context)).await?;
    assert!(retired.result().committed(), "{:?}", retired.result().error());
    let batch = retired.writes().tables()[&receipts].batch().unwrap();
    assert_eq!(batch.len(), 1);
    let event = batch.view().read_event(0)?;
    assert_ne!(event.iid, stored_iid);
    assert_eq!(event.iid, rtdb_testkit::keys::lineage_keys().table(&receipts).of(&id));
    assert_eq!(event.operation, StoredOperation::Erase);
    assert_eq!(event.valid_time, Interval::ALL);
    assert_eq!(event.system_from, retired.result().tx_key().system_time);
    Ok(())
}

#[tokio::test]
async fn source_metadata_expires_at_the_installed_cut_but_its_historical_outcome_survives() {
    use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext};
    use rtdb_value::id::EntityId;

    let context = context();
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let metadata = Value::Struct(StructFields::from([("note".into(), Value::Utf8("transient".into()))]));
    let source = SourceTransaction::new(vec![], SubmitOptions {
        user_metadata: Some(UserMetadata::new(metadata.clone(), &context.memory).unwrap()),
        ..Default::default()
    }, &context.memory).unwrap();
    let initial = resolver.resolve_source(over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(100), source).await.unwrap();
    let history = &initial.writes().tables()[&TableRef::new("xt", "txs")];
    let StoredOperation::Put(row) = history.batch().unwrap().view().read_event(0).unwrap().operation else {
        panic!("expected history");
    };
    assert_eq!(row["user_metadata"], Value::Null);
    let body = initial.to_replica_body(&context.memory).unwrap();
    let rtdb_format::envelope::ReplicaBody::ResolvedTx(mut copied) = body.body().clone() else {
        panic!("expected copied replica frame");
    };
    copied.tx_id = Some(10);
    copied.src_msg_id = Some(10);
    let recovered = decode_replica(&copied, None, &context.memory, &rtdb_testkit::keys::lineage_keys()).unwrap();
    state.apply(&recovered.writes).unwrap();
    let mut resolver = TxResolver::new(Some(recovered.result.tx_key()), SourcePosition(10), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();

    let query = async |snapshot: rtdb_fold_persisted::snapshot::Snapshot, text: &str| {
        let snapshot = snapshot.with_system_time_cap(Some(Timestamp(100))).unwrap();
        let catalog = CatalogSnapshot::new("xtdb", [(
            "xtdb".into(), DatabaseSnapshot::new(vec![over_bare_snapshot(snapshot)], Arc::clone(&context.storage), rtdb_query::open_source),
        )].into(), false).unwrap();
        let query_context = QueryContext::new(catalog, Arc::clone(&context.memory), Timestamp(100), "UTC", context.query_options.clone(), &context.cancellation).unwrap();
        let sql = rtdb_sql::prepare_in(text, &query_context.catalog, &Default::default(), &context.memory).unwrap();
        let mut result = PreparedQuery::from_prepared(sql, &context.memory).unwrap().execute(query_context, vec![]).await.unwrap();
        let mut values = Vec::new();
        while let Some(batch) = result.next_batch().await.unwrap() {
            let page = batch.batch();
            for row in 0..page.num_rows() {
                values.push((0..page.num_columns()).map(|col| {
                    rtdb_columnar::read_value(page.schema().field(col), page.column(col).as_ref(), row).unwrap()
                }).collect::<Vec<_>>());
            }
        }
        values
    };
    let history = "SELECT committed, user_metadata FROM xt.txs FOR ALL VALID_TIME WHERE _id = 0";
    let predicate = "SELECT committed, user_metadata FROM xt.txs FOR ALL VALID_TIME WHERE _id = 0 AND user_metadata IS NOT NULL";
    let external = resolver.resolve_external(over_bare_snapshot(state.snapshot()), resolver.next_position().unwrap(), Timestamp(101), None, None, &mut ExternalCommit).await.unwrap();
    assert!(external.result().committed());
    state.apply(resolver.take_head().unwrap().writes()).unwrap();
    assert_eq!(query(state.snapshot(), predicate).await, [vec![Value::Bool(true), metadata]]);
    let ordinals = "SELECT attname, attnum, atttypid FROM pg_catalog.pg_attribute         WHERE attrelid = (SELECT oid FROM pg_catalog.pg_class WHERE relname = 'txs')         AND attname IN ('receipt_time', 'source_log_time', 'system_time') ORDER BY attnum";
    assert_eq!(query(state.snapshot(), ordinals).await, [
        vec![Value::Utf8("receipt_time".into()), Value::I32(8), Value::I32(1184)],
        vec![Value::Utf8("source_log_time".into()), Value::I32(9), Value::I32(1184)],
        vec![Value::Utf8("system_time".into()), Value::I32(10), Value::I32(1184)],
    ]);
    let expiry = 100 + RECEIPT_WINDOW_MICROS;
    let cut = resolver.resolve_source(over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(12), SourcePosition(12), Timestamp(expiry), request(vec![], &context)).await.unwrap();
    let sidecar = cut.writes().tables()[&TableRef::new("xt", "idempotency_receipts")].batch().unwrap();
    let erased = sidecar.view().read_event(0).unwrap();
    assert_eq!(erased.iid, rtdb_testkit::keys::lineage_keys().table(&TableRef::new("xt", "idempotency_receipts")).of(&EntityId::Integer(0)));
    assert!(matches!(erased.operation, StoredOperation::Erase));
    state.apply(resolver.take_head().unwrap().writes()).unwrap();
    assert_eq!(query(state.snapshot(), history).await, [vec![Value::Bool(true), Value::Null]]);
    assert!(query(state.snapshot(), predicate).await.is_empty());
}

#[tokio::test]
async fn a_placed_outcome_retires_expired_receipts_and_requires_the_marked_format() {
    use rtdb_format::envelope::{ReplicaBody, decode_replica_outcome_attempt};
    use {rtdb_value::id::EntityId, rtdb_format::transaction_metadata::PLACED_ATTEMPT_OUTCOME_TABLE};
    use rtdb_format::{PlacedAttempt, PlacedAttemptScope};

    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let context = context();
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let placed = |epoch, context: &ResolveContext| {
        placed_source(request(vec![], context), PlacedAttemptScope::new("same/history", epoch).unwrap())
    };
    let table = TableRef::new("xt", PLACED_ATTEMPT_OUTCOME_TABLE);
    let mut old = Vec::new();
    let mut future = None;
    for position in 0..3 {
        let predecessor = state.snapshot().tx_basis();
        let resolved = resolver.resolve_source(
            over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(u64::try_from(position).unwrap()), SourcePosition(position), Timestamp(100 + position), placed(1, &context),
        ).await.unwrap();
        let body = resolved.to_replica_body(&context.memory).unwrap();
        let ReplicaBody::ResolvedTx(tx) = body.body() else { panic!("expected placed frame"); };
        let attempt = decode_replica_outcome_attempt(tx.placed_attempt.as_deref().unwrap()).unwrap();
        assert!(decode_replica_outcome_attempt(&attempt.encode()).is_err());
        if position < 2 {
            old.push(rtdb_testkit::keys::lineage_keys().table(&TableRef::new("xt", rtdb_format::transaction_metadata::PLACED_ATTEMPT_OUTCOME_TABLE)).of(&EntityId::String(attempt.outcome_key())));
        } else {
            future = Some(attempt);
        }
        let recovered = decode_replica(tx, predecessor, &context.memory, &rtdb_testkit::keys::lineage_keys()).unwrap();
        state.apply(&recovered.writes).unwrap();
        resolver.take_head().unwrap();
    }

    let predecessor = state.snapshot().tx_basis();
    let mut resolver = TxResolver::new(predecessor, SourcePosition(2), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let resolved = resolver.resolve_source(
        over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(3), SourcePosition(3), Timestamp(101 + RECEIPT_WINDOW_MICROS), placed(2, &context),
    ).await.unwrap();
    let attempt = resolved.placed_attempt().unwrap();
    let body = resolved.to_replica_body(&context.memory).unwrap();
    let ReplicaBody::ResolvedTx(tx) = body.body() else { panic!("expected versioned placed frame"); };
    assert!(PlacedAttempt::decode(tx.placed_attempt.as_deref().unwrap()).is_err());
    let mut wrong_decision = tx.clone();
    wrong_decision.committed = tx.committed.map(|committed| !committed);
    assert!(decode_replica(&wrong_decision, predecessor, &context.memory, &rtdb_testkit::keys::lineage_keys()).is_err());
    wrong_decision.committed = None;
    assert!(decode_replica(&wrong_decision, predecessor, &context.memory, &rtdb_testkit::keys::lineage_keys()).is_err());

    let mut unmarked = tx.clone();
    unmarked.placed_attempt = Some(attempt.encode().to_vec().into());
    assert!(decode_replica(&unmarked, predecessor, &context.memory, &rtdb_testkit::keys::lineage_keys()).is_err());
    unmarked.placed_attempt = None;
    assert!(decode_replica(&unmarked, predecessor, &context.memory, &rtdb_testkit::keys::lineage_keys()).is_err());

    let recovered = decode_replica(tx, predecessor, &context.memory, &rtdb_testkit::keys::lineage_keys()).unwrap();
    assert_eq!(recovered.placed_attempt, Some(attempt));
    let rows = recovered.writes.tables()[&table].batch().unwrap();
    let retired: std::collections::BTreeSet<_> = (0..rows.len()).filter_map(|row| {
        let event = rows.view().read_event(row).unwrap();
        matches!(event.operation, StoredOperation::Erase).then_some(event.iid)
    }).collect();
    assert_eq!(retired, old.into_iter().collect());
    state.apply(&recovered.writes).unwrap();
    let mut reopened = TxResolver::new(Some(recovered.result.tx_key()), SourcePosition(3), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let assertion = format!(
        "ASSERT (SELECT COUNT(*) FROM xt.placed_attempt_outcomes FOR ALL VALID_TIME WHERE _id IN ('{}', '{}')) = 2 \
            AND (SELECT COUNT(*) FROM xt.placed_attempt_outcomes FOR ALL VALID_TIME) = 2",
        attempt.outcome_key(), future.unwrap().outcome_key(),
    );
    let read = reopened.resolve_source(
        over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(4), SourcePosition(4), Timestamp(99), request(vec![sql(&assertion)], &context),
    ).await.unwrap();
    assert!(read.result().committed(), "{:?}", read.result().error());
}

/// Statements a long-lived resolver plans once and reuses across transactions must resolve exactly as a resolver that
/// plans each from scratch: same outcome, same column types, same events. The schema changes as the statements run,
/// so reused plans meet catalogs other than the one they were planned against.
#[tokio::test]
async fn keyed_writes_resolve_the_same_whether_their_plans_are_reused_or_planned_afresh() {
    use rtdb_format::envelope::SourceMessage;

    let context = context();
    let time = |micros: i64| Value::Timestamp { value: micros, unit: rtdb_value::logical::TimeUnit::Microsecond, timezone: Some("UTC".into()) };
    let mut seed = 0x9e37_79b9_7f4a_7c15u64;
    let mut next = move |bound: u64| { seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407); (seed >> 33) % bound };
    let statement = |choice: u64, id: i64, value: i64, from: i64| -> (&'static str, Vec<Value>) {
        match choice {
            0 => ("INSERT INTO docs (_id, v, name) VALUES (?, ?, ?)", vec![Value::I64(id), Value::I64(value), Value::Utf8(format!("n{value}"))]),
            1 => ("UPDATE docs SET v = v + 1 WHERE _id = ?", vec![Value::I64(id)]),
            2 => ("UPDATE docs SET name = ? WHERE _id = ?", vec![Value::Utf8(format!("renamed{value}")), Value::I64(id)]),
            3 => ("UPDATE docs FOR PORTION OF VALID_TIME FROM ? TO ? SET v = ? WHERE _id = ?",
                  vec![time(from), time(from + 50), Value::I64(value), Value::I64(id)]),
            4 => ("DELETE FROM docs WHERE _id = ?", vec![Value::I64(id)]),
            5 => ("DELETE FROM docs FOR PORTION OF VALID_TIME FROM ? TO ? WHERE _id = ?", vec![time(from), time(from + 30), Value::I64(id)]),
            6 => ("UPDATE docs SET v = ? WHERE _id = ?", vec![Value::Utf8(format!("text{value}")), Value::I64(id)]),
            7 => ("INSERT INTO docs (_id, extra) VALUES (?, ?)", vec![Value::I64(id), Value::F64(value as f64 / 4.0)]),
            8 => ("UPDATE docs SET v = v WHERE _id = ?", vec![Value::I64(id)]),
            9 => ("UPDATE docs SET extra = ? WHERE _id = ? AND v > 3", vec![Value::I64(value), Value::I64(id)]),
            _ => ("ERASE FROM docs WHERE _id = ?", vec![Value::I64(id)]),
        }
    };
    let reused = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let fresh = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let mut long_lived = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let mut previous = None;
    let (mut committed, mut rows) = (0, 0);
    for position in 0..400i64 {
        let operations = 1 + next(3);
        let ops: Vec<_> = (0..operations).map(|_| {
            let choice = if position < 8 { 0 } else { next(11) };
            let (sql, args) = statement(choice, next(6) as i64, next(10) as i64, 100 + 10 * position + next(40) as i64);
            TxOp::Sql { sql: sql.into(), args: Some(SqlArguments::from_rows(vec![args], &context.memory).unwrap()) }
        }).collect();
        let encoded = request(ops, &context).encode().unwrap();
        let message = SourceMessage::decode(encoded.as_slice()).unwrap().unwrap();
        let decode = || SourceTransaction::decode(&message, &context.memory).unwrap();
        let log_time = Timestamp(1_000 + 10 * position);
        let mut afresh = TxResolver::new(previous, SourcePosition(position - 1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
        let planned = afresh.resolve_source(over_bare_snapshot(fresh.value().snapshot()), rtdb_value::coord::Version(u64::try_from(position).unwrap()), SourcePosition(position), log_time, decode()).await.unwrap();
        let kept = long_lived.resolve_source(over_bare_snapshot(reused.value().snapshot()), rtdb_value::coord::Version(u64::try_from(position).unwrap()), SourcePosition(position), log_time, decode()).await.unwrap();
        let outcome = |resolved: &ResolvedTx| (resolved.result().committed(), resolved.result().error().map(|error| error.code.clone()), resolved.result().tx_key());
        assert_eq!(outcome(&kept), outcome(&planned), "position {position}");
        let (kept_writes, planned_writes) = (kept.writes(), planned.writes());
        assert_eq!(kept_writes.tables().keys().collect::<Vec<_>>(), planned_writes.tables().keys().collect::<Vec<_>>(), "position {position}");
        for (table, write) in kept_writes.tables() {
            let other = &planned_writes.tables()[table];
            assert_eq!(write.column_types(), other.column_types(), "position {position} {table:?}");
            assert_eq!(write.declared_columns(), other.declared_columns(), "position {position} {table:?}");
            assert_eq!(write.batch().map(|batch| batch.arrow().clone()), other.batch().map(|batch| batch.arrow().clone()), "position {position} {table:?}");
        }
        if planned.result().committed() { committed += 1; }
        rows += planned_writes.tables().get(&table()).map_or(0, |write| write.row_count());
        previous = Some(planned.result().tx_key());
        reused.apply(kept_writes).unwrap();
        fresh.apply(planned_writes).unwrap();
        long_lived.take_head().unwrap();
        afresh.take_head().unwrap();
    }
    assert!(committed > 300 && rows > 250, "the statements must mostly commit and write: {committed} committed, {rows} rows");
}

#[tokio::test]
async fn empty_delete_docs_skips_valid_time_validation_while_still_forbidding_system_tables() {
    let context = context();
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();

    let empty = TxOp::DeleteDocs {
        table: table(),
        ids: EntityIds::new(vec![], &context.memory).unwrap(),
        valid_from: Some(Timestamp(200)),
        valid_to: Some(Timestamp(100)),
    };
    let resolved = resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(100), request(vec![empty], &context)).await.unwrap();
    assert!(resolved.result().committed(), "empty DeleteDocs should be a no-op before valid-time validation: {:?}", resolved.result().error());

    let forbidden = TxOp::DeleteDocs {
        table: TableRef::new("xt", "txs"),
        ids: EntityIds::new(vec![], &context.memory).unwrap(),
        valid_from: None,
        valid_to: None,
    };
    let resolved = resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(1), SourcePosition(1), Timestamp(101), request(vec![forbidden], &context)).await.unwrap();
    assert!(!resolved.result().committed(), "forbidden tables must still be rejected even when ids are empty");

    let non_empty_inverted = TxOp::DeleteDocs {
        table: table(),
        ids: EntityIds::new(vec![rtdb_value::id::EntityId::Integer(1)], &context.memory).unwrap(),
        valid_from: Some(Timestamp(200)),
        valid_to: Some(Timestamp(100)),
    };
    let resolved = resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(2), SourcePosition(2), Timestamp(102), request(vec![non_empty_inverted], &context)).await.unwrap();
    assert!(!resolved.result().committed(), "non-empty DeleteDocs with inverted valid time must abort");
}

#[tokio::test]
async fn resolver_refuses_empty_valid_spans() {
    let context = context();
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let source = request(vec![put(&context, 1, 200, 200)], &context);
    let resolved = resolver
        .resolve_source(
            over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(0),
            SourcePosition(0),
            Timestamp(100),
            source,
        )
        .await
        .unwrap();

    assert_eq!(
        resolved.result().error().unwrap().code,
        "xtdb.indexer/invalid-valid-times"
    );
    assert!(!resolved.writes().tables().contains_key(&table()));
}

#[tokio::test]
async fn resolver_stages_erase_docs_as_one_event_per_iid() {
    let context = context();
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let ids = [
        rtdb_value::id::EntityId::Integer(1),
        rtdb_value::id::EntityId::Integer(2),
    ];
    let expected = ids
        .iter()
        .map(|id| rtdb_testkit::keys::lineage_keys().table(&table()).of(id))
        .collect::<std::collections::BTreeSet<_>>();
    let source = request(
        vec![TxOp::EraseDocs {
            table: table(),
            ids: EntityIds::new(ids.to_vec(), &context.memory).unwrap(),
        }],
        &context,
    );
    let resolved = resolver
        .resolve_source(
            over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(0),
            SourcePosition(0),
            Timestamp(100),
            source,
        )
        .await
        .unwrap();

    assert!(
        resolved.result().committed(),
        "{:?}",
        resolved.result().error()
    );
    let batch = resolved.writes().tables()[&table()].batch().unwrap();
    assert_eq!(batch.len(), expected.len());
    let actual = (0..batch.len())
        .map(|row| {
            let event = batch.view().read_event(row).unwrap();
            assert_eq!(event.valid_time, Interval::ALL);
            assert!(matches!(event.operation, StoredOperation::Erase));
            event.iid
        })
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn a_submitted_delete_or_erase_by_id_removes_the_entity() {
    use rtdb_format::envelope::SourceMessage;
    use rtdb_value::id::{EntityId, Keyword};

    let context = context();
    let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let ids = [EntityId::String("a".into()), EntityId::Keyword(Keyword::from_name("b")), EntityId::Integer(3)];
    let submitted = |ops| {
        let encoded = request(ops, &context).encode().unwrap();
        SourceTransaction::decode(&SourceMessage::decode(encoded.as_slice()).unwrap().unwrap(), &context.memory).unwrap()
    };
    let documents = Documents::new(ids.iter().map(|id| StructFields::from([("_id".into(), id.as_value())])).collect(), &context.memory).unwrap();
    let removals = vec![
        TxOp::DeleteDocs { table: table(), ids: EntityIds::new(ids[..1].to_vec(), &context.memory).unwrap(), valid_from: None, valid_to: None },
        TxOp::EraseDocs { table: table(), ids: EntityIds::new(ids[1..2].to_vec(), &context.memory).unwrap() },
    ];
    let check = sql("ASSERT (SELECT COUNT(*) FROM docs) = 1 AND (SELECT _id FROM docs) = 3");
    for (position, ops) in [
        vec![TxOp::PutDocs { table: table(), documents, valid_from: None, valid_to: None }],
        removals,
        vec![check],
    ].into_iter().enumerate() {
        let resolved = resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_value::coord::Version(position as u64), SourcePosition(position as i64),
            Timestamp(100 + position as i64), submitted(ops)).await.unwrap();
        assert!(resolved.result().committed(), "position {position}: {:?}", resolved.result().error());
        if position == 1 {
            let batch = resolved.writes().tables()[&table()].batch().unwrap();
            let events = (0..batch.len()).map(|row| {
                let event = batch.view().read_event(row).unwrap();
                (event.iid, matches!(event.operation, StoredOperation::Erase))
            }).collect::<std::collections::BTreeSet<_>>();
            let iids = rtdb_testkit::keys::lineage_keys().table(&table());
            assert_eq!(events, [(iids.of(&ids[0]), false), (iids.of(&ids[1]), true)].into());
        }
        state.apply(resolved.writes()).unwrap();
        resolver.take_head().unwrap();
    }
}

fn written_iids(resolved: &ResolvedTx, table: &TableRef) -> Vec<rtdb_value::id::Iid> {
    let batch = resolved.writes().tables()[table].batch().unwrap();
    (0..batch.len()).map(|row| batch.header(row).unwrap().iid).collect()
}

#[tokio::test]
async fn a_later_snapshot_reads_back_the_iid_the_resolver_wrote() {
    let context = context();
    let key = rtdb_keys::lineage::LineageKeys::derive(&[3; 32]).unwrap();
    let state = PartitionState::empty(Default::default(), key.clone()).unwrap();
    let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
    let inserted = resolver.resolve_source(over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(100),
        request(vec![put(&context, 7, 0, i64::MAX)], &context)).await.unwrap();
    assert!(inserted.result().committed(), "{:?}", inserted.result().error());
    let written = written_iids(&inserted, &table());
    state.apply(inserted.writes()).unwrap();
    resolver.take_head().unwrap();

    let later = state.snapshot();
    assert_eq!(written, [later.iids(&table()).of(&rtdb_value::id::EntityId::Integer(1))]);
    assert_eq!(written, [key.table(&table()).of(&rtdb_value::id::EntityId::Integer(1))]);

    let updated = resolver.resolve_source(over_bare_snapshot(later), rtdb_value::coord::Version(1), SourcePosition(1), Timestamp(101),
        request(vec![sql("UPDATE docs SET v = 8 WHERE _id = 1")], &context)).await.unwrap();
    assert!(updated.result().committed(), "{:?}", updated.result().error());
    let rewritten = written_iids(&updated, &table());
    assert!(!rewritten.is_empty() && rewritten.iter().all(|iid| *iid == written[0]), "the update found the row the insert wrote");
}

#[tokio::test]
async fn databases_under_different_lineage_keys_store_different_iids_for_one_entity() {
    let context = context();
    let mut stored = Vec::new();
    for secret in [[1; 32], [2; 32]] {
        let state = PartitionState::empty(Default::default(), rtdb_keys::lineage::LineageKeys::derive(&secret).unwrap()).unwrap();
        let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &context.memory, Arc::new(SqlResolve::new(context.clone()))).unwrap();
        let resolved = resolver.resolve_source(over_bare_snapshot(state.snapshot()), rtdb_value::coord::Version(0), SourcePosition(0), Timestamp(100),
            request(vec![put(&context, 7, 0, i64::MAX)], &context)).await.unwrap();
        assert!(resolved.result().committed(), "{:?}", resolved.result().error());
        stored.push(written_iids(&resolved, &table()));
    }
    assert_eq!(stored[0].len(), 1);
    assert_eq!(stored[1].len(), 1);
    assert_ne!(stored[0], stored[1]);
}
