use rtdb_tx::transaction_api::submission::is_reserved_write_schema;
use std::collections::BTreeMap;
use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::live::TransactionBuffer;
use rtdb_fold_persisted::read::Read;
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryCursor, QueryOptions};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{
    error::{Anomaly, AnomalyCategory, Result},
    id::TableRef,
    logical::TimeUnit,
    position::TransactionKey,
    time::Interval,
    timestamp::Timestamp,
    value::Value,
};
use tokio_util::sync::CancellationToken;

#[cfg(test)]
use rtdb_format::decision_clock::DecisionObservation;
use rtdb_tx::decision_clock::DecisionObserver;
use rtdb_tx::transaction_api::FootprintGrantOptions;
use rtdb_tx::transaction_api::TransactionAuthorization;
use rtdb_tx::transaction_api::submission::SubmitOptions;
use rtdb_tx::{ArrowDocumentWrite, TxOp, overflow, source::{Operation, decode_arguments, table_name}};

mod mutation_encoding;
mod mutation_plans;
use mutation_plans::MutationPlans;
#[allow(dead_code)]
mod resolution_candidate;
mod footprint_grant_state;
use footprint_grant_state::TransactionGrants;
#[allow(dead_code)]
mod positioned_control;
mod transaction_documents;
use transaction_documents::{DocumentWrite, TransactionDocuments, validate_document_operation};
mod transaction_sql;
use transaction_sql::TransactionSql;

mod transaction_reads;
use transaction_reads::TransactionReads;
mod transaction_writes;
use transaction_writes::TransactionWrites;
mod writer_batch;
mod footprint;

#[derive(Clone)]
pub struct ResolveContext {
    pub footprint_grants: FootprintGrantOptions,
    pub decision_clock: Option<Arc<dyn DecisionObserver>>,
    pub owned_witness_scope: Option<rtdb_format::PlacedAttemptScope>,
    pub database: String,
    pub storage: Arc<BufferPool>,
    pub memory: Arc<MemoryBudget>,
    pub query_options: QueryOptions,
    pub indexes: Arc<[Arc<dyn rtdb_query::IndexAccess>]>,
    pub cancellation: CancellationToken,
    pub default_tz: String,
    pub authorization: Arc<dyn TransactionAuthorization>,
    pub execution_observer: Option<Arc<dyn rtdb_observe::ExecutionObserver>>,
    pub tracer: Option<Arc<dyn rtdb_observe::Tracer>>,
}

impl ResolveContext {
    fn query_context(&self, read: Read, time: Timestamp, timezone: &str, parent: Option<rtdb_observe::SpanContext>) -> Result<Arc<QueryContext>> {
        self.query_context_over(DatabaseSnapshot::from_read(read, Arc::clone(&self.storage), rtdb_query::open_source), time, timezone, parent)
    }
    /// [`Self::query_context`] of a database read as `snapshot`: across shards (SHARD-v1 §4), every shard's part.
    fn query_context_over(&self, snapshot: DatabaseSnapshot, time: Timestamp, timezone: &str, parent: Option<rtdb_observe::SpanContext>) -> Result<Arc<QueryContext>> {
        let catalog = CatalogSnapshot::new(self.database.clone(), BTreeMap::from([(self.database.clone(), snapshot)]), true)?;
        Ok(QueryContext::new(catalog, Arc::clone(&self.memory), time, timezone, self.query_options.clone(), &self.cancellation)?
            .with_indexes(Arc::clone(&self.indexes)).with_tracer(self.tracer.clone(), parent))
    }
    fn transaction_span(&self, parent: Option<rtdb_observe::SpanContext>, name: &str, attributes: &[(&str, rtdb_observe::TraceValue<'_>)]) -> Option<Box<dyn rtdb_observe::TraceSpan>> {
        self.tracer.as_ref().filter(|tracer| tracer.transaction_enabled()).and_then(|tracer| tracer.start(parent, name, attributes))
    }
    fn check_cancelled(&self) -> Result<()> {
        if self.cancellation.is_cancelled() { Err(Anomaly::new(AnomalyCategory::Interrupted, "xtdb/transaction-cancelled", "Transaction resolution was cancelled")) } else { Ok(()) }
    }
}

async fn open_read_query(context: Arc<QueryContext>, sql: &str, arguments: Vec<Value>) -> Result<QueryCursor> {
    let options = rtdb_sql::PrepareOptions { parameter_types: arguments.iter().enumerate().map(|(index, value)| (index, rtdb_columnar::execution_type(&value.logical_type()))).collect(), default_timezone: context.timezone.clone(), generate_series_end_exclusive: context.options.generate_series_end_exclusive, ..Default::default() };
    let query = {
        let prepared = rtdb_sql::prepare_in(sql, &context.catalog, &options, &context.memory)?;
        PreparedQuery::from_prepared(prepared, &context.memory)?
    };
    query.execute_with_text(context, arguments, Some(sql)).await
}

/// The SQL resolver implementing [`rtdb_tx::resolution::Resolver`].
pub struct SqlResolve {
    context: ResolveContext,
    plans: Arc<MutationPlans>,
}

impl SqlResolve {
    pub fn new(context: ResolveContext) -> Self {
        let plans = MutationPlans::new(&context.memory);
        Self { context, plans }
    }
}

struct OpenTransaction<'a> {
    reads: TransactionReads<'a>,
    writes: TransactionWrites<'a>,
    attempt: footprint::Attempt,
    decision: Option<rtdb_format::decision_clock::DecisionObservation>,
    terms_time: Timestamp,
    /// The resolver's kept plans, where this transaction may reuse and keep them.
    plans: Option<Arc<mutation_plans::MutationPlans>>,
}

impl<'a> OpenTransaction<'a> {
    #[cfg(test)]
    fn new(base: Read, key: TransactionKey, options: &'a SubmitOptions, context: &'a ResolveContext) -> Result<Self> {
        let buffer = TransactionBuffer::new(base.snapshot().clone(), key, Arc::clone(&context.memory))?;
        Ok(Self::with_buffer(base, buffer, options, context))
    }

    fn with_buffer(base: Read, buffer: TransactionBuffer<Snapshot>, options: &'a SubmitOptions, context: &'a ResolveContext) -> Self {
        let terms_time = buffer.tx_key().system_time;
        Self {
            reads: TransactionReads::new(base, options, context),
            writes: TransactionWrites::new(buffer, context),
            attempt: Default::default(), decision: None, terms_time, plans: None,
        }
    }

    fn documents(&mut self) -> TransactionDocuments<'_, 'a> {
        TransactionDocuments::new(&mut self.writes, &self.reads)
    }

    fn sql(&mut self) -> TransactionSql<'_, 'a> {
        let decision_time = self.decision_time();
        TransactionSql::new(&mut self.writes, &self.reads, decision_time, self.plans.as_deref())
    }

    fn grants(&mut self) -> TransactionGrants<'_, 'a> {
        let decision_time = self.decision_time();
        TransactionGrants::new(&mut self.writes, &self.reads, decision_time)
    }

    fn decision_time(&self) -> Timestamp {
        self.attempt.clock_slot.map_or_else(|| self.receiver_time(), |slot| slot.reading)
    }

    fn receiver_time(&self) -> Timestamp {
        self.decision.map_or(self.terms_time, |sample| sample.instant)
    }

    async fn apply(&mut self, operation: &Operation) -> Result<()> {
        let span = match operation {
            Operation::Public(TxOp::Sql { sql, .. } | TxOp::SqlBytes { sql, .. }) => self.reads.context.transaction_span(self.reads.trace_parent, "xtdb.transaction.sql", &[("query.text", rtdb_observe::TraceValue::Text(sql))]),
            Operation::Public(TxOp::PatchDocs { table, .. } | TxOp::WriteArrowDocs { table, write: ArrowDocumentWrite::Patch, .. }) => self.reads.context.transaction_span(self.reads.trace_parent, "xtdb.transaction.patch-docs", &[("db", rtdb_observe::TraceValue::Text(&self.reads.context.database)), ("schema", rtdb_observe::TraceValue::Text(&table.schema)), ("table", rtdb_observe::TraceValue::Text(&table.table))]),
            _ => None,
        };
        let parent = self.reads.trace_parent;
        self.reads.trace_parent = span.as_ref().map(|span| span.context()).or(parent);
        let result = rtdb_budget::future::boxed_with(&mut *self, |this| this.apply_inner(operation)).await;
        self.reads.trace_parent = parent;
        result
    }

    async fn apply_inner(&mut self, operation: &Operation) -> Result<()> {
        self.reads.context.check_cancelled()?;
        validate_document_operation(operation)?;
        match operation {
            Operation::Public(TxOp::Sql { sql, args }) => match args {
                Some(arguments) => self.sql().execute_sql_arguments(sql, arguments).await,
                None => self.sql().execute_sql(sql, None).await,
            }.map_err(|error| error.with_context("sql", sql.as_str().into())),
            Operation::Public(TxOp::SqlBytes { sql, arg_bytes }) => {
                async {
                    if arg_bytes.as_slice().is_empty() { return self.sql().execute_sql(sql, None).await; }
                    let arguments = decode_arguments(arg_bytes.clone().into_bytes(), &self.reads.context.memory)?;
                    self.sql().execute_sql_arguments(sql, &arguments).await
                }.await.map_err(|error| error.with_context("sql", sql.as_str().into()))
            }
            Operation::Public(TxOp::PutArrowDocs { table, documents }) => self.documents().put_arrow_documents(table, documents, None, None, false).await,
            Operation::Public(TxOp::WriteArrowDocs { table, documents, write, valid_from, valid_to }) => match write {
                ArrowDocumentWrite::Put => self.documents().put_arrow_documents(table, documents, *valid_from, *valid_to, false).await,
                ArrowDocumentWrite::Insert => self.documents().put_arrow_documents(table, documents, *valid_from, *valid_to, true).await,
                ArrowDocumentWrite::Patch => self.sql().patch_arrow_documents(table, documents, *valid_from, *valid_to).await,
            },
            Operation::Public(TxOp::FundedControl(control)) => {
                if let Some(document) = control.replacement() {
                    self.writes.buffer.put(control.table(), document.clone(), interval(Timestamp(0), Timestamp::MAX)?)?;
                }
                Ok(())
            }
            Operation::Public(TxOp::FundedDeadline { .. } | TxOp::FundedClockSlot { .. } | TxOp::CheckDurableRange { .. }) => Ok(()),
            Operation::Public(TxOp::FootprintGrant(op)) => self.grants().apply_ss8_grant_op(op).await,
            Operation::Public(TxOp::InsertDocs { table, documents, valid_from, valid_to }) => self.documents().put_documents(table, documents, *valid_from, *valid_to, DocumentWrite::Insert).await,
            Operation::Public(TxOp::PutDocs { table, documents, valid_from, valid_to }) => self.documents().put_documents(table, documents, *valid_from, *valid_to, DocumentWrite::Put).await,
            Operation::Public(TxOp::DeleteDocs { table, ids, valid_from, valid_to }) => {
                check_table(table)?;
                if ids.ids().is_empty() { return Ok(()); }
                let interval = interval(valid_from.unwrap_or(self.writes.tx_key().system_time), valid_to.unwrap_or(Timestamp::MAX))?;
                for id in ids.ids() { self.writes.buffer.delete(table.clone(), id, interval)?; }
                Ok(())
            }
            Operation::Public(TxOp::EraseDocs { table, ids }) => {
                check_table(table)?;
                for id in ids.ids() {
                    self.writes.buffer.erase(table.clone(), id)?;
                }
                Ok(())
            }
            Operation::Public(TxOp::PatchDocs { table, documents, valid_from, valid_to }) => self.sql().patch_documents(table, documents, *valid_from, *valid_to).await,
            Operation::Removed(name) => Err(Anomaly::unsupported(if name == "xtql" { "xtdb/xtql-dml-removed" } else { "xtdb/tx-fns-removed" }, if name == "xtql" { "XTQL DML is no longer supported, as of 2.0.0-beta7. Please use SQL DML statements instead - see the release notes for more information." } else { "tx-fns are no longer supported, as of 2.0.0-beta7. Please use ASSERTs and SQL DML statements instead - see the release notes for more information." })),
        }
    }
}

fn check_writer_table(table: &TableRef) -> Result<()> {
    if footprint_grant_state::is_ss8_system_table(table) || TableRef::retired_owned_schema(&table.schema) {
        check_table(table)?;
    }
    Ok(())
}

fn table_ref_context(table: &TableRef) -> serde_json::Value {
    serde_json::json!({ "schema-name": table.schema, "table-name": table.table })
}

fn check_table(table: &TableRef) -> Result<()> {
    if is_reserved_write_schema(&table.schema) {
        return Err(Anomaly::incorrect("xtdb/forbidden-table", format!("Cannot write to table: {}", table_name(table)))
            .with_context("table", table_ref_context(table)));
    }
    Ok(())
}

fn interval(from: Timestamp, to: Timestamp) -> Result<Interval> {
    if from >= to {
        return Err(Anomaly::incorrect("xtdb.indexer/invalid-valid-times", "Invalid valid times")
            .with_context("valid-from", serde_json::Value::String(rtdb_value::instant_text::Instant::from(from).to_iso_string()?))
            .with_context("valid-to", serde_json::Value::String(rtdb_value::instant_text::Instant::from(to).to_iso_string()?)));
    }
    Interval::new(from, to)
}

fn time_value(time: Timestamp) -> Value { Value::Timestamp { value: time.0, unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) } }

/// A batch's transaction id is the log position reserved for it.
pub(super) fn next_provisional_id(predecessor: Option<TransactionKey>) -> Result<i64> {
    predecessor.map_or(-1, |key| key.tx_id.0).checked_add(1).ok_or_else(overflow)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use rtdb_columnar::EntityIdRef;
    use rtdb_value::{id::Iid, position::TxId, time::EventOp};
    use rtdb_testkit::snapshot::over_bare_snapshot;
    use super::*;

    pub(super) struct NoRoleChecks;
    impl TransactionAuthorization for NoRoleChecks {
        fn check_role_membership(&self, _: &str, _: Option<&str>) -> Result<()> { panic!("unexpected role check") }
    }

    #[tokio::test]
    async fn the_observer_reads_the_installed_witness_clock() {
        let domain = [7; 16];
        let instant = Timestamp(950);
        let witnesses = Arc::new(rtdb_testkit::placed::FixedWitnesses { lower: instant, upper: Timestamp(960) });
        let observer: Arc<dyn DecisionObserver> = Arc::new(rtdb_tx::WitnessDecisionClock::new(witnesses, domain));

        assert_eq!(observer.observe().await.unwrap(), DecisionObservation { domain, epoch: 1, sequence: 1, instant });
    }

    #[tokio::test]
    async fn mutation_syntax_is_charged_until_the_plan_takes_ownership() {
        let memory = MemoryBudget::new(1 << 24);
        let resolve = ResolveContext {
            footprint_grants: Default::default(), decision_clock: None,
            owned_witness_scope: None,
            database: "xtdb".into(), storage: Arc::new(BufferPool::new(Arc::new(rtdb_testkit::memory_store::MemoryStore::default()), 1 << 20, rtdb_testkit::monotonic())),
            memory: Arc::clone(&memory), query_options: QueryOptions { batch_rows: 1, ..Default::default() },
            indexes: Default::default(),
            cancellation: CancellationToken::new(), default_tz: "UTC".into(), authorization: Arc::new(NoRoleChecks),
            execution_observer: None, tracer: None,
        };
        let state = rtdb_fold_persisted::PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
        let options = SubmitOptions::default();
        let mut tx = OpenTransaction::new(over_bare_snapshot(state.value().snapshot()), TransactionKey { tx_id: TxId(0), system_time: Timestamp(100) }, &options, &resolve).unwrap();
        let baseline = memory.used_bytes();

        let malformed = "DELETE FROM docs WHERE @";
        let lexical_error = rtdb_sql::parse_in(malformed, &memory).unwrap_err().with_context("sql", malformed.into());
        assert_eq!(lexical_error.code, "xtdb/sql-error");
        {
            let held = memory.reserve(memory.limit_bytes() - baseline).unwrap();
            let error = tx.sql().execute_sql(malformed, None).await.unwrap_err();
            assert_eq!(error.code, "rtdb/memory-budget-exceeded");
            assert_eq!(error.context["sql"], malformed);
            assert_eq!(memory.used_bytes(), baseline + held.bytes());
        }
        let error = tx.sql().execute_sql(malformed, None).await.unwrap_err();
        assert_eq!(error, lexical_error);
        assert_eq!(memory.used_bytes(), baseline);

        let source = format!("ASSERT TRUE /*{}*/", "x".repeat(4096));
        let probe = MemoryBudget::new(1 << 20);
        let context = resolve.query_context(tx.reads.read(&tx.writes).unwrap(), tx.writes.tx_key().system_time, "UTC", None).unwrap();
        let raw = rtdb_sql::prepare_tx_in(&source, &context.catalog, &Default::default(), &probe).unwrap();
        let rtdb_sql::Mutation::Assert { input, .. } = raw else { panic!("expected ASSERT relation"); };
        assert_eq!(probe.used_bytes(), 0);
        let query = PreparedQuery::new_in(input, &probe).unwrap();
        let plan_bytes = probe.used_bytes();
        assert!(plan_bytes > 0);
        drop((query, context));
        assert_eq!(probe.used_bytes(), 0);
        assert_eq!(memory.used_bytes(), baseline);

        let short = memory.reserve(memory.limit_bytes() - baseline - plan_bytes + 1).unwrap();
        let error = tx.sql().execute_sql(&source, None).await.unwrap_err();
        assert_eq!(error.code, "rtdb/memory-budget-exceeded");
        assert_eq!(error.context["sql"], source.as_str());
        assert_eq!(memory.used_bytes(), baseline + short.bytes());
        drop(short);

        tx.sql().execute_sql(&source, None).await.unwrap();
        assert_eq!(memory.used_bytes(), baseline);
        let missing = tx.sql().execute_sql("INSERT INTO docs (_id) VALUES (?)", None).await.unwrap_err();
        assert_eq!(missing.code, "xtdb.indexer/missing-sql-args");
        assert_eq!(memory.used_bytes(), baseline);
        drop(tx);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn reserved_tables_in_resolution_retain_the_table_reference() {
        let table = TableRef::new("information_schema", "columns");
        let error = check_table(&table).unwrap_err();
        assert_eq!(error.code, "xtdb/forbidden-table");
        assert_eq!(error.message.as_deref(), Some("Cannot write to table: information_schema/columns"));
        assert_eq!(error.context["table"], table_ref_context(&table));
        assert!(check_table(&TableRef::new("public", "columns")).is_ok());
    }

    #[test]
    fn error_transaction_keys_preserve_iso_instant_text() {
        for (micros, text) in [(0, "1970-01-01T00:00:00Z"), (-1, "1969-12-31T23:59:59.999999Z"), (1000, "1970-01-01T00:00:00.001Z"), (946_684_800_000_000, "2000-01-01T00:00:00Z")] {
            assert_eq!(rtdb_value::instant_text::Instant::from(Timestamp(micros)).to_iso_string().unwrap(), text);
        }
    }

    #[test]
    fn invalid_valid_time_errors_roundtrip_with_instant_bounds() {
        let error = interval(Timestamp(0), Timestamp(-1)).unwrap_err();
        assert_eq!(error.code, "xtdb.indexer/invalid-valid-times");
        let encoded = serde_json::to_vec(&error).unwrap();
        let durable: Anomaly = serde_json::from_slice(&encoded).unwrap();
        for (field, text) in [("valid-from", "1970-01-01T00:00:00Z"), ("valid-to", "1969-12-31T23:59:59.999999Z")] {
            assert_eq!(durable.context[field], serde_json::Value::String(text.into()));
        }
    }

    async fn query_rows(tx: &OpenTransaction<'_>, sql: &str) -> Result<Vec<Vec<Value>>> {
        let mut cursor = tx.reads.open_query(&tx.writes, tx.decision_time(), sql, Vec::new()).await?;
        let mut rows = Vec::new();
        while let Some(page) = cursor.next_batch().await? {
            let batch = page.batch();
            let schema = batch.schema();
            for row in 0..batch.num_rows() {
                rows.push((0..batch.num_columns())
                    .map(|index| rtdb_columnar::read_value(schema.field(index), batch.column(index).as_ref(), row))
                    .collect::<Result<Vec<_>>>()?);
            }
        }
        Ok(rows)
    }

    #[tokio::test]
    async fn sql_inserts_patches_and_updates_store_the_iid_their_transaction_derives_from_each_id() -> Result<()> {
        let memory = MemoryBudget::new(1 << 26);
        let context = ResolveContext {
            footprint_grants: Default::default(), decision_clock: None,
            owned_witness_scope: None, database: "xtdb".into(),
            storage: Arc::new(BufferPool::new(Arc::new(rtdb_testkit::memory_store::MemoryStore::default()), 1 << 20, rtdb_testkit::monotonic())),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(),
            indexes: Default::default(), cancellation: CancellationToken::new(),
            default_tz: "UTC".into(), authorization: Arc::new(NoRoleChecks),
            execution_observer: None, tracer: None,
        };
        let base = rtdb_fold_persisted::PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys())?;
        let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) };
        let options = SubmitOptions::default();
        let mut tx = OpenTransaction::new(over_bare_snapshot(base.snapshot()), key, &options, &context)?;
        tx.sql().execute_sql("INSERT INTO docs RECORDS {_id: 1, v: 1}, {_id: 'two', v: 2}", None).await?;
        tx.sql().execute_sql("PATCH INTO docs RECORDS {_id: 1, w: 3}, {_id: 3, w: 4}", None).await?;
        tx.sql().execute_sql("UPDATE docs SET v = 5 WHERE _id = 'two'", None).await?;

        let iids = tx.writes.iids(&TableRef::new("public", "docs"));
        let rows = query_rows(&tx, "SELECT _id, _iid FROM docs FOR ALL VALID_TIME").await?;
        let mut ids = BTreeSet::new();
        for row in &rows {
            let Value::FixedSizeBinary(iid) = &row[1] else { panic!("an iid: {row:?}") };
            assert_eq!(Iid::from_slice(iid)?, iids.of(&row[0].entity_id()?), "{row:?}");
            ids.insert(format!("{:?}", row[0]));
        }
        assert_eq!(ids.len(), 3, "{rows:?}");
        assert_eq!(query_rows(&tx, "SELECT v, w FROM docs WHERE _id = 1").await?, [vec![Value::I64(1), Value::I64(3)]],
            "the patch merges onto the inserted document");
        Ok(())
    }

    #[test]
    fn source_delete_pages_keep_the_valid_prefix_and_first_row_error() -> Result<()> {
        let memory = MemoryBudget::new(256 << 10);
        let context = ResolveContext {
            footprint_grants: Default::default(), decision_clock: None,
            owned_witness_scope: None, database: "xtdb".into(),
            storage: Arc::new(BufferPool::new(Arc::new(rtdb_testkit::memory_store::MemoryStore::default()), 1 << 20, rtdb_testkit::monotonic())),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(),
            indexes: Default::default(), cancellation: CancellationToken::new(),
            default_tz: "UTC".into(), authorization: Arc::new(NoRoleChecks),
            execution_observer: None, tracer: None,
        };
        let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) };
        let table = TableRef::new("public", "items");
        let base = rtdb_fold_persisted::PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys())?;
        let options = SubmitOptions::default();
        let mut tx = OpenTransaction::new(over_bare_snapshot(base.snapshot()), key, &options, &context)?;
        tx.writes.append_arrow_deletes(&table, (0u8..64).map(|id| Ok(EntityIdRef::Uuid([id; 16]))))?;

        let bad_page = (64u8..67).map(|id| {
            if id == 65 { Err(Anomaly::invalid_entity_id("Invalid source ID")) }
            else { Ok(EntityIdRef::Uuid([id; 16])) }
        });
        let hold = memory.reserve(memory.limit_bytes() - memory.used_bytes() - 1024)?;
        let error = tx.writes.append_arrow_deletes(&table, bad_page.clone()).unwrap_err();
        assert_eq!(error.code, "rtdb/memory-budget-exceeded");
        drop(hold);
        let error = tx.writes.append_arrow_deletes(&table, bad_page).unwrap_err();
        assert!(error.is(rtdb_value::error::AnomalyKind::InvalidEntityId));
        assert_eq!(error.code, "xtdb/invalid-id");

        let owned = TableRef::new("rtdb_owned_v1", "items");
        let error = tx.writes.append_arrow_deletes(&owned, std::iter::once(Ok(EntityIdRef::Uuid([65; 16])))).unwrap_err();
        assert_eq!(error.code, "xtdb/forbidden-table");

        let cancelling_page = (65u8..68).map(|id| {
            if id == 66 { context.cancellation.cancel(); }
            Ok(EntityIdRef::Uuid([id; 16]))
        });
        let error = tx.writes.append_arrow_deletes(&table, cancelling_page).unwrap_err();
        assert_eq!(error.code, "xtdb/transaction-cancelled");

        let writes = tx.writes.buffer.stage()?;
        let events = writes.tables()[&table].batch().unwrap();
        assert_eq!(events.len(), 66);
        for id in 0..66u8 {
            let event = events.header(usize::from(id))?;
            assert_eq!(event.position.unwrap().ordinal, u64::from(id));
            assert_eq!(event.iid, EntityIdRef::Uuid([id; 16]).iid_in(&rtdb_testkit::keys::lineage_keys().table(&table)));
            assert_eq!(event.op, EventOp::Delete);
            assert_eq!(event.valid_time, Interval::new(key.system_time, Timestamp::MAX)?);
        }
        Ok(())
    }
}
