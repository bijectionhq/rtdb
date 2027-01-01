use rtdb_domain::typed_tables::untyped_may_write;
use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::live::TransactionBuffer;
use rtdb_fold_persisted::read::Read;
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_query::{CatalogSnapshot, OverlaidCapture, PreparedQuery, QueryContext, QueryCursor, QueryHost, QueryOptions};
use rtdb_unit_store::cache::BufferPool;
use rtdb_domain::scope::DecisionScope;
use rtdb_storage_encoding::position::TransactionKey;
use {rtdb_value::{
    error::{Anomaly, Result},
    time::Interval,
    timestamp::Timestamp,
}, rtdb_storage_encoding::{
    id::{EntityId, TableRef},
    logical::TimeUnit,
    value::Value,
}};
use tokio_util::sync::CancellationToken;

use rtdb_tx_contract::transaction_api::submission::SubmitOptions;
use rtdb_tx_contract::{values::{ArrowDocumentWrite, TxOp}, errors::overflow};

#[path = "resolver_w29_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod resolver_w29_step;

mod mutation_encoding;
mod mutation_plans;
use mutation_plans::MutationPlans;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod patch_groups;
mod transaction_documents;
use transaction_documents::{DocumentWrite, TransactionDocuments, validate_document_operation};
mod transaction_sql;
use transaction_sql::TransactionSql;

mod transaction_reads;
use transaction_reads::TransactionReads;
mod transaction_writes;
use transaction_writes::TransactionWrites;
mod writer_batch;

/// The admitted execution services and authorization used to resolve writes.
#[derive(Clone)]
pub struct ResolveContext {
    pub database: String,
    pub storage: Arc<BufferPool>,
    pub memory: Arc<MemoryBudget>,
    pub query_options: QueryOptions,
    /// The language of the queries that a statement embeds.
    pub embedded: &'static dyn rtdb_plan::EmbeddedLanguage,
    /// The side-index plug-ins the resolver's statement scans claim through and read.
    pub side_indexes: Arc<rtdb_query::SideIndexes>,
    pub cancellation: CancellationToken,
    pub default_tz: String,
    pub execution_observer: Option<Arc<dyn rtdb_observe::ExecutionObserver>>,
    pub tracer: Option<Arc<dyn rtdb_observe::Tracer>>,
}

impl ResolveContext {
    #[cfg(test)]
    async fn query_context(&self, read: Read, time: Timestamp, timezone: &str, parent: Option<rtdb_observe::SpanContext>) -> Result<Arc<QueryContext>> {
        let capture = OverlaidCapture::single(self.database.clone(), read, Arc::clone(&self.storage))?;
        self.query_context_over(&capture, time, timezone, rtdb_query::Asker::in_public(None), parent, Arc::clone(&self.side_indexes), &DecisionScope::unrestricted()).await
    }
    /// [`Self::query_context`] of the overlaid read `capture`, its scans consulting `side_indexes`: across shards
    /// (SHARD-v1 §4), every shard's part.
    async fn query_context_over(&self, capture: &OverlaidCapture, time: Timestamp, timezone: &str, asker: rtdb_query::Asker, parent: Option<rtdb_observe::SpanContext>, side_indexes: Arc<rtdb_query::SideIndexes>, visibility: &DecisionScope) -> Result<Arc<QueryContext>> {
        let catalog = CatalogSnapshot::overlaid(capture, rtdb_query::open_source).with_definitions().await?.with_writes(true);
        let host = QueryHost { side_indexes, ..QueryHost::detached() };
        let observation = rtdb_query::Observation { tracer: self.tracer.clone(), parent, ..rtdb_query::Observation::unobserved() };
        QueryContext::hosted(catalog, host, observation, rtdb_query::ReadSettings::at(time, timezone, asker, visibility.clone(), rtdb_query::DeliveryGuard::Unguarded(rtdb_query::Unguarded::Internal)), Arc::clone(&self.memory), self.query_options.clone(), &self.cancellation, &self.cancellation)
    }
    fn transaction_span(&self, parent: Option<rtdb_observe::SpanContext>, name: &str, attributes: &[(&str, rtdb_observe::TraceValue<'_>)]) -> Option<Box<dyn rtdb_observe::TraceSpan>> {
        self.tracer.as_ref().filter(|tracer| tracer.transaction_enabled()).and_then(|tracer| tracer.start(parent, name, attributes))
    }
    fn check_cancelled(&self) -> Result<()> {
        if self.cancellation.is_cancelled() { Err(Anomaly::from_code(crate::errors::TRANSACTION_CANCELLED, "Transaction resolution was cancelled")) } else { Ok(()) }
    }
}

async fn open_read_query(
    embedded: &dyn rtdb_plan::EmbeddedLanguage,
    context: Arc<QueryContext>,
    sql: &str,
    arguments: Vec<Value>,
    claim_reads: Option<&rtdb_domain::claim::reads::ClaimReads>,
) -> Result<QueryCursor> {
    let options = rtdb_sql::PrepareOptions { parameter_types: arguments.iter().enumerate().map(|(index, value)| (index, rtdb_columnar::execution_type(&value.logical_type()))).collect(), search_path: vec!["public".into()], default_timezone: context.timezone.clone(), generate_series_end_exclusive: context.options.generate_series_end_exclusive };
    let query = {
        let prepared = rtdb_sql::prepare_in(sql, embedded, &context.catalog, &options, &context.memory)?;
        PreparedQuery::from_prepared(prepared, &context.memory)?
    };
    if let Some(reads) = claim_reads {
        reads.record(query.transaction_claim_footprint(&context, rtdb_eval::Parameters::Values(&arguments)));
    }
    query.execute(context, arguments).await
}

/// The transaction write resolver implementing [`rtdb_tx::resolution::Resolver`].
pub struct SqlResolve {
    context: ResolveContext,
    plans: Arc<MutationPlans>,
}

impl SqlResolve {
    /// Every statement of a transaction plans in this context, so none of them reads a spatial index.
    pub fn new(mut context: ResolveContext) -> Self {
        context.side_indexes = Arc::new(context.side_indexes.for_decisions());
        let plans = MutationPlans::new(&context.memory);
        Self { context, plans }
    }
}

struct OpenTransaction<'a> {
    reads: TransactionReads<'a>,
    writes: TransactionWrites<'a>,
    /// The resolver's kept plans, where this transaction may reuse and keep them.
    plans: Option<Arc<mutation_plans::MutationPlans>>,
}

impl<'a> OpenTransaction<'a> {
    #[cfg(test)]
    fn new(base: Read, key: TransactionKey, options: &'a SubmitOptions, context: &'a ResolveContext) -> Result<Self> {
        let buffer = TransactionBuffer::new(base.snapshot().clone(), key, Arc::clone(&context.memory))?;
        Ok(Self::with_buffer(base, buffer, rtdb_tx::transact::RecordRoom::whole(), options, context, DecisionScope::unrestricted()))
    }

    fn with_buffer(base: Read, buffer: TransactionBuffer<Snapshot>, room: rtdb_tx::transact::RecordRoom, options: &'a SubmitOptions, context: &'a ResolveContext, visibility: DecisionScope) -> Self {
        Self {
            reads: TransactionReads::new(base, options, context, visibility),
            writes: TransactionWrites::new(buffer, room, context),
            plans: None,
        }
    }

    fn documents(&mut self) -> TransactionDocuments<'_, 'a> {
        TransactionDocuments::new(&mut self.writes, &self.reads)
    }

    fn sql(&mut self) -> TransactionSql<'_, 'a> {
        let decision_time = self.decision_time();
        TransactionSql::new(&mut self.writes, &self.reads, decision_time, self.plans.as_deref())
    }

    fn decision_time(&self) -> Timestamp {
        self.writes.tx_key().system_time
    }

    async fn apply(&mut self, operation: &TxOp) -> Result<()> {
        let span = match operation {
            // The statement's text holds row values, which must not leave in a span.
            TxOp::Sql { .. } => self.reads.context.transaction_span(self.reads.trace_parent, "rtdb.transaction.sql", &[]),
            TxOp::PatchDocs { table, .. } | TxOp::WriteArrowDocs { table, write: ArrowDocumentWrite::Patch, .. } => self.reads.context.transaction_span(self.reads.trace_parent, "rtdb.transaction.patch-docs", &[("db", rtdb_observe::TraceValue::Text(&self.reads.context.database)), ("schema", rtdb_observe::TraceValue::Text(&table.schema)), ("table", rtdb_observe::TraceValue::Text(&table.table))]),
            _ => None,
        };
        let parent = self.reads.trace_parent;
        self.reads.trace_parent = resolver_w29_step::nearest_span(span.as_ref().map(|span| span.context()), parent);
        let result = rtdb_budget::future::boxed_with(&mut *self, |this| this.apply_inner(operation)).await;
        self.reads.trace_parent = parent;
        result
    }

    async fn apply_inner(&mut self, operation: &TxOp) -> Result<()> {
        self.reads.context.check_cancelled()?;
        use TxOp::*;
        match operation {
            Sql { sql, args, binding } => self.apply_sql(sql, args.as_ref(), binding.as_ref()).await,
            DeleteDocs { table, ids, valid_from, valid_to } => self.delete_documents(table, ids.ids(), *valid_from, *valid_to),
            EraseDocs { table, ids } => self.erase_documents(table, ids.ids()),
            InsertDocs { table, documents, .. } | PutDocs { table, documents, .. } | PatchDocs { table, documents, .. } => self.write_documents(operation, table, documents).await,
            PutArrowDocs { table, documents } | WriteArrowDocs { table, documents, .. } => self.write_arrow(operation, table, documents).await,
        }
    }

    async fn write_documents(&mut self, operation: &TxOp, table: &TableRef, documents: &rtdb_columnar::documents::Documents) -> Result<()> {
        let (write, from, to) = row_document_options(operation);
        validate_document_operation(table, documents.columns(), write)?;
        match write {
            ArrowDocumentWrite::Insert => self.documents().put_documents(table, documents, from, to, DocumentWrite::Insert).await,
            ArrowDocumentWrite::Put => self.documents().put_documents(table, documents, from, to, DocumentWrite::Put).await,
            ArrowDocumentWrite::Patch => self.sql().patch_documents(table, documents, from, to).await,
        }
    }

    async fn apply_sql(&mut self, sql: &str, arguments: Option<&rtdb_tx_contract::values::SqlArguments>, binding: Option<&Arc<rtdb_tx_contract::values::SqlBinding>>) -> Result<()> {
        // A statement without a binding is refused as it stands: only the failure of a run names its text.
        let bound = transaction_sql::BoundSql::of(sql, binding)?;
        let ran = match arguments {
            Some(arguments) => self.sql().execute_sql_arguments(bound, arguments).await,
            None => self.sql().execute_unparameterized(bound).await,
        };
        ran.map_err(|error| error.with_context("sql", sql.into()))
    }

    async fn write_arrow(&mut self, operation: &TxOp, table: &TableRef, documents: &rtdb_columnar::documents::ArrowDocuments) -> Result<()> {
        let (from, to) = document_bounds(operation);
        let write = if let TxOp::WriteArrowDocs { write, .. } = operation { *write } else { ArrowDocumentWrite::Put };
        validate_document_operation(table, documents.columns(), write)?;
        match write {
            ArrowDocumentWrite::Put => self.documents().put_arrow_documents(table, documents, from, to, false).await,
            ArrowDocumentWrite::Insert => self.documents().put_arrow_documents(table, documents, from, to, true).await,
            ArrowDocumentWrite::Patch => {
                let documents = transaction_sql::named_documents(documents, &self.reads.context.memory)?;
                self.sql().patch_documents(table, &documents, from, to).await
            }
        }
    }

    fn delete_documents(&mut self, table: &TableRef, ids: &[EntityId], from: Option<Timestamp>, to: Option<Timestamp>) -> Result<()> {
        check_table(table)?;
        if ids.is_empty() { return Ok(()); }
        let (from, to) = resolver_w29_step::valid_bounds(from.map(|at| at.0), to.map(|at| at.0), self.decision_time().0);
        let interval = interval(Timestamp(from), Timestamp(to))?;
        for id in ids { self.writes.buffer.delete(table.clone(), id, interval)?; }
        Ok(())
    }

    fn erase_documents(&mut self, table: &TableRef, ids: &[EntityId]) -> Result<()> {
        check_table(table)?;
        for id in ids { self.writes.buffer.erase(table.clone(), id)?; }
        Ok(())
    }
}

fn row_document_options(operation: &TxOp) -> (ArrowDocumentWrite, Option<Timestamp>, Option<Timestamp>) {
    let (from, to) = document_bounds(operation);
    let write = resolver_w29_step::row_verb(
        matches!(operation, TxOp::InsertDocs { .. }), matches!(operation, TxOp::PatchDocs { .. }),
        ArrowDocumentWrite::Insert, ArrowDocumentWrite::Patch, ArrowDocumentWrite::Put,
    );
    (write, from, to)
}

fn document_bounds(operation: &TxOp) -> (Option<Timestamp>, Option<Timestamp>) {
    use TxOp::*;
    match operation {
        InsertDocs { valid_from, valid_to, .. } | PutDocs { valid_from, valid_to, .. }
        | PatchDocs { valid_from, valid_to, .. } | WriteArrowDocs { valid_from, valid_to, .. }
        | DeleteDocs { valid_from, valid_to, .. } => (*valid_from, *valid_to),
        PutArrowDocs { .. } | EraseDocs { .. } | Sql { .. } => (None, None),
    }
}

fn check_writer_table(table: &TableRef) -> Result<()> {
    if TableRef::retired_owned_schema(&table.schema) {
        check_table(table)?;
    }
    Ok(())
}

fn table_ref_context(table: &TableRef) -> serde_json::Value {
    serde_json::json!({ "schema-name": table.schema, "table-name": table.table })
}

fn check_table(table: &TableRef) -> Result<()> {
    if !untyped_may_write(table) {
        return Err(Anomaly::from_code(crate::errors::FORBIDDEN_TABLE, format!("Cannot write to table: {}/{}", table.schema, table.table))
            .with_context("table", table_ref_context(table)));
    }
    Ok(())
}

fn interval(from: Timestamp, to: Timestamp) -> Result<Interval> {
    if resolver_w29_step::holds_no_instant(from.0, to.0) {
        return Err(Anomaly::from_code(crate::errors::INVALID_VALID_TIMES, "Invalid valid times")
            .with_context("valid-from", serde_json::Value::String(rtdb_storage_encoding::instant_text::Instant::from(from).to_iso_string()?))
            .with_context("valid-to", serde_json::Value::String(rtdb_storage_encoding::instant_text::Instant::from(to).to_iso_string()?)));
    }
    Interval::new(from, to)
}

fn time_value(time: Timestamp) -> Value { Value::instant(time.0, TimeUnit::Microsecond, "UTC") }

/// A batch's transaction id is the log position reserved for it.
pub(super) fn next_provisional_id(predecessor: Option<TransactionKey>) -> Result<i64> {
    resolver_w29_step::next_position(predecessor.map(|key| key.tx_id.0)).ok_or_else(overflow)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use rtdb_storage_encoding::{id::Iid, position::TxId};
    use rtdb_storage_encoding::ordered::StructFields;
    use rtdb_fold_persisted::read::over_bare_snapshot;
    use super::*;

    #[tokio::test]
    async fn mutation_syntax_is_charged_until_the_plan_takes_ownership() {
        let memory = MemoryBudget::new(1 << 24);
        let resolve = ResolveContext {
            database: "xtdb".into(), storage: Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())),
            memory: Arc::clone(&memory), query_options: QueryOptions { batch_rows: 1, ..Default::default() },
            embedded: &rtdb_xtql::Xtql,
            side_indexes: Default::default(),
            cancellation: CancellationToken::new(), default_tz: "UTC".into(),
            execution_observer: None, tracer: None,
        };
        let state = rtdb_fold_persisted::PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap();
        let options = SubmitOptions::default();
        let mut tx = OpenTransaction::new(over_bare_snapshot(state.value().snapshot()), TransactionKey { tx_id: TxId(0), system_time: Timestamp(100) }, &options, &resolve).unwrap();
        let baseline = memory.used_bytes();

        let malformed = "DELETE FROM docs WHERE @";
        let lexical_error = rtdb_sql::parse_in(malformed, &rtdb_xtql::Xtql, &memory).unwrap_err().with_context("sql", malformed.into());
        assert_eq!(lexical_error.code.name, "rtdb.sql/sql-error");
        {
            let held = memory.reserve(memory.limit_bytes() - baseline).unwrap();
            let error = tx.sql().execute_sql(malformed, None).await.unwrap_err();
            assert_eq!(error.code.name, "rtdb/memory-budget-exceeded");
            assert_eq!(error.context["sql"], malformed);
            assert_eq!(memory.used_bytes(), baseline + held.bytes());
        }
        let error = tx.sql().execute_sql(malformed, None).await.unwrap_err();
        assert_eq!(error, lexical_error);
        assert_eq!(memory.used_bytes(), baseline);

        let source = format!("ASSERT TRUE /*{}*/", "x".repeat(4096));
        let probe = MemoryBudget::new(1 << 20);
        let context = resolve.query_context(tx.reads.read(&tx.writes).unwrap(), tx.writes.tx_key().system_time, "UTC", None).await.unwrap();
        let bound = rtdb_sql::prepare_in(&source, &rtdb_xtql::Xtql, &context.catalog, &Default::default(), &probe).unwrap().statement;
        let crate::lower::dml::Lowered::Assert { input, .. } = crate::lower::dml::statement(bound).unwrap() else { panic!("expected ASSERT relation"); };
        assert_eq!(probe.used_bytes(), 0);
        let query = PreparedQuery::new_in(input, &probe).unwrap();
        let plan_bytes = probe.used_bytes();
        assert!(plan_bytes > 0);
        drop((query, context));
        assert_eq!(probe.used_bytes(), 0);
        assert_eq!(memory.used_bytes(), baseline);

        let short = memory.reserve(memory.limit_bytes() - baseline - plan_bytes + 1).unwrap();
        let error = tx.sql().execute_sql(&source, None).await.unwrap_err();
        assert_eq!(error.code.name, "rtdb/memory-budget-exceeded");
        assert_eq!(error.context["sql"], source.as_str());
        assert_eq!(memory.used_bytes(), baseline + short.bytes());
        drop(short);

        tx.sql().execute_sql(&source, None).await.unwrap();
        assert_eq!(memory.used_bytes(), baseline);
        let missing = tx.sql().execute_sql("INSERT INTO docs (_id) VALUES (?)", None).await.unwrap_err();
        assert_eq!(missing.code.name, "rtdb.resolve/missing-sql-args");
        assert_eq!(memory.used_bytes(), baseline);
        drop(tx);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn reserved_tables_in_resolution_retain_the_table_reference() {
        let table = TableRef::new("information_schema", "columns");
        let error = check_table(&table).unwrap_err();
        assert_eq!(error.code.name, "rtdb.tx/forbidden-table");
        assert_eq!(error.message.as_deref(), Some("Cannot write to table: information_schema/columns"));
        assert_eq!(error.context["table"], table_ref_context(&table));
        assert!(check_table(&TableRef::new("rtdb", "receipts")).is_err(), "no statement removes or forges a receipt");
        assert!(check_table(&TableRef::new("app", "docs$changes")).is_err(), "only a typed submission writes a typed table");
        assert!(check_table(&TableRef::new("public", "columns")).is_ok());
    }

    #[test]
    fn error_transaction_keys_preserve_iso_instant_text() {
        for (micros, text) in [(0, "1970-01-01T00:00:00Z"), (-1, "1969-12-31T23:59:59.999999Z"), (1000, "1970-01-01T00:00:00.001Z"), (946_684_800_000_000, "2000-01-01T00:00:00Z")] {
            assert_eq!(rtdb_storage_encoding::instant_text::Instant::from(Timestamp(micros)).to_iso_string().unwrap(), text);
        }
    }

    #[test]
    fn invalid_valid_time_errors_roundtrip_with_instant_bounds() {
        let error = interval(Timestamp(0), Timestamp(-1)).unwrap_err();
        assert_eq!(error.code.name, "rtdb.query-operators/invalid-valid-times");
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
            let batch = page.as_record_batch();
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
            database: "xtdb".into(),
            storage: Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(),
            embedded: &rtdb_xtql::Xtql,
            side_indexes: Default::default(), cancellation: CancellationToken::new(),
            default_tz: "UTC".into(),
            execution_observer: None, tracer: None,
        };
        let base = rtdb_fold_persisted::PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys())?;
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

    #[tokio::test]
    async fn a_patch_keeps_what_its_records_do_not_name_and_takes_the_records_of_one_row_in_order() -> Result<()> {
        let memory = MemoryBudget::new(1 << 26);
        let context = ResolveContext {
            database: "xtdb".into(),
            storage: Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(),
            embedded: &rtdb_xtql::Xtql,
            side_indexes: Default::default(), cancellation: CancellationToken::new(),
            default_tz: "UTC".into(),
            execution_observer: None, tracer: None,
        };
        let base = rtdb_fold_persisted::PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys())?;
        let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) };
        let options = SubmitOptions::default();
        let mut tx = OpenTransaction::new(over_bare_snapshot(base.snapshot()), key, &options, &context)?;
        tx.sql().execute_sql("INSERT INTO docs RECORDS {_id: 1, a: 1, b: 1, c: 1}, {_id: 2, a: 2, b: 2, c: 2}", None).await?;
        tx.sql().execute_sql("PATCH INTO docs RECORDS {_id: 1, a: 10}, {_id: 2, b: 20}, {_id: 1, a: 11, c: 30}, {_id: 2, a: NULL}", None).await?;
        assert_eq!(query_rows(&tx, "SELECT a, b, c FROM docs ORDER BY _id").await?, [
            vec![Value::I64(11), Value::I64(1), Value::I64(30)],
            vec![Value::Null, Value::I64(20), Value::I64(2)],
        ]);
        Ok(())
    }

    #[tokio::test]
    async fn a_patch_argument_names_the_fields_of_its_own_record() -> Result<()> {
        let memory = MemoryBudget::new(1 << 26);
        let context = ResolveContext {
            database: "xtdb".into(),
            storage: Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(),
            embedded: &rtdb_xtql::Xtql,
            side_indexes: Default::default(), cancellation: CancellationToken::new(),
            default_tz: "UTC".into(),
            execution_observer: None, tracer: None,
        };
        let base = rtdb_fold_persisted::PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys())?;
        let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) };
        let options = SubmitOptions::default();
        let mut tx = OpenTransaction::new(over_bare_snapshot(base.snapshot()), key, &options, &context)?;
        let record = |fields: &[(&str, Value)]| vec![Value::Struct(fields.iter().map(|(name, value)| ((*name).to_owned(), value.clone())).collect())];
        let arrow = |rows: &[[Option<i64>; 3]]| {
            use arrow_array::{ArrayRef, Int64Array, RecordBatch, StructArray};
            use arrow_schema::{DataType, Field, Fields, Schema};
            let named = (0..3).filter(|column| rows.iter().any(|row| row[*column].is_some())).collect::<Vec<_>>();
            let fields: Fields = named.iter().map(|column| Field::new(["_id", "a", "b"][*column], DataType::Int64, true)).collect();
            let columns = named.iter().map(|column| Arc::new(Int64Array::from_iter(rows.iter().map(|row| row[*column]))) as ArrayRef).collect();
            let documents = StructArray::new(fields.clone(), columns, None);
            let schema = Arc::new(Schema::new(vec![Field::new("record", DataType::Struct(fields), false)]));
            let batch = RecordBatch::try_new(schema, vec![Arc::new(documents)]).unwrap();
            rtdb_tx_contract::values::SqlArguments::from_arrow(rtdb_columnar::FundedBatch::admit_raw(batch, &memory).unwrap(), &memory)
        };
        let patch = "PATCH INTO docs RECORDS ?";
        let stored = "SELECT a, b FROM docs ORDER BY _id";
        tx.sql().execute_sql("INSERT INTO docs RECORDS {_id: 1, a: 1, b: 1}, {_id: 2, a: 2, b: 2}", None).await?;

        let rows = rtdb_tx_contract::values::SqlArguments::from_rows(vec![
            record(&[("_id", Value::I64(1)), ("a", Value::I64(10))]),
            record(&[("_id", Value::I64(2)), ("b", Value::Null)]),
        ], &memory)?;
        tx.sql().execute_public_rows(patch, &rows).await?;
        assert_eq!(query_rows(&tx, stored).await?, [vec![Value::I64(10), Value::I64(1)], vec![Value::I64(2), Value::Null]]);

        let mut executions = arrow(&[[Some(1), Some(11), None]])?;
        executions.append(arrow(&[[Some(2), None, Some(22)]])?)?;
        tx.sql().execute_public_rows(patch, &executions).await?;
        assert_eq!(query_rows(&tx, stored).await?, [vec![Value::I64(11), Value::I64(1)], vec![Value::I64(2), Value::I64(22)]]);

        let mixed = arrow(&[[Some(1), Some(12), None], [Some(2), None, Some(23)]])?;
        let error = tx.sql().execute_public_rows(patch, &mixed).await.unwrap_err();
        assert_eq!(error.code.name, "rtdb.tx/patch-null");
        assert_eq!(query_rows(&tx, stored).await?, [vec![Value::I64(11), Value::I64(1)], vec![Value::I64(2), Value::I64(22)]]);
        Ok(())
    }

    #[tokio::test]
    async fn a_patch_page_can_state_what_its_nulls_mean() -> Result<()> {
        let memory = MemoryBudget::new(1 << 26);
        let context = ResolveContext {
            database: "xtdb".into(),
            storage: Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(),
            embedded: &rtdb_xtql::Xtql,
            side_indexes: Default::default(), cancellation: CancellationToken::new(),
            default_tz: "UTC".into(),
            execution_observer: None, tracer: None,
        };
        let base = rtdb_fold_persisted::PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys())?;
        let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) };
        let options = SubmitOptions::default();
        let mut tx = OpenTransaction::new(over_bare_snapshot(base.snapshot()), key, &options, &context)?;
        let page = |nulls: &str, rows: &[(i64, Option<i64>)]| {
            use arrow_array::{ArrayRef, Int64Array, RecordBatch, StructArray};
            use arrow_schema::{DataType, Field, Fields, Schema};
            let fields: Fields = ["_id", "a"].into_iter().map(|name| Field::new(name, DataType::Int64, true)).collect();
            let columns: Vec<ArrayRef> = vec![
                Arc::new(Int64Array::from_iter(rows.iter().map(|row| Some(row.0)))), Arc::new(Int64Array::from_iter(rows.iter().map(|row| row.1))),
            ];
            let schema = Schema::new(vec![Field::new("record", DataType::Struct(fields.clone()), false)])
                .with_metadata([("rtdb.record_nulls", nulls)]);
            let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(StructArray::new(fields, columns, None))]).unwrap();
            rtdb_tx_contract::values::SqlArguments::from_arrow(rtdb_columnar::FundedBatch::admit_raw(batch, &memory).unwrap(), &memory)
        };
        let patch = "PATCH INTO docs RECORDS ?";
        let stored = "SELECT a FROM docs ORDER BY _id";
        tx.sql().execute_sql("INSERT INTO docs RECORDS {_id: 1, a: 1}, {_id: 2, a: 2}", None).await?;
        tx.sql().execute_public_rows(patch, &page("absent", &[(1, None)])?).await?;
        tx.sql().execute_public_rows(patch, &page("absent", &[(1, None), (2, Some(20))])?).await?;
        assert_eq!(query_rows(&tx, stored).await?, [vec![Value::I64(1)], vec![Value::I64(20)]]);
        tx.sql().execute_public_rows(patch, &page("stored", &[(1, Some(10)), (2, None)])?).await?;
        assert_eq!(query_rows(&tx, stored).await?, [vec![Value::I64(10)], vec![Value::Null]]);
        let error = tx.sql().execute_public_rows(patch, &page("omitted", &[(1, None)])?).await.unwrap_err();
        assert_eq!(error.code.name, "rtdb.tx/patch-null");
        Ok(())
    }

    #[tokio::test]
    async fn an_execution_is_planned_under_its_own_argument_types() -> Result<()> {
        let memory = MemoryBudget::new(1 << 26);
        let context = ResolveContext {
            database: "xtdb".into(),
            storage: Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(),
            embedded: &rtdb_xtql::Xtql,
            side_indexes: Default::default(), cancellation: CancellationToken::new(),
            default_tz: "UTC".into(),
            execution_observer: None, tracer: None,
        };
        let base = rtdb_fold_persisted::PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys())?;
        let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) };
        let options = SubmitOptions::default();
        let mut tx = OpenTransaction::new(over_bare_snapshot(base.snapshot()), key, &options, &context)?;
        let row = |id: i64, day: Value| rtdb_tx_contract::values::SqlArguments::from_rows(vec![vec![Value::I64(id), day]], &memory);
        let mut executions = row(1, Value::DateDay(18_262))?;
        executions.append(row(2, Value::Utf8("2020-01-01".into()))?)?;
        tx.sql().execute_public_rows("INSERT INTO docs RECORDS {_id: ?, same: ? = '2020-01-01'}", &executions).await?;
        assert_eq!(query_rows(&tx, "SELECT same FROM docs ORDER BY _id").await?, [vec![Value::Bool(true)], vec![Value::Bool(true)]]);
        Ok(())
    }

    #[tokio::test]
    async fn an_insert_that_names_one_id_twice_keeps_the_last_row_and_returns_both() -> Result<()> {
        let memory = MemoryBudget::new(1 << 26);
        let context = ResolveContext {
            database: "xtdb".into(),
            storage: Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(),
            embedded: &rtdb_xtql::Xtql,
            side_indexes: Default::default(), cancellation: CancellationToken::new(),
            default_tz: "UTC".into(),
            execution_observer: None, tracer: None,
        };
        let base = rtdb_fold_persisted::PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys())?;
        let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) };
        let options = SubmitOptions::default();
        let mut tx = OpenTransaction::new(over_bare_snapshot(base.snapshot()), key, &options, &context)?;
        let returned = tx.sql().execute_returning(transaction_sql::BoundSql { text: "INSERT INTO docs (_id, v) VALUES (1, 1), (1, 2) RETURNING v", binding: &rtdb_tx_contract::values::SqlBinding::in_public() }, None).await?;
        assert_eq!(returned.batches().iter().map(|batch| batch.as_record_batch().num_rows()).sum::<usize>(), 2);
        assert_eq!(query_rows(&tx, "SELECT v FROM docs").await?, [vec![Value::I64(2)]]);
        Ok(())
    }

    #[tokio::test]
    async fn an_update_keeps_the_sign_of_a_stored_zero_and_a_patch_does_not() -> Result<()> {
        let memory = MemoryBudget::new(1 << 26);
        let context = ResolveContext {
            database: "xtdb".into(),
            storage: Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(),
            embedded: &rtdb_xtql::Xtql,
            side_indexes: Default::default(), cancellation: CancellationToken::new(),
            default_tz: "UTC".into(),
            execution_observer: None, tracer: None,
        };
        let base = rtdb_fold_persisted::PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys())?;
        let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) };
        let options = SubmitOptions::default();
        let mut tx = OpenTransaction::new(over_bare_snapshot(base.snapshot()), key, &options, &context)?;
        let bits = |rows: Vec<Vec<Value>>| rows.into_iter().flatten().map(|value| match value {
            Value::F64(value) => value.to_bits(),
            other => panic!("a double: {other:?}"),
        }).collect::<Vec<_>>();
        let negative = rtdb_tx_contract::values::SqlArguments::from_rows(vec![vec![Value::F64(-0.0)]], &memory)?;
        let zero = rtdb_tx_contract::values::SqlArguments::from_rows(vec![vec![Value::F64(0.0)]], &memory)?;
        tx.sql().execute_public_rows("INSERT INTO docs (_id, x) VALUES (1, ?)", &zero).await?;
        tx.sql().execute_public_rows("UPDATE docs SET x = ? WHERE _id = 1", &negative).await?;
        assert_eq!(bits(query_rows(&tx, "SELECT x FROM docs").await?), [0.0f64.to_bits()]);
        tx.sql().execute_public_rows("PATCH INTO docs RECORDS {_id: 1, x: ?}", &negative).await?;
        assert_eq!(bits(query_rows(&tx, "SELECT x FROM docs").await?), [(-0.0f64).to_bits()]);
        Ok(())
    }

    #[tokio::test]
    async fn an_update_reads_the_row_as_it_was_before_the_statement() -> Result<()> {
        let memory = MemoryBudget::new(1 << 26);
        let context = ResolveContext {
            database: "xtdb".into(),
            storage: Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(),
            embedded: &rtdb_xtql::Xtql,
            side_indexes: Default::default(), cancellation: CancellationToken::new(),
            default_tz: "UTC".into(),
            execution_observer: None, tracer: None,
        };
        let base = rtdb_fold_persisted::PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys())?;
        let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) };
        let options = SubmitOptions::default();
        let mut tx = OpenTransaction::new(over_bare_snapshot(base.snapshot()), key, &options, &context)?;
        tx.sql().execute_sql("INSERT INTO docs (_id, a, b) VALUES (1, 1, 10), (2, 2, 20)", None).await?;
        tx.sql().execute_sql("UPDATE docs SET a = a + 1, b = a WHERE a = 1", None).await?;
        assert_eq!(query_rows(&tx, "SELECT a, b FROM docs ORDER BY _id").await?, [
            vec![Value::I64(2), Value::I64(1)], vec![Value::I64(2), Value::I64(20)],
        ]);
        Ok(())
    }

    #[tokio::test]
    async fn a_patch_bounds_the_sets_of_fields_that_its_records_name() -> Result<()> {
        let memory = MemoryBudget::new(1 << 26);
        let context = ResolveContext {
            database: "xtdb".into(),
            storage: Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(),
            embedded: &rtdb_xtql::Xtql,
            side_indexes: Default::default(), cancellation: CancellationToken::new(),
            default_tz: "UTC".into(),
            execution_observer: None, tracer: None,
        };
        let base = rtdb_fold_persisted::PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys())?;
        let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) };
        let options = SubmitOptions::default();
        let mut tx = OpenTransaction::new(over_bare_snapshot(base.snapshot()), key, &options, &context)?;
        let table = TableRef::new("public", "docs");
        let documents = |same_row: bool| rtdb_columnar::documents::Documents::new((0..257).map(|at| StructFields::from([
            ("_id".to_owned(), Value::I64(if same_row { 1 } else { at })), (format!("f{at}"), Value::I64(at)),
        ])).collect(), &memory);
        let error = tx.sql().patch_documents(&table, &documents(false)?, None, None).await.unwrap_err();
        assert_eq!(error.code.name, "rtdb.tx/patch-field-sets");
        tx.sql().patch_documents(&table, &documents(true)?, None, None).await?;
        assert_eq!(query_rows(&tx, "SELECT f0, f256 FROM docs").await?, [vec![Value::I64(0), Value::I64(256)]]);
        Ok(())
    }
}
