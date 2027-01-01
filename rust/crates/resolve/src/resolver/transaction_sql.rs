use std::{borrow::Cow, collections::{BTreeMap, BTreeSet}, sync::Arc};

use arrow_array::{Array, RecordBatch, StructArray, cast::AsArray};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_query::{PreparedQuery, QueryContext, QueryCursor};
use rtdb_columnar::{ColumnReader, EntityIdRef, FundedBatch, documents::{ArrowDocuments, DocumentBuilder, Documents}};
use rtdb_tx_contract::{values::{SqlArguments, SqlBinding, BoundArgumentRow}, returned_rows::ReturnedRows};
use rtdb_storage_encoding::id::Iid;
use {rtdb_value::{error::{Anomaly, Result}, time::Interval, timestamp::Timestamp}, rtdb_storage_encoding::{id::TableRef, logical::LogicalType, ordered::StructFields, value::Value}};

use crate::lower::dml::{self, Lowered, RowKind, RowWrite};
use rtdb_plan::{Ddl, RecordFields};

use super::{
    check_table, interval,
    mutation_encoding::{self, Tombstone, mutation_column}, mutation_plans::MutationPlans,
    overflow, patch_groups::grouped, time_value, transaction_reads::TransactionReads,
    transaction_writes::TransactionWrites,
};

fn assert_failed(message: String) -> Anomaly {
    Anomaly::from_code(crate::errors::ASSERT_FAILED, message)
}

mod sql_argument_table;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod transaction_sql_step;
#[path = "transaction_sql_w43_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod transaction_sql_w43_step;
use transaction_sql_step::{ArgumentCount, CellState, NamedIndex, RecordNulls};

/// A statement and what its session bound it by.
#[derive(Clone, Copy)]
pub(super) struct BoundSql<'s> {
    pub(super) text: &'s str,
    pub(super) binding: &'s SqlBinding,
}

impl<'s> BoundSql<'s> {
    pub(super) fn of(text: &'s str, binding: Option<&'s Arc<SqlBinding>>) -> Result<Self> {
        let binding = binding.ok_or_else(|| Anomaly::from_code(crate::errors::UNBOUND_SQL, "A SQL statement has no session's binding"))?;
        Ok(Self { text, binding })
    }
}

/// What one kind of index says of its own statements.
struct IndexKind {
    kind: &'static str,
    foreign_table: &'static str,
    unknown: &'static str,
    /// Whether a statement without IF NOT EXISTS is refused here for an index of its name.
    refuses_existing: bool,
}

const SEARCH_INDEX: IndexKind = IndexKind {
    kind: "search",
    foreign_table: "A search index cannot cover another database's table",
    unknown: "No search side-index spec codec is registered",
    refuses_existing: false,
};
const ORDERED_INDEX: IndexKind = IndexKind {
    kind: "ordered-index",
    foreign_table: "An ordered index must cover a table in this database",
    unknown: "No ordered-index spec codec is registered",
    refuses_existing: true,
};
const VECTOR_INDEX: IndexKind = IndexKind {
    kind: "vector",
    foreign_table: "A vector index must cover a table in this database",
    unknown: "No vector side-index spec codec is registered",
    refuses_existing: true,
};

/// An index that a statement declares.
struct NewIndex {
    of: &'static IndexKind,
    table: rtdb_plan::QualifiedTable,
    name: String,
    columns: Vec<String>,
    partition: Vec<String>,
    options: BTreeMap<String, Value>,
    if_not_exists: bool,
}

impl NewIndex {
    fn new(
        of: &'static IndexKind, table: rtdb_plan::QualifiedTable, name: String, columns: Vec<String>, options: BTreeMap<String, Value>,
    ) -> Self {
        Self { of, table, name, columns, partition: Vec::new(), options, if_not_exists: false }
    }
}

fn search_options(analyzer: &str, history: bool) -> BTreeMap<String, Value> {
    BTreeMap::from([("analyzer".into(), Value::Utf8(analyzer.into())), ("history".into(), Value::Bool(history))])
}

fn vector_options(dimensions: i64, method: &str, recall: f64) -> BTreeMap<String, Value> {
    BTreeMap::from([
        ("dimensions".into(), Value::I64(dimensions)),
        ("method".into(), Value::Utf8(method.to_ascii_lowercase())),
        ("recall".into(), Value::F64(recall)),
    ])
}

pub(super) struct TransactionSql<'t, 'a> {
    writes: &'t mut TransactionWrites<'a>,
    reads: &'t TransactionReads<'a>,
    decision_time: Timestamp,
    plans: Option<&'t MutationPlans>,
}

impl<'t, 'a> TransactionSql<'t, 'a> {
    pub(super) fn new(
        writes: &'t mut TransactionWrites<'a>, reads: &'t TransactionReads<'a>,
        decision_time: Timestamp, plans: Option<&'t MutationPlans>,
    ) -> Self {
        Self { writes, reads, decision_time, plans }
    }

    #[cfg(test)]
    pub(super) async fn execute_sql(&mut self, sql: &str, arguments: Option<&[Value]>) -> Result<()> {
        let binding = SqlBinding::in_public();
        self.execute_sql_typed(BoundSql { text: sql, binding: &binding }, arguments.map(|values| BoundArgumentRow::Values { values, types: None }), &mut StatementRun::default(), None).await
    }

    #[cfg(test)]
    pub(super) async fn execute_public_rows(&mut self, sql: &str, arguments: &SqlArguments) -> Result<()> {
        self.execute_sql_arguments(BoundSql { text: sql, binding: &SqlBinding::in_public() }, arguments).await
    }

    pub(super) async fn execute_unparameterized(&mut self, sql: BoundSql<'_>) -> Result<()> {
        self.execute_sql_typed(sql, None, &mut StatementRun::default(), None).await
    }

    pub(super) async fn execute_returning(&mut self, sql: BoundSql<'_>, arguments: Option<&SqlArguments>) -> Result<ReturnedRows> {
        let mut returned = ReturnedRows::new(&self.reads.context.memory);
        let mut run = StatementRun::default();
        match arguments {
            None => self.execute_sql_typed(sql, None, &mut run, Some(&mut returned)).await?,
            Some(arguments) => {
                for indexed in arguments.indexed_bound_rows() {
                    let (index, row) = indexed?;
                    self.execute_sql_typed(sql, Some(row), &mut run, Some(&mut returned)).await
                        .map_err(|error| error.with_context("arg-idx", index.into()))?;
                }
            }
        }
        Ok(returned)
    }

    /// `run` carries what one operation's names reached, and its lowered statement, from each argument row to the next. A row
    /// reuses the statement while the transaction's catalog answers the planning's lookups the same.
    async fn execute_sql_typed(&mut self, sql: BoundSql<'_>, arguments: Option<BoundArgumentRow<'_>>, run: &mut StatementRun, returned: Option<&mut ReturnedRows>) -> Result<()> {
        // A statement runs once for each argument row, and a session cancels one only where it yields.
        rtdb_effects::consume_budget().await;
        let (lowered, query, context) = self.plan_sql_statement(sql, arguments, run).await?;
        self.execute_lowered(lowered, query, context, arguments, None, returned).await.map_err(|error| error.with_context("sql", sql.text.into()))
    }

    async fn plan_sql_statement(&self, sql: BoundSql<'_>, arguments: Option<BoundArgumentRow<'_>>, run: &mut StatementRun)
        -> Result<(Lowered, Option<PreparedQuery>, Arc<QueryContext>)> {
        self.reads.context.check_cancelled()?;
        let StatementRun { names, planned } = run;
        // A statement whose plan reads and names no table can't see the transaction's own writes, so it skips extending the snapshot with them.
        let own = transaction_sql_step::extends_snapshot(planned.as_ref().map(|planned| (planned.reads, planned.lookups.names_tables())))
            .then_some(&*self.writes);
        let BoundSql { text: sql, binding } = sql;
        let asker = rtdb_query::Asker::new(self.reads.options.user.as_deref(), &binding.search_path);
        let context = self.reads.context_with(own, self.decision_time, &binding.timezone, asker, Arc::clone(&self.reads.context.side_indexes)).await?;
        // The names are looked up before the first row is applied, and hold for the rows that follow.
        if !names.applied() && !rtdb_plan::reaches_the_same(&binding.tables, &context.catalog)? {
            return Err(Anomaly::from_code(crate::errors::NAMES_MOVED,
                "A name of this write reaches another table than when the write was prepared: prepare it again").with_context("sql", sql.into()));
        }
        let options = rtdb_sql::PrepareOptions {
            search_path: binding.search_path.clone(), parameter_types: parameter_types(arguments), default_timezone: binding.timezone.clone(),
            generate_series_end_exclusive: context.options.generate_series_end_exclusive,
        };
        let (lowered, query) = self.lowered(sql, options, planned, &names.over(&context.catalog), &context.memory)
            .map_err(|error| error.with_context("sql", sql.into()))?;
        names.apply();
        Ok((lowered, query, context))
    }

    /// The lowered statement of `sql`: the one planned before while `catalog` answers its lookups the same, else a new one.
    fn lowered(
        &self, sql: &str, options: rtdb_sql::PrepareOptions, planned: &mut Option<PlannedStatement>, catalog: &dyn rtdb_plan::Catalog,
        memory: &Arc<MemoryBudget>,
    ) -> Result<(Lowered, Option<PreparedQuery>)> {
        if planned.is_none() { *planned = self.plans.and_then(|plans| plans.get(sql)); }
        if let Some(hit) = replay_plan(planned.as_ref(), &options, catalog)? { return Ok(hit); }
        let recording = rtdb_plan::RecordingCatalog::new(catalog);
        // Planning into its own scope shows whether the plan retains any memory, which would keep it to this transaction.
        let planning = memory.scope();
        let lowered = rtdb_sql::prepare_in(sql, self.reads.context.embedded, &recording, &options, &planning)
            .and_then(|prepared| dml::statement(prepared.statement))?;
        let retained_bytes = planning.used_bytes();
        *planned = recording.finish().map(|lookups| PlannedStatement { options, lookups, reads: reads_tables(&lowered), lowered: lowered.clone(), query: None });
        if let (Some(plans), Some(planned)) = (&self.plans, planned.as_ref()) { plans.remember(sql, planned, retained_bytes); }
        Ok((lowered, None))
    }

    /// `query` is the lowered statement's input already prepared, where its planning prepared one.
    async fn execute_lowered(
        &mut self, lowered: Lowered, query: Option<PreparedQuery>, context: Arc<QueryContext>,
        arguments: Option<BoundArgumentRow<'_>>, syntax: Option<Arc<MemoryReservation>>, returned: Option<&mut ReturnedRows>,
    ) -> Result<()> {
        match lowered {
            Lowered::Rows(rows) => self.write_rows(rows, query, context, arguments, syntax, returned).await,
            Lowered::Assert { input, message } => {
                let cursor = execute(input, context, arguments, syntax, self.reads.claim_reads.as_deref()).await?;
                assert_rows(cursor, message).await
            }
            Lowered::Catalog(ddl) => {
                if let Some(reads) = &self.reads.claim_reads { reads.record_database(); }
                self.declare(ddl)
            }
        }
    }

    fn write_position(&self, table: &rtdb_plan::QualifiedTable, input: &rtdb_plan::Relation, kind: &RowKind) -> Result<Option<usize>> {
        if table.database != self.reads.context.database { return Err(rtdb_plan::table_not_found("Mutation cannot write to another database")); }
        check_table(&table.table)?;
        Self::read_position(input, kind)
    }

    /// The column of a put's input that holds the place each row was read at.
    fn read_position(input: &rtdb_plan::Relation, kind: &RowKind) -> Result<Option<usize>> {
        match *kind {
            RowKind::Put { read_at } => read_at.map(|read_at| input.schema().fields().iter().position(|field| field.id == read_at)
                .ok_or_else(|| Anomaly::from_code(rtdb_columnar::errors::MUTATION_SCHEMA, "An update's put has no field its rows were read at"))).transpose(),
            _ => Ok(None),
        }
    }

    /// Runs a row statement's input and stages what each of its rows writes.
    async fn write_rows(
        &mut self, rows: RowWrite, query: Option<PreparedQuery>, context: Arc<QueryContext>,
        arguments: Option<BoundArgumentRow<'_>>, syntax: Option<Arc<MemoryReservation>>, returned: Option<&mut ReturnedRows>,
    ) -> Result<()> {
        let RowWrite { table, input, kind, returning } = rows;
        let read_at = self.write_position(&table, &input, &kind)?;
        let split = returning.map(|output| {
            let at = input.schema().len() - output.len();
            ((0..at).collect::<Vec<_>>(), (at..input.schema().len()).collect::<Vec<_>>())
        });
        let cursor = execute_prepared(input, query, context, arguments, syntax, self.reads.claim_reads.as_deref()).await?;
        // A put has no tombstone.
        let tombstone = match kind {
            RowKind::Patch { records } => return Box::pin(self.patch_sql_documents(&table.table, &records, arguments, cursor)).await,
            RowKind::Put { .. } => None,
            RowKind::Delete => Some(Tombstone::Delete),
            RowKind::Erase => Some(Tombstone::Erase),
        };
        self.stage_batches(&table, cursor, split, read_at, tombstone, returned).await
    }

    /// Stages each batch that `cursor` yields, and returns the columns after the ones that a mutation takes.
    async fn stage_batches(
        &mut self, table: &rtdb_plan::QualifiedTable, mut cursor: QueryCursor, split: Option<(Vec<usize>, Vec<usize>)>,
        read_at: Option<usize>, tombstone: Option<Tombstone>, mut returned: Option<&mut ReturnedRows>,
    ) -> Result<()> {
        while let Some(batch) = cursor.next_batch().await? {
            let projected = split.as_ref().map(|(columns, _)| batch.project(columns)).transpose()?;
            let mutation = transaction_sql_step::mutation_page(projected.as_ref(), &batch);
            self.stage_mutation(table, mutation, read_at, tombstone)?;
            let columns = split.as_ref().map(|(_, columns)| columns);
            if let Some((columns, sink)) = transaction_sql_step::return_page(batch.num_rows(), columns, returned.as_deref_mut()) {
                sink.push(batch.project(columns)?)?;
            }
        }
        Ok(())
    }

    /// Stages one batch as puts, or as tombstones of the kind given.
    fn stage_mutation(
        &mut self, table: &rtdb_plan::QualifiedTable, mutation: &FundedBatch, read_at: Option<usize>, tombstone: Option<Tombstone>,
    ) -> Result<()> {
        let memory = &self.reads.context.memory;
        match tombstone {
            None => {
                self.writes.room.take(rtdb_tx::transact::least_put_bytes(&table.table, mutation.as_record_batch()))?;
                let rows = self.writes.row_iids(&table.table);
                mutation_encoding::stage_put(&mut self.writes.buffer, &table.table, &rows, mutation, read_at, memory)?;
            }
            Some(tombstone) => {
                mutation_encoding::stage_tombstones(&mut self.writes.buffer, &table.table, mutation.as_record_batch(), tombstone, memory)?;
            }
        }
        Ok(())
    }

    /// Stages a catalog statement in the transaction, which its later statements read.
    fn declare(&mut self, ddl: Ddl) -> Result<()> {
        let drop_kind = index_drop_kind(&ddl);
        match ddl {
            Ddl::CreateTable { table, columns, primary_key, placement } => self.create_table(table.table, columns, primary_key, placement),
            Ddl::CreateSearchIndex { name, table, columns, analyzer, history, if_not_exists } => self.create_index(NewIndex { if_not_exists, ..NewIndex::new(&SEARCH_INDEX, table, name, columns, search_options(analyzer.name(), history)) }),
            Ddl::CreateOrderedIndex { name, table, columns, if_not_exists } => self.create_index(NewIndex { if_not_exists, ..NewIndex::new(&ORDERED_INDEX, table, name, columns, BTreeMap::new()) }),
            Ddl::CreateVectorIndex { name, table, column, partition, dimensions, method, recall, if_not_exists } => self.create_index(NewIndex { partition, if_not_exists, ..NewIndex::new(&VECTOR_INDEX, table, name, vec![column], vector_options(dimensions, &method, recall)) }),
            Ddl::DropSearchIndex { name } | Ddl::DropOrderedIndex { name } | Ddl::DropVectorIndex { name } => self.drop_index(drop_kind, name),
        }
    }

    fn create_table(
        &mut self, table: TableRef, columns: Vec<(String, LogicalType)>, primary_key: Vec<String>,
        placement: rtdb_storage_encoding::id::PlacementClass,
    ) -> Result<()> {
        for (name, _) in &columns { rtdb_storage_encoding::key_id::require_application_column(name)?; }
        self.writes.declare_table(table.clone(), columns.iter().map(|(name, _)| name.clone()))?;
        self.writes.buffer.create_sql_table(&table, &columns, primary_key, placement)
    }

    fn create_index(&mut self, index: NewIndex) -> Result<()> {
        if index.table.database != self.reads.context.database { return Err(rtdb_plan::table_not_found(index.of.foreign_table)); }
        check_table(&index.table.table)?;
        rtdb_schema_vocab::index_declaration::IndexDeclaration::validate_name(&index.name)?;
        if !self.index_is_new(&index)? { return Ok(()); }
        let declaration = self.index_declaration(index)?;
        self.writes.buffer.declare_index(declaration)
    }

    /// Whether `index` is to be declared, or stays as it is. The buffer judges a search index that already exists.
    fn index_is_new(&self, index: &NewIndex) -> Result<bool> {
        let exists = self.writes.buffer.index_declaration_by_name(&index.name).is_some();
        match transaction_sql_step::named_index(exists, index.if_not_exists) {
            NamedIndex::Keep => Ok(false),
            NamedIndex::Refuse if index.of.refuses_existing =>
                Err(Anomaly::from_code(crate::errors::INDEX_ALREADY_EXISTS, format!("Index {} already exists", index.name))),
            NamedIndex::Refuse | NamedIndex::Declare => Ok(true),
        }
    }

    fn index_declaration(&self, index: NewIndex) -> Result<rtdb_schema_vocab::index_declaration::IndexDeclaration> {
        let NewIndex { of, table, name, columns, partition, options, if_not_exists: _ } = index;
        let kind = rtdb_schema_vocab::index_declaration::KindId::literal(of.kind);
        let codec = self.reads.context.side_indexes.spec(&kind)
            .ok_or_else(|| Anomaly::from_code(crate::errors::UNKNOWN_KIND, of.unknown))?;
        let spec = codec.validate(&table.table, &name, &columns, &partition, &options)?;
        let generation = transaction_sql_step::index_generation(self.writes.tx_key().tx_id.0);
        Ok(rtdb_schema_vocab::index_declaration::IndexDeclaration {
            table: table.table, name, kind, columns, partition_columns: partition, generation, spec,
        })
    }

    fn drop_index(&mut self, of: &IndexKind, name: String) -> Result<()> {
        rtdb_schema_vocab::index_declaration::IndexDeclaration::validate_name(&name)?;
        let kind = rtdb_schema_vocab::index_declaration::KindId::literal(of.kind);
        let existing = self.writes.buffer.index_declaration_by_name(&name).filter(|decl| decl.kind == kind)
            .ok_or_else(|| Anomaly::from_code(crate::errors::INDEX_NOT_FOUND, format!("Index {name} does not exist")))?;
        self.writes.buffer.drop_index(existing.table, name)
    }

    /// Patches the documents a SQL PATCH's input yields over the valid time it evaluated, as a document patch does.
    async fn patch_sql_documents(
        &mut self, table: &TableRef, records: &[RecordFields], arguments: Option<BoundArgumentRow<'_>>, mut cursor: QueryCursor,
    ) -> Result<()> {
        let memory = &self.reads.context.memory;
        let mut rows = DocumentBuilder::new(memory)?;
        let mut valid = None;
        let mut records = records.iter();
        while let Some(page) = cursor.next_batch().await? {
            append_patch_page(page.as_record_batch(), memory, &mut rows, &mut records, arguments, &mut valid)?;
        }
        drop(cursor);
        let Some((from, to)) = valid else { return Ok(()); };
        let documents = rows.finish()?;
        let rounds = patch_rounds(&documents, self.writes.row_iids(table).locality_column(), memory)?;
        drop(documents);
        self.patch_in_rounds(table, &rounds, Some(from), Some(to)).await
    }

    pub(super) async fn patch_documents(&mut self, table: &TableRef, documents: &rtdb_columnar::documents::Documents, from: Option<Timestamp>, to: Option<Timestamp>) -> Result<()> {
        let rounds = patch_rounds(documents, self.writes.row_iids(table).locality_column(), &self.reads.context.memory)?;
        self.patch_in_rounds(table, &rounds, from, to).await
    }

    async fn patch_in_rounds(&mut self, table: &TableRef, rounds: &[ArrowDocuments], from: Option<Timestamp>, to: Option<Timestamp>) -> Result<()> {
        for round in rounds {
            rtdb_effects::consume_budget().await;
            self.reads.context.check_cancelled()?;
            self.patch_round(table, round, from, to).await?;
        }
        Ok(())
    }

    /// Patches one round of [`patch_rounds`] in one query.
    async fn patch_round(&mut self, table: &TableRef, documents: &ArrowDocuments, from: Option<Timestamp>, to: Option<Timestamp>) -> Result<()> {
        let (from, to) = transaction_sql_step::patch_bounds(from, to, self.writes.tx_key().system_time, Timestamp::MAX);
        let valid = interval(from, to)?;
        if documents.array().is_empty() { return Ok(()); }
        let memory = &self.reads.context.memory;
        let _iids = memory.reserve(transaction_sql_step::id_bytes(documents.array().len(), std::mem::size_of::<Iid>() + 64).ok_or_else(overflow)?)?;
        let reader = documents.id_reader()?;
        // A patch of a placed table names the locality value of each row it patches, which keys the row (SHARD-v1 §7).
        let rows = self.writes.row_iids(table);
        let iids = (0..documents.array().len())
            .map(|row| documents.with_entity_id(row, reader.as_ref(), memory,
                |id| super::transaction_writes::document_iid(&rows, id, |column| documents.value_at(row, column, memory)))?)
            .collect::<Result<Vec<_>>>()?;
        let batch = documents.patch_parameter(&iids, &self.reads.context.memory)?;
        let ty = rtdb_columnar::from_field(batch.as_record_batch().schema_ref().field(0))?;
        let input = patch_input(&ty)?;
        let iids = iids.into_iter().collect();
        self.execute_patch(table, input, valid, iids, Some(BoundArgumentRow::Arrow { batch: &batch, row: 0, types: &[ty] })).await
    }

    async fn execute_patch(&mut self, table: &TableRef, input: Arc<rtdb_plan::Relation>, valid: Interval, iids: BTreeSet<Iid>, arguments: Option<BoundArgumentRow<'_>>) -> Result<()> {
        use rtdb_plan::{Expr, QualifiedTable, TemporalFilter};
        let context = self.reads.context_with(Some(&*self.writes), self.writes.tx_key().system_time, &self.reads.options.default_tz, self.reads.asker_in_public(), Arc::clone(&self.reads.context.side_indexes)).await?;
        if let Some(reads) = &self.reads.claim_reads { reads.record_iids(table, &iids); }
        let temporal = TemporalFilter::FromTo {
            from: Box::new(Expr::Literal(time_value(valid.lower()))),
            to: Box::new(Expr::Literal(time_value(valid.upper()))),
        };
        let table = QualifiedTable { database: self.reads.context.database.clone(), table: table.clone() };
        let put = dml::patch(table, input, temporal, Some(iids), &context.catalog)?;
        Box::pin(self.execute_lowered(Lowered::Rows(put), None, context, arguments, None, None)).await
    }
}

fn index_drop_kind(ddl: &Ddl) -> &'static IndexKind {
    transaction_sql_step::drop_kind(
        matches!(ddl, Ddl::DropOrderedIndex { .. }), matches!(ddl, Ddl::DropVectorIndex { .. }),
        &ORDERED_INDEX, &VECTOR_INDEX, &SEARCH_INDEX,
    )
}

fn replay_plan(
    planned: Option<&PlannedStatement>, options: &rtdb_sql::PrepareOptions, catalog: &dyn rtdb_plan::Catalog,
) -> Result<Option<(Lowered, Option<PreparedQuery>)>> {
    let Some(plan) = planned else { return Ok(None); };
    if &plan.options != options { return Ok(None); }
    if !plan.lookups.replay(catalog)? { return Ok(None); }
    Ok(Some((plan.lowered.clone(), plan.query.clone())))
}

async fn assert_rows(mut cursor: QueryCursor, message: Option<String>) -> Result<()> {
    while let Some(batch) = cursor.next_batch().await? {
        if transaction_sql_step::assertion_met(batch.num_rows()) { return Ok(()); }
    }
    Err(assert_failed(message.unwrap_or_else(|| "Assert failed".into())))
}

fn append_patch_page(
    batch: &RecordBatch, memory: &Arc<MemoryBudget>, rows: &mut DocumentBuilder,
    records: &mut std::slice::Iter<'_, RecordFields>, arguments: Option<BoundArgumentRow<'_>>,
    valid: &mut Option<(Timestamp, Timestamp)>,
) -> Result<()> {
    let schema = batch.schema_ref();
    let doc = schema.index_of("doc").map_err(|error| Anomaly::from_code(rtdb_columnar::errors::MUTATION_SCHEMA, error.to_string()))?;
    let _bindings = memory.reserve(rtdb_columnar::ipc::schema_translation_bound(schema)?)?;
    let documents = ColumnReader::new(schema.field(doc))?;
    let from = mutation_column(batch, "_valid_from")?;
    let to = mutation_column(batch, "_valid_to")?;
    for row in 0..batch.num_rows() {
        if valid.is_none() { *valid = Some((from.time(row, Timestamp::MIN)?, to.time(row, Timestamp::MAX)?)); }
        let record = records.next()
            .ok_or_else(|| Anomaly::from_code(crate::errors::MUTATION_DOCUMENT, "Patch mutation has more rows than records"))?;
        if !rows.push_cell(&documents, batch.column(doc).as_ref(), row, named_fields(record, arguments)?.as_ref())? {
            return Err(Anomaly::from_code(crate::errors::MUTATION_DOCUMENT, "Patch mutation has no document"));
        }
    }
    Ok(())
}

fn patch_input(ty: &LogicalType) -> Result<Arc<rtdb_plan::Relation>> {
    use rtdb_plan::{Binder, Expr, NamedExpr, Relation, RelationNode, Schema};
    let LogicalType::List { element, .. } = ty else {
        return Err(Anomaly::from_code(crate::errors::PATCH_PARAMETERS, "Patch argument has no documents"));
    };
    let mut binder = Binder::default();
    let element = binder.field("patch_doc", None, element.as_ref().clone())?;
    let expr = Expr::Parameter { index: 0, data_type: ty.clone() };
    let rows = Arc::new(Relation::new(Schema::new(vec![element.clone()])?, RelationNode::ColumnTable { expr, element: element.clone() })?);
    let expressions = ["_iid", "doc"].into_iter().map(|name| {
        let data_type = rtdb_plan::field_type(&element.data_type, name);
        Ok(NamedExpr {
            field: binder.field(name, None, data_type.clone())?,
            expr: Expr::Field { expr: Box::new(element.expression()), name: name.into(), data_type },
        })
    }).collect::<Result<Vec<_>>>()?;
    let input = Arc::new(rows.project(expressions)?);
    Ok(input)
}

/// How many different sets of fields the documents of one patch may name. Each set takes a query of its own.
const PATCH_FIELD_SETS: usize = 256;

/// `documents` in the rounds that a patch takes them in, where `locality` is the column that places the table's rows. The
/// documents of a round name one set of fields: a column holds null where a document lacks the field, and a patch would
/// store that null. Documents of one row become one document first, each over the ones before it, because each document of
/// a round starts from the row as it was before the patch.
fn patch_rounds(documents: &Documents, locality: Option<&str>, memory: &Arc<MemoryBudget>) -> Result<Vec<ArrowDocuments>> {
    let rows = documents.rows();
    let (labels, count) = row_labels(rows, locality);
    let bytes = rows.iter().try_fold(0usize, |bytes, row| bytes.checked_add(Value::document_retained_bytes(row)?).ok_or_else(overflow))?;
    let _merged = transaction_sql_step::merge_charge(count, rows.len(), bytes).map(|charge| memory.reserve(charge)).transpose()?;
    let merged = (count < rows.len()).then(|| {
        grouped(&labels, count).into_iter().filter_map(|group| merged_document(rows, group)).collect::<Vec<_>>()
    });
    let (labels, sets) = match &merged {
        Some(entities) => field_set_labels(entities.iter().map(|entity| entity.as_ref())),
        None => field_set_labels(rows.iter()),
    };
    check_field_sets(sets)?;
    if transaction_sql_step::one_round(sets, count, rows.len()) { return Ok(vec![ArrowDocuments::from_rows(documents, memory)?]); }
    let _copies = memory.reserve(bytes)?;
    let mut entities: Vec<_> = match merged {
        Some(entities) => entities.into_iter().map(Some).collect(),
        None => rows.iter().map(|row| Some(Cow::Borrowed(row))).collect(),
    };
    grouped(&labels, sets).into_iter().map(|round| {
        let round = take_patch_round(&mut entities, round)?;
        ArrowDocuments::from_rows(&Documents::new(round, memory)?, memory)
    }).collect()
}

/// Each position belongs to just one round (`patch_groups`), so an already merged row transfers its fields.
fn take_patch_round(entities: &mut [Option<Cow<'_, StructFields<Value>>>], round: Vec<usize>) -> Result<Vec<StructFields<Value>>> {
    let mut rows = Vec::with_capacity(round.len());
    for at in round {
        let document = entities.get_mut(at).and_then(transaction_sql_step::take_patch_row)
            .ok_or_else(|| Anomaly::from_code(crate::errors::MUTATION_DOCUMENT, "Patch round has no document at this position"))?;
        rows.push(document.into_owned());
    }
    Ok(rows)
}

fn check_field_sets(sets: usize) -> Result<()> {
    if !transaction_sql_step::field_sets_fit(sets, PATCH_FIELD_SETS) {
        return Err(Anomaly::from_code(crate::errors::PATCH_FIELD_SETS, format!(
            "The records of one PATCH name {sets} different sets of fields, and at most {PATCH_FIELD_SETS} are allowed: use several statements")));
    }
    Ok(())
}

/// The public ids of `Value::entity_id`, borrowing text while the patch holds the input rows.
fn group_key<'a>(row: &'a StructFields<Value>, column: &str) -> Option<EntityIdRef<'a>> {
    transaction_sql_step::grouping_id(match row.get(column)? {
        Value::Utf8(text) => Ok(EntityIdRef::String(text)),
        Value::Keyword(keyword) => Ok(EntityIdRef::Keyword(keyword.as_str())),
        Value::Uuid(uuid) => Ok(EntityIdRef::Uuid(*uuid)),
        Value::I8(n) => Ok(EntityIdRef::Integer(i64::from(*n))),
        Value::I16(n) => Ok(EntityIdRef::Integer(i64::from(*n))),
        Value::I32(n) => Ok(EntityIdRef::Integer(i64::from(*n))),
        Value::I64(n) => Ok(EntityIdRef::Integer(*n)),
        _ => Err(()),
    })
}

/// For each document the number of its row, counted in the order the rows first come, and how many rows there are.
fn row_labels(rows: &[StructFields<Value>], locality: Option<&str>) -> (Vec<usize>, usize) {
    if rows.len() <= 1 { return ((0..rows.len()).collect(), rows.len()); }
    let mut keys = BTreeMap::new();
    let mut count = 0;
    let labels = rows.iter().map(|row| {
        // A document without a valid `_id` stays alone, and its round refuses it.
        let label = group_key(row, "_id").map_or(count, |id| {
            let placed = locality.and_then(|column| group_key(row, column));
            *keys.entry((id, placed)).or_insert(count)
        });
        count = transaction_sql_step::groups_after(label, count);
        label
    }).collect();
    (labels, count)
}

/// The documents of `rows` at `group` as one, each over the ones before it.
fn merged_document(rows: &[StructFields<Value>], group: Vec<usize>) -> Option<Cow<'_, StructFields<Value>>> {
    let mut documents = group.into_iter().filter_map(|at| rows.get(at));
    let first = documents.next()?;
    Some(documents.fold(Cow::Borrowed(first), |mut merged, document| {
        for (name, value) in document {
            let fields = merged.to_mut();
            match fields.get_mut(name) {
                Some(slot) => slot.clone_from(value),
                None => { fields.insert(name.clone(), value.clone()); }
            }
        }
        merged
    }))
}

/// For each of `entities` the number of its set of fields, and how many different sets there are.
fn field_set_labels<'a>(entities: impl Iterator<Item = &'a StructFields<Value>>) -> (Vec<usize>, usize) {
    let mut sets = BTreeMap::<Vec<&'a str>, usize>::new();
    let mut names = Vec::new();
    let mut last: Option<(&'a StructFields<Value>, usize)> = None;
    let labels = entities.map(|document| {
        if let Some((previous, label)) = last
            && previous.keys().eq(document.keys()) { return label; }
        names.clear();
        names.extend(document.keys().map(String::as_str));
        names.sort_unstable();
        let next = sets.len();
        let label = match sets.get(&names) {
            Some(&found) => found,
            None => {
                sets.insert(std::mem::take(&mut names), next);
                next
            }
        };
        last = Some((document, label));
        label
    }).collect();
    (labels, sets.len())
}

/// The types under which a statement is planned for its argument row.
fn parameter_types(arguments: Option<BoundArgumentRow<'_>>) -> BTreeMap<usize, LogicalType> {
    match arguments {
        Some(BoundArgumentRow::Values { types: Some(types), .. } | BoundArgumentRow::Arrow { types, .. }) =>
            types.iter().map(rtdb_columnar::execution_type).enumerate().collect(),
        Some(BoundArgumentRow::Values { values, .. }) =>
            values.iter().enumerate().map(|(index, value)| (index, rtdb_columnar::execution_type(&value.logical_type()))).collect(),
        None => BTreeMap::new(),
    }
}

fn value_fields(value: Option<&Value>) -> BTreeSet<String> {
    match value {
        Some(Value::Struct(fields)) => fields.keys().cloned().collect(),
        _ => BTreeSet::new(),
    }
}

/// The fields that `record` names under `arguments`.
fn named_fields<'a>(record: &'a RecordFields, arguments: Option<BoundArgumentRow<'_>>) -> Result<Cow<'a, BTreeSet<String>>> {
    let index = match record {
        RecordFields::Literal(names) => return Ok(Cow::Borrowed(names)),
        RecordFields::Argument(index) => *index,
    };
    match arguments {
        Some(BoundArgumentRow::Values { values, .. }) => Ok(Cow::Owned(value_fields(values.get(index)))),
        Some(BoundArgumentRow::Arrow { batch, row, .. }) => argument_fields(batch.as_record_batch(), index, row).map(Cow::Owned),
        None => Ok(Cow::Owned(BTreeSet::new())),
    }
}

/// The metadata key of an Arrow argument schema that says what a null field of a record means to PATCH: `absent`, the
/// record does not name the field, or `stored`, it names it as null.
const RECORD_NULLS: &str = "rtdb.record_nulls";

fn record_nulls(page: &RecordBatch) -> Result<RecordNulls> {
    match page.schema_ref().metadata().get(RECORD_NULLS).map(String::as_str) {
        None => Ok(transaction_sql_step::unmarked_nulls(page.num_rows())),
        Some("absent") => Ok(RecordNulls::Absent),
        Some("stored") => Ok(RecordNulls::Stored),
        Some(other) => Err(Anomaly::from_code(crate::errors::PATCH_NULL, format!(
            "The argument schema states {RECORD_NULLS} = {other}, and only absent and stored are known"))),
    }
}

fn argument_fields(page: &RecordBatch, index: usize, row: usize) -> Result<BTreeSet<String>> {
    let nulls = record_nulls(page)?;
    let mut names = BTreeSet::new();
    if let Some((document, row)) = page.columns().get(index).and_then(|column| mutation_encoding::mutation_document(column.as_ref(), row)) {
        visit_patch_fields(document, row, nulls, |name| { names.insert(name.to_owned()); })?;
    }
    Ok(names)
}

/// The rows of submitted Arrow documents, each with the fields that it names.
pub(super) fn named_documents(documents: &ArrowDocuments, memory: &Arc<MemoryBudget>) -> Result<Documents> {
    let array = documents.array();
    let rows = documents.to_rows(false, memory)?;
    let _copy = memory.reserve(rows.rows().iter().try_fold(0usize, |bytes, row| {
        bytes.checked_add(Value::document_retained_bytes(row)?).ok_or_else(overflow)
    })?)?;
    let nulls = transaction_sql_step::unmarked_nulls(array.len());
    let mut selected = Vec::with_capacity(array.len());
    for (at, row) in rows.rows().iter().enumerate() {
        let mut fields = StructFields::new();
        visit_patch_fields(array, at, nulls, |name| {
            if let Some(value) = row.get(name) { fields.insert(name.to_owned(), value.clone()); }
        })?;
        selected.push(fields);
    }
    Documents::new(selected, memory)
}

/// The fields that the document in `row` names, where `nulls` says what a null field means. A null that nothing explains
/// is refused.
fn visit_patch_fields(document: &StructArray, row: usize, nulls: RecordNulls, mut visit: impl FnMut(&str)) -> Result<()> {
    for (field, column) in document.fields().iter().zip(document.columns()) {
        match transaction_sql_step::field_named(cell_state(field, column.as_ref(), row), nulls) {
            Some(true) => visit(field.name()),
            Some(false) => {}
            None => return Err(Anomaly::from_code(crate::errors::PATCH_NULL, format!(
                "Field {} of a PATCH record is null in a batch of several rows, which does not say whether the record names it: \
                 leave the column out, send the record in a batch of its own, or state {RECORD_NULLS} in the metadata of an argument schema",
                field.name()))),
        }
    }
    Ok(())
}

fn cell_state(field: &arrow_schema::Field, column: &dyn Array, row: usize) -> CellState {
    if let (Some(union), arrow_schema::DataType::Union(legs, _)) = (column.as_union_opt(), field.data_type()) {
        let tag = union.type_id(row);
        return legs.iter().find(|(leg, _)| *leg == tag)
            .map_or(CellState::Null, |(_, leg)| cell_state(leg, union.child(tag).as_ref(), union.value_offset(row)));
    }
    scalar_cell(field, column, row)
}

fn scalar_cell(field: &arrow_schema::Field, column: &dyn Array, row: usize) -> CellState {
    if field.data_type() == &arrow_schema::DataType::Null {
        return transaction_sql_step::empty_cell(field.is_nullable());
    }
    transaction_sql_step::stored_cell(patch_value_is_null(column, row))
}

/// Read the selected value without asking an encoded array for a bitmap of its entire page.
fn patch_value_is_null(column: &dyn Array, row: usize) -> bool {
    use arrow_schema::DataType;
    arrow_array::downcast_run_array! {
        column => { patch_value_is_null(column.values().as_ref(), column.get_physical_index(row)) }
        DataType::Null => true,
        DataType::Union(..) => {
            let union = column.as_union();
            patch_value_is_null(union.child(union.type_id(row)).as_ref(), union.value_offset(row))
        },
        _ => arrow_array::downcast_dictionary_array! {
            column => { column.key(row).is_none_or(|key| patch_value_is_null(column.values().as_ref(), key)) }
            _ => column.is_null(row),
        },
    }
}

/// One operation on its way through its argument rows.
#[derive(Default)]
pub(super) struct StatementRun {
    names: rtdb_plan::NamesOnce,
    planned: Option<PlannedStatement>,
}

/// A statement planned and lowered for one argument row, and what its planning read from the catalog.
#[derive(Clone)]
pub(super) struct PlannedStatement {
    pub(super) options: rtdb_sql::PrepareOptions,
    pub(super) lookups: rtdb_plan::CatalogLookups,
    pub(super) reads: bool,
    pub(super) lowered: Lowered,
    pub(super) query: Option<PreparedQuery>,
}

fn has_stable_expression(relation: &rtdb_plan::Relation) -> bool {
    relation.expressions().into_iter().any(|expr| expr.volatility() >= rtdb_plan::Volatility::Stable)
}

/// Whether a lowered statement's input may read the transaction's own writes: anything but literal rows and the
/// expressions over them may, and so may an expression that resolves a relation through the catalog.
fn reads_tables(lowered: &Lowered) -> bool {
    fn reads(relation: &rtdb_plan::Relation) -> bool {
        use rtdb_plan::RelationNode as N;
        let literal_operator = matches!(relation.node(),
            N::Values { .. } | N::LiteralPages { .. } | N::ArrowLiteralPages { .. }
            | N::Project { .. } | N::Extend { .. } | N::Rename { .. } | N::Filter { .. });
        let stable = literal_operator.then(|| has_stable_expression(relation));
        transaction_sql_w43_step::reads_here(stable)
            || relation.children().into_iter().any(|child| reads(child))
    }
    match lowered {
        Lowered::Rows(RowWrite { input, .. }) => reads(input),
        Lowered::Assert { .. } | Lowered::Catalog(_) => true,
    }
}

async fn execute(
    input: Arc<rtdb_plan::Relation>,
    context: Arc<QueryContext>,
    arguments: Option<BoundArgumentRow<'_>>,
    syntax: Option<Arc<MemoryReservation>>,
    claim_reads: Option<&rtdb_domain::claim::reads::ClaimReads>,
) -> Result<QueryCursor> {
    execute_prepared(input, None, context, arguments, syntax, claim_reads).await
}

/// Reuse the prepared input when one is available.
async fn execute_prepared(
    input: Arc<rtdb_plan::Relation>,
    query: Option<PreparedQuery>,
    context: Arc<QueryContext>,
    arguments: Option<BoundArgumentRow<'_>>,
    syntax: Option<Arc<MemoryReservation>>,
    claim_reads: Option<&rtdb_domain::claim::reads::ClaimReads>,
) -> Result<QueryCursor> {
    check_argument_count(&input, arguments)?;
    let query = match query {
        Some(query) => query,
        None => PreparedQuery::new_in(input, &context.memory)?,
    };
    run_prepared(query, context, arguments, syntax, claim_reads).await
}

fn check_argument_count(input: &rtdb_plan::Relation, arguments: Option<BoundArgumentRow<'_>>) -> Result<()> {
    let count = input.parameter_count();
    match transaction_sql_step::argument_count(count, arguments.map(BoundArgumentRow::width)) {
        ArgumentCount::Exact => Ok(()),
        ArgumentCount::Missing => Err(Anomaly::from_code(crate::errors::MISSING_SQL_ARGS, "Arguments list was expected but not provided").with_context("param-count", count.into())),
        ArgumentCount::Other(width) => Err(Anomaly::from_code(crate::errors::INCORRECT_SQL_ARG_COUNT, format!("Parameter error: {width} provided, {count} expected")).with_context("param-count", count.into()).with_context("arg-count", width.into())),
    }
}
async fn run_prepared(
    query: PreparedQuery,
    context: Arc<QueryContext>,
    arguments: Option<BoundArgumentRow<'_>>,
    syntax: Option<Arc<MemoryReservation>>,
    claim_reads: Option<&rtdb_domain::claim::reads::ClaimReads>,
) -> Result<QueryCursor> {
    drop(syntax);
    match arguments {
        Some(BoundArgumentRow::Arrow { batch, row, types }) => {
            if let Some(reads) = claim_reads {
                reads.record(query.transaction_claim_footprint_arrow(&context, batch, row, types)?);
            }
            query.execute_arrow_columns(context, batch.clone(), row, types).await
        }
        Some(BoundArgumentRow::Values { values, .. }) => run_values(query, context, values, claim_reads).await,
        None => run_values(query, context, &[], claim_reads).await,
    }
}

async fn run_values(
    query: PreparedQuery, context: Arc<QueryContext>, values: &[Value],
    claim_reads: Option<&rtdb_domain::claim::reads::ClaimReads>,
) -> Result<QueryCursor> {
    if let Some(reads) = claim_reads {
        reads.record(query.transaction_claim_footprint(&context, rtdb_eval::Parameters::Values(values)));
    }
    query.execute_columns(context, values.to_vec()).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_storage_encoding::id::Keyword;

    #[test]
    fn patch_keys_borrow_text_and_agree_with_public_entity_ids() {
        for value in [
            Value::Utf8("name".into()), Value::Keyword(Keyword::from_name("name")), Value::Uuid([9; 16]),
            Value::I8(-1), Value::I16(-1), Value::I32(-1), Value::I64(i64::MIN),
            Value::U64(7), Value::Binary(vec![1]), Value::DateDay(0), Value::Null, Value::Undefined,
        ] {
            let expected = value.entity_id().ok();
            let row = StructFields::from([("_id".to_owned(), value)]);
            let key = group_key(&row, "_id");
            assert_eq!(key.map(EntityIdRef::into_owned), expected);
            if let Some(EntityIdRef::String(text)) = key {
                let Value::Utf8(original) = &row["_id"] else { panic!() };
                assert_eq!(text.as_ptr(), original.as_ptr());
            }
        }
    }

    #[test]
    fn patch_labels_keep_invalid_ids_separate_and_include_locality() {
        let row = |id, place: &str| StructFields::from([
            ("_id".to_owned(), id), ("site".to_owned(), Value::Utf8(place.to_owned())),
        ]);
        let rows = [
            row(Value::I16(1), "a"), row(Value::I64(1), "b"), row(Value::I8(1), "a"),
            row(Value::Null, "a"), row(Value::Null, "a"),
        ];
        assert_eq!(row_labels(&rows, Some("site")), (vec![0, 1, 0, 2, 3], 4));
        assert_eq!(row_labels(&rows, None), (vec![0, 0, 0, 1, 2], 3));
        assert_eq!(row_labels(&rows[..1], None), (vec![0], 1));
        assert_eq!(row_labels(&[], None), (Vec::new(), 0));
    }

    #[test]
    fn patch_field_sets_ignore_key_order_and_keep_first_appearance() {
        let row = |names: &[&str]| names.iter().map(|name| ((*name).to_owned(), Value::Null)).collect::<StructFields<_>>();
        let rows = [row(&["b", "a"]), row(&["b", "a"]), row(&["a"]), row(&["a", "b"]), row(&["c"]), row(&["a"])];
        assert_eq!(field_set_labels(rows.iter()), (vec![0, 0, 1, 0, 2, 1], 3));
    }

    #[test]
    fn patch_round_moves_the_merged_values_and_keeps_first_field_order() {
        let rows = [
            StructFields::from([("a".to_owned(), Value::I64(0)), ("v".to_owned(), Value::Utf8("old".into()))]),
            StructFields::from([("v".to_owned(), Value::Utf8("new".into())), ("b".to_owned(), Value::Null)]),
            StructFields::from([("a".to_owned(), Value::I64(2))]),
        ];
        let mut entities = [merged_document(&rows, vec![0, 1]), merged_document(&rows, vec![2])];
        let Some(Cow::Owned(merged)) = &entities[0] else { panic!() };
        let Value::Utf8(value) = &merged["v"] else { panic!() };
        let address = value.as_ptr();
        let round = take_patch_round(&mut entities, vec![0]).unwrap();
        let Value::Utf8(value) = &round[0]["v"] else { panic!() };
        assert_eq!(value, "new");
        assert_eq!(value.as_ptr(), address);
        assert!(round[0].keys().map(String::as_str).eq(["a", "v", "b"]));
        assert_eq!(take_patch_round(&mut entities, vec![1]).unwrap(), [rows[2].clone()]);
        assert!(entities.iter().all(Option::is_none));
        assert!(take_patch_round(&mut entities, vec![1]).is_err());
    }

    #[test]
    fn patch_nulls_follow_sliced_runs_and_both_dictionary_keys_and_values() {
        use arrow_array::{DictionaryArray, Int32Array, Int64Array, RunArray, types::Int32Type};
        let values = Int64Array::from(vec![Some(1), None, Some(3)]);
        let runs = RunArray::<Int32Type>::try_new(&Int32Array::from(vec![2, 5, 7]), &values).unwrap().slice(1, 5);
        let keys = Int32Array::from(vec![Some(2), Some(1), None, Some(0), Some(2), Some(1)]);
        let dictionary = DictionaryArray::<Int32Type>::try_new(keys, Arc::new(values)).unwrap().slice(1, 5);
        for column in [&runs as &dyn Array, &dictionary as &dyn Array] {
            let nulls = column.logical_nulls().unwrap();
            for row in 0..column.len() {
                assert_eq!(patch_value_is_null(column, row), nulls.is_null(row));
            }
        }
    }

    #[test]
    fn patch_visits_only_named_fields_in_submission_order_and_refuses_ambiguous_nulls() {
        use arrow_array::{Int64Array, NullArray};
        use arrow_schema::{DataType, Field};
        let fields = vec![
            Field::new("z", DataType::Int64, true), Field::new("bottom", DataType::Null, false),
            Field::new("a", DataType::Int64, false),
        ];
        let document = rtdb_columnar::build_struct_array_owned(fields.into(), vec![
            Arc::new(Int64Array::from(vec![None, Some(5)])), Arc::new(NullArray::new(2)),
            Arc::new(Int64Array::from(vec![1, 2])),
        ], 2, None).unwrap();
        let names = |row, nulls| -> Result<Vec<String>> {
            let mut names = Vec::new();
            visit_patch_fields(document.as_struct(), row, nulls, |name| names.push(name.to_owned()))?;
            Ok(names)
        };
        assert_eq!(names(0, RecordNulls::Stored).unwrap(), ["z", "a"]);
        assert_eq!(names(0, RecordNulls::Absent).unwrap(), ["a"]);
        assert_eq!(names(0, RecordNulls::Unstated).unwrap_err().code.name, "rtdb.tx/patch-null");
        assert_eq!(names(1, RecordNulls::Unstated).unwrap(), ["z", "a"]);
    }
}
