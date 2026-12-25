use std::{borrow::Cow, collections::{BTreeMap, BTreeSet}, sync::Arc};

use arrow_array::{Array, RecordBatch, StructArray, cast::AsArray};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_query::{PreparedQuery, QueryContext, QueryCursor};
use rtdb_columnar::{ColumnReader, documents::{ArrowDocuments, DocumentBuilder, Documents}};
use rtdb_tx::{SqlArguments, SqlBinding, resolution::ReturnedRows, values::BoundArgumentRow};
use rtdb_value::{error::{Anomaly, Result}, id::{EntityId, Iid, TableRef}, time::Interval, logical::LogicalType, ordered::StructFields, timestamp::Timestamp, value::Value};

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
        let own = (!planned.as_ref().is_some_and(|planned| !planned.reads && !planned.lookups.names_tables())).then_some(&*self.writes);
        let BoundSql { text: sql, binding } = sql;
        let asker = rtdb_query::Asker::new(self.reads.options.user.as_deref(), &binding.search_path);
        let context = self.reads.context_with(own, self.decision_time, &binding.timezone, asker, Arc::clone(&self.reads.context.side_indexes)).await?;
        // The names are looked up before the first row is applied, and hold for the rows that follow.
        if !names.applied() && !rtdb_plan::reaches_the_same(&binding.tables, &context.catalog)? {
            return Err(Anomaly::from_code(crate::errors::NAMES_MOVED,
                "A name of this write reaches another table than when the write was prepared: prepare it again").with_context("sql", sql.into()));
        }
        let parameter_types = match arguments {
            Some(BoundArgumentRow::Values { types: Some(types), .. } | BoundArgumentRow::Arrow { types, .. }) =>
                types.iter().map(rtdb_columnar::execution_type).enumerate().collect(),
            Some(BoundArgumentRow::Values { values, .. }) =>
                values.iter().enumerate().map(|(index, value)| (index, rtdb_columnar::execution_type(&value.logical_type()))).collect(),
            None => Default::default(),
        };
        let options = rtdb_sql::PrepareOptions {
            search_path: binding.search_path.clone(), parameter_types, default_timezone: binding.timezone.clone(),
            generate_series_end_exclusive: context.options.generate_series_end_exclusive,
        };
        let with_sql = |error: Anomaly| error.with_context("sql", sql.into());
        let catalog = names.over(&context.catalog);
        if planned.is_none() && let Some(plans) = &self.plans { *planned = plans.get(sql); }
        let reused = match planned.as_ref().filter(|planned| planned.options == options) {
            Some(planned) if planned.lookups.replay(&catalog).map_err(with_sql)? => Some((planned.lowered.clone(), planned.query.clone())),
            _ => None,
        };
        let (lowered, query) = match reused {
            Some(reused) => reused,
            None => {
                let recording = rtdb_plan::RecordingCatalog::new(&catalog);
                // Planning into its own scope shows whether the plan retains any memory, which would keep it to this transaction.
                let planning = context.memory.scope();
                let lowered = rtdb_sql::prepare_in(sql, &recording, &options, &planning)
                    .and_then(|prepared| dml::statement(prepared.statement)).map_err(with_sql)?;
                let retained_bytes = planning.used_bytes();
                *planned = recording.finish().map(|lookups| PlannedStatement { options, lookups, reads: reads_tables(&lowered), lowered: lowered.clone(), query: None });
                if let (Some(plans), Some(planned)) = (&self.plans, planned.as_ref()) { plans.remember(sql, planned, retained_bytes); }
                (lowered, None)
            }
        };
        names.apply();
        Ok((lowered, query, context))
    }

    /// `query` is the lowered statement's input already prepared, where its planning prepared one.
    async fn execute_lowered(
        &mut self, lowered: Lowered, query: Option<PreparedQuery>, context: Arc<QueryContext>,
        arguments: Option<BoundArgumentRow<'_>>, syntax: Option<Arc<MemoryReservation>>, returned: Option<&mut ReturnedRows>,
    ) -> Result<()> {
        let RowWrite { table, input, kind, returning } = match lowered {
            Lowered::Rows(rows) => rows,
            Lowered::Assert { input, message } => {
                let mut cursor = execute(input, context, arguments, syntax, self.reads.claim_reads.as_deref()).await?;
                while let Some(batch) = cursor.next_batch().await? {
                    if batch.num_rows() > 0 { return Ok(()); }
                }
                return Err(assert_failed(message.unwrap_or_else(|| "Assert failed".into())));
            }
            Lowered::Catalog(ddl) => {
                if let Some(reads) = &self.reads.claim_reads { reads.record_database(); }
                return self.declare(ddl);
            }
        };
        if table.database != self.reads.context.database { return Err(rtdb_plan::table_not_found("Mutation cannot write to another database")); }
        check_table(&table.table)?;
        let read_at = match kind {
            RowKind::Put { read_at } => read_at.map(|read_at| input.schema().fields().iter().position(|field| field.id == read_at)
                .ok_or_else(|| Anomaly::from_code(rtdb_columnar::errors::MUTATION_SCHEMA, "An update's put has no field its rows were read at"))).transpose()?,
            _ => None,
        };
        let split = returning.map(|output| {
            let at = input.schema().len() - output.len();
            ((0..at).collect::<Vec<_>>(), (at..input.schema().len()).collect::<Vec<_>>())
        });
        let mut cursor = match query {
            Some(query) => execute_prepared(&input, query, context, arguments, syntax, self.reads.claim_reads.as_deref()).await?,
            None => execute(input, context, arguments, syntax, self.reads.claim_reads.as_deref()).await?,
        };
        // A put has no tombstone.
        let tombstone = match kind {
            RowKind::Patch { records } => return Box::pin(self.patch_sql_documents(&table.table, &records, arguments, cursor)).await,
            RowKind::Put { .. } => None,
            RowKind::Delete => Some(Tombstone::Delete),
            RowKind::Erase => Some(Tombstone::Erase),
        };
        let memory = &self.reads.context.memory;
        let mut returned = returned;
        while let Some(batch) = cursor.next_batch().await? {
            let projected = split.as_ref().map(|(columns, _)| batch.project(columns)).transpose()?;
            let mutation = projected.as_ref().unwrap_or(&batch);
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
            if let Some((_, columns)) = &split
                && let Some(returned) = returned.as_deref_mut()
                && batch.num_rows() != 0
            {
                returned.push(batch.project(columns)?)?;
            }
        }
        Ok(())
    }

    /// Stages a catalog statement in the transaction, which its later statements read.
    fn declare(&mut self, ddl: Ddl) -> Result<()> {
        match ddl {
            Ddl::CreateTable { table, columns, placement } => {
                let table = table.table;
                for (name, _) in &columns {
                    rtdb_value::unit_digest::require_application_column(name)?;
                }
                self.writes.declare_table(table.clone(), columns.iter().map(|(name, _)| name.clone()))?;
                return self.writes.buffer.create_sql_table(&table, &columns, placement);
            },
            Ddl::CreateSearchIndex { name, table, columns, analyzer, history, if_not_exists, prepare } => {
                if table.database != self.reads.context.database { return Err(rtdb_plan::table_not_found("A search index cannot cover another database's table")); }
                check_table(&table.table)?;
                rtdb_format::derived::IndexDeclaration::validate_name(&name)?;
                if if_not_exists && self.writes.buffer.index_declaration_by_name(&name).is_some() { return Ok(()); }
                let kind = rtdb_format::derived::KindId::literal("search");
                let options = std::collections::BTreeMap::from([
                    ("analyzer".into(), Value::Utf8(analyzer.name().into())),
                    ("history".into(), Value::Bool(history)),
                ]);
                let codec = self.reads.context.side_indexes.spec(&kind).ok_or_else(|| {
                    Anomaly::from_code(crate::errors::UNKNOWN_KIND, "No search side-index spec codec is registered")
                })?;
                let spec = codec.validate(&table.table, &name, &columns, &[], &options)?;
                let generation = u64::try_from(self.writes.tx_key().tx_id.0).unwrap_or(0);
                let declaration = rtdb_format::derived::IndexDeclaration {
                    table: table.table,
                    name,
                    kind,
                    columns,
                    partition_columns: Vec::new(),
                    generation,
                    spec,
                };
                return match prepare {
                    Some(lease) => self.writes.buffer.prepare_index(rtdb_fold_persisted::side_index_stage::SideIndexStage::new(
                        declaration, lease.owner, lease.expires_at_micros,
                    )),
                    None => self.writes.buffer.declare_index(declaration),
                };
            }
            Ddl::DropSearchIndex { name } => {
                rtdb_format::derived::IndexDeclaration::validate_name(&name)?;
                let kind = rtdb_format::derived::KindId::literal("search");
                let Some(existing) = self.writes.buffer.index_declaration_by_name(&name)
                    .filter(|decl| decl.kind == kind)
                else {
                    return Err(Anomaly::from_code(crate::errors::INDEX_NOT_FOUND, format!("Index {name} does not exist")));
                };
                return self.writes.buffer.drop_index(existing.table, name);
            }
            Ddl::CreateOrderedIndex { name, table, columns, if_not_exists } => {
                if table.database != self.reads.context.database { return Err(rtdb_plan::table_not_found("An ordered index must cover a table in this database")); }
                check_table(&table.table)?;
                rtdb_format::derived::IndexDeclaration::validate_name(&name)?;
                if self.writes.buffer.index_declaration_by_name(&name).is_some() {
                    if if_not_exists { return Ok(()); }
                    return Err(Anomaly::from_code(crate::errors::INDEX_ALREADY_EXISTS, format!("Index {name} already exists")));
                }
                let kind = rtdb_format::derived::KindId::literal("ordered-index");
                let codec = self.reads.context.side_indexes.spec(&kind).ok_or_else(|| {
                    Anomaly::from_code(crate::errors::UNKNOWN_KIND, "No ordered-index spec codec is registered")
                })?;
                let spec = codec.validate(&table.table, &name, &columns, &[], &std::collections::BTreeMap::new())?;
                let generation = u64::try_from(self.writes.tx_key().tx_id.0).unwrap_or(0);
                return self.writes.buffer.declare_index(rtdb_format::derived::IndexDeclaration {
                    table: table.table,
                    name,
                    kind,
                    columns,
                    partition_columns: Vec::new(),
                    generation,
                    spec,
                });
            }
            Ddl::DropOrderedIndex { name } => {
                rtdb_format::derived::IndexDeclaration::validate_name(&name)?;
                let kind = rtdb_format::derived::KindId::literal("ordered-index");
                let Some(existing) = self.writes.buffer.index_declaration_by_name(&name)
                    .filter(|decl| decl.kind == kind)
                else {
                    return Err(Anomaly::from_code(crate::errors::INDEX_NOT_FOUND, format!("Index {name} does not exist")));
                };
                return self.writes.buffer.drop_index(existing.table, name);
            }
            Ddl::CreateVectorIndex { name, table, column, partition, dimensions, method, recall, if_not_exists, prepare } => {
                if table.database != self.reads.context.database { return Err(rtdb_plan::table_not_found("A vector index must cover a table in this database")); }
                check_table(&table.table)?;
                rtdb_format::derived::IndexDeclaration::validate_name(&name)?;
                if self.writes.buffer.index_declaration_by_name(&name).is_some() {
                    if if_not_exists { return Ok(()); }
                    return Err(Anomaly::from_code(crate::errors::INDEX_ALREADY_EXISTS, format!("Index {name} already exists")));
                }
                let kind = rtdb_format::derived::KindId::literal("vector");
                let columns = vec![column];
                let options = std::collections::BTreeMap::from([
                    ("dimensions".into(), Value::I64(dimensions)),
                    ("method".into(), Value::Utf8(method.to_ascii_lowercase())),
                    ("recall".into(), Value::F64(recall)),
                ]);
                let codec = self.reads.context.side_indexes.spec(&kind).ok_or_else(|| {
                    Anomaly::from_code(crate::errors::UNKNOWN_KIND, "No vector side-index spec codec is registered")
                })?;
                let spec = codec.validate(&table.table, &name, &columns, &partition, &options)?;
                let generation = u64::try_from(self.writes.tx_key().tx_id.0).unwrap_or(0);
                let declaration = rtdb_format::derived::IndexDeclaration {
                    table: table.table,
                    name,
                    kind,
                    columns,
                    partition_columns: partition,
                    generation,
                    spec,
                };
                return match prepare {
                    Some(lease) => self.writes.buffer.prepare_index(rtdb_fold_persisted::side_index_stage::SideIndexStage::new(
                        declaration, lease.owner, lease.expires_at_micros,
                    )),
                    None => self.writes.buffer.declare_index(declaration),
                };
            }
            Ddl::DropVectorIndex { name } => {
                rtdb_format::derived::IndexDeclaration::validate_name(&name)?;
                let kind = rtdb_format::derived::KindId::literal("vector");
                let Some(existing) = self.writes.buffer.index_declaration_by_name(&name)
                    .filter(|decl| decl.kind == kind)
                else {
                    return Err(Anomaly::from_code(crate::errors::INDEX_NOT_FOUND, format!("Index {name} does not exist")));
                };
                return self.writes.buffer.drop_index(existing.table, name);
            }
        }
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
            let batch = page.as_record_batch();
            let schema = batch.schema_ref();
            let doc = schema.index_of("doc").map_err(|error| Anomaly::from_code(rtdb_columnar::errors::MUTATION_SCHEMA, error.to_string()))?;
            let _bindings = memory.reserve(rtdb_columnar::ipc::schema_translation_bound(schema)?)?;
            let documents = ColumnReader::new(schema.field(doc))?;
            let from = mutation_column(batch, "_valid_from")?;
            let to = mutation_column(batch, "_valid_to")?;
            for row in 0..batch.num_rows() {
                if valid.is_none() { valid = Some((from.time(row, Timestamp::MIN)?, to.time(row, Timestamp::MAX)?)); }
                let record = records.next()
                    .ok_or_else(|| Anomaly::from_code(crate::errors::MUTATION_DOCUMENT, "Patch mutation has more rows than records"))?;
                if !rows.push_cell(&documents, batch.column(doc).as_ref(), row, named_fields(record, arguments)?.as_ref())? {
                    return Err(Anomaly::from_code(crate::errors::MUTATION_DOCUMENT, "Patch mutation has no document"));
                }
            }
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
        use rtdb_plan::{Binder, Expr, NamedExpr, Relation, RelationNode, Schema};
        let valid = interval(from.unwrap_or(self.writes.tx_key().system_time), to.unwrap_or(Timestamp::MAX))?;
        if documents.array().is_empty() { return Ok(()); }
        let memory = &self.reads.context.memory;
        let _iids = memory.reserve(documents.array().len().checked_mul(std::mem::size_of::<Iid>() + 64).ok_or_else(overflow)?)?;
        let reader = documents.id_reader()?;
        // A patch of a placed table names the locality value of each row it patches, which keys the row (SHARD-v1 §7).
        let rows = self.writes.row_iids(table);
        let iids = (0..documents.array().len())
            .map(|row| documents.with_entity_id(row, reader.as_ref(), memory,
                |id| super::transaction_writes::document_iid(&rows, id, |column| documents.value_at(row, column, memory)))?)
            .collect::<Result<Vec<_>>>()?;
        let batch = documents.patch_parameter(&iids, &self.reads.context.memory)?;
        let ty = rtdb_columnar::from_field(batch.as_record_batch().schema_ref().field(0))?;
        let LogicalType::List { element, .. } = &ty else {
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
        let iids = iids.into_iter().collect();
        self.execute_patch(table, input, valid, iids, Some(BoundArgumentRow::Arrow { batch: &batch, row: 0, types: &[ty] })).await
    }

    async fn execute_patch(&mut self, table: &TableRef, input: Arc<rtdb_plan::Relation>, valid: Interval, iids: BTreeSet<Iid>, arguments: Option<BoundArgumentRow<'_>>) -> Result<()> {
        use rtdb_plan::{Expr, QualifiedTable, TemporalFilter};
        let context = self.reads.context_with(Some(&*self.writes), self.writes.tx_key().system_time, &self.reads.options.default_tz, self.reads.asker_in_public(), Arc::clone(&self.reads.context.side_indexes)).await?;
        if let Some(reads) = &self.reads.claim_reads { reads.record_iids(table, &iids); }
        let temporal = TemporalFilter::FromTo {
            from: Expr::Literal(time_value(valid.lower())),
            to: Expr::Literal(time_value(valid.upper())),
        };
        let table = QualifiedTable { database: self.reads.context.database.clone(), table: table.clone() };
        let put = dml::patch(table, input, temporal, Some(iids), &context.catalog)?;
        Box::pin(self.execute_lowered(Lowered::Rows(put), None, context, arguments, None, None)).await
    }
}

/// How many different sets of fields the documents of one patch may name. Each set takes a query of its own.
const PATCH_FIELD_SETS: usize = 256;

/// `documents` in the rounds that a patch takes them in, where `locality` is the column that places the table's rows. The
/// documents of a round name one set of fields: a column holds null where a document lacks the field, and a patch would
/// store that null. Documents of one row become one document first, each over the ones before it, because each document of
/// a round starts from the row as it was before the patch.
fn patch_rounds(documents: &Documents, locality: Option<&str>, memory: &Arc<MemoryBudget>) -> Result<Vec<ArrowDocuments>> {
    let rows = documents.rows();
    let mut keys = BTreeMap::new();
    let mut count = 0;
    let labels = rows.iter().map(|row| {
        // A document without a valid `_id` stays alone, and its round refuses it.
        let id = row.get("_id").and_then(|id| id.entity_id().ok());
        let placed = locality.and_then(|column| row.get(column)?.entity_id().ok());
        let label = id.map_or(count, |id| *keys.entry((id, placed)).or_insert(count));
        if label == count { count += 1; }
        label
    }).collect::<Vec<_>>();
    let bytes = rows.iter().try_fold(0usize, |bytes, row| bytes.checked_add(Value::document_retained_bytes(row)?).ok_or_else(overflow))?;
    let _merged = if count < rows.len() { Some(memory.reserve(bytes)?) } else { None };
    let entities = grouped(&labels, count).into_iter().filter_map(|group| {
        let mut documents = group.into_iter().filter_map(|at| rows.get(at));
        let first = documents.next()?;
        Some(documents.fold(Cow::Borrowed(first), |mut merged, document| {
            for (name, value) in document { merged.to_mut().insert(name.clone(), value.clone()); }
            merged
        }))
    }).collect::<Vec<_>>();
    let mut sets = BTreeMap::<BTreeSet<&str>, usize>::new();
    let labels = entities.iter().map(|document| {
        let next = sets.len();
        *sets.entry(document.keys().map(String::as_str).collect()).or_insert(next)
    }).collect::<Vec<_>>();
    if sets.len() > PATCH_FIELD_SETS {
        return Err(Anomaly::from_code(crate::errors::PATCH_FIELD_SETS, format!(
            "The records of one PATCH name {} different sets of fields, and at most {PATCH_FIELD_SETS} are allowed: use several statements", sets.len())));
    }
    if sets.len() < 2 && entities.len() == rows.len() { return Ok(vec![ArrowDocuments::from_rows(documents, memory)?]); }
    let _copies = memory.reserve(bytes)?;
    grouped(&labels, sets.len()).into_iter().map(|round| {
        let round = round.into_iter().filter_map(|at| entities.get(at)).map(|document| (**document).clone()).collect();
        ArrowDocuments::from_rows(&Documents::new(round, memory)?, memory)
    }).collect()
}

/// The fields that `record` names under `arguments`.
fn named_fields<'a>(record: &'a RecordFields, arguments: Option<BoundArgumentRow<'_>>) -> Result<Cow<'a, BTreeSet<String>>> {
    let index = match record {
        RecordFields::Literal(names) => return Ok(Cow::Borrowed(names)),
        RecordFields::Argument(index) => *index,
    };
    match arguments {
        Some(BoundArgumentRow::Values { values, .. }) => Ok(Cow::Owned(match values.get(index) {
            Some(Value::Struct(fields)) => fields.keys().cloned().collect(),
            _ => BTreeSet::new(),
        })),
        Some(BoundArgumentRow::Arrow { batch, row, .. }) => argument_fields(batch.as_record_batch(), index, row).map(Cow::Owned),
        None => Ok(Cow::Owned(BTreeSet::new())),
    }
}

/// The metadata key of an Arrow argument schema that says what a null field of a record means to PATCH: `absent`, the
/// record does not name the field, or `stored`, it names it as null.
const RECORD_NULLS: &str = "rtdb.record_nulls";

#[derive(Clone, Copy)]
enum RecordNulls { Absent, Stored, Unstated }

impl RecordNulls {
    /// A page of one record holds a column only for a field that its record names. In a longer page a null also stands for
    /// a field that only another record names.
    fn unmarked(records: usize) -> Self { if records > 1 { Self::Unstated } else { Self::Stored } }

    fn of(page: &RecordBatch) -> Result<Self> {
        match page.schema_ref().metadata().get(RECORD_NULLS).map(String::as_str) {
            None => Ok(Self::unmarked(page.num_rows())),
            Some("absent") => Ok(Self::Absent),
            Some("stored") => Ok(Self::Stored),
            Some(other) => Err(Anomaly::from_code(crate::errors::PATCH_NULL, format!(
                "The argument schema states {RECORD_NULLS} = {other}, and only absent and stored are known"))),
        }
    }
}

fn argument_fields(page: &RecordBatch, index: usize, row: usize) -> Result<BTreeSet<String>> {
    let nulls = RecordNulls::of(page)?;
    match page.columns().get(index).and_then(|column| mutation_encoding::mutation_document(column.as_ref(), row)) {
        Some((document, row)) => document_fields(document, row, nulls),
        None => Ok(BTreeSet::new()),
    }
}

/// The rows of submitted Arrow documents, each with the fields that it names.
pub(super) fn named_documents(documents: &ArrowDocuments, memory: &Arc<MemoryBudget>) -> Result<Documents> {
    let array = documents.array();
    let rows = documents.to_rows(false, memory)?;
    let _copy = memory.reserve(rows.rows().iter().try_fold(0usize, |bytes, row| {
        bytes.checked_add(Value::document_retained_bytes(row)?).ok_or_else(overflow)
    })?)?;
    let rows = rows.rows().iter().enumerate().map(|(at, row)| {
        let names = document_fields(array, at, RecordNulls::unmarked(array.len()))?;
        Ok(row.iter().filter(|(name, _)| names.contains(*name)).map(|(name, value)| (name.clone(), value.clone())).collect())
    }).collect::<Result<Vec<_>>>()?;
    Documents::new(rows, memory)
}

/// The fields that the document in `row` names, where `nulls` says what a null field means. A null that nothing explains
/// is refused.
fn document_fields(document: &StructArray, row: usize, nulls: RecordNulls) -> Result<BTreeSet<String>> {
    let mut names = BTreeSet::new();
    for (field, column) in document.fields().iter().zip(document.columns()) {
        match cell_state(field, column.as_ref(), row) {
            CellState::Undefined => {}
            CellState::Null => match nulls {
                RecordNulls::Absent => {}
                RecordNulls::Stored => { names.insert(field.name().clone()); }
                RecordNulls::Unstated => return Err(Anomaly::from_code(crate::errors::PATCH_NULL, format!(
                    "Field {} of a PATCH record is null in a batch of several rows, which does not say whether the record names it: \
                     leave the column out, send the record in a batch of its own, or state {RECORD_NULLS} in the metadata of an argument schema",
                    field.name()))),
            },
            CellState::Value => { names.insert(field.name().clone()); }
        }
    }
    Ok(names)
}

enum CellState { Undefined, Null, Value }

fn cell_state(field: &arrow_schema::Field, column: &dyn Array, row: usize) -> CellState {
    if let (Some(union), arrow_schema::DataType::Union(legs, _)) = (column.as_union_opt(), field.data_type()) {
        let tag = union.type_id(row);
        return legs.iter().find(|(leg, _)| *leg == tag)
            .map_or(CellState::Null, |(_, leg)| cell_state(leg, union.child(tag).as_ref(), union.value_offset(row)));
    }
    if field.data_type() == &arrow_schema::DataType::Null {
        return if field.is_nullable() { CellState::Null } else { CellState::Undefined };
    }
    // An encoded column holds its nulls in its values.
    if column.logical_nulls().is_some_and(|nulls| nulls.is_null(row)) { CellState::Null } else { CellState::Value }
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

/// Whether a lowered statement's input may read the transaction's own writes: anything but literal rows and the
/// expressions over them may, and so may an expression that resolves a relation through the catalog.
fn reads_tables(lowered: &Lowered) -> bool {
    fn reads(relation: &rtdb_plan::Relation) -> bool {
        use rtdb_plan::RelationNode as N;
        !matches!(relation.node(), N::Values { .. } | N::LiteralPages { .. } | N::ArrowLiteralPages { .. } | N::Project { .. } | N::Extend { .. } | N::Rename { .. } | N::Filter { .. })
            || relation.expressions().into_iter().any(|expr| expr.volatility() >= rtdb_plan::Volatility::Stable)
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
    claim_reads: Option<&rtdb_domain::claim::ClaimReads>,
) -> Result<QueryCursor> {
    check_argument_count(&input, arguments)?;
    let query = PreparedQuery::new_in(input, &context.memory)?;
    run_prepared(query, context, arguments, syntax, claim_reads).await
}
/// Runs `query`, prepared from `input`.
async fn execute_prepared(
    input: &rtdb_plan::Relation,
    query: PreparedQuery,
    context: Arc<QueryContext>,
    arguments: Option<BoundArgumentRow<'_>>,
    syntax: Option<Arc<MemoryReservation>>,
    claim_reads: Option<&rtdb_domain::claim::ClaimReads>,
) -> Result<QueryCursor> {
    check_argument_count(input, arguments)?;
    run_prepared(query, context, arguments, syntax, claim_reads).await
}

fn check_argument_count(input: &rtdb_plan::Relation, arguments: Option<BoundArgumentRow<'_>>) -> Result<()> {
    let count = input.parameter_count();
    if arguments.is_none() && count != 0 { return Err(Anomaly::from_code(crate::errors::MISSING_SQL_ARGS, "Arguments list was expected but not provided").with_context("param-count", count.into())); }
    let width = arguments.map_or(0, BoundArgumentRow::width);
    if width != count { return Err(Anomaly::from_code(crate::errors::INCORRECT_SQL_ARG_COUNT, format!("Parameter error: {width} provided, {count} expected")).with_context("param-count", count.into()).with_context("arg-count", width.into())); }
    Ok(())
}
async fn run_prepared(
    query: PreparedQuery,
    context: Arc<QueryContext>,
    arguments: Option<BoundArgumentRow<'_>>,
    syntax: Option<Arc<MemoryReservation>>,
    claim_reads: Option<&rtdb_domain::claim::ClaimReads>,
) -> Result<QueryCursor> {
    drop(syntax);
    match arguments {
        Some(BoundArgumentRow::Arrow { batch, row, types }) => {
            if let Some(reads) = claim_reads {
                reads.record(query.transaction_claim_footprint_arrow(&context, batch, row, types)?);
            }
            query.execute_arrow_columns(context, batch.clone(), row, types).await
        }
        Some(BoundArgumentRow::Values { values, .. }) => {
            if let Some(reads) = claim_reads {
                reads.record(query.transaction_claim_footprint(&context, rtdb_eval::Parameters::Values(values)));
            }
            query.execute_columns(context, values.to_vec()).await
        }
        None => {
            if let Some(reads) = claim_reads {
                reads.record(query.transaction_claim_footprint(&context, rtdb_eval::Parameters::Values(&[])));
            }
            query.execute_columns(context, Vec::new()).await
        }
    }
}
