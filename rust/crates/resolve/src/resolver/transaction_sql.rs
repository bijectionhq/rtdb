use std::{collections::BTreeSet, sync::Arc};

use arrow_array::Array;
use rtdb_budget::memory::MemoryReservation;
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_query::{PreparedQuery, QueryContext, QueryCursor};
use rtdb_tx::{ArrowDocuments, values::BoundArgumentRow};
use rtdb_value::{error::{Anomaly, AnomalyCategory, ConflictKind, Kind, Result}, id::{Iid, TableRef}, time::Interval, logical::LogicalType, ordered::StructFields, timestamp::Timestamp, value::Value};

use super::{
    check_table, interval,
    mutation_encoding::{self, Tombstone, mutation_column}, mutation_plans::MutationPlans,
    overflow, time_value, transaction_reads::TransactionReads,
    transaction_writes::TransactionWrites,
};

fn assert_failed(message: String) -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb.resolve/assert-failed", message).with_kind(Kind::Conflict(ConflictKind::OptimisticConflict))
}

mod sql_argument_table;

enum MutationKind {
    Put,
    Tombstone(Tombstone),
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

    pub(super) async fn execute_sql(&mut self, sql: &str, arguments: Option<&[Value]>) -> Result<()> {
        self.execute_sql_typed(sql, arguments.map(|values| BoundArgumentRow::Values { values, types: None }), &mut None).await
    }

    /// `planned` carries one operation's mutation from each argument row to the next, which reuses it while the
    /// transaction's catalog answers the planning's lookups the same.
    async fn execute_sql_typed(&mut self, sql: &str, arguments: Option<BoundArgumentRow<'_>>, planned: &mut Option<PlannedMutation>) -> Result<()> {
        let (mutation, query, context) = self.plan_sql_mutation(sql, arguments, planned)?;
        self.execute_mutation(mutation, query, context, arguments, None).await.map_err(|error| error.with_context("sql", sql.into()))
    }

    fn plan_sql_mutation(&self, sql: &str, arguments: Option<BoundArgumentRow<'_>>, planned: &mut Option<PlannedMutation>)
        -> Result<(crate::lower::mutation::Mutation, Option<PreparedQuery>, Arc<QueryContext>)> {
        self.reads.context.check_cancelled()?;
        // A statement whose plan reads no table can't see the transaction's own writes, so it skips extending the snapshot with them.
        let own = (!planned.as_ref().is_some_and(|planned| !planned.reads)).then_some(&*self.writes);
        let context = self.reads.context_with(own, self.decision_time, Arc::clone(&self.reads.context.side_indexes))?;
        let parameter_types = match arguments {
            Some(BoundArgumentRow::Values { types: Some(types), .. } | BoundArgumentRow::Arrow { types, .. }) =>
                types.iter().map(rtdb_columnar::execution_type).enumerate().collect(),
            Some(BoundArgumentRow::Values { values, .. }) =>
                values.iter().enumerate().map(|(index, value)| (index, rtdb_columnar::execution_type(&value.logical_type()))).collect(),
            None => Default::default(),
        };
        let options = rtdb_sql::PrepareOptions { parameter_types, default_timezone: context.timezone.clone(), generate_series_end_exclusive: context.options.generate_series_end_exclusive, ..Default::default() };
        let with_sql = |error: Anomaly| error.with_context("sql", sql.into());
        if planned.is_none() && let Some(plans) = &self.plans { *planned = plans.get(sql); }
        let reused = match planned.as_ref().filter(|planned| planned.options == options) {
            Some(planned) if planned.lookups.replay(&context.catalog).map_err(with_sql)? => Some((planned.mutation.clone(), planned.query.clone())),
            _ => None,
        };
        let (mutation, query) = match reused {
            Some(reused) => reused,
            None => {
                let recording = rtdb_plan::RecordingCatalog::new(&context.catalog);
                // Planning into its own scope shows whether the plan retains any memory, which would keep it to this transaction.
                let planning = context.memory.scope();
                let mutation = crate::lower::mutation::prepare_tx_in(sql, &recording, &options, &planning).map_err(with_sql)?;
                let retained_bytes = planning.used_bytes();
                *planned = recording.finish().map(|lookups| PlannedMutation { options, lookups, reads: reads_tables(&mutation), mutation: mutation.clone(), query: None });
                if let (Some(plans), Some(planned)) = (&self.plans, planned.as_ref()) { plans.remember(sql, planned, retained_bytes); }
                (mutation, None)
            }
        };
        Ok((mutation, query, context))
    }

    /// `query` is `mutation`'s input already prepared, where its planning prepared one.
    async fn execute_mutation(&mut self, mutation: crate::lower::mutation::Mutation, query: Option<PreparedQuery>, context: Arc<QueryContext>, arguments: Option<BoundArgumentRow<'_>>, syntax: Option<Arc<MemoryReservation>>) -> Result<()> {
        use crate::lower::mutation::Mutation;
        if let Some(reads) = &self.reads.claim_reads
            && !matches!(&mutation, Mutation::Put { .. } | Mutation::Patch { .. } | Mutation::Delete { .. }
                | Mutation::Erase { .. } | Mutation::Assert { .. })
        {
            reads.record_database();
        }
        let (table, input, kind) = match mutation {
            Mutation::Put { table, input } => (Some(table), input, MutationKind::Put),
            Mutation::Patch { table, input } => {
                if table.database != self.reads.context.database { return Err(rtdb_plan::table_not_found("Mutation cannot write to another database")); }
                check_table(&table.table)?;
                let cursor = match query {
                    Some(query) => execute_prepared(&input, query, context, arguments, syntax, self.reads.claim_reads.as_deref()).await?,
                    None => execute(input, context, arguments, syntax, self.reads.claim_reads.as_deref()).await?,
                };
                // The document patch prepares a put through this dispatcher.
                return Box::pin(self.patch_sql_documents(&table.table, cursor)).await;
            }
            Mutation::Delete { table, input } => (Some(table), input, MutationKind::Tombstone(Tombstone::Delete)),
            Mutation::Erase { table, input } => (Some(table), input, MutationKind::Tombstone(Tombstone::Erase)),
            Mutation::Assert { input, message } => {
                let mut cursor = execute(input, context, arguments, syntax, self.reads.claim_reads.as_deref()).await?;
                while let Some(batch) = cursor.next_batch().await? {
                    if batch.num_rows() > 0 { return Ok(()); }
                }
                return Err(assert_failed(message.unwrap_or_else(|| "Assert failed".into())));
            }
            Mutation::CreateTable { table, columns, placement } => {
                let table = table.table;
                self.writes.declare_table(table.clone(), columns.iter().map(|(name, _)| name.clone()))?;
                if !placement.is_home() { self.writes.buffer.declare_placement(table.clone(), placement)?; }
                return self.writes.buffer.record_sql_declaration(&table, &columns);
            },
            Mutation::CreateSearchIndex { name, table, columns, analyzer, history, if_not_exists } => {
                if table.database != self.reads.context.database { return Err(rtdb_plan::table_not_found("A search index cannot cover another database's table")); }
                if TableRef::retired_owned_schema(&table.table.schema) { check_table(&table.table)?; }
                rtdb_format::derived::IndexDeclaration::validate_name(&name)?;
                if if_not_exists && self.writes.buffer.index_declaration_by_name(&name).is_some() { return Ok(()); }
                let kind = rtdb_format::derived::KindId::literal("search");
                let options = std::collections::BTreeMap::from([
                    ("analyzer".into(), Value::Utf8(analyzer.name().into())),
                    ("history".into(), Value::Bool(history)),
                ]);
                let codec = self.reads.context.side_indexes.spec(&kind).ok_or_else(|| {
                    Anomaly::unsupported("rtdb.side-index/unknown-kind", "No search side-index spec codec is registered")
                })?;
                let spec = codec.validate(&table.table, &name, &columns, &[], &options)?;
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
            Mutation::DropSearchIndex { name } => {
                rtdb_format::derived::IndexDeclaration::validate_name(&name)?;
                let kind = rtdb_format::derived::KindId::literal("search");
                let Some(existing) = self.writes.buffer.index_declaration_by_name(&name)
                    .filter(|decl| decl.kind == kind)
                else {
                    return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb.resolve/index-not-found", format!("Index {name} does not exist")));
                };
                self.writes.buffer.drop_index(existing.table, name);
                return Ok(());
            }
            Mutation::CreateOrderedIndex { name, table, columns, if_not_exists } => {
                if table.database != self.reads.context.database { return Err(rtdb_plan::table_not_found("An ordered index must cover a table in this database")); }
                check_table(&table.table)?;
                rtdb_format::derived::IndexDeclaration::validate_name(&name)?;
                if self.writes.buffer.index_declaration_by_name(&name).is_some() {
                    if if_not_exists { return Ok(()); }
                    return Err(Anomaly::incorrect("rtdb.resolve/index-already-exists", format!("Index {name} already exists")));
                }
                let kind = rtdb_format::derived::KindId::literal("ordered-index");
                let codec = self.reads.context.side_indexes.spec(&kind).ok_or_else(|| {
                    Anomaly::unsupported("rtdb.side-index/unknown-kind", "No ordered-index spec codec is registered")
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
            Mutation::DropOrderedIndex { name } => {
                rtdb_format::derived::IndexDeclaration::validate_name(&name)?;
                let kind = rtdb_format::derived::KindId::literal("ordered-index");
                let Some(existing) = self.writes.buffer.index_declaration_by_name(&name)
                    .filter(|decl| decl.kind == kind)
                else {
                    return Err(Anomaly::incorrect("rtdb.resolve/index-not-found", format!("Index {name} does not exist")));
                };
                self.writes.buffer.drop_index(existing.table, name);
                return Ok(());
            }
            Mutation::CreateVectorIndex { name, table, column, partition, dimensions, method, recall, if_not_exists } => {
                if table.database != self.reads.context.database { return Err(rtdb_plan::table_not_found("A vector index must cover a table in this database")); }
                check_table(&table.table)?;
                rtdb_format::derived::IndexDeclaration::validate_name(&name)?;
                if self.writes.buffer.index_declaration_by_name(&name).is_some() {
                    if if_not_exists { return Ok(()); }
                    return Err(Anomaly::incorrect("rtdb.resolve/index-already-exists", format!("Index {name} already exists")));
                }
                let kind = rtdb_format::derived::KindId::literal("vector");
                let columns = vec![column];
                let options = std::collections::BTreeMap::from([
                    ("dimensions".into(), Value::I64(dimensions)),
                    ("method".into(), Value::Utf8(method.to_ascii_lowercase())),
                    ("recall".into(), Value::F64(recall)),
                ]);
                let codec = self.reads.context.side_indexes.spec(&kind).ok_or_else(|| {
                    Anomaly::unsupported("rtdb.side-index/unknown-kind", "No vector side-index spec codec is registered")
                })?;
                let spec = codec.validate(&table.table, &name, &columns, &partition, &options)?;
                let generation = u64::try_from(self.writes.tx_key().tx_id.0).unwrap_or(0);
                return self.writes.buffer.declare_index(rtdb_format::derived::IndexDeclaration {
                    table: table.table,
                    name,
                    kind,
                    columns,
                    partition_columns: partition,
                    generation,
                    spec,
                });
            }
            Mutation::DropVectorIndex { name } => {
                rtdb_format::derived::IndexDeclaration::validate_name(&name)?;
                let kind = rtdb_format::derived::KindId::literal("vector");
                let Some(existing) = self.writes.buffer.index_declaration_by_name(&name)
                    .filter(|decl| decl.kind == kind)
                else {
                    return Err(Anomaly::incorrect("rtdb.resolve/index-not-found", format!("Index {name} does not exist")));
                };
                self.writes.buffer.drop_index(existing.table, name);
                return Ok(());
            }
            Mutation::GrantRole { user, role, revoke } => {
                if self.reads.context.database != "xtdb" { return Err(Anomaly::incorrect("rtdb.resolve/role-membership-non-primary", "Role membership can only be managed on the primary 'xtdb' database.").with_context("db", self.reads.context.database.clone().into())); }
                self.reads.context.authorization.check_role_membership(&self.reads.context.database, self.reads.options.user.as_deref())?;
                use sha2::{Digest, Sha256};
                let length = i32::try_from(user.len()).map_err(|_| overflow())?;
                let mut hash = Sha256::new();
                hash.update(length.to_be_bytes());
                hash.update(user.as_bytes());
                hash.update(role.as_bytes());
                let digest = hash.finalize();
                let iid = Iid::from_slice(&digest[..16])?;
                let operation = if revoke { StoredOperation::Delete } else { StoredOperation::Put(StructFields::from([("user".into(), Value::Utf8(user)), ("role".into(), Value::Utf8(role))])) };
                return self.writes.buffer.append(TableRef::new("xt", "role_membership"), StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid, system_from: self.writes.tx_key().system_time, valid_time: interval(self.writes.tx_key().system_time, Timestamp::MAX)?, operation, recency: None });
            }
        };
        let table = table.ok_or_else(|| Anomaly::fault("rtdb.tx/mutation-table", "Mutation has no target"))?;
        if table.database != self.reads.context.database { return Err(rtdb_plan::table_not_found("Mutation cannot write to another database")); }
        check_table(&table.table)?;
        let mut cursor = match query {
            Some(query) => execute_prepared(&input, query, context, arguments, syntax, self.reads.claim_reads.as_deref()).await?,
            None => execute(input, context, arguments, syntax, self.reads.claim_reads.as_deref()).await?,
        };
        let memory = &self.reads.context.memory;
        while let Some(batch) = cursor.next_batch().await? {
            match kind {
                MutationKind::Put => {
                    let rows = self.writes.row_iids(&table.table);
                    mutation_encoding::stage_put(&mut self.writes.buffer, &table.table, &rows, &batch, memory)?
                }
                MutationKind::Tombstone(tombstone) => {
                    mutation_encoding::stage_tombstones(&mut self.writes.buffer, &table.table, batch.as_record_batch(), tombstone, memory)?;
                }
            }
        }
        Ok(())
    }

    /// Patches the documents a SQL PATCH's input yields over the valid time it evaluated, as a document patch does.
    async fn patch_sql_documents(&mut self, table: &TableRef, mut cursor: QueryCursor) -> Result<()> {
        let mut rows: Vec<StructFields<Value>> = Vec::new();
        let mut valid = None;
        while let Some(page) = cursor.next_batch().await? {
            let batch = page.as_record_batch();
            let documents = mutation_column(batch, "doc")?;
            let from = mutation_column(batch, "_valid_from")?;
            let to = mutation_column(batch, "_valid_to")?;
            for row in 0..batch.num_rows() {
                if valid.is_none() { valid = Some((from.time(row, Timestamp::MIN)?, to.time(row, Timestamp::MAX)?)); }
                let Value::Struct(document) = documents.read(row)? else {
                    return Err(Anomaly::fault("rtdb.tx/mutation-document", "Patch mutation has no document"));
                };
                rows.push(document.iter().filter(|(_, value)| !matches!(value, Value::Undefined))
                    .map(|(name, value)| (name.clone(), value.clone())).collect());
            }
        }
        drop(cursor);
        let Some((from, to)) = valid else { return Ok(()); };
        let documents = rtdb_tx::Documents::new(rows, &self.reads.context.memory)?;
        self.patch_documents(table, &documents, Some(from), Some(to)).await
    }

    pub(super) async fn patch_documents(&mut self, table: &TableRef, documents: &rtdb_tx::Documents, from: Option<Timestamp>, to: Option<Timestamp>) -> Result<()> {
        let documents = rtdb_tx::source::owned_row_documents(documents, &self.reads.context.memory)?;
        self.patch_arrow_documents(table, &documents, from, to).await
    }

    pub(super) async fn patch_arrow_documents(&mut self, table: &TableRef, documents: &ArrowDocuments, from: Option<Timestamp>, to: Option<Timestamp>) -> Result<()> {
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
            return Err(Anomaly::fault("rtdb.tx/patch-parameters", "Patch argument has no documents"));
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
        let context = self.reads.context_with(Some(&*self.writes), self.writes.tx_key().system_time, Arc::clone(&self.reads.context.side_indexes))?;
        if let Some(reads) = &self.reads.claim_reads { reads.record_iids(table, &iids); }
        let temporal = TemporalFilter::FromTo {
            from: Expr::Literal(time_value(valid.lower())),
            to: Expr::Literal(time_value(valid.upper())),
        };
        let table = QualifiedTable { database: self.reads.context.database.clone(), table: table.clone() };
        let mutation = crate::lower::mutation::prepare_patch(table, input, temporal, Some(iids), &context.catalog)?;
        Box::pin(self.execute_mutation(mutation, None, context, arguments, None)).await
    }
}

/// A mutation planned for one argument row, and what its planning read from the catalog.
#[derive(Clone)]
pub(super) struct PlannedMutation {
    pub(super) options: rtdb_sql::PrepareOptions,
    pub(super) lookups: rtdb_plan::CatalogLookups,
    pub(super) reads: bool,
    pub(super) mutation: crate::lower::mutation::Mutation,
    pub(super) query: Option<PreparedQuery>,
}

/// Whether a mutation's input may read the transaction's own writes: anything but literal rows and the expressions over
/// them may, and so may an expression that resolves a relation through the catalog.
fn reads_tables(mutation: &crate::lower::mutation::Mutation) -> bool {
    fn reads(relation: &rtdb_plan::Relation) -> bool {
        use rtdb_plan::RelationNode as N;
        !matches!(relation.node(), N::Values { .. } | N::LiteralPages { .. } | N::ArrowLiteralPages { .. } | N::Project { .. } | N::Extend { .. } | N::Rename { .. } | N::Filter { .. })
            || relation.expressions().into_iter().any(|expr| expr.volatility() >= rtdb_lang::Volatility::Stable)
            || relation.children().into_iter().any(|child| reads(child))
    }
    match mutation {
        crate::lower::mutation::Mutation::Put { input, .. } | crate::lower::mutation::Mutation::Patch { input, .. } | crate::lower::mutation::Mutation::Delete { input, .. }
        | crate::lower::mutation::Mutation::Erase { input, .. } => reads(input),
        _ => true,
    }
}

async fn execute(
    input: Arc<rtdb_plan::Relation>,
    context: Arc<QueryContext>,
    arguments: Option<BoundArgumentRow<'_>>,
    syntax: Option<Arc<MemoryReservation>>,
    claim_reads: Option<&rtdb_keys::claim_reads::ClaimReads>,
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
    claim_reads: Option<&rtdb_keys::claim_reads::ClaimReads>,
) -> Result<QueryCursor> {
    check_argument_count(input, arguments)?;
    run_prepared(query, context, arguments, syntax, claim_reads).await
}

fn check_argument_count(input: &rtdb_plan::Relation, arguments: Option<BoundArgumentRow<'_>>) -> Result<()> {
    let count = input.parameter_count();
    if arguments.is_none() && count != 0 { return Err(Anomaly::incorrect("rtdb.resolve/missing-sql-args", "Arguments list was expected but not provided").with_context("param-count", count.into())); }
    let width = arguments.map_or(0, BoundArgumentRow::width);
    if width != count { return Err(Anomaly::incorrect("rtdb.resolve/incorrect-sql-arg-count", format!("Parameter error: {width} provided, {count} expected")).with_context("param-count", count.into()).with_context("arg-count", width.into())); }
    Ok(())
}
async fn run_prepared(
    query: PreparedQuery,
    context: Arc<QueryContext>,
    arguments: Option<BoundArgumentRow<'_>>,
    syntax: Option<Arc<MemoryReservation>>,
    claim_reads: Option<&rtdb_keys::claim_reads::ClaimReads>,
) -> Result<QueryCursor> {
    drop(syntax);
    match arguments {
        Some(BoundArgumentRow::Arrow { batch, row, types }) => {
            if let Some(reads) = claim_reads {
                reads.record(query.transaction_claim_footprint_arrow(&context, batch, row, types)?);
            }
            query.execute_arrow_columns(context, batch.clone(), row, types, None).await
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
