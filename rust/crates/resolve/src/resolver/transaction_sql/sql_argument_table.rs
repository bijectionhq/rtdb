#[path = "sql_argument_table_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sql_argument_table_step;

use std::sync::Arc;

use arrow_array::{Array, RecordBatch, StructArray, cast::AsArray};
use arrow_buffer::OffsetBuffer;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{FundedBatch, FundedColumn};
use rtdb_plan::{ColumnId, Expr, Field, NamedExpr, QualifiedTable, Relation, RelationNode, Schema};
use rtdb_query::{QueryContext, QueryCursor};
use {rtdb_value::error::{Anomaly, IncorrectKind, Kind, Result}, rtdb_storage_encoding::{id::TableRef, logical::LogicalType}};

use rtdb_columnar::documents::plain_scalar_field;
use rtdb_tx_contract::values::{SqlArguments, BoundArgumentRow};

use super::{BoundSql, StatementRun, TransactionSql, execute};
use crate::lower::dml::{Lowered, RowKind, RowWrite};
use crate::resolver::{
    check_table, mutation_encoding::{encode_argument_put, scalar_mutation_put_field}, overflow,
};
use sql_argument_table_step as step;

/// How the batched argument-table path ended: it wrote every row, or the statement's output has a shape only the
/// row-by-row path writes the way XTDB does, and nothing was written. Its errors are the statement's, except one an
/// argument row's values raise: the batch cannot tell which row, so the row-by-row path raises it again with that
/// row's `arg-idx`, as XTDB reports it.
#[derive(Debug, PartialEq, Eq)]
enum ArgumentTable {
    Applied,
    Unsupported,
}

/// The rows that a statement answers over its page of arguments.
enum ArgumentRows {
    Absent,
    Unsupported,
    Held(HeldRows),
}

/// Every batch with a row, and what the list of them charges.
struct HeldRows {
    first: FundedBatch,
    rest: Vec<FundedBatch>,
    inventory: Option<Arc<MemoryReservation>>,
}

impl TransactionSql<'_, '_> {
    pub(in crate::resolver) async fn execute_sql_arguments(&mut self, sql: BoundSql<'_>, arguments: &SqlArguments) -> Result<()> {
        let mut rows = arguments.indexed_bound_rows();
        let mut run = StatementRun::default();
        let first = batch_page(arguments).and_then(|page| rows.next().map(|row| row.map(|first| (page, first)))).transpose()?;
        if let Some((page, (index, first))) = first
            && self.execute_first_row(sql, page, index, first, &mut run).await?
        {
            return Ok(());
        }
        for row in rows {
            let (index, row) = row?;
            self.execute_sql_typed(sql, Some(row), &mut run, None)
                .await
                .map_err(|error| at_argument(error, index))?;
        }
        Ok(())
    }

    /// Whether the statement of the first row wrote the rows of the whole page. Otherwise it wrote the first row alone.
    async fn execute_first_row(
        &mut self,
        sql: BoundSql<'_>,
        page: &FundedBatch,
        index: usize,
        first: BoundArgumentRow<'_>,
        run: &mut StatementRun,
    ) -> Result<bool> {
        let (lowered, query, context) = self.plan_sql_statement(sql, Some(first), run).await.map_err(|error| at_argument(error, index))?;
        if let Lowered::Rows(RowWrite { table, input, kind: RowKind::Put { read_at }, returning: None }) = &lowered
            && let Some(argument_column) = self.argument_column(table, input.as_ref(), page)
        {
            let written = wrote_page(self.try_argument_table(
                &table.table, input.as_ref(), read_at.is_some(), argument_column, Arc::clone(&context), page,
            ).await);
            if written.map_err(|error| in_statement(error, sql))? { return Ok(true); }
        }
        self.execute_lowered(lowered, query, context, Some(first), None, None)
            .await
            .map_err(|error| at_argument(in_statement(error, sql), index))?;
        Ok(false)
    }

    /// The column that holds the argument rows, where the plan can read all of them at once.
    fn argument_column(&self, table: &QualifiedTable, input: &Relation, page: &FundedBatch) -> Option<ColumnId> {
        let same_database = table.database == self.reads.context.database;
        if !step::takes_columns(same_database, input.parameter_count(), page.as_record_batch().num_columns()) { return None; }
        step::argument_column(row_local_max_column(input)).map(ColumnId)
    }

    async fn try_argument_table(
        &mut self,
        table: &TableRef,
        input: &Relation,
        update: bool,
        argument_column: ColumnId,
        context: Arc<QueryContext>,
        page: &FundedBatch,
    ) -> Result<ArgumentTable> {
        check_table(table)?;
        // An update that may move a row of a table placed by a column deletes it at the iid it was read at, which only
        // the row-by-row path stages.
        let keyed = !self.writes.buffer.primary_key(table).is_empty();
        let placed = !keyed && self.writes.row_iids(table).locality_column().is_some();
        if !step::batch_write(keyed, placed, update) {
            return Ok(ArgumentTable::Unsupported);
        }

        let memory = &context.memory;
        let parameter = PageParameter::over(page, memory)?;
        let Some(plan) = parameter.plan(input, argument_column)? else { return Ok(ArgumentTable::Unsupported); };
        let cursor = execute(plan, Arc::clone(&context), Some(parameter.binding()), None, self.reads.claim_reads.as_deref()).await?;
        let rows = argument_rows(cursor, page.as_record_batch().num_rows(), memory).await?;
        let _charge = parameter.into_charge();
        self.apply_argument_rows(table, rows, memory)
    }

    fn apply_argument_rows(&mut self, table: &TableRef, rows: ArgumentRows, memory: &Arc<MemoryBudget>) -> Result<ArgumentTable> {
        match rows {
            ArgumentRows::Absent => Ok(ArgumentTable::Applied),
            ArgumentRows::Unsupported => Ok(ArgumentTable::Unsupported),
            ArgumentRows::Held(rows) => self.write_argument_rows(table, rows, memory),
        }
    }

    fn write_argument_rows(&mut self, table: &TableRef, rows: HeldRows, memory: &Arc<MemoryBudget>) -> Result<ArgumentTable> {
        let HeldRows { first, rest, inventory } = rows;
        let iids = self.writes.row_iids(table);
        let Some(put) = encode_argument_put(first, rest, &iids, self.writes.tx_key().system_time, memory)? else {
            return Ok(ArgumentTable::Unsupported);
        };
        drop(inventory);
        self.writes.buffer.append_batch(table, put)?;
        Ok(ArgumentTable::Applied)
    }
}

fn at_argument(error: Anomaly, index: usize) -> Anomaly {
    error.with_context("arg-idx", index.into())
}

fn in_statement(error: Anomaly, sql: BoundSql<'_>) -> Anomaly {
    error.with_context("sql", sql.text.into())
}

/// The one page of the arguments, where the statement may run once over all of it.
fn batch_page(arguments: &SqlArguments) -> Option<&FundedBatch> {
    let page = arguments.single_arrow_page()?;
    let batch = page.as_record_batch();
    let plain = batch.schema_ref().fields().iter().all(|field| plain_scalar_field(field));
    let same = arguments.types().iter().zip(arguments.execution_types()).all(|(source, target)| *source == target);
    step::batches_page(batch.num_rows(), plain, same).then_some(page)
}

/// Whether the batched path wrote the page. The batch cannot tell which argument row failed; the row-by-row path raises
/// the same error with that row's `arg-idx`, as XTDB reports it.
fn wrote_page(written: Result<ArgumentTable>) -> Result<bool> {
    match written {
        Ok(ArgumentTable::Applied) => Ok(true),
        Ok(ArgumentTable::Unsupported) => Ok(false),
        Err(error) => step::page_failure(raised_by_a_row(&error), error),
    }
}

/// The page of arguments as one parameter, a list of its rows.
struct PageParameter {
    batch: FundedBatch,
    types: [LogicalType; 1],
    /// The type of one row.
    item: LogicalType,
    charge: Arc<MemoryReservation>,
}

impl PageParameter {
    /// The parameter wraps the page's own buffers, which the page's charge already covers: only the list's two
    /// offsets and the plan's schema translation are new.
    fn over(owned_page: &FundedBatch, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let page = owned_page.as_record_batch();
        let translation = rtdb_columnar::ipc::schema_translation_bound(page.schema_ref())?;
        let charge = memory.reserve(step::parameter_bytes(translation, std::mem::size_of::<i32>()).ok_or_else(overflow)?)?;
        let fields = page
            .schema_ref()
            .fields()
            .iter()
            .enumerate()
            .map(|(index, field)| field.as_ref().clone().with_name(format!("arg_{index}")))
            .collect::<arrow_schema::Fields>();
        let documents = FundedColumn::from_struct(fields, owned_page.columns().to_vec(), None, page.num_rows())?;
        let item = Arc::new(arrow_schema::Field::new("item", documents.data_type().clone(), false));
        let offsets = OffsetBuffer::new(vec![0, i32::try_from(page.num_rows()).map_err(|_| overflow())?].into());
        let list = FundedColumn::from_list(item.clone(), (offsets, None), documents, None)?;
        let field = arrow_schema::Field::new("?_0", list.data_type().clone(), false);
        let types = [rtdb_columnar::from_field(&field)?];
        let batch = FundedBatch::from_columns(Arc::new(arrow_schema::Schema::new(vec![field])), vec![list], 1)?;
        Ok(Self { batch, types, item: rtdb_columnar::from_field(&item)?, charge })
    }

    /// `input` over the rows of the page, with the fields of `input` alone.
    fn plan(&self, input: &Relation, argument_column: ColumnId) -> Result<Option<Arc<Relation>>> {
        let element = Field {
            id: argument_column,
            name: "sql_arguments".into(),
            qualifier: None,
            qualified_only: false,
            unnamed: false,
            data_type: self.item.clone(),
        };
        let expr = Expr::Parameter {
            index: 0,
            data_type: self.types[0].clone(),
        };
        let source = Arc::new(Relation::new(
            Schema::new(vec![element.clone()])?,
            RelationNode::ColumnTable {
                expr,
                element: element.clone(),
            },
        )?);
        let outputs = input
            .schema()
            .fields()
            .iter()
            .map(|field| NamedExpr {
                field: field.clone(),
                expr: field.expression(),
            })
            .collect();
        bind_argument_table(input, &source, &element)?.map(|bound| bound.project(outputs).map(Arc::new)).transpose()
    }

    fn binding(&self) -> BoundArgumentRow<'_> {
        BoundArgumentRow::Arrow {
            batch: &self.batch,
            row: 0,
            types: &self.types,
        }
    }

    /// Lets the page go. The plan keeps its translation of the schema until the rows are written.
    fn into_charge(self) -> Arc<MemoryReservation> {
        self.charge
    }
}

/// Reads all that `cursor` answers for a page of `count` arguments, or stops at a batch that only the row-by-row path writes.
async fn argument_rows(mut cursor: QueryCursor, count: usize, memory: &Arc<MemoryBudget>) -> Result<ArgumentRows> {
    let Some(first) = next_rows(&mut cursor).await? else { return Ok(ArgumentRows::Absent); };
    if !starts_table(first.as_record_batch()) { return Ok(ArgumentRows::Unsupported); }
    collect_continuations(cursor, first, count, memory).await
}

async fn collect_continuations(mut cursor: QueryCursor, first: FundedBatch, count: usize, memory: &Arc<MemoryBudget>) -> Result<ArgumentRows> {
    let mut inventory = None;
    let mut rest = Vec::new();
    while let Some(output) = next_rows(&mut cursor).await? {
        if !continues_table(first.as_record_batch(), output.as_record_batch()) { return Ok(ArgumentRows::Unsupported); }
        if inventory.is_none() { inventory = Some(reserve_inventory(count, memory)?); }
        rest.push(output);
    }
    Ok(ArgumentRows::Held(HeldRows { first, rest, inventory }))
}

/// The next batch with a row in it.
async fn next_rows(cursor: &mut QueryCursor) -> Result<Option<FundedBatch>> {
    while let Some(output) = cursor.next_batch().await? {
        if output.as_record_batch().num_rows() != 0 { return Ok(Some(output)); }
    }
    Ok(None)
}

fn reserve_inventory(count: usize, memory: &Arc<MemoryBudget>) -> Result<Arc<MemoryReservation>> {
    memory.reserve(step::inventory_bytes(count, std::mem::size_of::<FundedBatch>()).ok_or_else(overflow)?)
}

/// Whether the batched path may write a table that starts with `batch`. The serial writer's declarations differ between a
/// null-only row and a populated row.
fn starts_table(batch: &RecordBatch) -> bool {
    let Some(doc) = argument_put_document(batch) else { return false; };
    doc.fields().iter().all(|field| scalar_mutation_put_field(field))
        && doc.columns().iter().all(|column| step::has_one_kind(column.null_count(), column.len()))
}

/// Whether `batch` has the schema of `first`, and its columns are null where those of `first` are.
fn continues_table(first: &RecordBatch, batch: &RecordBatch) -> bool {
    let Some((initial, doc)) = argument_put_document(first).zip(argument_put_document(batch)) else { return false; };
    batch.schema_ref() == first.schema_ref()
        && doc.columns().iter().zip(initial.columns())
            .all(|(column, initial)| step::keeps_kind(initial.null_count(), column.null_count(), column.len()))
}

/// Whether `error` is one an argument row's own values raise, rather than an unsupported feature, cancellation,
/// exhaustion, limit or a fault.
fn raised_by_a_row(error: &Anomaly) -> bool {
    let limited = matches!(error.kind, Kind::Incorrect(IncorrectKind::LimitExceeded(_)));
    step::is_of_a_row(matches!(error.kind, Kind::Incorrect(_)), limited)
}

fn argument_put_document(batch: &RecordBatch) -> Option<&StructArray> {
    let doc = batch.column_by_name("doc")?.as_struct_opt()?;
    (doc.null_count() == 0).then_some(doc)
}

fn row_local_max_column(input: &Relation) -> Option<u32> {
    if !answers_by_row(input) { return None; }
    let maximum = input.schema().fields().iter().fold(0, |maximum, field| step::higher(maximum, field.id.0));
    input.children().into_iter().try_fold(maximum, |maximum, child| {
        row_local_max_column(child).map(|id| step::higher(maximum, id))
    })
}

/// Whether the node itself, without its inputs, answers each argument row alone and the same way every time.
fn answers_by_row(input: &Relation) -> bool {
    let (values, passes) = match input.node() {
        RelationNode::Values { rows } => (Some(rows.len()), false),
        RelationNode::Project { .. }
        | RelationNode::Rename { .. }
        | RelationNode::Extend { .. }
        | RelationNode::Filter { .. } => (None, true),
        _ => (None, false),
    };
    let changes = input.expressions().iter().any(|expr| expr.volatility() >= rtdb_plan::Volatility::Stable);
    step::is_row_local(values, passes, changes)
}

/// `expr` with each parameter read from the field of `element` that holds it.
fn bind_expression(expr: &Expr, element: &Field) -> Expr {
    let mut bound = expr.clone();
    bound.rewrite(&mut |expr| {
        if let Expr::Parameter { index, .. } = expr {
            let name = format!("arg_{index}");
            let data_type = rtdb_plan::field_type(&element.data_type, &name);
            *expr = Expr::Field {
                expr: Box::new(element.expression()),
                name,
                data_type,
            };
        }
    });
    bound
}

fn bind_field(field: &Field, expr: &Expr, element: &Field) -> NamedExpr {
    NamedExpr {
        field: field.clone(),
        expr: bind_expression(expr, element),
    }
}

fn bind_named(expressions: &[NamedExpr], element: &Field) -> Vec<NamedExpr> {
    expressions.iter().map(|named| bind_field(&named.field, &named.expr, element)).collect()
}

/// The expressions of a projection, which hands the argument row on to the nodes above it.
fn bind_projection(expressions: &[NamedExpr], element: &Field) -> Vec<NamedExpr> {
    let mut bound = bind_named(expressions, element);
    bound.push(NamedExpr {
        field: element.clone(),
        expr: element.expression(),
    });
    bound
}

/// The one row of values over the argument table `source`.
fn bind_values(input: &Relation, rows: &[Vec<Expr>], source: &Arc<Relation>, element: &Field) -> Result<Option<Relation>> {
    let [row] = rows else { return Ok(None); };
    let expressions = input.schema().fields().iter().zip(row).map(|(field, expr)| bind_field(field, expr, element)).collect();
    Arc::clone(source).extend(expressions).map(Some)
}

/// `input` over the argument table `source`, or `None` where `input` is no row-local plan.
fn bind_argument_table(input: &Relation, source: &Arc<Relation>, element: &Field) -> Result<Option<Arc<Relation>>> {
    match input.node() {
        RelationNode::Values { rows } => Ok(bind_values(input, rows, source, element)?.map(Arc::new)),
        RelationNode::Filter { input, predicate } => {
            let below = bind_argument_table(input, source, element)?;
            below.map(|bound| bound.filter(bind_expression(predicate, element)).map(Arc::new)).transpose()
        }
        node => bind_unary(node, source, element),
    }
}

fn bind_unary(node: &RelationNode, source: &Arc<Relation>, element: &Field) -> Result<Option<Arc<Relation>>> {
    let below = |input: &Relation| bind_argument_table(input, source, element);
    let bound = match node {
        RelationNode::Project { input, expressions } | RelationNode::Rename { input, expressions, .. } =>
            below(input)?.map(|bound| bound.project(bind_projection(expressions, element))).transpose()?,
        RelationNode::Extend { input, expressions } =>
            below(input)?.map(|bound| bound.extend(bind_named(expressions, element))).transpose()?,
        _ => None,
    };
    Ok(bound.map(Arc::new))
}

#[cfg(test)]
mod tests {
    use rtdb_value::error::LimitKind;
    use super::*;

    #[test]
    fn only_a_row_error_runs_the_statement_again_row_by_row() {
        assert!(raised_by_a_row(&Anomaly::from_code(rtdb_value::error::Code::new("rtdb.lang/division-by-zero", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid)), "division by zero")));
        assert!(!raised_by_a_row(&Anomaly::from_code(rtdb_value::error::Code::new("rtdb.test/unsupported", rtdb_value::error::Kind::Unsupported(rtdb_value::error::UnsupportedKind::Unsupported)), "unsupported")));
        let exhausted = Anomaly::from_code(rtdb_value::error::Code::new("rtdb/memory-budget-exceeded", rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted)), "no room");
        assert!(!raised_by_a_row(&exhausted));
        for limit in [LimitKind::Configuration, LimitKind::Program] {
            let limited = Anomaly::from_code(rtdb_value::error::Code::new("rtdb.test/limit", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::LimitExceeded(limit))), "limit exceeded");
            assert!(!raised_by_a_row(&limited));
        }
        assert!(!raised_by_a_row(&Anomaly::from_code(rtdb_value::error::Code::new("rtdb/cancelled", rtdb_value::error::Kind::Interrupted(rtdb_value::error::InterruptedKind::Cancelled)), "cancelled")));
        assert!(!raised_by_a_row(&Anomaly::from_code(rtdb_columnar::errors::MUTATION_SCHEMA, "bad schema")));
    }
}
