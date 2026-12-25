use std::sync::Arc;

use arrow_array::{Array, RecordBatch, StructArray, cast::AsArray};
use arrow_buffer::OffsetBuffer;
use rtdb_columnar::{FundedBatch, FundedColumn};
use rtdb_plan::{ColumnId, Expr, Field, NamedExpr, Relation, RelationNode, Schema};
use rtdb_query::QueryContext;
use rtdb_value::{error::{Anomaly, IncorrectKind, Kind, Result}, id::TableRef};

use rtdb_columnar::documents::plain_scalar_field;
use rtdb_tx::{SqlArguments, values::BoundArgumentRow};

use super::{BoundSql, TransactionSql, execute};
use crate::lower::dml::{Lowered, RowKind, RowWrite};
use crate::resolver::{
    check_table, mutation_encoding::{encode_argument_put, scalar_mutation_put_field}, overflow,
};

/// How the batched argument-table path ended: it wrote every row, or the statement's output has a shape only the
/// row-by-row path writes the way XTDB does, and nothing was written. Its errors are the statement's, except one an
/// argument row's values raise: the batch cannot tell which row, so the row-by-row path raises it again with that
/// row's `arg-idx`, as XTDB reports it.
#[derive(Debug, PartialEq, Eq)]
enum ArgumentTable {
    Applied,
    Unsupported,
}

impl TransactionSql<'_, '_> {
    pub(in crate::resolver) async fn execute_sql_arguments(&mut self, sql: BoundSql<'_>, arguments: &SqlArguments) -> Result<()> {
        let mut rows = arguments.indexed_bound_rows();
        let mut run = super::StatementRun::default();
        if let Some(page) = arguments.single_arrow_page()
            && page.as_record_batch().num_rows() > 1
            && page
                .as_record_batch()
                .schema_ref()
                .fields()
                .iter()
                .all(|field| plain_scalar_field(field))
            && arguments
                .types()
                .iter()
                .zip(arguments.execution_types())
                .all(|(source, target)| *source == target)
            && let Some((index, first)) = rows.next().transpose()?
        {
            let at_argument = |error: Anomaly| error.with_context("arg-idx", index.into());
            let (lowered, query, context) = self.plan_sql_statement(sql, Some(first), &mut run).await.map_err(at_argument)?;
            if let Lowered::Rows(RowWrite { table, input, kind: RowKind::Put { read_at }, returning: None }) = &lowered
                && table.database == self.reads.context.database
                && input.parameter_count() == page.as_record_batch().num_columns()
                && let Some(maximum) = row_local_max_column(input.as_ref())
                && let Some(argument_column) = maximum.checked_add(1).map(ColumnId)
            {
                match self
                    .try_argument_table(
                        &table.table,
                        input.as_ref(),
                        read_at.is_some(),
                        argument_column,
                        Arc::clone(&context),
                        page,
                    )
                    .await
                {
                    Ok(ArgumentTable::Applied) => return Ok(()),
                    Ok(ArgumentTable::Unsupported) => {}
                    // The batch cannot tell which argument row failed; the row-by-row path raises the same error
                    // with that row's `arg-idx`, as XTDB reports it.
                    Err(error) if raised_by_a_row(&error) => {}
                    Err(error) => return Err(error.with_context("sql", sql.text.into())),
                }
            }
            self.execute_lowered(lowered, query, context, Some(first), None, None)
                .await
                .map_err(|error| at_argument(error.with_context("sql", sql.text.into())))?;
        }
        for row in rows {
            let (index, row) = row?;
            self.execute_sql_typed(sql, Some(row), &mut run, None)
                .await
                .map_err(|error| error.with_context("arg-idx", index.into()))?;
        }
        Ok(())
    }

    async fn try_argument_table(
        &mut self,
        table: &TableRef,
        input: &Relation,
        update: bool,
        argument_column: ColumnId,
        context: Arc<QueryContext>,
        owned_page: &FundedBatch,
    ) -> Result<ArgumentTable> {
        check_table(table)?;
        // An update that may move a row of a table placed by a column deletes it at the iid it was read at, which only
        // the row-by-row path stages.
        if self.writes.row_iids(table).locality_column().is_some() && update {
            return Ok(ArgumentTable::Unsupported);
        }

        let memory = &context.memory;
        let page = owned_page.as_record_batch();
        // The parameter wraps the page's own buffers, which the page's charge already covers: only the list's two
        // offsets and the plan's schema translation are new.
        let new_bytes = rtdb_columnar::ipc::schema_translation_bound(page.schema_ref())?
            .checked_add(2 * std::mem::size_of::<i32>())
            .ok_or_else(overflow)?;
        let _new = memory.reserve(new_bytes)?;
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
        let parameter = FundedBatch::from_columns(Arc::new(arrow_schema::Schema::new(vec![field])), vec![list], 1)?;
        let element = Field {
            id: argument_column,
            name: "sql_arguments".into(),
            qualifier: None,
            qualified_only: false,
            unnamed: false,
            data_type: rtdb_columnar::from_field(&item)?,
        };
        let expr = Expr::Parameter {
            index: 0,
            data_type: types[0].clone(),
        };
        let source = Arc::new(Relation::new(
            Schema::new(vec![element.clone()])?,
            RelationNode::ColumnTable {
                expr,
                element: element.clone(),
            },
        )?);
        let Some(plan) = bind_argument_table(input, &source, &element)? else { return Ok(ArgumentTable::Unsupported); };
        let plan = Arc::new(
            plan.project(
                input
                    .schema()
                    .fields()
                    .iter()
                    .map(|field| NamedExpr {
                        field: field.clone(),
                        expr: field.expression(),
                    })
                    .collect(),
            )?,
        );

        let binding = BoundArgumentRow::Arrow {
            batch: &parameter,
            row: 0,
            types: &types,
        };
        let mut cursor = execute(plan, Arc::clone(&context), Some(binding), None, self.reads.claim_reads.as_deref()).await?;
        let first = loop {
            let Some(output) = cursor.next_batch().await? else { return Ok(ArgumentTable::Applied); };
            if output.as_record_batch().num_rows() != 0 {
                break output;
            }
        };
        let Some(first_doc) = argument_put_document(first.as_record_batch()) else {
            return Ok(ArgumentTable::Unsupported);
        };
        // The serial writer's declarations differ between a null-only row and a populated row.
        if !first_doc.fields().iter().all(|field| scalar_mutation_put_field(field))
            || first_doc
                .columns()
                .iter()
                .any(|column| column.null_count() != 0 && column.null_count() != column.len())
        {
            return Ok(ArgumentTable::Unsupported);
        }

        let mut inventory = None;
        let mut rest = Vec::new();
        while let Some(output) = cursor.next_batch().await? {
            let batch = output.as_record_batch();
            if batch.num_rows() == 0 {
                continue;
            }
            let Some(doc) = argument_put_document(batch) else { return Ok(ArgumentTable::Unsupported); };
            if batch.schema_ref() != first.as_record_batch().schema_ref()
                || !doc.columns().iter().zip(first_doc.columns()).all(|(column, initial)| {
                    let expected_nulls = if initial.null_count() == 0 { 0 } else { column.len() };
                    column.null_count() == expected_nulls
                })
            {
                return Ok(ArgumentTable::Unsupported);
            }
            if inventory.is_none() {
                let bytes = page.num_rows().checked_mul(std::mem::size_of::<FundedBatch>() * 2)
                    .ok_or_else(overflow)?;
                inventory = Some(memory.reserve(bytes)?);
            }
            rest.push(output);
        }
        drop(cursor);
        drop(parameter);
        let rows = self.writes.row_iids(table);
        let Some(put) = encode_argument_put(first, rest, &rows, self.writes.tx_key().system_time, memory)? else {
            return Ok(ArgumentTable::Unsupported);
        };
        drop(inventory);
        self.writes.buffer.append_batch(table, put)?;
        Ok(ArgumentTable::Applied)
    }
}

/// Whether `error` is one an argument row's own values raise, rather than an unsupported feature, cancellation,
/// exhaustion, limit or a fault.
fn raised_by_a_row(error: &Anomaly) -> bool {
    matches!(error.kind, Kind::Incorrect(_))
        && !matches!(error.kind, Kind::Incorrect(IncorrectKind::LimitExceeded(_)))
}

fn argument_put_document(batch: &RecordBatch) -> Option<&StructArray> {
    let doc = batch.column_by_name("doc")?.as_struct_opt()?;
    (doc.null_count() == 0).then_some(doc)
}

fn row_local_max_column(input: &Relation) -> Option<u32> {
    let supported = match input.node() {
        RelationNode::Values { rows } => rows.len() == 1,
        RelationNode::Project { .. }
        | RelationNode::Rename { .. }
        | RelationNode::Extend { .. }
        | RelationNode::Filter { .. } => true,
        _ => false,
    };
    if !supported
        || input
            .expressions()
            .iter()
            .any(|expr| expr.volatility() >= rtdb_plan::Volatility::Stable)
    {
        return None;
    }
    let maximum = input.schema().fields().iter().map(|field| field.id.0).max().unwrap_or(0);
    input.children().into_iter().try_fold(maximum, |maximum, child| {
        row_local_max_column(child).map(|id| maximum.max(id))
    })
}

/// `input` over the argument table `source`, or `None` where `input` is no row-local plan.
fn bind_argument_table(input: &Relation, source: &Arc<Relation>, element: &Field) -> Result<Option<Arc<Relation>>> {
    let bind = |mut expr: Expr| {
        expr.rewrite(&mut |expr| {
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
        expr
    };
    let named = |expr: &NamedExpr| NamedExpr {
        field: expr.field.clone(),
        expr: bind(expr.expr.clone()),
    };
    Ok(Some(Arc::new(match input.node() {
        RelationNode::Values { rows } => {
            let [row] = rows.as_slice() else { return Ok(None) };
            Arc::clone(source).extend(
                input
                    .schema()
                    .fields()
                    .iter()
                    .zip(row)
                    .map(|(field, expr)| NamedExpr {
                        field: field.clone(),
                        expr: bind(expr.clone()),
                    })
                    .collect(),
            )?
        }
        RelationNode::Project { input, expressions } | RelationNode::Rename { input, expressions, .. } => {
            let mut expressions = expressions.iter().map(named).collect::<Vec<_>>();
            expressions.push(NamedExpr {
                field: element.clone(),
                expr: element.expression(),
            });
            let Some(bound) = bind_argument_table(input, source, element)? else { return Ok(None) };
            bound.project(expressions)?
        }
        RelationNode::Extend { input, expressions } => {
            let Some(bound) = bind_argument_table(input, source, element)? else { return Ok(None) };
            bound.extend(expressions.iter().map(named).collect())?
        }
        RelationNode::Filter { input, predicate } => {
            let Some(bound) = bind_argument_table(input, source, element)? else { return Ok(None) };
            bound.filter(bind(predicate.clone()))?
        }
        _ => return Ok(None),
    })))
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
