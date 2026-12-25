use crate::BatchShape;
use std::sync::Arc;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_plan::{BinaryOp, ColumnId, Expr, Field, Relation, RelationNode, Schema};
use rtdb_value::error::Result;
use crate::{expression_execution::ExpressionExecution, expressions::{BatchRow, project_batch}, invalid};
use rtdb_budget::paid::PaidVec;
use rtdb_columnar::{BoxBatchCursor, Column, ColumnBatch, gather::{GatherCustody, gather_rows}, poll_nested_batch};
use rtdb_value::{error::Anomaly, value::Value};
use crate::join_storage::HashIndex;
use crate::keys::{KeyColumns, KeyHash, Key, KeyWork};

pub(crate) fn hash_join_row(
    batch: &ColumnBatch, row: usize, positions: &[usize], shape: BatchShape, hashing: KeyHash, context: &dyn KeyWork,
) -> Result<u32> {
    Key::for_columns(batch, row, shape, positions, context)?.hash(hashing)
}

/// The `rows` rows of `batches` by the hash of their keys, numbered through all batches.
pub(crate) fn index_rows(
    batches: &[ColumnBatch], rows: usize, positions: &[usize], shape: BatchShape, hashing: KeyHash, context: &dyn KeyWork,
) -> Result<HashIndex> {
    let _hashes = context.memory().reserve(rows.checked_mul(std::mem::size_of::<u32>()).ok_or_else(size_error)?)?;
    let mut hashes = Vec::with_capacity(rows);
    for batch in batches {
        if batch.len == 0 { continue; }
        if !positions.is_empty() && let Some(keys) = KeyColumns::projection(batch, positions).bind_typed(context)? {
            let start = hashes.len();
            hashes.resize(start.checked_add(batch.len).ok_or_else(size_error)?, 0);
            let page = hashes.get_mut(start..).ok_or_else(|| crate::broken("A build page has no hashes"))?;
            keys.hash_into(page, context, hashing)?;
        } else {
            for row in 0..batch.len {
                context.check_cancelled_at(row)?;
                hashes.push(hash_join_row(batch, row, positions, shape, hashing, context)?);
            }
        }
    }
    HashIndex::new(&hashes, context.memory())
}

pub struct JoinInput {
    pub original: Schema,
    pub schema: Schema,
    expressions: Vec<Expr>,
    key_positions: Vec<usize>,
}

pub struct JoinLayout {
    pub left: JoinInput,
    pub right: JoinInput,
    pub schema: Schema,
    pub theta_schema: Schema,
    pub condition: Option<Expr>,
    pub comparisons: Vec<Expr>,
    _reservation: Arc<MemoryReservation>,
}

struct InputBuilder<'a> { original: &'a Schema, fields: Vec<Field>, expressions: Vec<Expr>, key_positions: Vec<usize> }

impl<'a> InputBuilder<'a> {
    fn new(schema: &'a Schema) -> Self { Self { original: schema, fields: schema.fields().to_vec(), expressions: Vec::new(), key_positions: Vec::new() } }
    fn key(&mut self, expression: &mut Expr, next_id: &mut Option<u32>) -> Result<()> {
        self.project(expression, next_id)?;
        let Expr::Column { id, .. } = expression else { return Err(invalid(crate::errors::JOIN_KEY, "Join key is not a projected column")); };
        self.key_positions.push(self.fields.iter().position(|field| field.id == *id).ok_or_else(|| invalid(crate::errors::JOIN_KEY, "Join key column is absent"))?);
        Ok(())
    }
    fn project(&mut self, expression: &mut Expr, next_id: &mut Option<u32>) -> Result<()> {
        if matches!(expression, Expr::Column { .. }) { return Ok(()); }
        let id = next_id.ok_or_else(|| invalid(crate::errors::COLUMN_ID, "Join key column identifiers are exhausted"))?;
        *next_id = id.checked_add(1);
        let field = Field { id: ColumnId(id), name: format!("?join-expr-{id}"), qualifier: None, qualified_only: false, unnamed: false, data_type: expression.data_type() };
        self.expressions.push(std::mem::replace(expression, field.expression()));
        self.fields.push(field);
        Ok(())
    }
    fn finish(self) -> Result<JoinInput> { Ok(JoinInput { original: self.original.clone(), schema: Schema::new(self.fields)?, expressions: self.expressions, key_positions: self.key_positions }) }
}

impl JoinLayout {
    pub fn new(left: &Relation, right: &Relation, condition: Option<&Expr>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let bound = rtdb_plan::schema_allocation_bound(left.schema())?.checked_add(rtdb_plan::schema_allocation_bound(right.schema())?)
            .and_then(|bytes| bytes.checked_mul(4)).and_then(|bytes| bytes.checked_add(4096))
            .ok_or_else(size_error)?;
        let condition_bound = condition.map(rtdb_plan::expression_allocation_bound).transpose()?.unwrap_or(0);
        let bound = condition_bound.checked_mul(8).and_then(|bytes| bound.checked_add(bytes)).ok_or_else(size_error)?;
        let reservation = memory.reserve(bound)?;
        let mut next_id = maximum_id(left).max(maximum_id(right)).map_or(Some(0), |id| id.checked_add(1));
        let mut left = InputBuilder::new(left.schema());
        let mut right = InputBuilder::new(right.schema());
        let comparisons = condition.cloned().map(|condition| project_keys(condition, &mut left, &mut right, &mut next_id)).transpose()?.unwrap_or_default();
        let condition = comparisons.iter().cloned().reduce(|first,second|Expr::binary(BinaryOp::And,first,second));
        let left = left.finish()?; let right = right.finish()?;
        let schema = left.schema.concat(&right.schema)?;
        let theta_schema = schema.clone();
        Ok(Self { left, right, schema, theta_schema, condition, comparisons, _reservation: reservation })
    }
    pub fn resolve_types(&mut self,left: &Schema,right: &Schema,execution: &ExpressionExecution) -> Result<()> {
        let scope = execution.scope()?;
        let bound = rtdb_plan::schema_allocation_bound(left)?.checked_add(rtdb_plan::schema_allocation_bound(right)?).and_then(|bytes|bytes.checked_mul(4)).and_then(|bytes|bytes.checked_add(self._reservation.bytes())).ok_or_else(size_error)?;
        scope.reserve(bound)?;
        self.left.resolve_types(left,execution,&scope)?;
        self.right.resolve_types(right,execution,&scope)?;
        let bound = rtdb_plan::schema_allocation_bound(&self.left.original)?.checked_add(rtdb_plan::schema_allocation_bound(&self.right.original)?).and_then(|bytes|bytes.checked_add(rtdb_plan::schema_allocation_bound(&self.left.schema).ok()?)).and_then(|bytes|bytes.checked_add(rtdb_plan::schema_allocation_bound(&self.right.schema).ok()?)).and_then(|bytes|bytes.checked_mul(4)).and_then(|bytes|bytes.checked_add(self._reservation.bytes())).ok_or_else(size_error)?;
        let reservation = execution.context.memory().reserve(bound)?;
        self.schema = self.left.schema.concat(&self.right.schema)?;
        self.theta_schema = self.schema.clone();
        self._reservation = reservation;
        Ok(())
    }
    pub fn into_reservation(self) -> Arc<MemoryReservation> { self._reservation }
}

impl JoinInput {
    fn resolve_types(&mut self,input: &Schema,_execution: &ExpressionExecution,_scope: &rtdb_budget::allocation::AllocationScope) -> Result<()> {
        if self.original.fields().iter().map(|field|field.id).ne(input.fields().iter().map(|field|field.id)) { return Err(invalid(crate::errors::JOIN_SCHEMA,"Runtime join columns disagree with the planned layout")); }
        let mut fields = input.fields().to_vec();
        for (field,expression) in self.schema.fields().iter().skip(self.original.len()).zip(&self.expressions) {
            let data_type = expression.data_type();
            let mut field = field.clone();field.data_type = data_type;fields.push(field);
        }
        self.original = input.clone();
        self.schema = Schema::new(fields)?;
        Ok(())
    }
    /// Whether a key of a row can fail.
    pub(crate) fn can_fail(&self) -> bool { !self.expressions.iter().all(rtdb_plan::infallible) }

    /// The rows of this side with its keys.
    pub(crate) fn project_batches(&self, input: BoxBatchCursor, execution: &ExpressionExecution) -> Result<KeyedBatches> {
        let expressions = self.original.fields().iter().map(Field::expression).chain(self.expressions.iter().cloned());
        let programs = if self.expressions.is_empty() { Vec::new() }
            else { expressions.map(|expression| rtdb_eval::Program::bind_builtin(&expression, &self.original)).collect::<Result<_>>()? };
        Ok(KeyedBatches { input, programs, width: self.original.len(), can_fail: self.can_fail(), execution: execution.clone() })
    }

    pub fn key_count(&self) -> usize { self.key_positions.len() }
    pub fn key_positions(&self) -> &[usize] { &self.key_positions }
}

/// One side of a join, each row with its keys.
///
/// The condition is asked only for a pair of rows, so a key that fails is not yet a failure of the query. The row gets NULL
/// for that key, which matches nothing, and goes into the [`FailedRows`] of its batch. The join asks the condition for each
/// pair of such a row and a row of the other side. The pair is no match in any case. The failure is raised if every other
/// conjunct that has a value is true for the pair. One that is false or unknown lets it go: the pair is no match whatever the
/// key is, and a page that another key rules out can be left unread, so the answer must not depend on whether it was.
pub(crate) struct KeyedBatches {
    input: BoxBatchCursor,
    /// The columns of the side, and then its keys.
    programs: Vec<rtdb_eval::Program>,
    width: usize,
    can_fail: bool,
    execution: ExpressionExecution,
}

/// Rows of one side with a key that failed, each with its first failure. The key is NULL in `rows`.
pub(crate) struct FailedRows {
    pub(crate) rows: ColumnBatch,
    pub(crate) errors: PaidVec<Anomaly>,
    /// Whether each computed key of each row failed, row by row.
    keys: PaidVec<bool>,
    /// The columns before the computed keys.
    width: usize,
}

impl FailedRows {
    /// Whether the key in column `position` failed for `row`.
    pub(crate) fn has_failed(&self, row: usize, position: usize) -> bool {
        let computed = self.rows.columns.len() - self.width;
        position.checked_sub(self.width).is_some_and(|key| self.keys.chunks_exact(computed.max(1)).nth(row).and_then(|keys| keys.get(key)) == Some(&true))
    }
}

impl KeyedBatches {
    pub(crate) async fn next(&mut self) -> Result<Option<(ColumnBatch, Option<FailedRows>)>> {
        let Some(batch) = poll_nested_batch(self.input.as_mut()).await? else { return Ok(None) };
        if self.programs.is_empty() { return Ok(Some((batch, None))); }
        let context = &self.execution.context;
        context.check_cancelled()?;
        batch.validate_readable(context.as_ref())?;
        match project_batch(&self.programs, 0, &self.execution, &batch) {
            Ok(keyed) => Ok(Some((keyed, None))),
            Err(error) if !self.can_fail || !rtdb_lang::is_of_a_row(&error) => Err(error),
            Err(_) => self.row_by_row(&batch).await.map(Some),
        }
    }

    /// `batch` with its keys, computed for each row on its own.
    async fn row_by_row(&self, batch: &ColumnBatch) -> Result<(ColumnBatch, Option<FailedRows>)> {
        let context = &self.execution.context;
        let memory = context.memory();
        let (columns, keys) = self.programs.split_at_checked(self.width).ok_or_else(|| crate::broken("A join side has fewer programs than columns"))?;
        let mut keyed = project_batch(columns, 0, &self.execution, batch)?;
        let mut failed = PaidVec::<(usize, usize)>::new(memory);
        let mut errors = PaidVec::new(memory);
        let mut first_failures = PaidVec::<Option<Anomaly>>::new(memory);
        first_failures.fill_to(batch.len, None)?;
        let mut failing = PaidVec::<bool>::new(memory);
        failing.fill_to(batch.len.checked_mul(keys.len()).ok_or_else(size_error)?, false)?;
        let row_width = keys.len().max(1);
        for (index, key) in keys.iter().enumerate() {
            let scope = self.execution.scope()?;
            let mut values = PaidVec::with_capacity(memory, batch.len)?;
            for (row, (failure, failing)) in first_failures.iter_mut().zip(failing.chunks_exact_mut(row_width)).enumerate() {
                context.check_cancelled_at(row)?;
                let input = BatchRow { batch, row, admit_dates: true };
                let value = match self.execution.evaluate_invocation_row(&scope, key, rtdb_eval::ExpressionRow::Borrowed(&input)).await {
                    Ok(value) => value,
                    Err(error) if !rtdb_lang::is_of_a_row(&error) => return Err(error),
                    Err(error) => {
                        context.check_cancelled()?;
                        if failure.is_none() { *failure = Some(error); }
                        if let Some(failing) = failing.get_mut(index) { *failing = true; }
                        Value::Null
                    }
                };
                values.push(value)?;
            }
            let (column, reservation) = rtdb_columnar::pack_evaluated_column(&values, memory)?;
            if let Column::Arrow { field, array, .. } = &column { rtdb_columnar::validate_projected_decimals(field, array.as_ref())?; }
            keyed.append_column(column, reservation, memory)?;
        }
        let mut of_failed = PaidVec::new(memory);
        for (row, (failure, failing)) in first_failures.into_iter().zip(failing.chunks_exact(row_width)).enumerate() {
            if let Some(error) = failure {
                for failed in failing { of_failed.push(*failed)?; }
                failed.push((0, row))?;
                errors.push(error)?;
            }
        }
        if failed.is_empty() { return Ok((keyed, None)); }
        let columns = (0..keyed.columns.len()).collect::<Vec<_>>();
        let rows = gather_rows(&[&keyed], &failed, &columns, GatherCustody::Compact, memory)?;
        Ok((keyed, Some(FailedRows { rows, errors, keys: of_failed, width: self.width })))
    }
}

/// Makes each equality between the sides a key, and leaves the rest as one condition of a pair.
fn project_keys(condition: Expr, left: &mut InputBuilder<'_>, right: &mut InputBuilder<'_>, next_id: &mut Option<u32>) -> Result<Vec<Expr>> {
    fn collect(condition: Expr, left: &mut InputBuilder<'_>, right: &mut InputBuilder<'_>, next_id: &mut Option<u32>, keys: &mut Vec<Expr>, predicates: &mut Vec<Expr>) -> Result<()> {
        match condition {
            Expr::Binary { op: BinaryOp::And, left: first, right: second } => { collect(*first, left, right, next_id, keys, predicates)?; collect(*second, left, right, next_id, keys, predicates)?; }
            mut condition => {
                let mut key = false;
                if let Expr::Binary { op: BinaryOp::Eq, left: first, right: second } = &mut condition {
                    if belongs_to(first, left.original) && belongs_to(second, right.original) {
                        left.key(first, next_id)?; right.key(second, next_id)?; key = true;
                    } else if belongs_to(first, right.original) && belongs_to(second, left.original) {
                        right.key(first, next_id)?; left.key(second, next_id)?; key = true;
                    }
                }
                if key { keys.push(condition); } else { predicates.push(condition); }
            }
        }
        Ok(())
    }
    let mut keys = Vec::new(); let mut predicates = Vec::new();
    collect(condition, left, right, next_id, &mut keys, &mut predicates)?;
    if let Some(theta) = predicates.into_iter().reduce(|first,second|Expr::binary(BinaryOp::And,first,second)) { keys.push(theta); }
    Ok(keys)
}

/// Whether `expression` can be a key of the side with `schema`. A volatile one is none: the condition is asked for each pair,
/// and a page of keys that fails is computed again.
fn belongs_to(expression: &Expr, schema: &Schema) -> bool {
    if expression.is_volatile() { return false; }
    let columns = expression.referenced_columns();
    !columns.is_empty() && columns.iter().all(|id| schema.get(*id).is_some())
}

fn maximum_id(relation: &Relation) -> Option<u32> {
    let here = relation.schema().fields().iter().map(|field| field.id.0).max();
    let children = match relation.node() {
        RelationNode::Values { .. } | RelationNode::LiteralPages { .. } | RelationNode::ArrowLiteralPages { .. } | RelationNode::List { .. } | RelationNode::ColumnTable { .. } | RelationNode::Scan(_) | RelationNode::Reference { .. } => None,
        RelationNode::Project { input, .. } | RelationNode::Extend { input, .. } | RelationNode::Rename { input, .. } | RelationNode::Filter { input, .. }
        | RelationNode::Aggregate { input, .. } | RelationNode::Window { input, .. } | RelationNode::Sort { input, .. }
        | RelationNode::SortLimit { input, .. } | RelationNode::Limit { input, .. } | RelationNode::Distinct { input }
        | RelationNode::Unnest { input, .. } | RelationNode::Ordinality { input, .. } | RelationNode::PatchGaps { input, .. } | RelationNode::Effect { input, .. } => maximum_id(input),
        RelationNode::Join { left, right, .. } | RelationNode::Set { left, right, .. } => maximum_id(left).max(maximum_id(right)),
        RelationNode::Apply { input, dependent, .. } | RelationNode::Mark { input, dependent, .. } => maximum_id(input).max(maximum_id(dependent)),
        RelationNode::Let { binding, body } => maximum_id(&binding.relation).max(maximum_id(body)),
    };
    here.max(children)
}

fn size_error() -> rtdb_value::error::Anomaly { invalid(crate::errors::JOIN_LAYOUT_SIZE, "Join key layout exceeds addressable memory") }

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::logical::{LogicalType, ScalarType};

    fn input(id: u32) -> Relation {
        Relation::empty(Schema::new(vec![Field { id: ColumnId(id), name: "v".into(), qualifier: None, qualified_only: false, unnamed: false, data_type: LogicalType::Scalar(ScalarType::I64) }]).unwrap())
    }

    #[test]
    fn a_volatile_operand_is_no_key() {
        let left = input(0); let right = input(1);
        let random = Expr::call(rtdb_lang::ScalarId::Random, vec![]).unwrap();
        let drawn = Expr::binary(BinaryOp::Add, left.schema().fields()[0].expression(), random);
        let condition = Expr::binary(BinaryOp::Eq, drawn, right.schema().fields()[0].expression());
        let memory = MemoryBudget::new(1024 * 1024);
        let layout = JoinLayout::new(&left, &right, Some(&condition), &memory).unwrap();
        assert_eq!(layout.left.key_count(), 0);
        assert_eq!(layout.comparisons, vec![condition]);
    }

    #[test]
    fn computed_equi_operands_are_cached_per_occurrence_and_replaced_with_columns() {
        let left = input(0); let right = input(1);
        let computed = Expr::Coalesce(vec![left.schema().fields()[0].expression(), Expr::Literal(Value::I64(0))]);
        let equality = Expr::binary(BinaryOp::Eq, computed.clone(), right.schema().fields()[0].expression());
        let memory = MemoryBudget::new(1 << 24);
        let layout = JoinLayout::new(&left, &right, Some(&Expr::binary(BinaryOp::And, equality.clone(), equality)), &memory).unwrap();
        assert_eq!(layout.left.expressions, [computed.clone(), computed]);
        assert!(layout.right.expressions.is_empty());
        assert_eq!(layout.left.schema.len(), 3);
        let Some(Expr::Binary { op: BinaryOp::And, left, right }) = &layout.condition else { panic!("Expected conjunction") };
        for (expression, expected) in [(left, ColumnId(2)), (right, ColumnId(3))] {
            assert!(matches!(expression.as_ref(), Expr::Binary { op: BinaryOp::Eq, left, right } if matches!(left.as_ref(), Expr::Column { id, .. } if *id == expected) && matches!(right.as_ref(), Expr::Column { id: ColumnId(1), .. })));
        }
        drop(layout); assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn constants_and_cross_side_operands_remain_in_the_predicate() {
        let left = input(0); let right = input(1);
        let combined = Expr::binary(BinaryOp::Add, left.schema().fields()[0].expression(), right.schema().fields()[0].expression());
        let condition = Expr::binary(BinaryOp::Eq, combined, Expr::Literal(Value::I64(2)));
        let memory = MemoryBudget::new(1 << 24);
        let layout = JoinLayout::new(&left, &right, Some(&condition), &memory).unwrap();
        assert_eq!(layout.condition, Some(condition));
        assert!(layout.left.expressions.is_empty()); assert!(layout.right.expressions.is_empty());
        drop(layout); assert_eq!(memory.used_bytes(), 0);
    }
}

#[cfg(test)]
mod hash_tests;
