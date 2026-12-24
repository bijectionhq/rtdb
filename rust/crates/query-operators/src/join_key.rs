use crate::BatchShape;
use std::sync::Arc;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_plan::{BinaryOp, ColumnId, Expr, Field, Relation, RelationNode, Schema};
use rtdb_value::error::Result;
use crate::{expression_execution::ExpressionExecution, expressions::project_batch, invalid};
use rtdb_columnar::{BatchCursor, BoxBatchCursor, ColumnBatch, poll_nested_batch};
use rtdb_value::{error::Anomaly, value::Value};
use crate::keys::{KeyHash, Key, KeyWork};

pub(crate) fn hash_join_row(
    batch: &ColumnBatch, row: usize, positions: &[usize], shape: BatchShape, hashing: KeyHash, context: &dyn KeyWork,
) -> Result<u32> {
    Key::for_columns(batch, row, shape, positions, context)?.hash(hashing)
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
    /// The equalities whose operands are keys.
    pub(crate) fn key_condition(&self) -> Option<Expr> {
        self.comparisons.iter().take(self.left.key_count()).cloned().reduce(|first, second| Expr::binary(BinaryOp::And, first, second))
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
    /// The rows of this side with its keys. `alone` says that the other side has no row, so no key is asked for.
    pub(crate) fn project_batches(&self, input: BoxBatchCursor, execution: &ExpressionExecution, alone: bool) -> Result<KeyedBatches> {
        let bind = |keys: &mut dyn Iterator<Item = Expr>| self.original.fields().iter().map(Field::expression).chain(keys)
            .map(|expression| rtdb_eval::Program::bind_builtin(&expression, &self.original)).collect::<Result<Vec<_>>>();
        // `project_keys` admits a key that can fail only as the whole condition.
        let can_fail = !self.expressions.iter().all(rtdb_plan::infallible);
        let absent = if can_fail { bind(&mut self.expressions.iter().map(|_| Expr::Literal(Value::Null)))? } else { Vec::new() };
        let keys = if self.expressions.is_empty() { Vec::new() } else { bind(&mut self.expressions.iter().cloned())? };
        Ok(KeyedBatches { input, keys, absent, can_fail, alone, execution: execution.clone() })
    }

    pub fn key_count(&self) -> usize { self.key_positions.len() }
    pub fn key_positions(&self) -> &[usize] { &self.key_positions }
}

/// One side of a join, each row with its keys.
///
/// The condition is asked only for a pair of rows. A key that can fail is the whole condition, so its failure is that of the
/// query as soon as the other side has a row: that pair exists, and its condition needs the key. While the other side has
/// none, no pair exists and the failure is nobody's. So [`KeyedBatches::next_held`] hands a failure to the join, which
/// raises it when it has seen a row of the other side.
pub(crate) struct KeyedBatches {
    input: BoxBatchCursor,
    keys: Vec<rtdb_eval::Program>,
    /// NULL for each key.
    absent: Vec<rtdb_eval::Program>,
    can_fail: bool,
    alone: bool,
    execution: ExpressionExecution,
}

impl KeyedBatches {
    /// The next batch, with the first failure of a key. The batch that failed and those after it have NULL for each key: the
    /// caller must raise the failure unless the other side has no row.
    pub(crate) async fn next_held(&mut self) -> Result<Option<(ColumnBatch, Option<Anomaly>)>> {
        let Some(batch) = poll_nested_batch(self.input.as_mut()).await? else { return Ok(None) };
        if self.keys.is_empty() { return Ok(Some((batch, None))); }
        let context = &self.execution.context;
        context.check_cancelled()?;
        batch.validate_readable(context.as_ref())?;
        let mut held = None;
        if !(self.can_fail && self.alone) {
            match project_batch(&self.keys, 0, &self.execution, &batch) {
                Ok(keyed) => return Ok(Some((keyed, None))),
                Err(error) if !self.can_fail => return Err(error),
                Err(error) => { self.alone = true; held = Some(error); }
            }
        }
        Ok(Some((project_batch(&self.absent, 0, &self.execution, &batch)?, held)))
    }
}

#[async_trait::async_trait]
impl BatchCursor for KeyedBatches {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        match self.next_held().await? {
            Some((_, Some(error))) => Err(error),
            keyed => Ok(keyed.map(|(batch, _)| batch)),
        }
    }
}

/// Makes each equality between the sides a key, and leaves the rest as conditions of a pair. An equality whose operands can
/// fail is a key only where it is the whole condition ([`KeyedBatches`]): beside another condition, a pair that the other
/// one leaves out must not fail.
fn project_keys(condition: Expr, left: &mut InputBuilder<'_>, right: &mut InputBuilder<'_>, next_id: &mut Option<u32>) -> Result<Vec<Expr>> {
    fn collect(condition: Expr, whole: bool, left: &mut InputBuilder<'_>, right: &mut InputBuilder<'_>, next_id: &mut Option<u32>, keys: &mut Vec<Expr>, predicates: &mut Vec<Expr>) -> Result<()> {
        match condition {
            Expr::Binary { op: BinaryOp::And, left: first, right: second } => { collect(*first, false, left, right, next_id, keys, predicates)?; collect(*second, false, left, right, next_id, keys, predicates)?; }
            mut condition => {
                let mut key = false;
                if let Expr::Binary { op: BinaryOp::Eq, left: first, right: second } = &mut condition
                    && (whole || rtdb_plan::infallible(first) && rtdb_plan::infallible(second))
                {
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
    collect(condition, true, left, right, next_id, &mut keys, &mut predicates)?;
    if let Some(theta) = predicates.into_iter().reduce(|first,second|Expr::binary(BinaryOp::And,first,second)) { keys.push(theta); }
    Ok(keys)
}

fn belongs_to(expression: &Expr, schema: &Schema) -> bool {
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
    fn an_equality_that_can_fail_is_a_key_only_as_the_whole_condition() {
        let left = input(0); let right = input(1);
        let (first, second) = (left.schema().fields()[0].expression(), right.schema().fields()[0].expression());
        let sum = Expr::binary(BinaryOp::Add, first.clone(), Expr::Literal(Value::I64(1)));
        let fails = Expr::binary(BinaryOp::Eq, sum.clone(), second.clone());
        let memory = MemoryBudget::new(1 << 24);
        let layout = JoinLayout::new(&left, &right, Some(&fails), &memory).unwrap();
        assert_eq!((layout.left.key_count(), layout.left.expressions.as_slice()), (1, [sum].as_slice()));
        let beside = Expr::binary(BinaryOp::And, fails.clone(), Expr::binary(BinaryOp::Eq, first, second));
        let layout = JoinLayout::new(&left, &right, Some(&beside), &memory).unwrap();
        assert_eq!(layout.left.key_count(), 1);
        assert!(layout.left.expressions.is_empty());
        assert_eq!(layout.comparisons.last(), Some(&fails));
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
