//! The keys of a join and of a hashed mark: which conjuncts of a condition they are, and their value for each row.
//!
//! `rtdb_plan::key_side_of` says which equality is a key. Two rows meet where their keys are equal and none is NULL, so the
//! pairs that the hash of the keys finds and `=` keeps are the join (Verus area `join_runs`: JOIN-RUNS-1 for the pairs,
//! JOIN-RUNS-2 for each way to match them). `=` is asked for each pair that the hash finds, because two keys can share a hash.

use super::{BatchShape, batch_join_step};
use std::sync::Arc;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_plan::{BinaryOp, ColumnId, Expr, Field, KeySide, Relation, Schema};
use rtdb_value::error::Result;
use super::{expression_execution::ExpressionExecution, expressions::{BatchRow, bind_appended, project_batch}, invalid};
use rtdb_budget::paid::PaidVec;
use rtdb_columnar::{BoxBatchCursor, Column, ColumnBatch, gather::{GatherCustody, gather_rows}, poll_nested_batch};
use {rtdb_value::error::Anomaly, rtdb_storage_encoding::value::Value};
use super::join_storage::HashIndex;
use super::keys::{KeyColumns, KeyHash, Key, KeyWork};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod join_key_step;
use join_key_step::{ColumnCheck, HashPage, KeyColumn, KeyFailure, key_column, larger_id};
pub(crate) use join_key_step::{hash_bytes, layout_bytes, sum_of};

pub(crate) fn hash_join_row(
    batch: &ColumnBatch, row: usize, positions: &[usize], shape: BatchShape, hashing: KeyHash, context: &dyn KeyWork,
) -> Result<u32> {
    Key::for_columns(batch, row, shape, positions, context)?.hash(hashing)
}

/// Append the key hashes of one page to the caller's funded buffer.
pub(crate) fn hash_join_page(
    batch: &ColumnBatch, positions: &[usize], shape: BatchShape, hashing: KeyHash, context: &dyn KeyWork,
    hashes: &mut Vec<u32>,
) -> Result<()> {
    let keys = match join_key_step::hash_page(batch.len, positions) {
        HashPage::Empty => return Ok(()),
        HashPage::ByRow => None,
        HashPage::Project(order) => KeyColumns::projection(batch, order).bind_typed(context)?,
    };
    if let Some(keys) = keys {
        let start = hashes.len();
        hashes.resize(sum_of(start, batch.len).ok_or_else(size_error)?, 0);
        let page = hashes.get_mut(start..).ok_or_else(|| super::broken("A build page has no hashes"))?;
        keys.hash_into(page, context, hashing)?;
    } else {
        for row in 0..batch.len {
            context.check_cancelled_at(row)?;
            hashes.push(hash_join_row(batch, row, positions, shape, hashing, context)?);
        }
    }
    Ok(())
}

/// The `rows` rows of `batches` by the hash of their keys, numbered through all batches.
pub(crate) fn index_rows(
    batches: &[ColumnBatch], rows: usize, positions: &[usize], shape: BatchShape, hashing: KeyHash, context: &dyn KeyWork,
) -> Result<HashIndex> {
    let _hashes = context.memory().reserve(hash_bytes(rows).ok_or_else(size_error)?)?;
    let mut hashes = Vec::with_capacity(rows);
    for batch in batches {
        hash_join_page(batch, positions, shape, hashing, context, &mut hashes)?;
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
    pub condition: Option<Expr>,
    pub comparisons: Vec<Expr>,
    reservation: Arc<MemoryReservation>,
}

struct InputBuilder<'a> { original: &'a Schema, appended: Vec<Field>, expressions: Vec<Expr>, key_positions: Vec<usize> }

impl<'a> InputBuilder<'a> {
    fn new(original: &'a Schema) -> Self {
        Self { original, appended: Vec::new(), expressions: Vec::new(), key_positions: Vec::new() }
    }

    fn key(&mut self, expression: &mut Expr, column: KeyColumn) -> Result<()> {
        let position = match column {
            KeyColumn::Existing(id) => self.original.position(ColumnId(id))
                .ok_or_else(|| invalid(super::errors::JOIN_KEY, "Join key column is absent"))?,
            KeyColumn::Fresh(id) => {
                let position = sum_of(self.original.len(), self.appended.len()).ok_or_else(size_error)?;
                let field = Field { id: ColumnId(id), name: format!("?join-expr-{id}"), qualifier: None,
                    qualified_only: false, unnamed: false, data_type: expression.data_type() };
                self.expressions.push(std::mem::replace(expression, field.expression()));
                self.appended.push(field);
                position
            }
            KeyColumn::Exhausted => return Err(invalid(super::errors::COLUMN_ID, "Join key column identifiers are exhausted")),
        };
        self.key_positions.push(position);
        Ok(())
    }

    fn finish(self) -> Result<JoinInput> {
        let schema = if self.appended.is_empty() { self.original.clone() }
            else { Schema::new(self.original.fields().iter().cloned().chain(self.appended).collect())? };
        Ok(JoinInput { original: self.original.clone(), schema, expressions: self.expressions, key_positions: self.key_positions })
    }
}

impl JoinLayout {
    pub fn new(left: &Relation, right: &Relation, condition: Option<&Expr>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let bound = join_key_step::initial_bytes(
            rtdb_plan::schema_allocation_bound(left.schema())?,
            rtdb_plan::schema_allocation_bound(right.schema())?,
        ).ok_or_else(size_error)?;
        let condition_bound = condition.map(rtdb_plan::expression_allocation_bound).transpose()?.unwrap_or(0);
        let bound = join_key_step::with_condition(bound, condition_bound).ok_or_else(size_error)?;
        let reservation = memory.reserve(bound)?;
        let first_free = || join_key_step::first_free_id(maximum_id(left), maximum_id(right));
        let mut left = InputBuilder::new(left.schema());
        let mut right = InputBuilder::new(right.schema());
        let comparisons = condition.cloned().map(|condition| project_keys(condition, &mut left, &mut right, first_free)).transpose()?.unwrap_or_default();
        let condition = comparisons.iter().cloned().reduce(|first,second|Expr::binary(BinaryOp::And,first,second));
        let left = left.finish()?; let right = right.finish()?;
        left.schema.check_disjoint(&right.schema)?;
        Ok(Self { left, right, condition, comparisons, reservation })
    }

    /// Fund the runtime fields and any computed suffixes before rebuilding either side.
    pub fn resolve_types(mut self, left: &Schema, right: &Schema) -> Result<Self> {
        let left_bound = rtdb_plan::schema_allocation_bound(left)?;
        let right_bound = rtdb_plan::schema_allocation_bound(right)?;
        let originals = sum_of(left_bound, right_bound).ok_or_else(size_error)?;
        let bound = join_key_step::resolved_bytes(
            originals,
            self.left.projected_bound(left, left_bound)?,
            self.right.projected_bound(right, right_bound)?,
            self.reservation.bytes(),
        ).ok_or_else(size_error)?;
        super::sole(&mut self.reservation)?.cover(bound)?;
        self.left.resolve_types(left)?;
        self.right.resolve_types(right)?;
        Ok(self)
    }
}

impl JoinInput {
    fn key_fields(&self) -> Result<&[Field]> {
        self.schema.fields().get(self.original.len()..).ok_or_else(|| super::broken("A join key layout lost its input columns"))
    }

    fn projected_bound(&self, input: &Schema, original: usize) -> Result<usize> {
        if self.expressions.is_empty() { return Ok(original); }
        input.appended_allocation_bound(self.key_fields()?).map_err(|_| size_error())
    }

    fn resolve_types(&mut self, input: &Schema) -> Result<()> {
        if std::ptr::eq(self.original.fields(), input.fields()) { return Ok(()); }
        let mut planned = self.original.fields().iter().map(|field| field.id.0);
        let mut runtime = input.fields().iter().map(|field| field.id.0);
        loop {
            match join_key_step::check_column(planned.next(), runtime.next()) {
                ColumnCheck::Advance => continue,
                ColumnCheck::Complete => break,
                ColumnCheck::Mismatch => return Err(invalid(super::errors::JOIN_SCHEMA, "Runtime join columns disagree with the planned layout")),
            }
        }
        self.schema = if self.expressions.is_empty() { input.clone() } else {
            Schema::new(input.fields().iter().chain(self.key_fields()?).cloned().collect())?
        };
        self.original = input.clone();
        Ok(())
    }
    /// Whether a key of a row can fail.
    pub(crate) fn can_fail(&self) -> bool { !self.expressions.iter().all(rtdb_plan::infallible) }

    /// The rows of this side with its keys.
    pub(crate) fn project_batches(&self, input: BoxBatchCursor, execution: &ExpressionExecution) -> Result<KeyedBatches> {
        if self.expressions.is_empty() { return Ok(KeyedBatches { input, projection: None }); }
        let (passthrough, programs) = bind_appended(&self.original, &self.expressions)?;
        let projection = ComputedKeys {
            programs, passthrough, width: self.original.len(), can_fail: self.can_fail(), execution: execution.clone(),
        };
        Ok(KeyedBatches { input, projection: Some(projection) })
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
    projection: Option<ComputedKeys>,
}

struct ComputedKeys {
    /// The input columns after the borrowed prefix, and then the computed keys.
    programs: Vec<rtdb_eval::Program>,
    passthrough: usize,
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
        batch_join_step::failed_key(&self.keys, self.width, self.rows.columns.len(), row, position)
    }
}

impl KeyedBatches {
    pub(crate) async fn next(&mut self) -> Result<Option<(ColumnBatch, Option<FailedRows>)>> {
        let Some(batch) = poll_nested_batch(self.input.as_mut()).await? else { return Ok(None) };
        let Some(projection) = &self.projection else { return Ok(Some((batch, None))); };
        projection.project(&batch).await.map(Some)
    }
}

impl ComputedKeys {
    async fn project(&self, batch: &ColumnBatch) -> Result<(ColumnBatch, Option<FailedRows>)> {
        let context = &self.execution.context;
        context.check_cancelled()?;
        batch.validate_readable(context.as_ref())?;
        match project_batch(&self.programs, self.passthrough, &self.execution, batch) {
            Ok(keyed) => Ok((keyed, None)),
            Err(error) if !batch_join_step::retry_key_rows(self.can_fail, rtdb_lang::is_of_a_row(&error)) => Err(error),
            Err(_) => self.row_by_row(batch).await,
        }
    }

    /// `batch` with its keys, computed for each row on its own.
    async fn row_by_row(&self, batch: &ColumnBatch) -> Result<(ColumnBatch, Option<FailedRows>)> {
        let execution = &self.execution;
        let context = &execution.context;
        let memory = context.memory();
        let inherited = self.width.checked_sub(self.passthrough).ok_or_else(size_error)?;
        let (columns, keys) = join_key_step::split_programs(&self.programs, inherited)
            .ok_or_else(|| super::broken("A join side has fewer programs than columns"))?;
        let mut keyed = project_batch(columns, self.passthrough, execution, batch)?;
        let mut first_failures = PaidVec::<Option<Anomaly>>::new(memory);
        first_failures.fill_to(batch.len, None)?;
        let mut failing = PaidVec::<bool>::new(memory);
        failing.fill_to(join_key_step::failure_cells(batch.len, keys.len()).ok_or_else(size_error)?, false)?;
        let row_width = join_key_step::row_cells(keys.len());
        for (index, key) in keys.iter().enumerate() {
            let scope = execution.scope()?;
            let mut values = PaidVec::with_capacity(memory, batch.len)?;
            for (row, (failure, failing)) in first_failures.iter_mut().zip(failing.chunks_exact_mut(row_width)).enumerate() {
                context.check_cancelled_at(row)?;
                let input = BatchRow { batch, row, admit_dates: true };
                let value = match execution.evaluate_invocation_row(&scope, key, rtdb_eval::ExpressionRow::Borrowed(&input)).await {
                    Ok(value) => value,
                    Err(error) => {
                        Self::defer_failure(execution, failure, failing, index, error)?;
                        Value::Null
                    }
                };
                values.push(value)?;
            }
            let (column, reservation) = rtdb_columnar::pack_evaluated_column(&values, memory)?;
            if let Column::Arrow { field, array, .. } = &column { rtdb_columnar::validate_projected_decimals(field, array.as_ref())?; }
            keyed.append_column(column, reservation, memory)?;
        }
        Self::gather_failures(keyed, self.width, row_width, first_failures, &failing, memory)
    }

    fn defer_failure(
        execution: &ExpressionExecution, failure: &mut Option<Anomaly>, failing: &mut [bool], index: usize, error: Anomaly,
    ) -> Result<()> {
        let row_local = rtdb_lang::is_of_a_row(&error);
        let error = match join_key_step::key_failure(error, row_local) {
            KeyFailure::Abort(error) => return Err(error),
            KeyFailure::Defer(error) => error,
        };
        execution.context.check_cancelled()?;
        join_key_step::record_failure(failure, failing, index, error);
        Ok(())
    }

    fn gather_failures(
        keyed: ColumnBatch, width: usize, row_width: usize, first_failures: PaidVec<Option<Anomaly>>,
        failing: &[bool], memory: &Arc<MemoryBudget>,
    ) -> Result<(ColumnBatch, Option<FailedRows>)> {
        let mut failed = PaidVec::<(usize, usize)>::new(memory);
        let mut errors = PaidVec::new(memory);
        let mut of_failed = PaidVec::new(memory);
        for (row, (failure, failing)) in first_failures.into_iter().zip(failing.chunks_exact(row_width)).enumerate() {
            if let Some((pick, error)) = join_key_step::failed_row(row, failure) {
                for failed in failing { of_failed.push(*failed)?; }
                failed.push(pick)?;
                errors.push(error)?;
            }
        }
        if !join_key_step::gather_failures_step(failed.len()) { return Ok((keyed, None)); }
        let columns = (0..keyed.columns.len()).collect::<Vec<_>>();
        let rows = gather_rows(&[&keyed], &failed, &columns, GatherCustody::Compact, memory)?;
        Ok((keyed, Some(FailedRows { rows, errors, keys: of_failed, width })))
    }
}

/// Makes each equality between the sides a key, and leaves the rest as one condition of a pair.
fn project_keys(
    condition: Expr, left: &mut InputBuilder<'_>, right: &mut InputBuilder<'_>, first_free: impl FnOnce() -> Option<u32>,
) -> Result<Vec<Expr>> {
    // Only the first computed key needs to walk the input plans for a fresh identifier.
    let mut first_free = Some(first_free);
    let mut next_id = None;
    let mut project = |input: &mut InputBuilder<'_>, expression: &mut Expr| {
        let existing = expression.direct_column_id().map(|id| id.0);
        if existing.is_none() && let Some(start) = first_free.take() { next_id = start(); }
        input.key(expression, key_column(existing, &mut next_id))
    };
    let mut keys = Vec::new(); let mut predicates = Vec::new();
    for mut conjunct in rtdb_plan::conjuncts(condition) {
        let Some(side) = rtdb_plan::key_side_of(&conjunct, left.original, right.original) else {
            predicates.push(conjunct);
            continue;
        };
        if let Expr::Binary { left: first, right: second, .. } = &mut conjunct {
            match side {
                KeySide::Left => { project(left, first)?; project(right, second)?; }
                KeySide::Right => { project(right, first)?; project(left, second)?; }
            }
        }
        keys.push(conjunct);
    }
    let theta = predicates.into_iter().reduce(|first, second| Expr::binary(BinaryOp::And, first, second));
    Ok(join_key_step::comparisons(keys, theta))
}

fn maximum_id(relation: &Relation) -> Option<u32> {
    let mut highest = relation.schema().fields().iter().map(|field| Some(field.id.0)).fold(None, larger_id);
    relation.for_each_child(|child| highest = larger_id(highest, maximum_id(child)));
    highest
}

fn size_error() -> rtdb_value::error::Anomaly { invalid(super::errors::JOIN_LAYOUT_SIZE, "Join key layout exceeds addressable memory") }

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_storage_encoding::logical::{LogicalType, ScalarType};

    fn input(id: u32) -> Relation {
        Relation::empty(Schema::new(vec![Field { id: ColumnId(id), name: "v".into(), qualifier: None, qualified_only: false, unnamed: false, data_type: LogicalType::Scalar(ScalarType::I64) }]).unwrap())
    }

    #[test]
    fn a_join_layout_rejects_repeated_ids_before_binding_the_residual() {
        let memory = MemoryBudget::new(1 << 20);
        let Err(error) = JoinLayout::new(&input(3), &input(3), None, &memory) else { panic!() };
        assert_eq!(error.code, rtdb_plan::errors::DUPLICATE_COLUMN_ID);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn resolving_a_computed_key_fits_the_final_reservation() {
        let left = input(0);
        let right = input(1);
        let runtime = left.schema().nullable().unwrap();
        let key = Expr::Coalesce(vec![left.schema().fields()[0].expression(), Expr::Literal(Value::I64(0))]);
        let condition = Expr::binary(BinaryOp::Eq, key, right.schema().fields()[0].expression());
        let resolve = |memory: &Arc<MemoryBudget>| {
            JoinLayout::new(&left, &right, Some(&condition), memory)?.resolve_types(&runtime, right.schema())
        };
        let budget = MemoryBudget::new(1 << 20);
        let layout = resolve(&budget).unwrap();
        let held = layout.reservation.bytes();
        assert_eq!(budget.peak_bytes(), held);
        assert_eq!(layout.left.schema.fields()[0], runtime.fields()[0]);
        assert_eq!(layout.left.key_positions(), &[1]);
        drop(layout);
        assert_eq!(budget.used_bytes(), 0);
        let exact = MemoryBudget::new(held);
        drop(resolve(&exact).unwrap());
        assert_eq!(exact.used_bytes(), 0);
        let short = MemoryBudget::new(held - 1);
        assert!(resolve(&short).is_err());
        assert_eq!(short.used_bytes(), 0);
    }

    #[test]
    fn a_checked_input_column_stays_ahead_of_the_computed_keys() {
        let mut fields = (0..3).map(|id| input(id).schema().fields()[0].clone()).collect::<Vec<_>>();
        fields[1].data_type = LogicalType::Scalar(ScalarType::Uri);
        let schema = Schema::new(fields).unwrap();
        let key = Expr::Coalesce(vec![schema.fields()[0].expression(), Expr::Literal(Value::I64(0))]);
        let (prefix, programs) = bind_appended(&schema, &[key]).unwrap();
        assert_eq!((prefix, programs.len()), (1, 3));
        for (program, expected) in programs.iter().zip([1, 2]) {
            let rtdb_eval::ProgramNode::Lowered(rtdb_eval::LoweredNode::Column { index, .. }) = program.root() else { panic!() };
            assert_eq!(*index, expected);
        }
    }

    #[tokio::test]
    async fn a_borrowed_key_prefix_keeps_its_owners_and_the_failed_computation_positions() {
        use super::super::aggregate::fixtures::TestExecution;
        let execution = TestExecution::new(Default::default(), 1 << 24);
        let memory = &execution.context.memory;
        let baseline = memory.used_bytes();
        let left = Relation::empty(input(0).schema().concat(input(1).schema()).unwrap());
        let right = input(2);
        let equal = |key| Expr::binary(BinaryOp::Eq, key, right.schema().fields()[0].expression());
        let first = Expr::binary(BinaryOp::Divide, Expr::Literal(Value::I64(1)), left.schema().fields()[0].expression());
        let second = Expr::binary(BinaryOp::Add, left.schema().fields()[1].expression(), Expr::Literal(Value::I64(1)));
        let condition = Expr::binary(BinaryOp::And, equal(first), equal(second));
        let layout = JoinLayout::new(&left, &right, Some(&condition), memory).unwrap();
        let page = ColumnBatch::from_rows(&[
            vec![Value::I64(1), Value::I64(4)], vec![Value::I64(0), Value::I64(8)],
        ], memory).unwrap();
        let owners = [0, 1].map(|i| Arc::downgrade(page.column_reservation(i)));
        let source = super::super::single_batch(Some(page), execution.context.clone());
        let mut batches = layout.left.project_batches(source, &execution.expressions).unwrap();
        let keys = batches.projection.as_ref().unwrap();
        assert_eq!((keys.passthrough, keys.programs.len()), (2, 2));
        let (page, failed) = batches.next().await.unwrap().unwrap();
        for (at, owner) in owners.iter().enumerate() {
            assert!(Arc::ptr_eq(page.column_reservation(at), &owner.upgrade().unwrap()));
        }
        assert_eq!(page.columns[2].value(1).unwrap(), Value::Null);
        assert_eq!(page.columns[3].value(1).unwrap(), Value::I64(9));
        let failed = failed.unwrap();
        assert_eq!(failed.rows.len, 1);
        assert_eq!(failed.errors[0].code, rtdb_lang::errors::DIVISION_BY_ZERO);
        assert_eq!([0, 1, 2, 3].map(|at| failed.has_failed(0, at)), [false, false, true, false]);
        assert!(batches.next().await.unwrap().is_none());
        drop((failed, page, batches, layout));
        assert_eq!(memory.used_bytes(), baseline);
    }

    #[test]
    fn direct_keys_skip_id_discovery_and_share_the_runtime_fields() {
        let left = input(0);
        let right = input(1);
        let mut build = InputBuilder::new(left.schema());
        let mut probe = InputBuilder::new(right.schema());
        let condition = Expr::binary(BinaryOp::Eq, right.schema().fields()[0].expression(), left.schema().fields()[0].expression());
        assert_eq!(project_keys(condition.clone(), &mut build, &mut probe, || panic!()).unwrap(), [condition]);
        let mut build = build.finish().unwrap();
        let probe = probe.finish().unwrap();
        assert_eq!(build.key_positions(), &[0]);
        assert_eq!(probe.key_positions(), &[0]);
        assert!(std::ptr::eq(build.schema.fields(), left.schema().fields()));
        assert!(std::ptr::eq(probe.schema.fields(), right.schema().fields()));
        let runtime = left.schema().nullable().unwrap();
        build.resolve_types(&runtime).unwrap();
        assert!(std::ptr::eq(build.schema.fields(), runtime.fields()));
        assert!(std::ptr::eq(build.original.fields(), runtime.fields()));
        assert_eq!(build.resolve_types(right.schema()).unwrap_err().code, super::super::errors::JOIN_SCHEMA);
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
        let equality = Expr::binary(BinaryOp::Eq, left.schema().fields()[0].expression(), right.schema().fields()[0].expression());
        assert_eq!(super::super::mark::hashed_equalities(&None, &equality), None);
        assert_eq!(super::super::mark::hashed_equalities(&Some(condition.clone()), &equality), None);
        let both = Expr::binary(BinaryOp::And, condition.clone(), equality.clone());
        assert_eq!(super::super::mark::hashed_equalities(&Some(both), &equality), Some(equality));
        assert_eq!(layout.comparisons, vec![condition]);
    }

    #[test]
    fn an_id_hidden_in_a_let_definition_still_blocks_a_computed_key() {
        let binding = Arc::new(rtdb_plan::MaterializedBinding { name: "q".into(), relation: Arc::new(input(u32::MAX)) });
        let body = Arc::new(input(1));
        let left = Relation::new(body.schema().clone(), rtdb_plan::RelationNode::Let { binding, body }).unwrap();
        let right = input(0);
        let computed = Expr::Coalesce(vec![left.schema().fields()[0].expression(), Expr::Literal(Value::I64(0))]);
        let condition = Expr::binary(BinaryOp::Eq, computed, right.schema().fields()[0].expression());
        let memory = MemoryBudget::new(1 << 24);
        let Err(error) = JoinLayout::new(&left, &right, Some(&condition), &memory) else { panic!() };
        assert_eq!(error.code, super::super::errors::COLUMN_ID);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn exhausted_identifiers_allow_direct_keys_but_refuse_a_projection() {
        let left = input(u32::MAX);
        let right = input(0);
        let memory = MemoryBudget::new(1 << 24);
        let first = left.schema().fields()[0].expression();
        let other = right.schema().fields()[0].expression();
        let direct = Expr::binary(BinaryOp::Eq, first.clone(), other.clone());
        assert_eq!(JoinLayout::new(&left, &right, Some(&direct), &memory).unwrap().left.key_count(), 1);
        let projected = Expr::Coalesce(vec![first, Expr::Literal(Value::I64(0))]);
        let condition = Expr::binary(BinaryOp::Eq, projected, other);
        let Err(error) = JoinLayout::new(&left, &right, Some(&condition), &memory) else { panic!() };
        assert_eq!(error.code, super::super::errors::COLUMN_ID);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn computed_equi_operands_are_cached_per_occurrence_and_replaced_with_columns() {
        let left = input(0); let right = input(1);
        let computed = Expr::Coalesce(vec![left.schema().fields()[0].expression(), Expr::Literal(Value::I64(0))]);
        let equality = Expr::binary(BinaryOp::Eq, computed.clone(), right.schema().fields()[0].expression());
        let memory = MemoryBudget::new(1 << 24);
        let mut layout = JoinLayout::new(&left, &right, Some(&Expr::binary(BinaryOp::And, equality.clone(), equality)), &memory).unwrap();
        assert_eq!(layout.left.expressions, [computed.clone(), computed]);
        assert!(layout.right.expressions.is_empty());
        assert_eq!(layout.left.schema.len(), 3);
        assert_eq!(layout.left.key_positions(), &[1, 2]);
        assert_eq!(layout.right.key_positions(), &[0, 0]);
        let planned = layout.left.schema.clone();
        let runtime = left.schema().nullable().unwrap();
        layout.left.resolve_types(&runtime).unwrap();
        assert_eq!(layout.left.schema.fields()[0], runtime.fields()[0]);
        assert_eq!(layout.left.schema.fields()[1..], planned.fields()[1..]);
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
