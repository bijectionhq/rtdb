use super::{BatchInput, BatchShape};
use std::sync::Arc;

use arrow_array::BooleanArray;
use arrow_buffer::{BooleanBufferBuilder, NullBuffer};
use async_trait::async_trait;
use rtdb_budget::{memory::{MemoryBudget, MemoryReservation}, paid::PaidVec};
use rtdb_columnar::{
    BatchCursor, BatchWork, BoxBatchCursor, Column, ColumnBatch, compact_arrow_rows,
    distinct_charges, gather::{SelectionCustody, project_columns},
    poll_nested_batch, size_error,
};
use rtdb_plan::{BinaryOp, Expr, Relation, RelationNode, Schema, TemporalFilter, UnaryOp};
use {
    rtdb_value::error::{Anomaly, Result},
    rtdb_scalar::truth,
    rtdb_storage_encoding::{
        logical::{ListKind, LogicalType, ScalarType},
        value::Value,
    },
};

use super::hash_split::{Step, Walk};
use super::join_key::{JoinLayout, KeyedBatches, hash_join_row, index_rows};
use super::join_sides::BuildKeys;
use super::join_storage::HashIndex;
use super::mark_pairs::{Place, leaves_out};
use super::mark_step::{self, MarkKeyTypeTag, MarkRowSide};
use super::{
    batch_join::{JoinWork, KeptRows, PairPredicate, ProbeInput},
    expression_execution::ExpressionExecution,
    expressions::BatchRow,
    invalid,
    join_spill::{BlockWriter, Partitions, ReplayStats},
    keys::{BatchKeyIndex, FlatProbe, KeyHash, KeyPurpose, direct_key_equal},
    spill::{SpillFile, SpillReader, SpillWriter},
    trace::{OperatorCounter, OperatorObservation},
};

type KeySource<'a> = (
    &'a arrow_array::ArrayRef,
    &'a arrow_schema::FieldRef,
    &'a Option<LogicalType>,
    &'a Arc<rtdb_budget::memory::MemoryReservation>,
    std::ops::Range<usize>,
);

fn select_key_source<'a>(
    column: &'a Column,
    owner: &'a Arc<rtdb_budget::memory::MemoryReservation>,
    len: usize,
) -> Option<KeySource<'a>> {
    match column {
        Column::Arrow { array, field, logical } => Some((array, field, logical, owner, 0..len)),
        Column::Selected(selection) => {
            let ((array, field, logical, custody), rows) = selection.contiguous_source(0..len)?;
            let owner = match custody {
                Some(custody) => custody,
                None => owner,
            };
            Some((array, field, logical, owner, rows))
        }
    }
}

enum KeyValidity {
    Present,
    Null,
    Mixed(arrow_buffer::NullBuffer),
}

/// Exact SQL validity of a nonempty flat key, restricted to the rows visible to this page.
fn flat_key_validity(batch: &ColumnBatch, position: usize) -> Option<KeyValidity> {
    if batch.len == 0 { return None; }
    let column = batch.columns.get(position)?;
    let (array, field, logical, _, rows) = select_key_source(column, batch.column_reservation(position), batch.len)?;
    if rows.len() != batch.len || rows.end > array.len() || array.data_type() != field.data_type()
        || !rtdb_columnar::scalar_layout(field.data_type())
        || !rtdb_columnar::stable_read_layout(logical.as_ref()?, field)
    {
        return None;
    }
    if field.data_type() == &arrow_schema::DataType::Null { return field.is_nullable().then_some(KeyValidity::Null); }
    let Some(nulls) = array.nulls() else { return Some(KeyValidity::Present); };
    if nulls.len() != array.len() { return None; }
    if nulls.null_count() == 0 { return Some(KeyValidity::Present); }
    let nulls = if rows.len() == array.len() { nulls.clone() } else { nulls.slice(rows.start, rows.len()) };
    Some(match nulls.null_count() {
        0 => KeyValidity::Present,
        n if n == batch.len => KeyValidity::Null,
        _ => KeyValidity::Mixed(nulls),
    })
}

fn compact_or_reuse_key(
    array: &arrow_array::ArrayRef,
    field: &arrow_schema::FieldRef,
    owner: &Arc<rtdb_budget::memory::MemoryReservation>,
    rows: std::ops::Range<usize>,
    memory: &Arc<MemoryBudget>,
) -> Result<(arrow_array::ArrayRef, Arc<rtdb_budget::memory::MemoryReservation>)> {
    let view = if rows == (0..array.len()) { Arc::clone(array) } else { array.slice(rows.start, rows.len()) };
    let visible = match view.to_data().get_slice_memory_size() {
        Ok(size) => size,
        Err(_) => 0,
    };
    let backing = distinct_charges(std::iter::once(owner), memory)?.max(array.get_buffer_memory_size());
    if mark_step::should_reuse_key_backing(backing, visible) {
        Ok((view, Arc::clone(owner)))
    } else {
        compact_arrow_rows(array.as_ref(), field, rows, memory)
    }
}

fn membership_build_key(
    batch: &ColumnBatch, position: usize, memory: &Arc<MemoryBudget>,
) -> Result<ColumnBatch> {
    let column = super::column_at(batch, position)?;
    let owner = batch.column_reservation(position);
    let Some((array, field, logical, owner, rows)) = select_key_source(column, owner, batch.len) else {
        return project_columns(batch, &[position], SelectionCustody::Detach, memory);
    };
    let logical_bytes = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?;
    let metadata = mark_step::build_key_metadata_bytes(field.size(), logical_bytes).ok_or_else(size_error)?;
    let reservation = memory.reserve(metadata)?;
    let (array, custody) = compact_or_reuse_key(array, field, owner, rows, memory)?;
    let column = Column::Arrow { array, field: Arc::clone(field), logical: logical.clone() };
    Ok(ColumnBatch::from_funded_parts(vec![column], batch.len, reservation, vec![custody]))
}

fn membership_key(input: &Schema, dependent: &Schema, comparison: &Expr) -> Option<(usize, usize)> {
    let Expr::Binary { op: BinaryOp::Eq, left, right } = comparison else { return None; };
    for (probe, candidate) in [(left.as_ref(), right.as_ref()), (right.as_ref(), left.as_ref())] {
        if let (Expr::Column { id: probe, .. }, Expr::Column { id: candidate, .. }) = (probe, candidate) {
            if let (Some(probe), Some(candidate)) = (input.position(*probe), dependent.position(*candidate)) {
                return Some((probe, candidate));
            }
        }
    }
    None
}

pub fn batch_membership_keys(input: &Schema, dependent: &Schema, comparison: &Expr) -> Option<(usize, usize)> {
    let (probe, candidate) = membership_key(input, dependent, comparison)?;
    let probe_type = &input.fields().get(probe)?.data_type;
    let candidate_type = &dependent.fields().get(candidate)?.data_type;
    let valid = mark_step::batch_membership_key_valid(
        probe_type.all_legs_match(LogicalType::is_plain_leg),
        candidate_type.all_legs_match(LogicalType::is_plain_leg),
        rtdb_plan::validate_equality_types(probe_type, candidate_type).is_ok(),
    );
    valid.then_some((probe, candidate))
}

pub fn bounded_membership_input(input: &Relation) -> bool {
    stacker::maybe_grow(128 * 1024, 2 * 1024 * 1024, || match input.node() {
        RelationNode::Scan(scan) => matches!(scan.valid_time, TemporalFilter::Default | TemporalFilter::At(_)),
        RelationNode::Project { input, .. } | RelationNode::Extend { input, .. } | RelationNode::Rename { input, .. }
        | RelationNode::Filter { input, .. } => bounded_membership_input(input),
        RelationNode::Values { .. } => true,
        _ => false,
    })
}

// The build retains only comparison keys. The probe keeps its payload and adds a Boolean vector.
pub struct BatchMembership {
    state: MembershipState,
    keys: (usize, usize),
    facts: BuildKeys,
    spill: bool,
    spill_replay: Option<ReplayStats>,
    work: Arc<dyn JoinWork>,
    observation: Arc<dyn OperatorObservation>,
}

enum MembershipState {
    Build { build: ProbeInput, probe: ProbeInput },
    Memory { probe: BoxBatchCursor, shape: BatchShape, index: BatchKeyIndex },
    Spill(MembershipSpill),
    Done,
}

struct MembershipSpill {
    build: Partitions,
    probe: Partitions,
    walk: Walk,
    index: Option<BatchKeyIndex>,
    ready: Option<(std::collections::VecDeque<ColumnBatch>, Arc<rtdb_budget::memory::MemoryReservation>)>,
}

impl Drop for BatchMembership {
    fn drop(&mut self) {
        if let Some(stats) = &self.spill_replay {
            stats.record(self.observation.as_ref());
        }
    }
}

impl BatchMembership {
    pub fn new(
        build: ProbeInput,
        probe: ProbeInput,
        keys: (usize, usize),
        spill: bool,
        work: Arc<dyn JoinWork>,
        observation: Arc<dyn OperatorObservation>,
        observes: bool,
    ) -> Self {
        let spill_replay = observes.then(ReplayStats::default);
        Self {
            state: MembershipState::Build { build, probe },
            keys,
            spill,
            spill_replay,
            facts: BuildKeys::none(),
            work,
            observation,
        }
    }

    async fn open(input: ProbeInput) -> Result<BatchInput> {
        input.open().await?
            .ok_or_else(|| invalid(super::errors::MARK_INPUT, "Membership input cannot open as Arrow"))
    }

    fn is_null(column: &Column, row: usize, work: &dyn BatchWork) -> Result<bool> {
        if let Some(null) = column.null_at(row) { return Ok(null); }
        let _scratch = work.memory().reserve(column.bound(row)?)?;
        Ok(matches!(column.value(row)?, Value::Null | Value::Undefined))
    }

    fn record_build_facts(&mut self, batch: &ColumnBatch, build_key: usize) -> Result<()> {
        let context = self.work.as_ref();
        if let Some(validity) = flat_key_validity(batch, build_key) {
            context.check_cancelled()?;
            self.facts = self.facts.with(!matches!(validity, KeyValidity::Present));
            return Ok(());
        }
        let column = super::column_at(batch, build_key)?;
        for row in 0..batch.len {
            context.check_cancelled_at(row)?;
            self.facts = self.facts.with(Self::is_null(column, row, context)?);
        }
        Ok(())
    }

    async fn absorb_build_key(
        &mut self,
        key: ColumnBatch,
        shape: BatchShape,
        key_field: &rtdb_plan::Field,
        index: &mut BatchKeyIndex,
        held: &mut PaidVec<ColumnBatch>,
        writer: &mut Option<BlockWriter>,
        count: &mut i64,
    ) -> Result<()> {
        let context = self.work.as_ref();
        if !self.spill {
            return index.build(key, shape, context);
        }
        if let Some(writer) = writer {
            return writer.append(key, context).await;
        }
        *count = mark_step::build_row_count_next(*count, key.len).ok_or_else(mark_size)?;
        if mark_step::build_exceeds_row_limit(*count, context.join_build_rows()) {
            let schema = Schema::new(vec![key_field.clone()])?;
            let mut spill = BlockWriter::new(&schema, context).await?;
            for item in held.drain() { spill.append(item, context).await?; }
            spill.append(key, context).await?;
            *writer = Some(spill);
        } else {
            held.push(key)?;
        }
        Ok(())
    }

    async fn finish_spilled_build(
        &mut self,
        writer: BlockWriter,
        probe: ProbeInput,
        probe_key: usize,
    ) -> Result<MembershipState> {
        let context = self.work.as_ref();
        let hashing = KeyHash::join(context.timezone());
        let build = writer.finish(context).await?.shuffle_keys(1, context, &[0], BatchShape::Native, hashing, None).await?;
        let schema = probe.schema().clone();
        let BatchInput { batches: mut probe, .. } = Self::open(probe).await?;
        let mut probe_writer = BlockWriter::new(&schema, context).await?;
        while let Some(batch) = poll_nested_batch(probe.as_mut()).await? {
            batch.validate_readable(context)?;
            probe_writer.append(batch, context).await?;
        }
        let probe = probe_writer.finish(context).await?
            .shuffle_keys(build.count(), context, &[probe_key], BatchShape::Native, hashing, None).await?;
        Ok(MembershipState::Spill(MembershipSpill { walk: Walk::new(build.nesting(&probe)?), build, probe, index: None, ready: None }))
    }

    async fn build(&mut self, build: ProbeInput, probe: ProbeInput) -> Result<MembershipState> {
        let context = self.work.as_ref();
        let memory = context.memory();
        let (probe_key, build_key) = self.keys;
        let schema = build.schema().clone();
        let key_field = super::field_at(&schema, build_key)?;
        let BatchInput { batches: mut build, shape } = Self::open(build).await?;
        let mut index = BatchKeyIndex::membership(context)?;
        let mut held = PaidVec::new(memory);
        let mut writer = None::<BlockWriter>;
        let mut count = 0i64;
        loop {
            let batch = match poll_nested_batch(build.as_mut()).await {
                Ok(Some(batch)) => batch,
                Ok(None) => break,
                // Without a probe row, no row asks for the build side.
                Err(error) => {
                    probe.without_rows_or(error).await?;
                    return Ok(MembershipState::Done);
                }
            };
            batch.validate_readable(self.work.as_ref())?;
            if batch.len == 0 { continue; }
            self.record_build_facts(&batch, build_key)?;
            let key = membership_build_key(&batch, build_key, self.work.memory())?;
            drop(batch);
            self.absorb_build_key(key, shape, key_field, &mut index, &mut held, &mut writer, &mut count).await?;
        }
        drop(build);
        let Some(writer) = writer else {
            for key in held { index.build(key, shape, self.work.as_ref())?; }
            let BatchInput { batches: probe, shape } = Self::open(probe).await?;
            return Ok(MembershipState::Memory { probe, shape, index });
        };
        self.finish_spilled_build(writer, probe, probe_key).await
    }

    fn mark_batch(&self, mut batch: ColumnBatch, index: &mut BatchKeyIndex, shape: BatchShape) -> Result<ColumnBatch> {
        let context = self.work.as_ref();
        let memory = context.memory();
        let probe_key = self.keys.0;
        let bytes = mark_step::mark_batch_reservation_bytes(batch.len).ok_or_else(mark_size)?;
        let reservation = memory.reserve(bytes)?;
        let mut marks = arrow_array::builder::BooleanBuilder::with_capacity(batch.len);
        index.mark_column(&batch, probe_key, shape, context, |equal| {
            marks.append_option(self.facts.membership(equal));
        })?;
        let logical = LogicalType::Scalar(ScalarType::Bool).maybe();
        let field = Arc::new(rtdb_columnar::to_field("mark", &logical)?);
        batch.append_column(Column::Arrow { array: Arc::new(marks.finish()), field, logical: Some(logical) }, reservation, memory)?;
        Ok(batch)
    }
}

impl MembershipSpill {
    async fn load_build_partition(&mut self, part: usize, mark: &mut BatchMembership) -> Result<()> {
        let context = mark.work.as_ref();
        let mut index = BatchKeyIndex::membership(context)?;
        if let Some(stats) = &mut mark.spill_replay {
            stats.start_build_partition();
        }
        for frame in 0..self.build.frames(part)? {
            context.check_cancelled()?;
            let batch = self.build.read(part, frame).await?;
            if let Some(stats) = &mut mark.spill_replay {
                stats.build_frame(batch.len);
            }
            index.build(batch, BatchShape::Native, context)?;
        }
        self.index = Some(index);
        Ok(())
    }

    async fn read_probe_partition(&mut self, partition: usize, mark: &mut BatchMembership) -> Result<()> {
        let context = mark.work.as_ref();
        let index = self.index.as_mut().ok_or_else(|| super::broken("The build partition is not loaded"))?;
        let count = self.probe.frames(partition)?;
        let bytes = mark_step::probe_queue_reservation_bytes(count, std::mem::size_of::<ColumnBatch>()).ok_or_else(mark_size)?;
        let reservation = context.memory().reserve(bytes)?;
        let mut ready = std::collections::VecDeque::with_capacity(count);
        for frame in 0..count {
            let batch = self.probe.read(partition, frame).await?;
            if let Some(stats) = &mut mark.spill_replay {
                stats.probe_frame();
            }
            ready.push_back(mark.mark_batch(batch, index, BatchShape::Native)?);
        }
        self.ready = Some((ready, reservation));
        Ok(())
    }

    async fn next(&mut self, mark: &mut BatchMembership) -> Result<Option<ColumnBatch>> {
        loop {
            mark.work.check_cancelled()?;
            if let Some(batch) = self.ready.as_mut().and_then(|(batches, _)| batches.pop_front()) { return Ok(Some(batch)); }
            self.ready = None;
            let part = self.walk.part();
            let partition = match self.walk.step() {
                Step::Done => return Ok(None),
                Step::Close => {
                    self.index = None;
                    self.walk.advance();
                    continue;
                }
                Step::Probe(partition) => partition,
            };
            if self.index.is_none() {
                self.load_build_partition(part, mark).await?;
            }
            self.read_probe_partition(partition, mark).await?;
            self.walk.advance();
        }
    }
}

fn mark_size() -> Anomaly {
    invalid(super::errors::MARK_SIZE, "Membership state exceeds addressable memory")
}

fn cancelled() -> Anomaly {
    Anomaly::from_code(super::errors::QUERY_CANCELLED, "Query cancelled")
}

#[async_trait]
impl BatchCursor for BatchMembership {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        loop {
            self.work.check_cancelled()?;
            match std::mem::replace(&mut self.state, MembershipState::Done) {
                MembershipState::Build { build, probe } => {
                    self.state = self.build(build, probe).await?;
                }
                MembershipState::Memory { mut probe, shape, mut index } => {
                    while let Some(batch) = poll_nested_batch(probe.as_mut()).await? {
                        if batch.len == 0 { continue; }
                        batch.validate_readable(self.work.as_ref())?;
                        let output = self.mark_batch(batch, &mut index, shape)?;
                        self.state = MembershipState::Memory { probe, shape, index };
                        return Ok(Some(output));
                    }
                    return Ok(None);
                }
                MembershipState::Spill(mut disk) => {
                    let output = disk.next(self).await?;
                    if output.is_some() { self.state = MembershipState::Spill(disk); }
                    return Ok(output);
                }
                MembershipState::Done => return Ok(None),
            }
        }
    }
}

struct MarkRow<'a> {
    probe: BatchRow<'a>,
    candidate: BatchRow<'a>,
}

impl rtdb_eval::RowInput for MarkRow<'_> {
    fn arrow_cell(&self, index: usize) -> Option<rtdb_columnar::ArrowCell<'_>> {
        match mark_step::mark_row_side_index(index, self.probe.batch.columns.len()) {
            MarkRowSide::Probe(i) => self.probe.arrow_cell(i),
            MarkRowSide::Candidate(i) => self.candidate.arrow_cell(i),
        }
    }

    fn value(&self, index: usize, scope: Option<&rtdb_budget::allocation::AllocationScope>) -> Result<Option<Value>> {
        match mark_step::mark_row_side_index(index, self.probe.batch.columns.len()) {
            MarkRowSide::Probe(i) => self.probe.value(i, scope),
            MarkRowSide::Candidate(i) => self.candidate.value(i, scope),
        }
    }
}

fn mark_key_scalar_tag(scalar: &ScalarType) -> MarkKeyTypeTag {
    match scalar {
        ScalarType::Timestamp { .. } => MarkKeyTypeTag::Timestamp,
        ScalarType::Utf8 | ScalarType::Binary => MarkKeyTypeTag::Utf8OrBinary,
        ScalarType::Bool | ScalarType::I8 | ScalarType::I16 | ScalarType::I32
            | ScalarType::I64 | ScalarType::F32 | ScalarType::F64 => MarkKeyTypeTag::NumericOrBool,
        _ => MarkKeyTypeTag::Other,
    }
}

fn mark_key_type_admitted(ty: &LogicalType, child: bool) -> bool {
    match ty {
        LogicalType::Maybe(value) | LogicalType::RunEndEncoded { value, .. } => mark_key_type_admitted(value, child),
        LogicalType::Union(legs) => legs.iter().all(|leg| mark_key_type_admitted(leg, child)),
        LogicalType::Null => mark_step::mark_key_admitted(MarkKeyTypeTag::Null, child),
        LogicalType::List { kind: ListKind::List | ListKind::FixedSizeList(_), element } => {
            mark_step::mark_key_admitted(MarkKeyTypeTag::List, child) && mark_key_type_admitted(element, true)
        }
        LogicalType::Scalar(scalar) => mark_step::mark_key_admitted(mark_key_scalar_tag(scalar), child),
        _ => mark_step::mark_key_admitted(MarkKeyTypeTag::Other, child),
    }
}

pub fn mark_keys(schema: &Schema, comparison: &Expr, probe_width: usize) -> Option<(usize, usize)> {
    let Expr::Binary { op: BinaryOp::Eq, left, right } = comparison else { return None; };
    let position = |expr: &Expr| {
        let Expr::Column { id, .. } = expr else { return None; };
        let index = schema.position(*id)?;
        mark_key_type_admitted(&schema.fields().get(index)?.data_type, false).then_some(index)
    };
    let (left, right) = (position(left)?, position(right)?);
    mark_step::order_mark_key_pair(left, right, probe_width)
}

/// What a pair adds to the mark: `comparison` where `condition` is true, and false elsewhere. The condition is asked as the
/// WHERE that it was, so a conjunct that is false or unknown lets the failure of another one go.
pub fn marked_pair(condition: &Option<Expr>, comparison: &Expr) -> Expr {
    let Some(condition) = condition else { return comparison.clone() };
    Expr::Case {
        branches: vec![(Expr::unary(UnaryOp::IsTrue, condition.clone()), comparison.clone())],
        otherwise: Box::new(Expr::Literal(Value::Bool(false))),
    }
}

/// The equalities of a mark that hashing may ask first: a pair for which one of them is not true is false.
pub fn hashed_equalities(condition: &Option<Expr>, comparison: &Expr) -> Option<Expr> {
    let mut pending: Vec<_> = condition.iter().map(|condition| (Place::Condition, condition)).chain([(Place::Comparison, comparison)]).collect();
    let mut equalities = Vec::new();
    while let Some((place, expression)) = pending.pop() {
        match expression {
            Expr::Binary { op: BinaryOp::And, left, right } => pending.extend([(place, right.as_ref()), (place, left.as_ref())]),
            Expr::Binary { op: BinaryOp::Eq, .. } => {
                let can_fail = (!expression.is_volatile()).then(|| !rtdb_plan::infallible(expression));
                if leaves_out(place, can_fail) { equalities.push(expression.clone()); }
            }
            _ => {}
        }
    }
    equalities.into_iter().reduce(|first, next| Expr::binary(BinaryOp::And, first, next))
}

/// Adds the comparisons of `probe` with the rows of `page` to `mark`, what `IN` or `ANY` gave over the rows read before (Lean
/// `Relational.fold_within`, `Failures.readUntil_anyOf`). A row that compares true settles it, and lets a comparison that fails go.
pub async fn compare_page(
    probe: &BatchRow<'_>,
    page: &ColumnBatch,
    invocation: &rtdb_eval::Program,
    mark: &mut Result<Option<bool>>,
    keys: Option<(usize, usize)>,
    execution: &ExpressionExecution,
) -> Result<()> {
    for row in 0..page.len {
        execution.context.check_cancelled_at(row)?;
        if settled(mark) { break; }
        compare_row(probe, page, row, invocation, mark, keys, execution).await?;
    }
    Ok(())
}

async fn compare_row(
    probe: &BatchRow<'_>,
    page: &ColumnBatch,
    row: usize,
    invocation: &rtdb_eval::Program,
    mark: &mut Result<Option<bool>>,
    keys: Option<(usize, usize)>,
    execution: &ExpressionExecution,
) -> Result<()> {
    let input = MarkRow {
        probe: BatchRow { batch: probe.batch, row: probe.row, admit_dates: probe.admit_dates },
        candidate: BatchRow { batch: page, row, admit_dates: true },
    };
    let direct = keys.and_then(|(left, right)| {
        direct_key_equal(probe.batch.columns.get(left)?, probe.row, page.columns.get(right)?, row, KeyPurpose::Pair.nulls())
    });
    let equal = if let Some(equal) = direct {
        Ok(equal)
    } else {
        let scope = execution.scope()?;
        match rtdb_lang::of_a_row(execution.evaluate_invocation_row(&scope, invocation, rtdb_eval::ExpressionRow::Borrowed(&input)).await)? {
            Ok(Value::Bool(equal)) => Ok(Some(equal)),
            Ok(Value::Null) => Ok(None),
            Ok(_) => return Err(invalid(super::errors::MARK_TYPE, "Mark comparison must return Boolean or null")),
            Err(error) => Err(error),
        }
    };
    *mark = truth::joined(false, std::mem::replace(mark, Ok(None)), || Ok(equal))?;
    Ok(())
}

/// Whether the row has each key. An equality with NULL is true for no pair, so a row without one is in no pair that counts.
fn has_keys(batch: &ColumnBatch, row: usize, keys: &[usize], context: &dyn JoinWork) -> Result<bool> {
    for &key in keys {
        if BatchMembership::is_null(super::column_at(batch, key)?, row, context)? { return Ok(false); }
    }
    Ok(true)
}

fn rows_with_keys(batch: ColumnBatch, keys: &[usize], context: &dyn JoinWork) -> Result<Option<ColumnBatch>> {
    let mut kept = KeptRows::new();
    if let [key] = keys && let Some(validity) = flat_key_validity(&batch, *key) {
        context.check_cancelled()?;
        match validity {
            KeyValidity::Present => return Ok(Some(batch)),
            KeyValidity::Null => return Ok(None),
            KeyValidity::Mixed(nulls) => {
                for (index, row) in nulls.valid_indices().enumerate() {
                    context.check_cancelled_at(index)?;
                    kept.keep(row, context)?;
                }
            }
        }
    } else {
        for row in 0..batch.len {
            context.check_cancelled_at(row)?;
            if has_keys(&batch, row, keys, context)? { kept.keep(row, context)?; }
        }
    }
    let width = batch.columns.len();
    if kept.is_whole(&batch, width) { return Ok(Some(batch)); }
    kept.gather(&batch, width, context)
}

/// Whether the rows read before decide the mark, so that no other one is compared.
fn settled(mark: &Result<Option<bool>>) -> bool {
    matches!(mark, Ok(truth) if truth::absorbs(false, *truth))
}

/// The two input layouts fix the direct key positions and program for every comparison in this mark.
pub struct MarkPredicate {
    predicate: PairPredicate,
    direct: Option<(usize, usize)>,
}

impl MarkPredicate {
    pub fn new(probe: &Schema, candidates: &Schema, comparison: Expr) -> Result<Self> {
        let schema = probe.concat(candidates)?;
        let direct = mark_keys(&schema, &comparison, probe.len());
        Ok(Self { predicate: PairPredicate::new(schema, comparison), direct })
    }

    pub(super) async fn correlated_batch_mark(
        &self, batch: &ColumnBatch, row: usize, mut dependent: BoxBatchCursor, execution: &ExpressionExecution,
    ) -> Result<Option<bool>> {
        let mut mark = Ok(Some(false));
        let probe = BatchRow { batch, row, admit_dates: true };
        while let Some(page) = poll_nested_batch(dependent.as_mut()).await? {
            page.validate_readable(execution.context.as_ref())?;
            let invocation = self.predicate.prepare(execution)?;
            compare_page(&probe, &page, invocation.program(), &mut mark, self.direct, execution).await?;
        }
        mark
    }
}

pub struct SharedBatchMark {
    state: SharedState,
    comparison: Arc<MarkPredicate>,
    keys: Option<(JoinLayout, KeyHash)>,
    /// How the build side and the probe side read dates.
    shapes: (BatchShape, BatchShape),
    work: Arc<dyn JoinWork>,
    execution: ExpressionExecution,
    observation: Arc<dyn OperatorObservation>,
    candidate_replay_frames: Option<u64>,
}

enum SharedState {
    Unopened { build: ProbeInput, probe: ProbeInput },
    Open { candidates: CandidatePages, probe: ProbePages },
    Parts(MarkParts),
    Done,
}

enum CandidatePages {
    Memory { pages: PaidVec<ColumnBatch>, places: Option<Places> },
    Spill { file: Arc<SpillFile>, width: usize, multiple_pages: bool },
}

/// The candidates as they were read: whole, or in parts by the hash of their keys.
enum Candidates {
    Pages(CandidatePages),
    Parts(Partitions),
}

/// The probe side, with its keys behind its columns where the mark has keys.
enum ProbePages {
    Plain(BoxBatchCursor),
    Keyed(KeyedBatches),
}

impl ProbePages {
    async fn next(&mut self) -> Result<Option<ColumnBatch>> {
        match self {
            Self::Plain(batches) => poll_nested_batch(batches.as_mut()).await,
            Self::Keyed(batches) => match batches.next().await? {
                // A key that can fail is none of a mark (`hashed_equalities`).
                Some((_, Some(_))) => Err(super::broken("A key of a mark failed")),
                Some((batch, None)) => Ok(Some(batch)),
                None => Ok(None),
            },
        }
    }
}

/// The candidates by the hash of their keys.
struct Places {
    index: HashIndex,
    /// The number of the first row of each page.
    starts: Vec<usize>,
    _reservation: Arc<rtdb_budget::memory::MemoryReservation>,
}

/// Both sides on disk, split alike by the hash of their keys. A probe row finds each candidate with its hash in one part.
struct MarkParts {
    build: Partitions,
    probe: Partitions,
    walk: Walk,
    held: Option<HeldFrames>,
    /// The next frame of the probe part that is read.
    frame: usize,
}

/// Some frames of a build part: at least one, and no more than the row limit and an eighth of the memory limit let in. A part
/// with more, such as that of one frequent key, is read in turns for each page of the probe side.
struct HeldFrames {
    candidates: CandidatePages,
    frames: std::ops::Range<usize>,
}

/// The Arrow result under construction across turns of a build partition.
/// Only an unresolved comparison error needs storage beyond the two bitmaps.
struct Marks {
    values: BooleanBufferBuilder,
    valid: Option<BooleanBufferBuilder>,
    failures: PaidVec<(usize, Anomaly)>,
    reservation: Arc<MemoryReservation>,
}

impl Marks {
    fn new(rows: usize, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let bytes = mark_step::marked_output_reservation_bytes(rows.div_ceil(8)).ok_or_else(mark_size)?;
        let reservation = memory.reserve(bytes)?;
        let mut values = BooleanBufferBuilder::new(rows);
        values.advance(rows);
        Ok(Self { values, valid: None, failures: PaidVec::new(memory), reservation })
    }

    fn all_settled(&self) -> bool {
        (0..self.values.len()).all(|row| self.values.get_bit(row))
    }

    /// Take failures in probe order. A later true comparison can still settle any of them.
    fn take_failures(&mut self) -> PaidVec<(usize, Anomaly)> {
        std::mem::replace(&mut self.failures, PaidVec::new(self.reservation.budget()))
    }

    fn answer(&self, row: usize) -> Option<bool> {
        self.valid.as_ref().is_none_or(|valid| valid.get_bit(row)).then(|| self.values.get_bit(row))
    }

    fn record(&mut self, row: usize, mark: Result<Option<bool>>) -> Result<()> {
        let answer = match mark {
            Ok(answer) => answer,
            Err(error) => return self.failures.push((row, error)),
        };
        if answer.is_none() && self.valid.is_none() {
            let len = self.values.len();
            let mut valid = BooleanBufferBuilder::new(len);
            valid.append_n(len, true);
            self.valid = Some(valid);
        }
        if let Some(valid) = &mut self.valid { valid.set_bit(row, answer.is_some()); }
        self.values.set_bit(row, truth::absorbs(false, answer));
        Ok(())
    }

    fn finish(self) -> Result<(BooleanArray, Arc<MemoryReservation>)> {
        if let Some((_, error)) = self.failures.into_iter().next() { return Err(error); }
        let nulls = self.valid.map(|valid| NullBuffer::new(valid.build())).filter(|mask| mask.null_count() != 0);
        Ok((BooleanArray::new(self.values.build(), nulls), self.reservation))
    }
}

impl Drop for SharedBatchMark {
    fn drop(&mut self) {
        if let Some(frames) = self.candidate_replay_frames {
            self.observation.add_counter(OperatorCounter::MarkSpillCandidateReplayFrames, frames);
        }
    }
}

impl SharedBatchMark {
    pub fn new(
        build: ProbeInput,
        probe: ProbeInput,
        comparison: MarkPredicate,
        keys: Option<JoinLayout>,
        work: Arc<dyn JoinWork>,
        execution: ExpressionExecution,
        observation: Arc<dyn OperatorObservation>,
        observes: bool,
    ) -> Self {
        let candidate_replay_frames = observes.then_some(0);
        Self {
            state: SharedState::Unopened { build, probe },
            comparison: Arc::new(comparison),
            keys: keys.map(|layout| (layout, KeyHash::join(work.timezone()))),
            shapes: (BatchShape::Native, BatchShape::Native),
            work,
            execution,
            observation,
            candidate_replay_frames,
        }
    }

    async fn append_candidate_batch(
        &mut self,
        batch: ColumnBatch,
        schema: &Arc<Schema>,
        batches: &mut PaidVec<ColumnBatch>,
        spill: &mut Option<SpillWriter>,
        rows: &mut i64,
    ) -> Result<()> {
        let context = self.work.as_ref();
        let memory = context.memory();
        *rows = mark_step::build_row_count_next(*rows, batch.len).ok_or_else(mark_size)?;
        if spill.is_none() && mark_step::build_exceeds_row_limit(*rows, context.join_build_rows()) {
            let mut writer = context.create_spill().await?;
            for held in batches.drain() { writer.write_columns(held, Arc::clone(schema), memory).await?; }
            *spill = Some(writer);
        }
        match spill {
            Some(writer) => writer.write_columns(batch, Arc::clone(schema), memory).await,
            None => batches.push(batch),
        }
    }

    /// The rows of `build`, or its failure, which counts only where the probe side has a row.
    async fn candidates(&mut self, build: ProbeInput) -> Result<Candidates> {
        if self.keys.is_some() { return self.keyed_candidates(build).await; }
        let context = self.work.as_ref();
        let schema = Arc::new(build.schema().clone());
        let BatchInput { batches: mut input, .. } = BatchMembership::open(build).await?;
        let mut batches = PaidVec::new(context.memory());
        let mut rows = 0i64;
        let mut multiple_pages = false;
        let mut spill = None::<SpillWriter>;
        while let Some(batch) = poll_nested_batch(input.as_mut()).await? {
            batch.validate_readable(self.work.as_ref())?;
            if batch.len == 0 { continue; }
            multiple_pages |= rows > 0;
            self.append_candidate_batch(batch, &schema, &mut batches, &mut spill, &mut rows).await?;
        }
        Ok(Candidates::Pages(match spill {
            Some(writer) => CandidatePages::Spill { file: writer.finish().await?, width: schema.len(), multiple_pages },
            None => CandidatePages::Memory { pages: batches, places: None },
        }))
    }

    fn keyed(&self) -> Result<(&JoinLayout, KeyHash)> {
        self.keys.as_ref().map(|(layout, hashing)| (layout, *hashing))
            .ok_or_else(|| super::broken("A mark without keys has no key layout"))
    }

    async fn append_keyed_candidate(
        context: &dyn JoinWork,
        batch: ColumnBatch,
        schema: &Schema,
        held: &mut PaidVec<ColumnBatch>,
        spill: &mut Option<BlockWriter>,
        rows: &mut i64,
    ) -> Result<()> {
        *rows = mark_step::build_row_count_next(*rows, batch.len).ok_or_else(mark_size)?;
        if spill.is_none() && mark_step::build_exceeds_row_limit(*rows, context.join_build_rows()) {
            let mut writer = BlockWriter::new(schema, context).await?;
            for item in held.drain() { writer.append(item, context).await?; }
            *spill = Some(writer);
        }
        match spill {
            Some(writer) => writer.append(batch, context).await,
            None => held.push(batch),
        }
    }

    async fn keyed_candidates(&mut self, build: ProbeInput) -> Result<Candidates> {
        let context = self.work.as_ref();
        let (layout, hashing) = self.keyed()?;
        let BatchInput { batches, shape } = BatchMembership::open(build).await?;
        let mut input = ProbePages::Keyed(layout.left.project_batches(batches, &self.execution)?);
        let mut held = PaidVec::new(context.memory());
        let mut rows = 0i64;
        let mut spill = None::<BlockWriter>;
        while let Some(batch) = input.next().await? {
            batch.validate_readable(context)?;
            let Some(batch) = rows_with_keys(batch, layout.left.key_positions(), context)? else { continue };
            Self::append_keyed_candidate(context, batch, &layout.left.schema, &mut held, &mut spill, &mut rows).await?;
        }
        let candidates = match spill {
            Some(writer) => Candidates::Parts(writer.finish(context).await?
                .shuffle_keys(1, context, layout.left.key_positions(), shape, hashing, None).await?),
            None => {
                let places = self.places(&held, shape)?;
                Candidates::Pages(CandidatePages::Memory { pages: held, places: Some(places) })
            }
        };
        self.shapes.0 = shape;
        Ok(candidates)
    }

    fn places(&self, pages: &[ColumnBatch], shape: BatchShape) -> Result<Places> {
        let context = self.work.as_ref();
        let bytes = mark_step::places_reservation_bytes(pages.len(), std::mem::size_of::<usize>()).ok_or_else(mark_size)?;
        let reservation = context.memory().reserve(bytes)?;
        let mut starts = Vec::with_capacity(pages.len());
        let mut rows = 0usize;
        for page in pages {
            starts.push(rows);
            rows = rows.checked_add(page.len).ok_or_else(mark_size)?;
        }
        let (layout, hashing) = self.keyed()?;
        let index = index_rows(pages, rows, layout.left.key_positions(), shape, hashing, context)?;
        Ok(Places { index, starts, _reservation: reservation })
    }

    /// The probe side on disk, in parts that nest with those of `build`.
    async fn probe_parts(&mut self, probe: BoxBatchCursor, build: Partitions) -> Result<MarkParts> {
        let context = self.work.as_ref();
        let (layout, hashing) = self.keyed()?;
        let mut input = ProbePages::Keyed(layout.right.project_batches(probe, &self.execution)?);
        let mut writer = BlockWriter::new(&layout.right.schema, context).await?;
        while let Some(batch) = input.next().await? {
            batch.validate_readable(context)?;
            writer.append(batch, context).await?;
        }
        let probe = writer.finish(context).await?
            .shuffle_keys(build.count(), context, layout.right.key_positions(), self.shapes.1, hashing, None).await?;
        Ok(MarkParts { walk: Walk::new(build.nesting(&probe)?), build, probe, held: None, frame: 0 })
    }

    async fn compare_parts_batch(&mut self, parts: &mut MarkParts, part: usize, batch: &ColumnBatch) -> Result<Marks> {
        let mut marks = Marks::new(batch.len, self.work.memory())?;
        let frames = parts.build.frames(part)?;
        let mut next = 0;
        loop {
            // The frames of another turn go before those of this one are read.
            if parts.held.as_ref().is_some_and(|held| held.frames.start != next) { parts.held = None; }
            let held = match parts.held.take() {
                Some(held) => held,
                None => self.held_frames(&mut parts.build, part, next).await?,
            };
            self.compare(batch, &held.candidates, &mut marks).await?;
            next = held.frames.end;
            parts.held = Some(held);
            if mark_step::parts_turn_finished(next, frames, marks.all_settled()) { break; }
        }
        Ok(marks)
    }

    async fn next_of_parts(&mut self, parts: &mut MarkParts) -> Result<Option<ColumnBatch>> {
        loop {
            self.work.check_cancelled()?;
            let part = parts.walk.part();
            let partition = match parts.walk.step() {
                Step::Done => return Ok(None),
                Step::Close => {
                    parts.held = None;
                    parts.walk.advance();
                    continue;
                }
                Step::Probe(partition) => partition,
            };
            if parts.frame >= parts.probe.frames(partition)? {
                parts.frame = 0;
                parts.walk.advance();
                continue;
            }
            let batch = parts.probe.read(partition, parts.frame).await?;
            parts.frame += 1;
            let marks = self.compare_parts_batch(parts, part, &batch).await?;
            return self.marked(batch, marks).map(Some);
        }
    }

    async fn held_frames(&mut self, build: &mut Partitions, part: usize, start: usize) -> Result<HeldFrames> {
        let frames = build.frames(part)?;
        let mut pages = PaidVec::new(self.work.memory());
        let share = mark_step::held_frames_memory_share(self.work.memory().limit_bytes());
        let (mut rows, mut bytes) = (0i64, 0usize);
        let mut end = start;
        while mark_step::held_frames_continue(end, start, frames, rows, self.work.join_build_rows(), bytes, share) {
            self.work.check_cancelled()?;
            let page = build.read(part, end).await?;
            rows = mark_step::build_row_count_next(rows, page.len).ok_or_else(mark_size)?;
            bytes = bytes.saturating_add(page.working_set_bytes(self.work.memory())?);
            pages.push(page)?;
            end += 1;
            if let Some(frames) = &mut self.candidate_replay_frames { *frames = frames.saturating_add(1); }
        }
        let places = self.places(&pages, self.shapes.0)?;
        Ok(HeldFrames { candidates: CandidatePages::Memory { pages, places: Some(places) }, frames: start..end })
    }

    async fn apply(&mut self, batch: ColumnBatch, candidates: &CandidatePages) -> Result<ColumnBatch> {
        let mut marks = Marks::new(batch.len, self.work.memory())?;
        self.compare(&batch, candidates, &mut marks).await?;
        self.marked(batch, marks)
    }

    async fn compare_indexed_row(
        &mut self,
        probe: &BatchRow<'_>,
        (pages, places): (&[ColumnBatch], &Places),
        flat: Option<&FlatProbe<'_>>,
        invocation: &rtdb_eval::Program,
        mark: &mut Result<Option<bool>>,
        keys: Option<(usize, usize)>,
    ) -> Result<()> {
        let context = self.work.as_ref();
        let hash = match flat {
            Some(flat) => match flat.hash(probe.row)? {
                Some(hash) => hash,
                None => return Ok(()),
            },
            None => {
                let (layout, hashing) = self.keyed()?;
                let positions = layout.right.key_positions();
                if !has_keys(probe.batch, probe.row, positions, context)? { return Ok(()); }
                hash_join_row(probe.batch, probe.row, positions, self.shapes.1, hashing, context)?
            }
        };
        for (asked, candidate) in places.index.candidates(hash).enumerate() {
            context.check_cancelled_at(asked)?;
            let (page, offset) = super::run_starts::place(&places.starts, candidate);
            let page = pages.get(page).ok_or_else(|| super::broken("A candidate of a mark has no page"))?;
            compare_row(probe, page, offset, invocation, mark, keys, &self.execution).await?;
            if settled(mark) { break; }
        }
        Ok(())
    }

    async fn compare_memory_pages_row(
        &mut self,
        probe: &BatchRow<'_>,
        pages: &[ColumnBatch],
        invocation: &rtdb_eval::Program,
        mark: &mut Result<Option<bool>>,
        keys: Option<(usize, usize)>,
    ) -> Result<()> {
        for page in pages {
            compare_page(probe, page, invocation, mark, keys, &self.execution).await?;
            if settled(mark) { break; }
        }
        Ok(())
    }

    async fn compare_spilled_row(
        &mut self,
        probe: &BatchRow<'_>,
        spill: &mut Option<SpillReader>,
        first_page: &mut Option<ColumnBatch>,
        width: usize,
        multiple_pages: bool,
        invocation: &rtdb_eval::Program,
        mark: &mut Result<Option<bool>>,
        keys: Option<(usize, usize)>,
    ) -> Result<()> {
        let reader = spill.as_mut().ok_or_else(|| super::broken("Spilled candidates have no reader"))?;
        let replay_frames = &mut self.candidate_replay_frames;
        if first_page.is_none() {
            reader.rewind().await?;
            *first_page = read_mark_candidate(reader, width, replay_frames).await?;
        }
        let Some(page) = first_page.as_ref() else { return Ok(()); };
        compare_page(probe, page, invocation, mark, keys, &self.execution).await?;
        if settled(mark) { return Ok(()); }
        if multiple_pages {
            drop(first_page.take());
            return self.compare_spilled_tail(probe, reader, width, invocation, mark, keys).await;
        }
        self.check_spilled_cancelled()
    }

    async fn compare_spilled_tail(
        &mut self,
        probe: &BatchRow<'_>,
        reader: &mut SpillReader,
        width: usize,
        invocation: &rtdb_eval::Program,
        mark: &mut Result<Option<bool>>,
        keys: Option<(usize, usize)>,
    ) -> Result<()> {
        while let Some(page) = read_mark_candidate(reader, width, &mut self.candidate_replay_frames).await? {
            compare_page(probe, &page, invocation, mark, keys, &self.execution).await?;
            if settled(mark) { break; }
        }
        Ok(())
    }

    fn check_spilled_cancelled(&self) -> Result<()> {
        if self.execution.context.cancellation().is_cancelled()
            || self.execution.context.owner_cancellation().is_cancelled()
        {
            return Err(cancelled());
        }
        Ok(())
    }

    /// Adds the comparisons of each row of `batch` with `candidates` to its mark.
    async fn compare(&mut self, batch: &ColumnBatch, candidates: &CandidatePages, marks: &mut Marks) -> Result<()> {
        batch.validate_readable(self.work.as_ref())?;
        let comparison = Arc::clone(&self.comparison);
        let keys = comparison.direct;
        let prepared = comparison.predicate.prepare(&self.execution)?;
        let invocation = prepared.program();
        let flat = self.keys.as_ref().and_then(|(layout, hashing)| FlatProbe::bind(batch, layout.right.key_positions(), *hashing));
        let mut spill = match candidates {
            CandidatePages::Spill { file, .. } => Some(self.work.spill_reader(file).await?),
            _ => None,
        };
        let mut first_page = None;
        let mut failures = marks.take_failures().into_iter().peekable();
        for row in 0..batch.len {
            self.work.check_cancelled_at(row)?;
            let mut mark = match failures.next_if(|(at, _)| *at == row) {
                Some((_, error)) => Err(error),
                None => Ok(marks.answer(row)),
            };
            if settled(&mark) { continue; }
            let probe = BatchRow { batch, row, admit_dates: true };
            match candidates {
                CandidatePages::Memory { pages, places: Some(places) } =>
                    self.compare_indexed_row(&probe, (pages, places), flat.as_ref(), invocation, &mut mark, keys).await?,
                CandidatePages::Memory { pages, places: None } =>
                    self.compare_memory_pages_row(&probe, pages, invocation, &mut mark, keys).await?,
                CandidatePages::Spill { width, multiple_pages, .. } =>
                    self.compare_spilled_row(&probe, &mut spill, &mut first_page, *width, *multiple_pages, invocation, &mut mark, keys).await?,
            }
            marks.record(row, mark)?;
        }
        Ok(())
    }

    /// The rows of `batch` beside their marks, without their keys. The first mark that is a failure is the failure of the query.
    fn marked(&self, mut batch: ColumnBatch, found: Marks) -> Result<ColumnBatch> {
        let memory = self.work.memory();
        let (marks, reservation) = found.finish()?;
        if let Some((layout, _)) = &self.keys && mark_step::needs_key_column_strip(layout.right.original.len(), batch.columns.len()) {
            batch.truncate_columns(layout.right.original.len());
        }
        let ty = LogicalType::Scalar(ScalarType::Bool).maybe();
        let field = Arc::new(rtdb_columnar::to_field("mark", &ty)?);
        batch.append_column(Column::Arrow { array: Arc::new(marks), field, logical: Some(ty) }, reservation, memory)?;
        Ok(batch)
    }

    async fn open_shared_state(&mut self, build: ProbeInput, probe: ProbeInput) -> Result<SharedState> {
        let candidates = match self.candidates(build).await {
            Ok(candidates) => candidates,
            Err(error) => {
                probe.without_rows_or(error).await?;
                return Ok(SharedState::Done);
            }
        };
        let BatchInput { batches: probe, shape } = BatchMembership::open(probe).await?;
        self.shapes.1 = shape;
        match candidates {
            Candidates::Parts(build) => Ok(SharedState::Parts(self.probe_parts(probe, build).await?)),
            Candidates::Pages(candidates) => {
                let probe = match &self.keys {
                    Some((layout, _)) => ProbePages::Keyed(layout.right.project_batches(probe, &self.execution)?),
                    None => ProbePages::Plain(probe),
                };
                Ok(SharedState::Open { candidates, probe })
            }
        }
    }
}

async fn read_mark_candidate(
    reader: &mut SpillReader, width: usize, replay_frames: &mut Option<u64>,
) -> Result<Option<ColumnBatch>> {
    let page = reader.read_columns(width).await?;
    if let Some(frames) = replay_frames
        && page.is_some()
    {
        *frames = frames.saturating_add(1);
    }
    Ok(page)
}

#[async_trait]
impl BatchCursor for SharedBatchMark {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        loop {
            self.work.check_cancelled()?;
            match std::mem::replace(&mut self.state, SharedState::Done) {
                SharedState::Unopened { build, probe } => {
                    self.state = self.open_shared_state(build, probe).await?;
                }
                SharedState::Parts(mut parts) => {
                    let output = self.next_of_parts(&mut parts).await?;
                    if output.is_some() { self.state = SharedState::Parts(parts); }
                    return Ok(output);
                }
                SharedState::Open { candidates, mut probe } => {
                    let Some(batch) = probe.next().await? else { return Ok(None); };
                    let output = self.apply(batch, &candidates).await?;
                    self.state = SharedState::Open { candidates, probe };
                    return Ok(Some(output));
                }
                SharedState::Done => return Ok(None),
            }
        }
    }
}

#[cfg(test)]
mod membership_key_tests {
    use super::*;
    use arrow_array::ArrayRef;
    use arrow_schema::{DataType, Field as ArrowField};

    #[test]
    fn mark_turns_share_the_final_arrow_buffers_and_only_fund_failures_as_needed() {
        use arrow_array::Array;

        let rows = 65_539usize;
        let bytes = 2 * rows.div_ceil(8) + 256;
        let denied = MemoryBudget::new(bytes - 1);
        assert!(Marks::new(rows, &denied).err().unwrap().is_memory_exhausted());
        assert_eq!(denied.used_bytes(), 0);
        let memory = MemoryBudget::new(bytes);
        let mut marks = Marks::new(rows, &memory).unwrap();
        assert!(marks.valid.is_none());
        assert!(!marks.all_settled());
        for row in [0, 63, 64, rows - 1] {
            marks.record(row, Ok(None)).unwrap();
            assert_eq!(marks.answer(row), None);
        }
        marks.record(63, Ok(Some(true))).unwrap();
        marks.record(rows - 1, Ok(Some(true))).unwrap();
        let address = marks.values.as_slice().as_ptr();
        let (array, charge) = marks.finish().unwrap();
        assert_eq!(array.values().values().as_ptr(), address);
        assert_eq!((array.len(), array.null_count(), array.true_count()), (rows, 2, 2));
        assert!(array.is_null(0) && array.is_null(64));
        assert!(array.value(63) && array.value(rows - 1));
        assert!(!array.value(65));
        drop((array, charge));
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn a_later_true_settles_a_failed_mark_and_the_first_remaining_failure_wins() {
        let memory = MemoryBudget::new(1 << 20);
        let mut marks = Marks::new(7, &memory).unwrap();
        let initial = memory.used_bytes();
        marks.record(0, Ok(None)).unwrap();
        for row in [1, 3, 6] {
            marks.record(row, Err(invalid(super::super::errors::MARK_TYPE, format!("row {row}")))).unwrap();
        }
        assert!(memory.used_bytes() > initial);
        let mut previous = marks.take_failures().into_iter();
        marks.record(0, Ok(Some(true))).unwrap();
        for (row, error) in previous.by_ref() {
            let next = truth::joined(false, Err(error), || Ok(Ok(Some(row == 1)))).unwrap();
            marks.record(row, next).unwrap();
        }
        drop(previous);
        assert_eq!(marks.answer(1), Some(true));
        assert_eq!(marks.finish().err().unwrap().message.as_deref(), Some("row 3"));
        let mut marks = Marks::new(1, &memory).unwrap();
        marks.record(0, Ok(None)).unwrap();
        marks.record(0, Ok(Some(true))).unwrap();
        assert!(marks.all_settled());
        let (array, charge) = marks.finish().unwrap();
        assert!(array.value(0));
        assert!(arrow_array::Array::nulls(&array).is_none());
        drop((array, charge));
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn a_mark_binds_at_the_first_dependent_page_and_reuses_only_the_program() {
        use super::super::{expression_execution::OuterRows, expressions::fixtures::fixture_context, single_batch};
        use rtdb_eval::parameters::BoundParameters;
        use rtdb_value::timestamp::Timestamp;

        let memory = MemoryBudget::new(1 << 20);
        let context = fixture_context(Arc::clone(&memory), "UTC", Timestamp(0));
        let bound = |value| ExpressionExecution {
            context: Arc::clone(&context),
            parameters: Arc::new(BoundParameters::infer(vec![Value::Bool(value)], &memory).unwrap()),
            outer: OuterRows::empty(&memory).unwrap(),
        };
        let (yes, no) = (bound(true), bound(false));
        let probe = ColumnBatch::with_column_capacity(2, 0, &memory).unwrap();
        let comparison = MarkPredicate::new(&Schema::default(), &Schema::default(),
            Expr::Parameter { index: 0, data_type: LogicalType::Scalar(ScalarType::Bool) }).unwrap();
        let before = memory.used_bytes();
        let empty = single_batch(None, Arc::clone(&context));
        assert_eq!(comparison.correlated_batch_mark(&probe, 0, empty, &yes).await.unwrap(), Some(false));
        assert_eq!(memory.used_bytes(), before);
        let candidates = || single_batch(Some(ColumnBatch::with_column_capacity(1, 0, &memory).unwrap()), Arc::clone(&context));
        assert_eq!(comparison.correlated_batch_mark(&probe, 0, candidates(), &yes).await.unwrap(), Some(true));
        let retained = memory.used_bytes();
        assert!(retained > before);
        {
            let first = comparison.predicate.prepare(&yes).unwrap();
            assert_eq!(comparison.correlated_batch_mark(&probe, 1, candidates(), &no).await.unwrap(), Some(false));
            let next = comparison.predicate.prepare(&no).unwrap();
            assert!(std::ptr::eq(first.program(), next.program()));
            assert_eq!(memory.used_bytes(), retained);
        }
        drop(comparison);
        assert_eq!(memory.used_bytes(), before);
        drop((probe, yes, no));
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn key_validity_counts_only_the_selected_window_at_the_physical_bit_offset() {
        use rtdb_columnar::{SelectedColumn, SelectedRows};
        let memory = MemoryBudget::new(1 << 20);
        let storage: ArrayRef = Arc::new(arrow_array::Int64Array::from(vec![
            Some(99), None, Some(12), Some(14), None, Some(18), None, None, Some(25),
        ]));
        let field = Arc::new(ArrowField::new("k", DataType::Int64, true));
        let logical = LogicalType::Scalar(ScalarType::I64).maybe();
        let sources = Arc::new(vec![Some((storage.slice(1, 7), field, Some(logical), None)), None]);
        let validity = |cells: SelectedRows| {
            let len = cells.len();
            let key = Column::Selected(SelectedColumn { sources: Arc::clone(&sources), cells });
            let batch = ColumnBatch::settled(vec![key], len, memory.reserve(4096).unwrap()).unwrap();
            flat_key_validity(&batch, 0)
        };
        assert!(matches!(validity(SelectedRows::Span(1..3)), Some(KeyValidity::Present)));
        assert!(matches!(validity(SelectedRows::Span(5..7)), Some(KeyValidity::Null)));
        let Some(KeyValidity::Mixed(mask)) = validity(SelectedRows::Span(1..6)) else { panic!() };
        assert_eq!(mask.valid_indices().collect::<Vec<_>>(), [0, 1, 3]);
        drop(mask);
        assert!(validity(SelectedRows::Span(1..1)).is_none());
        assert!(validity(SelectedRows::Span(0..8)).is_none());
        for picks in [vec![(0, 1), (0, 4)], vec![(1, 0)]] {
            assert!(validity(SelectedRows::Picks(Arc::new(picks))).is_none());
        }
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn membership_build_key_reuses_an_independently_funded_column() {
        let memory = MemoryBudget::new(1 << 20);
        let (first, first_charge) = rtdb_columnar::pack_evaluated_column(&[Value::I64(42), Value::I64(42)], &memory).unwrap();
        let mut source = ColumnBatch::settled(vec![first], 2, first_charge).unwrap();
        let array: ArrayRef = Arc::new(arrow_array::Int64Array::from(vec![Some(10), None]));
        let field = Arc::new(ArrowField::new("key", DataType::Int64, true));
        let logical = LogicalType::Scalar(ScalarType::I64).maybe();
        source.append_column(Column::Arrow { array: Arc::clone(&array), field, logical: Some(logical) },
            memory.reserve(1024).unwrap(), &memory).unwrap();
        let owner = Arc::downgrade(source.column_reservation(1));
        let key = membership_build_key(&source, 1, &memory).unwrap();
        drop(source);
        let [Column::Arrow { array: retained, .. }] = key.columns.as_slice() else {
            panic!("Expected one direct Arrow key");
        };
        assert!(Arc::ptr_eq(retained, &array));
        assert!(owner.upgrade().is_some());
        drop((key, array));
        assert!(owner.upgrade().is_none());
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn membership_build_key_detaches_wide_backing_and_keeps_nullable_date64() {
        use arrow_array::{Date64Array, RecordBatch, StringArray};
        use arrow_schema::Schema;

        let memory = MemoryBudget::new(3 << 20);
        let date = LogicalType::Scalar(ScalarType::DateMilli).maybe();
        let schema = Arc::new(Schema::new(vec![
            ArrowField::new("payload", DataType::Utf8, false),
            rtdb_columnar::to_field("key", &date).unwrap(),
        ]));
        let record = RecordBatch::try_new(schema, vec![
            Arc::new(StringArray::from(vec!["x".repeat(1 << 20), String::new()])),
            Arc::new(Date64Array::from(vec![Some(86_400_000), None])),
        ]).unwrap();
        let source = rtdb_columnar::FundedBatch::admit_raw(record, &memory).unwrap();
        let owner = Arc::downgrade(&source.columns()[0].owners()[0]);
        let batch = ColumnBatch::from_funded(source, &memory).unwrap();
        let key = membership_build_key(&batch, 1, &memory).unwrap();
        drop(batch);
        assert!(owner.upgrade().is_none());
        let [Column::Arrow { array, logical, .. }] = key.columns.as_slice() else {
            panic!("Expected one direct Arrow key");
        };
        assert_eq!(array.data_type(), &DataType::Date64);
        assert_eq!(logical.as_ref(), Some(&date));
        assert_eq!(key.columns[0].value(0).unwrap(), Value::DateMilli(86_400_000));
        assert_eq!(key.columns[0].value(1).unwrap(), Value::Null);
        assert!(memory.used_bytes() < 64 * 1024);
        drop(key);
        assert_eq!(memory.used_bytes(), 0);
    }
}
