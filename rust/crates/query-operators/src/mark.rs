use crate::{BatchInput, BatchShape};
use std::sync::Arc;

use async_trait::async_trait;
use rtdb_budget::{memory::MemoryBudget, paid::PaidVec};
use rtdb_columnar::{
    BatchCursor, BatchWork, BoxBatchCursor, Column, ColumnBatch, compact_arrow_rows,
    distinct_charges, gather::{SelectionCustody, project_columns},
    poll_nested_batch, size_error,
};
use rtdb_plan::{BinaryOp, Expr, Relation, RelationNode, Schema, TemporalFilter};
use rtdb_value::{
    error::{Anomaly, Result},
    logical::{ListKind, LogicalType, ScalarType},
    truth,
    value::Value,
};

use crate::hash_split::{Step, Walk};
use crate::join_sides::BuildKeys;
use crate::{
    batch_join::{JoinWork, ProbeInput},
    expression_execution::ExpressionExecution,
    expressions::BatchRow,
    invalid,
    join_spill::{BlockWriter, Partitions, ReplayStats},
    keys::{BatchKeyIndex, KeyHash, KeyPurpose, Key, KeyWork, direct_key_equal},
    spill::{SpillFile, SpillReader, SpillWriter},
    trace::{OperatorCounter, OperatorObservation},
};

fn membership_build_key(
    batch: &ColumnBatch, position: usize, memory: &Arc<MemoryBudget>,
) -> Result<ColumnBatch> {
    let column = crate::column_at(batch, position)?;
    let owner = batch.column_reservation(position);
    let (array, field, logical, owner, rows) = match column {
        Column::Arrow { array, field, logical } => (array, field, logical, owner, 0..batch.len),
        Column::Selected(selection) => {
            let Some(((array, field, logical, custody), rows)) =
                selection.contiguous_source(0..batch.len)
            else {
                return project_columns(batch, &[position], SelectionCustody::Detach, memory);
            };
            (array, field, logical, custody.as_ref().unwrap_or(owner), rows)
        }
    };
    let logical_bytes = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?;
    let metadata = field.size().checked_mul(8)
        .and_then(|bytes| bytes.checked_add(logical_bytes))
        .and_then(|bytes| bytes.checked_add(512))
        .ok_or_else(size_error)?;
    let reservation = memory.reserve(metadata)?;
    let view = if rows == (0..array.len()) {
        Arc::clone(array)
    } else {
        array.slice(rows.start, rows.len())
    };
    let visible = view.to_data().get_slice_memory_size().unwrap_or(0);
    let backing = distinct_charges(std::iter::once(owner), memory)?.max(array.get_buffer_memory_size());
    let (array, custody) = if backing <= visible.saturating_mul(2).saturating_add(4096) {
        (view, Arc::clone(owner))
    } else {
        compact_arrow_rows(array.as_ref(), field, rows, memory)?
    };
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
    let scalar = |ty: &LogicalType| ty.legs().into_iter().all(|leg| matches!(leg, LogicalType::Null | LogicalType::Scalar(_)));
    (scalar(probe_type) && scalar(candidate_type) && rtdb_plan::validate_equality_types(probe_type, candidate_type).is_ok())
        .then_some((probe, candidate))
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
            .ok_or_else(|| invalid(crate::errors::MARK_INPUT, "Membership input cannot open as Arrow"))
    }

    fn is_null(column: &Column, row: usize, work: &dyn BatchWork) -> Result<bool> {
        if let Some(null) = column.null_at(row) { return Ok(null); }
        let _scratch = work.memory().reserve(column.bound(row)?)?;
        Ok(matches!(column.value(row)?, Value::Null | Value::Undefined))
    }

    async fn build(&mut self, build: ProbeInput, probe: ProbeInput) -> Result<MembershipState> {
        let context = self.work.as_ref();
        let memory = context.memory();
        let (probe_key, build_key) = self.keys;
        let schema = Schema::new(vec![crate::field_at(build.schema(), build_key)?.clone()])?;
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
            batch.validate_readable(context)?;
            if batch.len == 0 { continue; }
            let column = crate::column_at(&batch, build_key)?;
            for row in 0..batch.len {
                context.check_cancelled_at(row)?;
                self.facts = self.facts.with(Self::is_null(column, row, context)?);
            }
            let key = membership_build_key(&batch, build_key, memory)?;
            drop(batch);
            if !self.spill {
                index.build(key, shape, context)?;
                continue;
            }
            if let Some(writer) = &mut writer {
                writer.append(key, context).await?;
                continue;
            }
            count = count.checked_add(i64::try_from(key.len).map_err(|_| mark_size())?).ok_or_else(mark_size)?;
            if count > context.join_build_rows() {
                let mut spill = BlockWriter::new(&schema, context).await?;
                for key in held.drain() { spill.append(key, context).await?; }
                spill.append(key, context).await?;
                writer = Some(spill);
            } else {
                held.push(key)?;
            }
        }
        drop(build);
        let Some(build) = writer else {
            for key in held { index.build(key, shape, context)?; }
            let BatchInput { batches: probe, shape } = Self::open(probe).await?;
            return Ok(MembershipState::Memory { probe, shape, index });
        };
        let build = build.finish(context).await?.shuffle(1, context, |batch, row| membership_hash(batch, row, 0, context)).await?;
        let schema = probe.schema().clone();
        let BatchInput { batches: mut probe, .. } = Self::open(probe).await?;
        let mut writer = BlockWriter::new(&schema, context).await?;
        while let Some(batch) = poll_nested_batch(probe.as_mut()).await? {
            batch.validate_readable(context)?;
            writer.append(batch, context).await?;
        }
        let probe = writer.finish(context).await?.shuffle(build.count(), context, |batch, row| membership_hash(batch, row, probe_key, context)).await?;
        let disk = MembershipSpill { walk: Walk::new(build.nesting(&probe)?), build, probe, index: None, ready: None };
        Ok(MembershipState::Spill(disk))
    }

    fn mark_batch(&self, mut batch: ColumnBatch, index: &mut BatchKeyIndex, shape: BatchShape) -> Result<ColumnBatch> {
        let context = self.work.as_ref();
        let memory = context.memory();
        let probe_key = self.keys.0;
        let bytes = batch.len.checked_add(256).ok_or_else(mark_size)?;
        let reservation = memory.reserve(bytes)?;
        let mut marks = arrow_array::builder::BooleanBuilder::with_capacity(batch.len);
        for row in 0..batch.len {
            context.check_cancelled_at(row)?;
            let equal = index.mark_column(&batch, probe_key, row, shape, context)?;
            marks.append_option(self.facts.membership(equal));
        }
        let logical = LogicalType::Scalar(ScalarType::Bool).maybe();
        let field = Arc::new(rtdb_columnar::to_field("mark", &logical)?);
        batch.append_column(Column::Arrow { array: Arc::new(marks.finish()), field, logical: Some(logical) }, reservation, memory)?;
        Ok(batch)
    }
}

impl MembershipSpill {
    async fn next(&mut self, mark: &mut BatchMembership) -> Result<Option<ColumnBatch>> {
        let context = mark.work.as_ref();
        loop {
            context.check_cancelled()?;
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
            }
            let index = self.index.as_mut().ok_or_else(|| crate::broken("The build partition is not loaded"))?;
            let count = self.probe.frames(partition)?;
            let bytes = count.checked_mul(2 * std::mem::size_of::<ColumnBatch>()).and_then(|bytes| bytes.checked_add(256)).ok_or_else(mark_size)?;
            let reservation = context.memory().reserve(bytes)?;
            let mut ready = std::collections::VecDeque::with_capacity(count);
            for frame in 0..count {
                let batch = self.probe.read(partition, frame).await?;
                if let Some(stats) = &mut mark.spill_replay {
                    stats.probe_frame();
                }
                ready.push_back(mark.mark_batch(batch, index, BatchShape::Native)?);
            }
            self.walk.advance();
            self.ready = Some((ready, reservation));
        }
    }
}

pub fn membership_hash(batch: &ColumnBatch, row: usize, key: usize, context: &dyn KeyWork) -> Result<u32> {
    Key::for_columns(batch, row, BatchShape::Native, &[key], context)?.hash(KeyHash::join(context.timezone()))
}

fn mark_size() -> Anomaly {
    invalid(crate::errors::MARK_SIZE, "Membership state exceeds addressable memory")
}

fn cancelled() -> Anomaly {
    Anomaly::from_code(crate::errors::QUERY_CANCELLED, "Query cancelled")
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
        if index < self.probe.batch.columns.len() { self.probe.arrow_cell(index) }
        else { self.candidate.arrow_cell(index - self.probe.batch.columns.len()) }
    }

    fn value(&self, index: usize, scope: Option<&rtdb_budget::allocation::AllocationScope>) -> Result<Option<Value>> {
        if index < self.probe.batch.columns.len() { self.probe.value(index, scope) }
        else { self.candidate.value(index - self.probe.batch.columns.len(), scope) }
    }
}

pub fn mark_keys(schema: &Schema, comparison: &Expr, probe_width: usize) -> Option<(usize, usize)> {
    let Expr::Binary { op: BinaryOp::Eq, left, right } = comparison else { return None; };
    fn admitted(ty: &LogicalType, child: bool) -> bool {
        match ty {
            LogicalType::Maybe(value) | LogicalType::RunEndEncoded { value, .. } => admitted(value, child),
            LogicalType::Union(legs) => legs.iter().all(|leg| admitted(leg, child)),
            LogicalType::Null => true,
            LogicalType::Scalar(ScalarType::Timestamp { .. }) => !child,
            LogicalType::List { kind: ListKind::List | ListKind::FixedSizeList(_), element } => !child && admitted(element, true),
            LogicalType::Scalar(ScalarType::Utf8 | ScalarType::Binary) => true,
            LogicalType::Scalar(ScalarType::Bool | ScalarType::I8 | ScalarType::I16 | ScalarType::I32
                | ScalarType::I64 | ScalarType::F32 | ScalarType::F64) => child,
            _ => false,
        }
    }
    let position = |expr: &Expr| {
        let Expr::Column { id, .. } = expr else { return None; };
        let index = schema.position(*id)?;
        admitted(&schema.fields().get(index)?.data_type, false).then_some(index)
    };
    let (left, right) = (position(left)?, position(right)?);
    let (probe, build) = if left < right { (left, right) } else { (right, left) };
    (probe < probe_width && build >= probe_width).then(|| (probe, build - probe_width))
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
                Ok(_) => return Err(invalid(crate::errors::MARK_TYPE, "Mark comparison must return Boolean or null")),
                Err(error) => Err(error),
            }
        };
        *mark = truth::joined(false, std::mem::replace(mark, Ok(None)), || Ok(equal))?;
    }
    Ok(())
}

/// Whether the rows read before decide the mark, so that no other one is compared.
fn settled(mark: &Result<Option<bool>>) -> bool {
    matches!(mark, Ok(truth) if truth::absorbs(false, *truth))
}

pub async fn correlated_batch_mark(
    batch: &ColumnBatch,
    row: usize,
    mut dependent: BoxBatchCursor,
    comparison: &Expr,
    schema: &Schema,
    execution: &ExpressionExecution,
) -> Result<Option<bool>> {
    let mut mark = Ok(Some(false));
    let probe = BatchRow { batch, row, admit_dates: true };
    let keys = mark_keys(schema, comparison, batch.columns.len());
    while let Some(page) = poll_nested_batch(dependent.as_mut()).await? {
        page.validate_readable(execution.context.as_ref())?;
        let metadata = execution.scope()?;
        let invocation = execution.prepare_expression(comparison, schema, &metadata)?;
        compare_page(&probe, &page, &invocation, &mut mark, keys, execution).await?;
    }
    mark
}

pub struct SharedBatchMark {
    state: SharedState,
    schema: Schema,
    comparison: Expr,
    work: Arc<dyn JoinWork>,
    execution: ExpressionExecution,
    observation: Arc<dyn OperatorObservation>,
    candidate_replay_frames: Option<u64>,
}

enum SharedState {
    Unopened { build: ProbeInput, probe: ProbeInput },
    Open { candidates: CandidatePages, probe: BoxBatchCursor },
    Done,
}

enum CandidatePages {
    Memory(PaidVec<ColumnBatch>),
    Spill { file: Arc<SpillFile>, width: usize, multiple_pages: bool },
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
        schema: Schema,
        comparison: Expr,
        work: Arc<dyn JoinWork>,
        execution: ExpressionExecution,
        observation: Arc<dyn OperatorObservation>,
        observes: bool,
    ) -> Self {
        let candidate_replay_frames = observes.then_some(0);
        Self {
            state: SharedState::Unopened { build, probe },
            schema,
            comparison,
            work,
            execution,
            observation,
            candidate_replay_frames,
        }
    }

    /// The rows of `build`, or its failure, which counts only where the probe side has a row.
    async fn candidates(&mut self, build: ProbeInput) -> Result<CandidatePages> {
        let context = self.work.as_ref();
        let memory = context.memory();
        let schema = Arc::new(build.schema().clone());
        let BatchInput { batches: mut input, .. } = BatchMembership::open(build).await?;
        let mut batches = PaidVec::new(memory);
        let mut rows = 0i64;
        let mut multiple_pages = false;
        let mut spill = None::<SpillWriter>;
        while let Some(batch) = poll_nested_batch(input.as_mut()).await? {
            batch.validate_readable(context)?;
            if batch.len == 0 { continue; }
            multiple_pages |= rows > 0;
            rows = rows.checked_add(i64::try_from(batch.len).map_err(|_| mark_size())?).ok_or_else(mark_size)?;
            if spill.is_none() && rows > context.join_build_rows() {
                let mut writer = context.create_spill().await?;
                for held in batches.drain() { writer.write_columns(held, Arc::clone(&schema), memory).await?; }
                spill = Some(writer);
            }
            if let Some(writer) = &mut spill {
                writer.write_columns(batch, Arc::clone(&schema), memory).await?;
            } else {
                batches.push(batch)?;
            }
        }
        match spill {
            Some(writer) => Ok(CandidatePages::Spill { file: writer.finish().await?, width: schema.len(), multiple_pages }),
            None => Ok(CandidatePages::Memory(batches)),
        }
    }

    async fn apply(&mut self, mut batch: ColumnBatch, candidates: &CandidatePages) -> Result<ColumnBatch> {
        let context = self.work.as_ref();
        batch.validate_readable(context)?;
        let memory = context.memory();
        let reservation = memory.reserve(batch.len.checked_mul(2).and_then(|bytes| bytes.checked_add(256)).ok_or_else(mark_size)?)?;
        let keys = mark_keys(&self.schema, &self.comparison, batch.columns.len());
        let metadata = self.execution.scope()?;
        let invocation = self.execution.prepare_expression(&self.comparison, &self.schema, &metadata)?;
        let mut marks = arrow_array::builder::BooleanBuilder::with_capacity(batch.len);
        let mut spill = match candidates {
            CandidatePages::Spill { file, .. } => Some(context.spill_reader(file).await?),
            _ => None,
        };
        let mut first_page = None;
        for row in 0..batch.len {
            context.check_cancelled_at(row)?;
            let probe = BatchRow { batch: &batch, row, admit_dates: true };
            let mut mark = Ok(Some(false));
            match candidates {
                CandidatePages::Memory(pages) => for page in pages {
                    compare_page(&probe, &page, &invocation, &mut mark, keys, &self.execution).await?;
                    if settled(&mark) { break; }
                },
                CandidatePages::Spill { width, multiple_pages, .. } => {
                    let reader = spill.as_mut().ok_or_else(|| crate::broken("Spilled candidates have no reader"))?;
                    let replay_frames = &mut self.candidate_replay_frames;
                    if first_page.is_none() {
                        reader.rewind().await?;
                        first_page = read_mark_candidate(reader, *width, replay_frames).await?;
                    }
                    if let Some(page) = &first_page {
                        compare_page(&probe, &page, &invocation, &mut mark, keys, &self.execution).await?;
                        if !settled(&mark) {
                            if *multiple_pages {
                                drop(first_page.take());
                                while let Some(page) = read_mark_candidate(reader, *width, replay_frames).await? {
                                    compare_page(&probe, &page, &invocation, &mut mark, keys, &self.execution).await?;
                                    if settled(&mark) { break; }
                                }
                            } else if self.execution.context.cancellation().is_cancelled()
                                || self.execution.context.owner_cancellation().is_cancelled()
                            {
                                return Err(cancelled());
                            }
                        }
                    }
                }
            }
            marks.append_option(mark?);
        }
        drop(first_page);
        let ty = LogicalType::Scalar(ScalarType::Bool).maybe();
        let field = Arc::new(rtdb_columnar::to_field("mark", &ty)?);
        batch.append_column(Column::Arrow { array: Arc::new(marks.finish()), field, logical: Some(ty) }, reservation, memory)?;
        Ok(batch)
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
                    let candidates = match self.candidates(build).await {
                        Ok(candidates) => candidates,
                        Err(error) => {
                            probe.without_rows_or(error).await?;
                            continue;
                        }
                    };
                    let probe = BatchMembership::open(probe).await?.batches;
                    self.state = SharedState::Open { candidates, probe };
                }
                SharedState::Open { candidates, mut probe } => {
                    let Some(batch) = poll_nested_batch(probe.as_mut()).await? else { return Ok(None); };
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
