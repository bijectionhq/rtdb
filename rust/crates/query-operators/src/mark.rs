use crate::{BatchInput, BatchShape};
use std::sync::Arc;

use async_trait::async_trait;
use rtdb_budget::{memory::MemoryBudget, paid::PaidVec};
use rtdb_columnar::{
    BatchCursor, BatchWork, BoxBatchCursor, Column, ColumnBatch, compact_arrow_rows,
    distinct_charges, gather::{SelectionCustody, project_columns},
    poll_nested_batch, size_error,
};
use rtdb_plan::{BinaryOp, Expr, Relation, RelationNode, Schema, TemporalFilter, UnaryOp};
use rtdb_value::{
    error::{Anomaly, Result},
    logical::{ListKind, LogicalType, ScalarType},
    truth,
    value::Value,
};

use crate::hash_split::{Step, Walk};
use crate::join_key::{JoinLayout, KeyedBatches, hash_join_row, index_rows};
use crate::join_sides::BuildKeys;
use crate::join_storage::HashIndex;
use crate::mark_pairs::{Place, leaves_out};
use crate::{
    batch_join::{JoinWork, KeptRows, ProbeInput},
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
            Expr::Binary { op: BinaryOp::Eq, .. } if !expression.is_volatile() && leaves_out(place, !rtdb_plan::infallible(expression)) =>
                equalities.push(expression.clone()),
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
            Ok(_) => return Err(invalid(crate::errors::MARK_TYPE, "Mark comparison must return Boolean or null")),
            Err(error) => Err(error),
        }
    };
    *mark = truth::joined(false, std::mem::replace(mark, Ok(None)), || Ok(equal))?;
    Ok(())
}

/// Whether the row has each key. An equality with NULL is true for no pair, so a row without one is in no pair that counts.
fn has_keys(batch: &ColumnBatch, row: usize, keys: &[usize], context: &dyn JoinWork) -> Result<bool> {
    for &key in keys {
        if BatchMembership::is_null(crate::column_at(batch, key)?, row, context)? { return Ok(false); }
    }
    Ok(true)
}

fn rows_with_keys(batch: ColumnBatch, keys: &[usize], context: &dyn JoinWork) -> Result<Option<ColumnBatch>> {
    let mut kept = KeptRows::new();
    for row in 0..batch.len {
        context.check_cancelled_at(row)?;
        if has_keys(&batch, row, keys, context)? { kept.keep(row, context)?; }
    }
    let width = batch.columns.len();
    if kept.is_whole(&batch, width) { return Ok(Some(batch)); }
    kept.gather(&batch, width, context)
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
    keys: Option<JoinLayout>,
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
                Some((_, Some(_))) => Err(crate::broken("A key of a mark failed")),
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

/// What each row of a page has met so far.
type Marks = PaidVec<Result<Option<bool>>>;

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
        keys: Option<JoinLayout>,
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
            keys,
            shapes: (BatchShape::Native, BatchShape::Native),
            work,
            execution,
            observation,
            candidate_replay_frames,
        }
    }

    /// The rows of `build`, or its failure, which counts only where the probe side has a row.
    async fn candidates(&mut self, build: ProbeInput) -> Result<Candidates> {
        if self.keys.is_some() { return self.keyed_candidates(build).await; }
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
        Ok(Candidates::Pages(match spill {
            Some(writer) => CandidatePages::Spill { file: writer.finish().await?, width: schema.len(), multiple_pages },
            None => CandidatePages::Memory { pages: batches, places: None },
        }))
    }

    fn layout(&self) -> Result<&JoinLayout> { self.keys.as_ref().ok_or_else(|| crate::broken("A mark without keys has no key layout")) }

    async fn keyed_candidates(&mut self, build: ProbeInput) -> Result<Candidates> {
        let context = self.work.as_ref();
        let memory = context.memory();
        let layout = self.layout()?;
        let BatchInput { batches, shape } = BatchMembership::open(build).await?;
        let mut input = ProbePages::Keyed(layout.left.project_batches(batches, &self.execution)?);
        let mut held = PaidVec::new(memory);
        let mut rows = 0i64;
        let mut spill = None::<BlockWriter>;
        while let Some(batch) = input.next().await? {
            batch.validate_readable(context)?;
            let Some(batch) = rows_with_keys(batch, layout.left.key_positions(), context)? else { continue };
            rows = rows.checked_add(i64::try_from(batch.len).map_err(|_| mark_size())?).ok_or_else(mark_size)?;
            if spill.is_none() && rows > context.join_build_rows() {
                let mut writer = BlockWriter::new(&layout.left.schema, context).await?;
                for held in held.drain() { writer.append(held, context).await?; }
                spill = Some(writer);
            }
            match &mut spill {
                Some(writer) => writer.append(batch, context).await?,
                None => held.push(batch)?,
            }
        }
        let candidates = match spill {
            Some(writer) => Candidates::Parts(writer.finish(context).await?
                .shuffle_keys(1, context, layout.left.key_positions(), shape, KeyHash::join(context.timezone()), None).await?),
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
        let bytes = pages.len().checked_mul(std::mem::size_of::<usize>()).and_then(|bytes| bytes.checked_add(256)).ok_or_else(mark_size)?;
        let reservation = context.memory().reserve(bytes)?;
        let mut starts = Vec::with_capacity(pages.len());
        let mut rows = 0usize;
        for page in pages {
            starts.push(rows);
            rows = rows.checked_add(page.len).ok_or_else(mark_size)?;
        }
        let index = index_rows(pages, rows, self.layout()?.left.key_positions(), shape, KeyHash::join(context.timezone()), context)?;
        Ok(Places { index, starts, _reservation: reservation })
    }

    /// The probe side on disk, in parts that nest with those of `build`.
    async fn probe_parts(&mut self, probe: BoxBatchCursor, build: Partitions) -> Result<MarkParts> {
        let context = self.work.as_ref();
        let layout = self.layout()?;
        let mut input = ProbePages::Keyed(layout.right.project_batches(probe, &self.execution)?);
        let mut writer = BlockWriter::new(&layout.right.schema, context).await?;
        while let Some(batch) = input.next().await? {
            batch.validate_readable(context)?;
            writer.append(batch, context).await?;
        }
        let probe = writer.finish(context).await?
            .shuffle_keys(build.count(), context, layout.right.key_positions(), self.shapes.1, KeyHash::join(context.timezone()), None).await?;
        Ok(MarkParts { walk: Walk::new(build.nesting(&probe)?), build, probe, held: None, frame: 0 })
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
            let mut marks = self.no_marks(&batch)?;
            let frames = parts.build.frames(part)?;
            let mut next = 0;
            loop {
                // The frames of another turn go before those of this one are read.
                if parts.held.as_ref().is_some_and(|held| held.frames.start != next) { parts.held = None; }
                let held = match parts.held.take() {
                    Some(held) => held,
                    None => self.held_frames(&mut parts.build, part, next).await?,
                };
                self.compare(&batch, &held.candidates, &mut marks).await?;
                next = held.frames.end;
                parts.held = Some(held);
                if next >= frames || marks.iter().all(settled) { break; }
            }
            return self.marked(batch, marks).map(Some);
        }
    }

    async fn held_frames(&mut self, build: &mut Partitions, part: usize, start: usize) -> Result<HeldFrames> {
        let frames = build.frames(part)?;
        let mut pages = PaidVec::new(self.work.memory());
        let share = self.work.memory().limit_bytes() / 8;
        let (mut rows, mut bytes) = (0i64, 0usize);
        let mut end = start;
        while end < frames && (end == start || rows < self.work.join_build_rows() && bytes < share) {
            self.work.check_cancelled()?;
            let page = build.read(part, end).await?;
            rows = rows.checked_add(i64::try_from(page.len).map_err(|_| mark_size())?).ok_or_else(mark_size)?;
            bytes = bytes.saturating_add(page.working_set_bytes(self.work.memory())?);
            pages.push(page)?;
            end += 1;
            if let Some(frames) = &mut self.candidate_replay_frames { *frames = frames.saturating_add(1); }
        }
        let places = self.places(&pages, self.shapes.0)?;
        Ok(HeldFrames { candidates: CandidatePages::Memory { pages, places: Some(places) }, frames: start..end })
    }

    fn no_marks(&self, batch: &ColumnBatch) -> Result<Marks> {
        let mut marks = PaidVec::with_capacity(self.work.memory(), batch.len)?;
        for _ in 0..batch.len { marks.push(Ok(Some(false)))?; }
        Ok(marks)
    }

    async fn apply(&mut self, batch: ColumnBatch, candidates: &CandidatePages) -> Result<ColumnBatch> {
        let mut marks = self.no_marks(&batch)?;
        self.compare(&batch, candidates, &mut marks).await?;
        self.marked(batch, marks)
    }

    /// Adds the comparisons of each row of `batch` with `candidates` to its mark.
    async fn compare(&mut self, batch: &ColumnBatch, candidates: &CandidatePages, marks: &mut Marks) -> Result<()> {
        let context = self.work.as_ref();
        batch.validate_readable(context)?;
        let keys = mark_keys(&self.schema, &self.comparison, batch.columns.len());
        let metadata = self.execution.scope()?;
        let invocation = self.execution.prepare_expression(&self.comparison, &self.schema, &metadata)?;
        let mut spill = match candidates {
            CandidatePages::Spill { file, .. } => Some(context.spill_reader(file).await?),
            _ => None,
        };
        let mut first_page = None;
        for (row, mark) in marks.iter_mut().enumerate() {
            context.check_cancelled_at(row)?;
            if settled(mark) { continue; }
            let probe = BatchRow { batch, row, admit_dates: true };
            match candidates {
                CandidatePages::Memory { pages, places: Some(places) } => {
                    let layout = self.keys.as_ref().ok_or_else(|| crate::broken("A mark without keys has no key layout"))?;
                    if !has_keys(batch, row, layout.right.key_positions(), context)? { continue; }
                    let hash = hash_join_row(batch, row, layout.right.key_positions(), self.shapes.1, KeyHash::join(context.timezone()), context)?;
                    for (asked, candidate) in places.index.candidates(hash).enumerate() {
                        context.check_cancelled_at(asked)?;
                        let (page, offset) = crate::run_starts::place(&places.starts, candidate);
                        let page = pages.get(page).ok_or_else(|| crate::broken("A candidate of a mark has no page"))?;
                        compare_row(&probe, page, offset, &invocation, mark, keys, &self.execution).await?;
                        if settled(mark) { break; }
                    }
                }
                CandidatePages::Memory { pages, places: None } => for page in pages {
                    compare_page(&probe, page, &invocation, mark, keys, &self.execution).await?;
                    if settled(mark) { break; }
                },
                CandidatePages::Spill { width, multiple_pages, .. } => {
                    let reader = spill.as_mut().ok_or_else(|| crate::broken("Spilled candidates have no reader"))?;
                    let replay_frames = &mut self.candidate_replay_frames;
                    if first_page.is_none() {
                        reader.rewind().await?;
                        first_page = read_mark_candidate(reader, *width, replay_frames).await?;
                    }
                    if let Some(page) = &first_page {
                        compare_page(&probe, page, &invocation, mark, keys, &self.execution).await?;
                        if !settled(mark) {
                            if *multiple_pages {
                                drop(first_page.take());
                                while let Some(page) = read_mark_candidate(reader, *width, replay_frames).await? {
                                    compare_page(&probe, &page, &invocation, mark, keys, &self.execution).await?;
                                    if settled(mark) { break; }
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
        }
        Ok(())
    }

    /// The rows of `batch` beside their marks, without their keys. The first mark that is a failure is the failure of the query.
    fn marked(&self, mut batch: ColumnBatch, found: Marks) -> Result<ColumnBatch> {
        let memory = self.work.memory();
        let reservation = memory.reserve(batch.len.checked_mul(2).and_then(|bytes| bytes.checked_add(256)).ok_or_else(mark_size)?)?;
        let mut marks = arrow_array::builder::BooleanBuilder::with_capacity(batch.len);
        for mark in found { marks.append_option(mark?); }
        if let Some(layout) = &self.keys && layout.right.original.len() < batch.columns.len() {
            let columns: Vec<usize> = (0..layout.right.original.len()).collect();
            batch = project_columns(&batch, &columns, SelectionCustody::Copy, memory)?;
        }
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
                    let BatchInput { batches: probe, shape } = BatchMembership::open(probe).await?;
                    self.shapes.1 = shape;
                    self.state = match candidates {
                        Candidates::Parts(build) => SharedState::Parts(self.probe_parts(probe, build).await?),
                        Candidates::Pages(candidates) => SharedState::Open { candidates, probe: match &self.keys {
                            Some(layout) => ProbePages::Keyed(layout.right.project_batches(probe, &self.execution)?),
                            None => ProbePages::Plain(probe),
                        } },
                    };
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
