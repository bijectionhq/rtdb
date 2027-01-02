//! Equi-joins of batch inputs on column equalities.
//! Build rows are indexed in input order and the probe gathers its matches from the saved column positions.
use super::{BatchInput, BatchShape};
use rtdb_columnar::gather::{GatherCustody, SingleBatchRows, gather_column_rows, gather_rows, retain_join_spans};
use std::{borrow::Cow, collections::VecDeque, ops::{ControlFlow, Range}};
use std::{future::Future, pin::Pin, sync::{Arc, OnceLock}, sync::atomic::{AtomicU8, Ordering}};

use rtdb_columnar::{BatchWork, JoinPositions, PredicateSelection, ProbeRuns};
use rtdb_budget::{memory::{MemoryBudget, MemoryReservation}, paid::PaidVec};
use rtdb_plan::{BinaryOp, Expr, JoinKind, extends_side};
use {rtdb_storage_encoding::{logical::{LogicalType, ScalarType}, period_relation::{Period, contains_point}, value::Value}, rtdb_value::error::Result};

use {
    super::expressions::{ArrowPredicate, ArrowPredicateAdmission},
    rtdb_columnar::{BatchCursor, BoxBatchCursor, Column, ColumnBatch, expression_value, gather_column_rows_iter, gather_join_probe, gather_nullable_column, periods, poll_nested_batch},
};
use super::batch_join_step::{self, KeptRowsStep, ProbeMode};
use super::errors::join_size_error as size_error;
use super::expression_execution::ExpressionExecution;
use super::flat_keys::{KeyColumn, SourceReaders};
use super::hash_split::{Step, Walk};
use super::invalid;
use super::join_key::{FailedRows, JoinLayout, KeyedBatches, hash_bytes, layout_bytes, sum_of};
use super::join_sides::{self, KeyFamily};
use super::join_spill::{BlockWriter, Partitions, ReplayStats};
use super::join_storage::HashIndex;
use super::morsel::{MorselConfig, ScopedMorselWork, run_morsels_ordered};
use super::vectorized_join::{BoundProbe, EqualRows, FlatJoinIndex, array_bytes};
use super::keys::combine_cell_hash;
use super::join_filters::{PushdownBuilder, Pushdowns};
use super::EmittedRelation;
use super::{ScalarColumn, ScalarKey};
use super::theta::{ThetaTests, zoned_microsecond_arrow};
use super::keys::{KeyHash, Key, KeyColumns, KeyWork, TypedKeys, direct_key_equal};

/// For each equality, whether its first operand is the build side's key.
pub fn key_order(layout: &JoinLayout) -> Option<Vec<bool>> {
    layout.comparisons.iter().take(layout.left.key_count()).map(|comparison| match comparison {
        Expr::Binary { op: BinaryOp::Eq, left, right } => match (left.as_ref(), right.as_ref()) {
            (Expr::Column { id: first, .. }, Expr::Column { .. }) => Some(layout.left.schema.get(*first).is_some()),
            _ => None,
        },
        _ => None,
    }).collect()
}

/// Whether no value of the type can hold a date, which is all that admitting a projected input's dates changes.
fn date_free(ty: &LogicalType) -> bool {
    match ty {
        LogicalType::Nothing | LogicalType::Null => true,
        LogicalType::Scalar(ScalarType::DateDay | ScalarType::DateMilli) => false,
        LogicalType::Scalar(_) => true,
        LogicalType::List { element, .. } => date_free(element),
        LogicalType::Struct(fields) => fields.values().all(date_free),
        LogicalType::Maybe(value) | LogicalType::RunEndEncoded { value, .. } => date_free(value),
        LogicalType::Union(legs) => legs.iter().all(date_free),
    }
}

pub struct Residual {
    predicate: PairPredicate,
    sides: Vec<(bool, usize)>,
    _reservation: Arc<MemoryReservation>,
}

/// An immutable comparison over a fixed pair of schemas, bound on the first reached page.
pub(super) struct PairPredicate {
    expression: Expr,
    schema: rtdb_plan::Schema,
    cached: OnceLock<Box<ArrowPredicate>>,
}

struct PreparedResidual<'a> {
    comparison: PairProgram<'a>,
    sides: &'a [(bool, usize)],
    period_point: Option<(usize, usize)>,
}

pub(super) enum PairProgram<'a> {
    Admitted(&'a ArrowPredicate),
    /// A transient row comparison when there is no room to retain a program.
    Local(Box<rtdb_eval::Program>),
}

impl PairProgram<'_> {
    pub(super) fn program(&self) -> &rtdb_eval::Program {
        match self {
            Self::Admitted(bound) => bound.program(),
            Self::Local(program) => program,
        }
    }
}

struct PeriodProbe {
    point: usize,
    ranges: Vec<Option<Period>>,
    _reservation: Arc<MemoryReservation>,
}

impl PeriodProbe {
    fn new(table: &Table, residual: &PreparedResidual<'_>, context: &dyn KeyWork) -> Result<Option<Self>> {
        let Some((period, point)) = residual.period_point else { return Ok(None); };
        let Some((period, point)) = batch_join_step::period_columns(residual.sides, period, point)
            else { return Ok(None); };
        let bytes = array_bytes(table.rows, size_of::<Option<Period>>()).ok_or_else(size_error)?;
        let Ok(reservation) = context.memory().reserve(bytes) else { return Ok(None); };
        let mut ranges = Vec::with_capacity(table.rows);
        for batch in &table.batches {
            let ranges_column = super::column_at(batch, period)?;
            for row in 0..batch.len {
                context.check_cancelled_at(ranges.len())?;
                let Some(bounds) = periods::bounds(ranges_column, row) else { return Ok(None); };
                ranges.push(bounds);
            }
        }
        Ok(Some(Self { point, ranges, _reservation: reservation }))
    }

    fn matching_rows(&self, probe: &ColumnBatch, row: usize, table: &Table, context: &dyn KeyWork,
        mut accept: impl FnMut(usize, (usize, usize)) -> Result<ControlFlow<()>>,
    ) -> Result<Option<bool>> {
        let Some(point) = periods::timestamp_ticks(super::column_at(probe, self.point)?, row) else { return Ok(None); };
        let Some(point) = point else { return Ok(Some(false)); };
        let mut matched = false;
        for (ordinal, bounds) in self.ranges.iter().enumerate() {
            context.check_cancelled_at(ordinal)?;
            if bounds.is_some_and(|period| contains_point(period.lower(), period.upper(), i128::from(point))) {
                matched = true;
                if accept(ordinal, table.position(ordinal))?.is_break() { break; }
            }
        }
        Ok(Some(matched))
    }
}

struct ResidualCandidate {
    build: (usize, usize),
    probe: usize,
}

/// One charged buffer across passes, including a probe row that fills several passes on its own.
struct ResidualCandidates<F> {
    pairs: JoinPositions<ResidualCandidate>,
    evaluate: F,
}

impl<F: FnMut(&[ResidualCandidate]) -> Result<()>> ResidualCandidates<F> {
    fn new(evaluate: F) -> Self {
        Self { pairs: JoinPositions::new(), evaluate }
    }

    fn push(&mut self, candidate: ResidualCandidate, memory: &Arc<MemoryBudget>) -> Result<()> {
        if self.pairs.rows.len() == batch_join_step::RESIDUAL_PAIRS_PER_PASS { self.flush()?; }
        self.pairs.push(candidate, memory)
    }

    fn end_row(&mut self, row: usize, len: usize) -> Result<()> {
        if batch_join_step::residual_pass_ready(self.pairs.rows.len(), batch_join_step::RESIDUAL_PAIRS_PER_PASS, row, len) {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        if !super::vectorized_join::nonempty(self.pairs.rows.len()) { return Ok(()); }
        (self.evaluate)(&self.pairs.rows)?;
        self.pairs.rows.clear();
        Ok(())
    }
}

struct JoinRow<'a> {
    build: &'a ColumnBatch,
    build_row: usize,
    probe: &'a ColumnBatch,
    probe_row: usize,
    sides: &'a [(bool, usize)],
    admit_dates: [bool; 2],
}

impl JoinRow<'_> {
    fn column(&self, index: usize) -> Option<(&Column, usize, bool)> {
        let &(on_build, column) = self.sides.get(index)?;
        batch_join_step::residual_cell(
            on_build, column,
            (&self.build.columns, self.build_row, self.admit_dates[0]),
            (&self.probe.columns, self.probe_row, self.admit_dates[1]),
        )
    }

    fn period_contains_point(&self, period: usize, point: usize) -> Option<bool> {
        let (ranges, range_row, _) = self.column(period)?;
        let (points, point_row, _) = self.column(point)?;
        let bounds = periods::bounds(ranges, range_row)?;
        let point = zoned_microsecond_arrow(points, point_row)?;
        match (bounds, point) {
            (Some(period), Some(point)) => Some(contains_point(period.lower(), period.upper(), point)),
            (None, _) | (_, None) => Some(false),
        }
    }
}

impl rtdb_eval::RowInput for JoinRow<'_> {
    fn arrow_cell(&self, index: usize) -> Option<rtdb_columnar::ArrowCell<'_>> {
        let (column, row, _) = self.column(index)?;
        column.expression_cell(row)
    }

    fn value(&self, index: usize, allocation: Option<&rtdb_budget::allocation::AllocationScope>) -> Result<Option<Value>> {
        self.column(index).map(|(column, row, admit_dates)| expression_value(column, row, admit_dates, allocation)).transpose()
    }
}

impl Residual {
    pub fn new(layout: &JoinLayout, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let Some(expression) = batch_join_step::residual_expression(&layout.comparisons, layout.left.key_count()) else {
            return Err(invalid(super::errors::JOIN_KEY, "A residual join requires one predicate"));
        };
        let bytes = layout_bytes(
            layout.left.schema.appended_allocation_bound(layout.right.schema.fields())?,
            rtdb_plan::expression_allocation_bound(expression)?,
            1024,
        ).ok_or_else(size_error)?;
        let reservation = memory.reserve(bytes)?;
        let columns = expression.referenced_columns();
        let mut sides = Vec::with_capacity(columns.len());
        let mut fields = Vec::with_capacity(columns.len());
        for id in columns {
            if let Some(position) = layout.left.schema.position(id) {
                fields.push(super::field_at(&layout.left.schema, position)?.clone());
                sides.push((true, position));
            } else if let Some(position) = layout.right.schema.position(id) {
                fields.push(super::field_at(&layout.right.schema, position)?.clone());
                sides.push((false, position));
            } else {
                return Err(invalid(super::errors::JOIN_KEY, "A join predicate column is absent"));
            }
        }
        Ok(Self {
            predicate: PairPredicate::new(rtdb_plan::Schema::new(fields)?, expression.clone()),
            sides, _reservation: reservation,
        })
    }

    /// Binding waits for the first probe page, even a zero-row page.
    fn prepare(&self, execution: &ExpressionExecution) -> Result<PreparedResidual<'_>> {
        let comparison = self.predicate.prepare(execution)?;
        Ok(PreparedResidual { comparison, sides: &self.sides, period_point: self.predicate.period_point() })
    }
}

impl PairPredicate {
    pub(super) fn new(schema: rtdb_plan::Schema, expression: Expr) -> Self {
        Self { expression, schema, cached: OnceLock::new() }
    }

    pub(super) fn prepare(&self, execution: &ExpressionExecution) -> Result<PairProgram<'_>> {
        execution.context.check_cancelled()?;
        let comparison = if let Some(bound) = self.cached.get() {
            PairProgram::Admitted(bound)
        } else {
            match ArrowPredicate::bind(&self.expression, &self.schema, execution.context.memory())? {
                ArrowPredicateAdmission::Bound(bound) => PairProgram::Admitted(self.cached.get_or_init(|| Box::new(bound))),
                ArrowPredicateAdmission::OverBudget => {
                    PairProgram::Local(Box::new(rtdb_eval::Program::bind_builtin(&self.expression, &self.schema)?))
                }
            }
        };
        Ok(comparison)
    }

    fn period_point(&self) -> Option<(usize, usize)> {
        let Expr::Call { dispatch, args, .. } = &self.expression else { return None; };
        if dispatch.scalar_id() != rtdb_plan::ScalarId::PeriodContains { return None; }
        let [Expr::Column { id: period, .. }, Expr::Column { id: point, .. }] = args.as_slice() else { return None; };
        let period = self.schema.position(*period)?;
        let point = self.schema.position(*point)?;
        (periods::is_period(&self.schema.fields().get(period)?.data_type)
            && periods::is_zoned_micros(&self.schema.fields().get(point)?.data_type)).then_some((period, point))
    }
}

pub use super::operator_work::JoinWork;

pub type OpenProbe = Pin<Box<dyn Future<Output = Result<Option<BoxBatchCursor>>> + Send>>;

pub struct ProbeInput {
    runtime: Arc<EmittedRelation>,
    shape: BatchShape,
    pushdowns: Option<Arc<Pushdowns>>,
    open: Box<dyn FnOnce(Option<Arc<Pushdowns>>) -> OpenProbe + Send>,
}

impl ProbeInput {
    pub fn new(runtime: Arc<EmittedRelation>, shape: BatchShape, pushdowns: Option<Arc<Pushdowns>>,
        open: impl FnOnce(Option<Arc<Pushdowns>>) -> OpenProbe + Send + 'static,
    ) -> Self {
        Self { runtime, shape, pushdowns, open: Box::new(open) }
    }

    pub fn schema(&self) -> &rtdb_plan::Schema { self.runtime.schema() }

    pub async fn open(mut self) -> Result<Option<BatchInput>> {
        let pushdowns = self.pushdowns.take();
        self.open_with(pushdowns).await
    }

    /// Succeeds where this input has no row, for a join whose other side failed with `error`. With a row, `error` is the
    /// failure of the join, because the row needs the other side.
    pub(crate) async fn without_rows_or(self, error: rtdb_value::error::Anomaly) -> Result<()> {
        if let Some(BatchInput { batches: mut input, .. }) = self.open().await? {
            while let Some(batch) = poll_nested_batch(input.as_mut()).await? {
                if batch.len > 0 { return Err(error); }
            }
        } else {
            return Err(super::join_spill::layout_error());
        }
        Ok(())
    }

    async fn open_with(self, pushdowns: Option<Arc<Pushdowns>>) -> Result<Option<BatchInput>> {
        Ok((self.open)(pushdowns).await?.map(|batches| BatchInput { batches, shape: self.shape }))
    }
}

enum State {
    Build { build: BoxBatchCursor, probe: ProbeInput, layout: JoinLayout },
    Probe {
        table: Table,
        probe: KeyedBatches,
        pending: VecDeque<ColumnBatch>,
        pending_reservation: Option<Arc<MemoryReservation>>,
    },
    Disk(DiskJoin),
    Done,
}

enum TableIndex {
    Flat(FlatJoinIndex),
    General(HashIndex),
}

struct Table {
    batches: PaidVec<ColumnBatch>,
    starts: Vec<usize>,
    index: TableIndex,
    anti_key_layout: Option<usize>,
    rows: usize,
    unmatched: Option<(Vec<AtomicU8>, Arc<MemoryReservation>)>,
    _starts: Arc<MemoryReservation>,
}

struct HashedProbe<'a> {
    keys: TypedKeys<'a>,
    hashes: Vec<u32>,
    _reservation: Arc<MemoryReservation>,
}

impl HashedProbe<'_> {
    fn hash(&self, row: usize) -> Result<u32> {
        self.hashes.get(row).copied().ok_or_else(|| super::broken("A probe row has no hash"))
    }
}

#[derive(Clone, Copy)]
enum ProbeCandidates<'a> {
    BuildOrder,
    HashBuckets(Option<&'a HashedProbe<'a>>),
    AntiHashBuckets,
}

/// The key family of a join key column, when it has one scalar reader: the family its reader's keys lie in (verified
/// `join_sides::reader_family`).
fn key_family(column: &Column) -> Option<KeyFamily> {
    let reader = match column {
        Column::Arrow { array, field, logical } => ScalarColumn::bind(array.as_ref(), field, logical.as_ref())?,
        Column::Selected(selected) => {
            let mut sources = selected.source_layouts();
            let Some((array, field, logical)) = sources.next() else { return Some(KeyFamily::Null); };
            if sources.next().is_some() { return None; }
            ScalarColumn::bind(array, field, logical)?
        }
    };
    Some(join_sides::reader_family(reader.reader()))
}

impl Table {
    fn position(&self, ordinal: usize) -> (usize, usize) { super::run_starts::place(&self.starts, ordinal) }

    /// The page of a row that `position` or the index placed.
    #[allow(clippy::indexing_slicing, reason = "`position` and the index name only pages of the table.")]
    fn page(&self, page: usize) -> &ColumnBatch { &self.batches[page] }

    fn general_index(&self) -> Result<&HashIndex> {
        match &self.index {
            TableIndex::General(index) => Ok(index),
            _ => Err(super::broken("A general join probe has no hash index")),
        }
    }
}

struct DiskJoin {
    build: Partitions,
    probe: Partitions,
    walk: Walk,
    table: Option<Table>,
    ready: Option<(VecDeque<ColumnBatch>, Arc<MemoryReservation>)>,
}

impl DiskJoin {
    async fn ensure_build_table(&mut self, part: usize, spec: &mut Spec) -> Result<()> {
        if self.table.is_none() {
            let memory = spec.work.memory().clone();
            let count = self.build.frames(part)?;
            let mut batches = PaidVec::with_capacity(&memory, count)?;
            let mut rows = 0usize;
            if let Some(stats) = &mut spec.spill_stats { stats.replay.start_build_partition(); }
            for frame in 0..count {
                spec.work.check_cancelled()?;
                let batch = self.build.read(part, frame).await?;
                if let Some(stats) = &mut spec.spill_stats { stats.replay.build_frame(batch.len); }
                rows = sum_of(rows, batch.len).ok_or_else(size_error)?;
                batches.push(batch)?;
            }
            let mut table = spec.table(batches, rows)?;
            spec.init_unmatched_flags(&mut table, rows, &memory)?;
            self.table = Some(table);
        }
        Ok(())
    }

    async fn probe_partition(&mut self, part: usize, partition: usize, spec: &mut Spec) -> Result<()> {
        self.ensure_build_table(part, spec).await?;
        let table = self.table.as_mut().ok_or_else(|| super::broken("The build partition is not loaded"))?;
        let count = self.probe.frames(partition)?;
        let inventory = super::mark_step::probe_queue_reservation_bytes(count, size_of::<ColumnBatch>())
            .ok_or_else(size_error)?;
        let reservation = spec.work.memory().reserve(inventory)?;
        let mut ready = VecDeque::with_capacity(count);
        let mut rows = 0usize;
        // A probe partition's error must surface before any of its matches.
        for frame in 0..count {
            spec.work.check_cancelled()?;
            let batch = self.probe.read(partition, frame).await?;
            if let Some(stats) = &mut spec.spill_stats { stats.replay.probe_frame(); }
            for batch in spec.probe_batch(table, batch).await? {
                rows = batch_join_step::disk_join_rows_fit_i32(rows, batch.len).ok_or_else(size_error)?;
                ready.push_back(batch);
            }
        }
        self.ready = Some((ready, reservation));
        self.walk.advance();
        Ok(())
    }

    async fn next(&mut self, spec: &mut Spec) -> Result<Option<ColumnBatch>> {
        loop {
            spec.work.check_cancelled()?;
            if let Some(batch) = self.ready.as_mut().and_then(|(batches, _)| batches.pop_front()) {
                return Ok(Some(batch));
            }
            self.ready = None;
            let part = self.walk.part();
            match self.walk.step() {
                Step::Done => return Ok(None),
                Step::Close => {
                    let table = self.table.take().ok_or_else(|| super::broken("The completed partition has no build table"))?;
                    self.walk.advance();
                    if let Some(unmatched) = spec.unmatched_build(&table)? { return Ok(Some(unmatched)); }
                }
                Step::Probe(partition) => self.probe_partition(part, partition, spec).await?,
            }
        }
    }
}

pub struct BatchJoin { state: State, spec: Spec }

#[derive(Default)]
struct JoinSpillStats {
    bytes_written: u64,
    replay: ReplayStats,
}

struct Spec {
    order: Vec<bool>, build_keys: Vec<usize>, probe_keys: Vec<usize>, widths: [usize; 2], kind: JoinKind, count_only: bool,
    /// The build rows with a key that failed, and the condition beside the keys, which can excuse such a row from a pair.
    failed: Vec<FailedRows>, beside_keys: Option<Residual>,
    shape: [BatchShape; 2], swapped: bool, theta: ThetaTests, residual: Option<Residual>, execution: ExpressionExecution,
    work: Arc<dyn JoinWork>,
    hash: KeyHash,
    spill_stats: Option<JoinSpillStats>,
    morsel_config: MorselConfig,
    observation: Arc<dyn super::trace::OperatorObservation>,
}

impl Drop for Spec {
    fn drop(&mut self) {
        if let Some(stats) = &self.spill_stats {
            self.observation.add_counter(super::trace::OperatorCounter::SpillBytesWritten, stats.bytes_written);
            stats.replay.record(self.observation.as_ref());
        }
    }
}

impl BatchJoin {
    pub fn new(build: BatchInput, probe: ProbeInput, layout: JoinLayout, order: Vec<bool>, execution: ExpressionExecution, work: Arc<dyn JoinWork>) -> Self {
        let build_keys = layout.left.key_positions().to_vec();
        let probe_keys = layout.right.key_positions().to_vec();
        let widths = [layout.left.original.len(), layout.right.original.len()];
        let spill_stats = execution.context.observes_operators().then(JoinSpillStats::default);
        let shape = [build.shape, probe.shape];
        let build = build.batches;
        let hash = KeyHash::join(work.timezone());
        Self { state: State::Build { build, probe, layout }, spec: Spec { order, build_keys, probe_keys, widths, kind: JoinKind::Inner, count_only: false,
            failed: Vec::new(), beside_keys: None, shape, swapped: false, theta: ThetaTests::default(), residual: None, execution, work, hash,
            spill_stats, morsel_config: MorselConfig::default(), observation: super::trace::discarding_operator_observation() } }
    }

    pub fn observing(mut self, observation: Arc<dyn super::trace::OperatorObservation>) -> Self {
        self.spec.observation = observation;
        self
    }

    /// Overrides the morsel-driven intra-query parallelism configuration for this join.
    #[cfg(test)]
    pub fn with_morsel_config(mut self, config: MorselConfig) -> Self {
        self.spec.morsel_config = config;
        self
    }
}

impl BatchJoin {
    /// The build input is the logical right side. Emit the probe columns first.
    pub fn build_right(mut self) -> Self { self.spec.swapped = true; self }

    pub fn with_kind(mut self, kind: JoinKind) -> Self { self.spec.kind = kind; self }

    pub fn counting_rows(mut self) -> Self { self.spec.count_only = true; self }

    pub fn with_theta(mut self, theta: ThetaTests) -> Self { self.spec.theta = theta; self }
    pub fn with_residual(mut self, residual: Option<Residual>) -> Self { self.spec.residual = residual; self }

}

impl Spec {
    /// The build side is the left one unless the inputs are swapped. The join keeps the probe side whole when it extends
    /// the build side with NULL.
    fn preserves_probe(&self) -> bool {
        extends_side(self.kind, !self.swapped)
    }
    /// It keeps the build side whole when it extends the probe side.
    fn tracks_build(&self) -> bool {
        extends_side(self.kind, self.swapped)
    }
    /// Whether a probe row is in the answer while the build side has none.
    fn reads_probe_alone(&self) -> bool {
        batch_join_step::reads_probe_alone(self.kind == JoinKind::Anti, self.preserves_probe())
    }
    fn cell(&self, column: &Column, row: usize, side: usize) -> Result<Value> {
        let mut value = column.value(row)?;
        let shape = if side == 0 { self.shape[0] } else { self.shape[1] };
        if shape.admits_dates() { value.admit_expression_dates()?; }
        Ok(value)
    }

    fn init_unmatched_flags(&self, table: &mut Table, rows: usize, memory: &Arc<MemoryBudget>) -> Result<()> {
        if self.tracks_build() {
            let charge = memory.reserve(rows)?;
            let flags = (0..rows).map(|_| AtomicU8::new(1)).collect();
            table.unmatched = Some((flags, charge));
        }
        Ok(())
    }

    fn build_pushdowns(&self, table: &Table, layout: &JoinLayout, probe: &ProbeInput, rows: usize, memory: &Arc<MemoryBudget>) -> Result<Option<Arc<Pushdowns>>> {
        let moves = rtdb_plan::condition_moves(self.kind, self.swapped);
        let mut filters = PushdownBuilder::new(layout.condition.as_ref().filter(|_| self.failed.is_empty()), &layout.left.schema, &layout.right.original,
            probe.runtime.relation(), i64::try_from(rows).map_err(|_| size_error())?, moves, self.work.as_ref())?;
        if moves {
            for batch in &table.batches {
                if !filters.needs_rows() { break; }
                filters.insert_arrow_batch(&layout.left.schema, batch, self.work.as_ref())?;
            }
        }
        Pushdowns::merge(probe.pushdowns.as_ref(), filters.finish(memory)?, memory)
    }

    async fn finish_in_memory_build(&self, batches: PaidVec<ColumnBatch>, rows: usize, probe: ProbeInput, layout: JoinLayout, memory: &Arc<MemoryBudget>) -> Result<State> {
        let mut table = self.table(batches, rows)?;
        let pushdowns = self.build_pushdowns(&table, &layout, &probe, rows, memory)?;
        let probe_batches = match probe.open_with(pushdowns).await {
            Err(_) if batch_join_step::probe_error_ignored_on_empty_build(rows, self.reads_probe_alone()) => return Ok(State::Done),
            Err(error) => return Err(error),
            Ok(Some(input)) => input.batches,
            Ok(None) => return Err(rtdb_value::error::Anomaly::from_code(super::errors::BATCH_JOIN, "A batch join's probe input did not open as batches")),
        };
        self.init_unmatched_flags(&mut table, rows, memory)?;
        Ok(State::Probe { table, probe: layout.right.project_batches(probe_batches, &self.execution)?, pending: VecDeque::new(), pending_reservation: None })
    }

    fn init_beside_keys(&mut self, layout: &JoinLayout) -> Result<()> {
        if self.residual.is_none()
            && batch_join_step::need_beside_keys_residual(layout.left.can_fail(), layout.right.can_fail(), layout.comparisons.len(), layout.left.key_count())
        {
            self.beside_keys = Some(Residual::new(layout, self.work.memory())?);
        }
        Ok(())
    }

    async fn build(&mut self, build: BoxBatchCursor, probe: ProbeInput, layout: JoinLayout) -> Result<State> {
        self.init_beside_keys(&layout)?;
        let mut build = layout.left.project_batches(build, &self.execution)?;
        let memory = Arc::clone(self.work.memory());
        let threshold = self.work.join_build_rows();
        let mut batches = PaidVec::new(&memory);
        let mut rows = 0usize;
        loop {
            let (batch, failed) = match build.next().await {
                Ok(Some(keyed)) => keyed,
                Ok(None) => break,
                Err(error) if !self.tracks_build() => { probe.without_rows_or(error).await?; return Ok(State::Done); }
                Err(error) => return Err(error),
            };
            self.work.check_cancelled()?;
            self.failed.extend(failed);
            batch.validate_readable(self.work.as_ref())?;
            rows = sum_of(rows, batch.len).ok_or_else(size_error)?;
            batches.push(batch)?;
            if batch_join_step::build_exceeds_spill_threshold(rows, threshold) {
                return Ok(self.spill_arrow(batches, build, probe, &layout).await?.map_or(State::Done, State::Disk));
            }
        }
        self.finish_in_memory_build(batches, rows, probe, layout, &memory).await
    }

    fn probe_reads_build_batches(&self, batches: &[ColumnBatch]) -> bool {
        if !self.count_only && self.widths[0] > 0 {
            return true;
        }
        if !batch_join_step::can_use_flat_index(
            self.build_keys.len(), self.probe_keys.len(), self.theta.is_empty(), self.residual.is_some(),
        ) {
            return true;
        }
        let Some(&build_key) = self.build_keys.first() else { return true };
        let Some(first) = batches.iter().find(|b| b.len != 0) else { return false };
        let Some(Column::Arrow { field, .. }) = first.columns.get(build_key) else { return true };
        !matches!(
            field.data_type(),
            arrow_schema::DataType::Int8
                | arrow_schema::DataType::Int16
                | arrow_schema::DataType::Int32
                | arrow_schema::DataType::Int64
                | arrow_schema::DataType::UInt8
                | arrow_schema::DataType::UInt16
                | arrow_schema::DataType::UInt32
                | arrow_schema::DataType::UInt64
                | arrow_schema::DataType::Boolean
                | arrow_schema::DataType::Date32
                | arrow_schema::DataType::Date64
                | arrow_schema::DataType::Timestamp(_, _)
        )
    }

    fn table(&self, mut batches: PaidVec<ColumnBatch>, rows: usize) -> Result<Table> {
        let context = self.work.as_ref();
        if batches.len() > 4 && rows > 0 && self.probe_reads_build_batches(&batches)
            && let Some(coalesced) = rtdb_columnar::coalesce_uniform_batches(&batches, context.memory())?
            && coalesced.len == rows
        {
            drop(batches);
            let mut compact = PaidVec::with_capacity(context.memory(), 1)?;
            compact.push(coalesced)?;
            batches = compact;
        }
        let starts_bytes = batch_join_step::descriptor_bytes(batches.len(), size_of::<usize>()).ok_or_else(size_error)?;
        let reservation = context.memory().reserve(starts_bytes)?;
        let mut starts = Vec::with_capacity(batches.len());
        let mut offset = 0usize;
        for batch in &batches {
            starts.push(offset);
            offset = sum_of(offset, batch.len).ok_or_else(size_error)?;
        }
        let index = if batch_join_step::can_use_flat_index(self.build_keys.len(), self.probe_keys.len(), self.theta.is_empty(), self.residual.is_some())
            && let Some(&build_key) = self.build_keys.first()
            && let Some(flat) = FlatJoinIndex::try_build(&batches, build_key, rows, context)?
        {
            TableIndex::Flat(flat)
        } else {
            TableIndex::General(self.build_general_index(&batches, rows)?)
        };
        let anti_key_layout = self.anti_build_layout(&batches);
        Ok(Table { batches, starts, index, anti_key_layout, rows, unmatched: None, _starts: reservation })
    }

    fn build_general_index(&self, batches: &[ColumnBatch], rows: usize) -> Result<HashIndex> {
        super::join_key::index_rows(batches, rows, &self.build_keys, self.shape[0], self.hash, self.work.as_ref())
    }

    fn direct_anti_equality(&self) -> bool {
        let in_bounds = self.build_keys.iter().all(|&position| position < self.widths[0])
            && self.probe_keys.iter().all(|&position| position < self.widths[1]);
        batch_join_step::direct_anti_equality_ok(
            self.kind == JoinKind::Anti, self.build_keys.is_empty(), self.theta.is_empty(), self.residual.is_some(), in_bounds,
        )
    }

    fn anti_build_layout(&self, batches: &[ColumnBatch]) -> Option<usize> {
        if !self.direct_anti_equality() {
            return None;
        }
        let mut batches = batches.iter().enumerate().filter(|(_, batch)| batch.len != 0);
        let (first, layout) = batches.next()?;
        for &position in &self.build_keys {
            let family = key_family(layout.columns.get(position)?)?;
            if batches.clone().any(|(_, batch)| batch.columns.get(position).and_then(key_family) != Some(family)) {
                return None;
            }
        }
        Some(first)
    }

    fn anti_probe_compatible(&self, table: &Table, probe: &ColumnBatch) -> bool {
        let Some(build) = table.anti_key_layout.and_then(|layout| table.batches.get(layout)) else { return false; };
        self.build_keys.iter().zip(&self.probe_keys).all(|(&left, &right)| {
            match (build.columns.get(left).and_then(key_family), probe.columns.get(right).and_then(key_family)) {
                (Some(left), Some(right)) => join_sides::shares_buckets(left, right),
                _ => false,
            }
        })
    }

    fn anti_probe_hash(&self, probe: &ColumnBatch, row: usize) -> Result<Option<u32>> {
        let mut hash = 0;
        for &position in &self.probe_keys {
            match super::column_at(probe, position)?.arrow_cell(row).and_then(ScalarKey::read) {
                Some(ScalarKey::Null) => return Ok(None),
                Some(key) => hash = combine_cell_hash(hash, self.hash.scalar(key) as i32),
                None => return Err(super::broken("An admitted anti key has no scalar reader")),
            }
        }
        Ok(Some(hash))
    }

    async fn write_spilled_build(
        &mut self, held: PaidVec<ColumnBatch>, mut rest: KeyedBatches, probe: ProbeInput, layout: &JoinLayout,
    ) -> Result<Option<(BlockWriter, ProbeInput)>> {
        let context = self.work.as_ref();
        let mut build = BlockWriter::new(&layout.left.schema, context).await?;
        for batch in held { build.append(batch, context).await?; }
        loop {
            let (batch, failed) = match rest.next().await {
                Ok(Some(keyed)) => keyed,
                Ok(None) => return Ok(Some((build, probe))),
                Err(error) if !extends_side(self.kind, self.swapped) => { probe.without_rows_or(error).await?; return Ok(None); }
                Err(error) => return Err(error),
            };
            self.failed.extend(failed);
            batch.validate_readable(context)?;
            build.append(batch, context).await?;
        }
    }

    async fn write_spilled_probe(&self, probe: ProbeInput, layout: &JoinLayout) -> Result<(BlockWriter, Vec<FailedRows>)> {
        let context = self.work.as_ref();
        let Some(BatchInput { batches: input, .. }) = probe.open().await? else { return Err(super::join_spill::layout_error()); };
        let mut input = layout.right.project_batches(input, &self.execution)?;
        let mut probe_failed = Vec::new();
        let mut writer = BlockWriter::new(&layout.right.schema, context).await?;
        while let Some((batch, failed)) = input.next().await? {
            batch.validate_readable(context)?;
            self.ask_failed_builds(&batch, failed.as_ref()).await?;
            probe_failed.extend(failed);
            writer.append(batch, context).await?;
        }
        Ok((writer, probe_failed))
    }

    async fn ask_spilled_probe_failures(&self, build: &mut Partitions, probe_failed: &[FailedRows]) -> Result<()> {
        if probe_failed.is_empty() { return Ok(()); }
        for partition in 0..build.count() {
            for frame in 0..build.frames(partition)? {
                let batch = build.read(partition, frame).await?;
                for failed in probe_failed { self.ask_failed(failed, false, &batch, None).await?; }
            }
        }
        Ok(())
    }

    /// The join of a build side with more rows than fit. None where the build side fails and the probe side has no row.
    async fn spill_arrow(
        &mut self, held: PaidVec<ColumnBatch>, rest: KeyedBatches, probe: ProbeInput, layout: &JoinLayout,
    ) -> Result<Option<DiskJoin>> {
        let Some((build, probe)) = self.write_spilled_build(held, rest, probe, layout).await? else { return Ok(None); };
        let context = self.work.as_ref();
        let mut bytes_written = self.spill_stats.as_mut().map(|stats| &mut stats.bytes_written);
        let build = build.finish_counted(context, bytes_written.as_deref_mut()).await?;
        let mut build = build.shuffle_keys(1, context, &self.build_keys, self.shape[0], self.hash, bytes_written).await?;
        let (probe, probe_failed) = self.write_spilled_probe(probe, layout).await?;
        let mut bytes_written = self.spill_stats.as_mut().map(|stats| &mut stats.bytes_written);
        let probe = probe.finish_counted(context, bytes_written.as_deref_mut()).await?;
        let probe = probe.shuffle_keys(build.count(), context, &self.probe_keys, self.shape[1], self.hash, bytes_written).await?;
        self.ask_spilled_probe_failures(&mut build, &probe_failed).await?;
        Ok(Some(DiskJoin { walk: Walk::new(build.nesting(&probe)?), build, probe, table: None, ready: None }))
    }

    fn key_hash(&self, batch: &ColumnBatch, row: usize, side: usize) -> Result<u32> {
        self.key(batch, row, side)?.hash(self.hash)
    }

    fn key<'a>(&'a self, batch: &'a ColumnBatch, row: usize, side: usize) -> Result<Key<'a>> {
        let (positions, shape) = if side == 0 { (&self.build_keys, self.shape[0]) } else { (&self.probe_keys, self.shape[1]) };
        Key::for_columns(batch, row, shape, positions, self.work.as_ref())
    }

    fn hash_probe<'a>(&'a self, probe: &'a ColumnBatch) -> Result<Option<HashedProbe<'a>>> {
        if !batch_join_step::can_hash_probe(self.kind == JoinKind::Anti, probe.len, self.probe_keys.is_empty()) { return Ok(None); }
        let context = self.work.as_ref();
        let Some(keys) = KeyColumns::projection(probe, &self.probe_keys).bind_typed(context)? else { return Ok(None); };
        let reservation = context.memory().reserve(hash_bytes(probe.len).ok_or_else(size_error)?)?;
        let mut hashes = vec![0; probe.len];
        keys.hash_into(&mut hashes, context, self.hash)?;
        Ok(Some(HashedProbe { keys, hashes, _reservation: reservation }))
    }

    fn hashed_probe_key<'a>(&'a self, probe: &'a ColumnBatch, row: usize, hashed: Option<&'a HashedProbe<'_>>) -> Result<(u32, Key<'a>)> {
        if let Some(hashed) = hashed {
            Ok((hashed.hash(row)?, hashed.keys.key(row, self.shape[1])))
        } else {
            let key = self.key(probe, row, 1)?;
            Ok((key.hash(self.hash)?, key))
        }
    }

    fn try_probe_flat(&self, table: &mut Table, probe: &ColumnBatch) -> Result<Option<Option<Vec<ColumnBatch>>>> {
        let TableIndex::Flat(flat) = &table.index else { return Ok(None); };
        if probe.len == 0 { return Ok(Some(Some(Vec::new()))); }
        let work = self.work.as_ref();
        if let [key] = self.probe_keys.as_slice()
            && let Some(mut sources) = SourceReaders::for_keys(probe, &[*key], KeyColumn::Nulls, work.memory())
            && let Some(bound) = flat.bind(&table.batches, probe, *key, &mut sources, work)?
        {
            let unmatched = table.unmatched.as_ref().map(|(flags, _)| flags.as_slice());
            #[allow(clippy::indexing_slicing, reason = "`bind` admits a key column only with a value for each probe row.")]
            let joined = match bound.column().integer_span() {
                Some((keys, None)) if self.kind == JoinKind::Inner =>
                    self.probe_flat_inner_words(bound, probe, keys).map(Some),
                Some((keys, None)) => self.probe_flat(bound, unmatched, probe, |row| bound.find_word(keys[row] as u64)),
                Some((keys, Some(nulls))) => self.probe_flat(bound, unmatched, probe, |row| {
                    if nulls.present(row) { bound.find_word(keys[row] as u64) } else { None }
                }),
                None if self.kind == JoinKind::Inner => match bound.column().byte_span() {
                    Some((offsets, values, None)) => self.probe_flat_inner_bytes(bound, probe, offsets, values).map(Some),
                    _ => self.probe_flat(bound, unmatched, probe, |row| bound.find(row)),
                },
                None => self.probe_flat(bound, unmatched, probe, |row| bound.find(row)),
            }?;
            return Ok(Some(joined));
        }
        table.index = TableIndex::General(self.build_general_index(&table.batches, table.rows)?);
        Ok(None)
    }

    fn try_probe_arrow_residual(
        &self, table: &Table, probe: &ColumnBatch, hashed: Option<&HashedProbe<'_>>,
        residual: Option<&PreparedResidual<'_>>, matches: &mut InnerMatches,
    ) -> Result<bool> {
        let Some(test) = self.residual.as_ref() else { return Ok(false); };
        let predicate = &test.predicate;
        let eligible = batch_join_step::can_use_arrow_residual(
            residual.is_some(), predicate.expression.is_volatile(), self.shape == [BatchShape::Native; 2],
            predicate.schema.fields().iter().all(|field| date_free(&field.data_type)),
        );
        if !eligible { return Ok(false); }
        let Some(PairProgram::Admitted(kernel)) = residual.map(|r| &r.comparison) else { return Ok(false); };
        Ok(self.probe_residual_columns(table, probe, hashed, test, kernel, matches).is_ok())
    }

    async fn probe_inner_rows(
        &self, table: &Table, probe: &ColumnBatch, hashed: Option<&HashedProbe<'_>>,
        residual: Option<&PreparedResidual<'_>>, matches: &mut InnerMatches,
    ) -> Result<()> {
        let context = self.work.as_ref();
        let equality = self.execution.scope()?;
        for row in 0..probe.len {
            context.check_cancelled_at(row)?;
            self.matching_build_rows(table, probe, ProbeCandidates::HashBuckets(hashed), row, &equality, residual, |_, position| {
                matches.push(row, position, context)?;
                Ok(ControlFlow::Continue(()))
            }).await?;
        }
        Ok(())
    }

    async fn probe_inner_batch(&self, table: &Table, probe: &ColumnBatch, residual: Option<&PreparedResidual<'_>>) -> Result<Vec<ColumnBatch>> {
        let hashed = self.hash_probe(probe)?;
        let mut matches = InnerMatches::new(self.count_only);
        if self.theta.is_empty() && residual.is_none() {
            self.probe_arrow_keys(table, probe, hashed.as_ref(), &mut matches)?;
        } else if !self.try_probe_arrow_residual(table, probe, hashed.as_ref(), residual, &mut matches)? {
            matches = InnerMatches::new(self.count_only);
            self.probe_inner_rows(table, probe, hashed.as_ref(), residual, &mut matches).await?;
        }
        drop(hashed);
        let output = matches.emit_inner_matches(&table.batches, probe, self.widths, self.swapped, self.work.as_ref())?;
        Ok(output.into_iter().collect())
    }

    async fn probe_batch(&self, table: &mut Table, mut probe: ColumnBatch) -> Result<Vec<ColumnBatch>> {
        probe.validate_readable(self.work.as_ref())?;
        if let Some(joined) = self.try_probe_flat(table, &probe)? {
            if let Some(batches) = joined { return Ok(batches); }
            probe.truncate_columns(self.widths[1]);
            return Ok(vec![probe]);
        }
        let residual = self.residual.as_ref().map(|predicate| predicate.prepare(&self.execution)).transpose()?;
        match self.kind {
            JoinKind::Semi | JoinKind::Anti => self.probe_membership(table, probe, residual.as_ref()).await.map(|b| b.into_iter().collect()),
            JoinKind::Left | JoinKind::Right | JoinKind::Full | JoinKind::Single => self.probe_outer(table, &probe, residual.as_ref()).await.map(|b| b.into_iter().collect()),
            _ => self.probe_inner_batch(table, &probe, residual.as_ref()).await,
        }
    }

    fn collect_residual_row_candidates(
        &self, table: &Table, probe: &ColumnBatch, hashed: Option<&HashedProbe<'_>>, row: usize,
        equality: &rtdb_budget::allocation::AllocationScope,
        candidates: &mut ResidualCandidates<impl FnMut(&[ResidualCandidate]) -> Result<()>>,
    ) -> Result<()> {
        let context = self.work.as_ref();
        let (hash, probe_key) = match hashed {
            Some(hashed) => (hashed.hash(row)?, None),
            None => { let (hash, key) = self.hashed_probe_key(probe, row, None)?; (hash, Some(key)) }
        };
        for (candidate, ordinal) in table.general_index()?.candidates(hash).enumerate() {
            context.check_cancelled_at(candidate)?;
            let (batch, offset) = table.position(ordinal);
            if self.residual_keys(table.page(batch), offset, probe, row, probe_key.as_ref(), equality, |_| false)? == Some(true) {
                candidates.push(ResidualCandidate { build: (batch, offset), probe: row }, context.memory())?;
            }
        }
        Ok(())
    }

    /// An inner join's residual over the key-matched pairs of a probe batch, column-wise, a bounded run of pairs at a time.
    /// The condition is asked for the pairs whose keys are true. It may fail where the row path does not, and the caller then
    /// takes the row path.
    fn probe_residual_columns(
        &self, table: &Table, probe: &ColumnBatch, hashed: Option<&HashedProbe<'_>>, residual: &Residual,
        kernel: &ArrowPredicate, matches: &mut InnerMatches,
    ) -> Result<()> {
        let context = self.work.as_ref();
        let equality = self.execution.scope()?;
        let mut candidates = ResidualCandidates::new(|pairs: &[ResidualCandidate]| {
            self.residual_pass(table, probe, residual, kernel, pairs, matches)
        });
        for row in 0..probe.len {
            context.check_cancelled_at(row)?;
            self.collect_residual_row_candidates(table, probe, hashed, row, &equality, &mut candidates)?;
            candidates.end_row(row, probe.len)?;
        }
        Ok(())
    }

    fn residual_batch(
        &self, table: &Table, probe: &ColumnBatch, residual: &Residual, candidates: &[ResidualCandidate],
    ) -> Result<ColumnBatch> {
        let memory = self.work.memory();
        let bytes = batch_join_step::descriptor_bytes(residual.sides.len(), size_of::<Column>()).ok_or_else(size_error)?;
        let mut reservation = memory.reserve(bytes)?;
        let lease = super::sole(&mut reservation)?;
        let mut columns = Vec::with_capacity(residual.sides.len());
        for &(on_build, position) in &residual.sides {
            let (column, mut charge) = if on_build {
                gather_column_rows_iter(|batch| table.page(batch), candidates.iter().map(|c| c.build), position, memory)?
            } else {
                gather_column_rows_iter(|_| probe, candidates.iter().map(|c| (0, c.probe)), position, memory)?
            };
            lease.absorb(super::sole(&mut charge)?)?;
            columns.push(column);
        }
        ColumnBatch::settled(columns, candidates.len(), reservation)
    }

    fn residual_pass(&self, table: &Table, probe: &ColumnBatch, residual: &Residual, kernel: &ArrowPredicate,
        candidates: &[ResidualCandidate], matches: &mut InnerMatches) -> Result<()> {
        let pairs = self.residual_batch(table, probe, residual, candidates)?;
        let selection = kernel.selection(&pairs, &self.execution)?;
        drop(pairs);
        matches.select_candidates(candidates, &selection, self.work.as_ref())
    }

    async fn probe_membership(&self, table: &Table, mut probe: ColumnBatch, residual: Option<&PreparedResidual<'_>>) -> Result<Option<ColumnBatch>> {
        let context = self.work.as_ref();
        let mut kept = KeptRows::new();
        let equality = self.execution.scope()?;
        let hashed = self.hash_probe(&probe)?;
        let candidates = match batch_join_step::probe_membership_mode(self.kind == JoinKind::Anti, self.anti_probe_compatible(table, &probe)) {
            ProbeMode::AntiHashBuckets => ProbeCandidates::AntiHashBuckets,
            ProbeMode::BuildOrder => ProbeCandidates::BuildOrder,
            ProbeMode::HashBuckets => ProbeCandidates::HashBuckets(hashed.as_ref()),
        };
        for row in 0..probe.len {
            context.check_cancelled_at(row)?;
            let matched = self.matching_build_rows(table, &probe, candidates, row, &equality, residual, |_, _| Ok(ControlFlow::Break(()))).await?;
            if join_sides::keeps_member(self.kind == JoinKind::Semi, matched) { kept.keep(row, context)?; }
        }
        drop(hashed);
        let width = self.widths[1];
        probe.truncate_columns(width);
        if kept.is_whole(&probe, width) { return Ok(Some(probe)); }
        kept.gather(&probe, width, context)
    }

    #[allow(clippy::too_many_arguments)]
    fn candidate_accepts<'a>(
        &'a self, build: &ColumnBatch, offset: usize, probe: &'a ColumnBatch, row: usize,
        key: &mut Option<Key<'a>>, equality: &rtdb_budget::allocation::AllocationScope,
        residual: Option<&PreparedResidual<'_>>,
    ) -> Result<bool> {
        let memory = self.work.memory();
        if let Some(residual) = residual {
            return self.matches_residual(residual, build, offset, probe, row, key.as_ref(), equality);
        }
        if self.theta.requires_residual_keys() {
            let keys = self.residual_keys(build, offset, probe, row, key.as_ref(), equality, |_| false)?;
            return Ok(keys != Some(false) && self.theta.matches((build, offset), (probe, row), self.shape, memory)? && keys == Some(true));
        }
        let probe_key = match key { Some(key) => &*key, empty => &*empty.insert(self.key(probe, row, 1)?) };
        let build_key = self.key(build, offset, 0)?;
        Ok(self.equal_keys(&build_key, probe_key, Some(equality))? && self.theta.matches((build, offset), (probe, row), self.shape, memory)?)
    }

    fn open_probe_candidates<'a>(
        &'a self, table: &'a Table, probe: &'a ColumnBatch, candidates: ProbeCandidates<'a>, row: usize,
    ) -> Result<Option<(Option<Key<'a>>, Option<impl Iterator<Item = usize> + 'a>)>> {
        match candidates {
            ProbeCandidates::BuildOrder => Ok(Some((None, None))),
            ProbeCandidates::HashBuckets(hashed) => {
                let (hash, probe_key) = self.hashed_probe_key(probe, row, hashed)?;
                Ok(Some((Some(probe_key), Some(table.general_index()?.candidates(hash)))))
            }
            ProbeCandidates::AntiHashBuckets => {
                self.work.check_cancelled()?;
                let Some(hash) = self.anti_probe_hash(probe, row)? else { return Ok(None); };
                Ok(Some((None, Some(table.general_index()?.candidates(hash)))))
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn record_matching_candidate(
        member: bool, accepted: Result<bool>, ordinal: usize, pos: (usize, usize),
        some_pair: &mut Result<Option<bool>>, matched: &mut bool,
        accept: &mut impl FnMut(usize, (usize, usize)) -> Result<ControlFlow<()>>,
    ) -> Result<ControlFlow<bool>> {
        if member {
            let current = std::mem::replace(some_pair, Ok(Some(false)));
            *some_pair = rtdb_scalar::truth::joined(false, current, || rtdb_lang::of_a_row(accepted.map(Some)))?;
            if matches!(some_pair, Ok(Some(true))) { return Ok(ControlFlow::Break(true)); }
        } else if accepted? {
            *matched = true;
            if accept(ordinal, pos)?.is_break() { return Ok(ControlFlow::Break(true)); }
        }
        Ok(ControlFlow::Continue(()))
    }

    #[allow(clippy::too_many_arguments)]
    async fn matching_build_rows(
        &self, table: &Table, probe: &ColumnBatch, candidates: ProbeCandidates<'_>, row: usize, equality: &rtdb_budget::allocation::AllocationScope,
        residual: Option<&PreparedResidual<'_>>,
        mut accept: impl FnMut(usize, (usize, usize)) -> Result<ControlFlow<()>>,
    ) -> Result<bool> {
        let checked_before_probe = usize::from(matches!(candidates, ProbeCandidates::AntiHashBuckets));
        let Some((mut key, mut hashed)) = self.open_probe_candidates(table, probe, candidates, row)? else { return Ok(false); };
        let mut all = 0..table.rows;
        let candidates = std::iter::from_fn(|| match &mut hashed { Some(rows) => rows.next(), None => all.next() });
        let member = matches!(self.kind, JoinKind::Semi | JoinKind::Anti);
        let (mut some_pair, mut matched): (Result<Option<bool>>, bool) = (Ok(Some(false)), false);
        for (candidate, ordinal) in candidates.enumerate() {
            self.work.check_cancelled_at(candidate + checked_before_probe)?;
            let pos = table.position(ordinal);
            let accepted = self.candidate_accepts(table.page(pos.0), pos.1, probe, row, &mut key, equality, residual);
            if let ControlFlow::Break(done) = Self::record_matching_candidate(member, accepted, ordinal, pos, &mut some_pair, &mut matched, &mut accept)? {
                return Ok(done);
            }
        }
        some_pair?;
        Ok(matched)
    }

    /// Asks the condition for each pair of a build row with a key that failed and a row of `probe`, of which `failed` are
    /// those with a key that failed.
    async fn ask_failed_builds(&self, probe: &ColumnBatch, failed: Option<&FailedRows>) -> Result<()> {
        for build in &self.failed {
            self.ask_failed(build, true, probe, None).await?;
            // A key that failed is NULL among the rows of `probe`, which would let the pair go.
            if let Some(failed) = failed { self.ask_failed(build, true, &failed.rows, Some(failed)).await?; }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn eval_failed_pair(
        &self, failed: &FailedRows, row: usize, on_build: bool,
        other: &ColumnBatch, other_row: usize, other_failed: Option<&FailedRows>,
        beside: Option<&PreparedResidual<'_>>, scratch: &rtdb_budget::allocation::AllocationScope,
    ) -> Result<bool> {
        let (own_keys, other_keys) = if on_build { (&self.build_keys, &self.probe_keys) } else { (&self.probe_keys, &self.build_keys) };
        let (build, build_row, probe, probe_row) = if on_build { (&failed.rows, row, other, other_row) } else { (other, other_row, &failed.rows, row) };
        let without_value = |key: usize| own_keys.get(key).is_some_and(|key| failed.has_failed(row, *key))
            || other_failed.zip(other_keys.get(key)).is_some_and(|(other, key)| other.has_failed(other_row, *key));
        let keys = self.residual_keys(build, build_row, probe, probe_row, None, scratch, without_value);
        match (keys, beside) {
            (Ok(Some(true)), Some(residual)) => self.residual_passes(residual, build, build_row, probe, probe_row, scratch),
            (keys, _) => keys.map(|keys| keys == Some(true)),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn ask_failed_pair(
        &self, failed: &FailedRows, row: usize, error: &rtdb_value::error::Anomaly, on_build: bool,
        other: &ColumnBatch, other_row: usize, other_failed: Option<&FailedRows>,
        beside: Option<&PreparedResidual<'_>>, scratch: &rtdb_budget::allocation::AllocationScope,
    ) -> Result<()> {
        match self.eval_failed_pair(failed, row, on_build, other, other_row, other_failed, beside, scratch) {
            Ok(false) => Ok(()),
            Err(err) if !rtdb_lang::is_of_a_row(&err) => Err(err),
            _ => { self.work.check_cancelled()?; Err(error.clone()) }
        }
    }

    /// Raises the failure of a row of `failed` if every conjunct of the condition that has a value is true for its pair with
    /// a row of `other`, which is of the other side. `other_failed` says which keys failed for the rows of `other`.
    async fn ask_failed(&self, failed: &FailedRows, on_build: bool, other: &ColumnBatch, other_failed: Option<&FailedRows>) -> Result<()> {
        let beside = self.residual.as_ref().or(self.beside_keys.as_ref())
            .map(|predicate| predicate.prepare(&self.execution)).transpose()?;
        let scratch = self.execution.scope()?;
        for (row, error) in failed.errors.iter().enumerate() {
            for other_row in 0..other.len {
                self.work.check_cancelled_at(other_row)?;
                self.ask_failed_pair(failed, row, error, on_build, other, other_row, other_failed, beside.as_ref(), &scratch)?;
            }
        }
        Ok(())
    }

    /// Whether the condition is true for a pair: the keys, and `residual` beside them. A key that is not true decides, so
    /// `residual` is not asked and cannot fail there.
    #[allow(clippy::too_many_arguments)]
    fn matches_residual(&self, residual: &PreparedResidual<'_>, build: &ColumnBatch, build_row: usize,
        probe: &ColumnBatch, probe_row: usize, probe_key: Option<&Key<'_>>, scratch: &rtdb_budget::allocation::AllocationScope) -> Result<bool> {
        let keys = self.residual_keys(build, build_row, probe, probe_row, probe_key, scratch, |_| false)?;
        // The pair joins when the keys and the residual condition are true together (Lean `Relational.select_conj`).
        if keys != Some(true) { return Ok(false); }
        self.residual_passes(residual, build, build_row, probe, probe_row, scratch)
    }

    /// Whether the condition beside the keys is true for a pair. A conjunct of it that is false or unknown lets the failure of
    /// another one go.
    fn residual_passes(&self, residual: &PreparedResidual<'_>, build: &ColumnBatch, build_row: usize,
        probe: &ColumnBatch, probe_row: usize, scratch: &rtdb_budget::allocation::AllocationScope) -> Result<bool> {
        let input = JoinRow { build, build_row, probe, probe_row, sides: residual.sides, admit_dates: self.shape.map(BatchShape::admits_dates) };
        if let Some((period, point)) = residual.period_point
            && let Some(matched) = input.period_contains_point(period, point)
        {
            return Ok(matched);
        }
        let passes = self.execution.passes_invocation_row(scratch, residual.comparison.program(), rtdb_eval::ExpressionRow::Borrowed(&input))?;
        scratch.reset()?;
        Ok(passes)
    }

    #[allow(clippy::too_many_arguments)]
    fn residual_key_fallback(
        &self, left: &Column, build_row: usize, right: &Column, probe_row: usize,
        cached: Option<&Value>, build_first: bool, equality: &rtdb_budget::allocation::AllocationScope,
    ) -> Result<Option<bool>> {
        let left_bytes = left.bound(build_row)?;
        let right_bytes = if cached.is_some() { 0 } else { right.bound(probe_row)? };
        let _scratch = self.work.memory().reserve(sum_of(left_bytes, right_bytes).ok_or_else(size_error)?)?;
        let left = self.cell(left, build_row, 0)?;
        let right = match cached { Some(value) => Cow::Borrowed(value), None => Cow::Owned(self.cell(right, probe_row, 1)?) };
        let (left, right) = if build_first { (&left, right.as_ref()) } else { (right.as_ref(), &left) };
        let absent = |value: &Value| matches!(value, Value::Null | Value::Undefined);
        if let Some(decided) = rtdb_scalar::truth::absent_equality(self.hash.equality(), absent(left), absent(right)) { return Ok(decided); }
        let equal = rtdb_lang::sql_eq_in_timezone(left, right, self.work.timezone(), equality)?;
        equality.reset()?;
        Ok(equal)
    }

    /// The truth of a residual join's equality keys for a pair: the conjunction of each key's equality (`truth::and`),
    /// with an absent key unknown (`truth::absent_equality` under the equality of the hash) whatever the join kind, since
    /// every hash key is an `=` of the ON clause (Lean `Operators.left_join_absent_key_extended`). It stops at the first
    /// unequal key, and leaves out the keys that `without_value` holds for.
    #[allow(clippy::too_many_arguments)]
    fn residual_keys(&self, build: &ColumnBatch, build_row: usize, probe: &ColumnBatch, probe_row: usize,
        probe_key: Option<&Key<'_>>, equality: &rtdb_budget::allocation::AllocationScope,
        without_value: impl Fn(usize) -> bool) -> Result<Option<bool>> {
        let nulls = self.hash.equality();
        let mut keys = Some(true);
        for (index, ((&left, &right), &build_first)) in self.build_keys.iter().zip(&self.probe_keys).zip(&self.order).enumerate() {
            if without_value(index) { continue; }
            let (left, right) = (super::column_at(build, left)?, super::column_at(probe, right)?);
            let equal = match direct_key_equal(left, build_row, right, probe_row, nulls) {
                Some(typed) => typed,
                None => self.residual_key_fallback(left, build_row, right, probe_row, probe_key.and_then(|k| k.cached(index)), build_first, equality)?,
            };
            keys = rtdb_scalar::truth::and(keys, equal);
            if keys == Some(false) { break; }
        }
        Ok(keys)
    }

    #[allow(clippy::too_many_arguments)]
    async fn probe_outer_row(
        &self, table: &Table, probe: &ColumnBatch, row: usize, hashed: Option<&HashedProbe<'_>>,
        periods: Option<&PeriodProbe>, residual: Option<&PreparedResidual<'_>>,
        equality: &rtdb_budget::allocation::AllocationScope,
        unmatched: &mut Option<(Vec<AtomicU8>, Arc<MemoryReservation>)>,
        build: &mut JoinPositions<Option<(usize, usize)>>,
    ) -> Result<()> {
        let context = self.work.as_ref();
        let mut matches = 0;
        let mut accept = |ordinal: usize, position| {
            super::admit_matches(self.kind == JoinKind::Single, matches, 1)?;
            matches += 1;
            if let Some((flags, _)) = unmatched { *flags.get_mut(ordinal).ok_or_else(unflagged)?.get_mut() = 0; }
            build.push_outer(Some(position), context.memory())?;
            Ok(ControlFlow::Continue(()))
        };
        let matched = if let Some(periods) = periods && let Some(matched) = periods.matching_rows(probe, row, table, context, &mut accept)? {
            matched
        } else {
            self.matching_build_rows(table, probe, ProbeCandidates::HashBuckets(hashed), row, equality, residual, accept).await?
        };
        if join_sides::extends_probe(self.preserves_probe(), matched) { build.push_outer(None, context.memory())?; }
        Ok(())
    }

    async fn probe_outer(&self, table: &mut Table, probe: &ColumnBatch, residual: Option<&PreparedResidual<'_>>) -> Result<Option<ColumnBatch>> {
        let context = self.work.as_ref();
        let use_periods = batch_join_step::can_use_period_probe(self.kind == JoinKind::Left, self.build_keys.is_empty(), probe.len);
        let periods = match residual.filter(|_| use_periods) { Some(r) => PeriodProbe::new(table, r, context)?, None => None };
        let (mut build, mut runs, equality, hashed) = (JoinPositions::new(), ProbeRuns::new(), self.execution.scope()?, self.hash_probe(probe)?);
        let mut unmatched = table.unmatched.take();
        for row in 0..probe.len {
            context.check_cancelled_at(row)?;
            self.probe_outer_row(table, probe, row, hashed.as_ref(), periods.as_ref(), residual, &equality, &mut unmatched, &mut build).await?;
            runs.end_row(row, build.rows.len(), context.memory())?;
        }
        drop((hashed, periods));
        table.unmatched = unmatched;
        self.gather_matches(build.rows.len(), Some((probe, runs)), |position| {
            gather_nullable_column(|batch| table.page(batch), &build.rows, position, context.memory())
        })
    }

    fn unmatched_build(&self, table: &Table) -> Result<Option<ColumnBatch>> {
        let Some((unmatched, _)) = &table.unmatched else { return Ok(None); };
        let context = self.work.as_ref();
        let mut build = JoinPositions::new();
        for (ordinal, flag) in unmatched.iter().enumerate() {
            context.check_cancelled_at(ordinal)?;
            if flag.load(Ordering::Relaxed) != 0 { build.push_outer(Some(table.position(ordinal)), context.memory())?; }
        }
        self.gather_matches(build.rows.len(), None, |position| {
            gather_nullable_column(|batch| table.page(batch), &build.rows, position, context.memory())
        })
    }

    fn gather_matches(
        &self, count: usize, probe: Option<(&ColumnBatch, ProbeRuns)>,
        gather_build: impl FnMut(usize) -> Result<(Column, Arc<MemoryReservation>)>,
    ) -> Result<Option<ColumnBatch>> {
        gather_matches_with(self.widths, self.swapped, self.work.as_ref(), count, probe, gather_build)
    }

    fn probe_arrow_keys(&self, table: &Table, probe: &ColumnBatch, hashed: Option<&HashedProbe<'_>>, matches: &mut InnerMatches) -> Result<()> {
        let context = self.work.as_ref();
        for row in 0..probe.len {
            context.check_cancelled_at(row)?;
            let (hash, probe_key) = self.hashed_probe_key(probe, row, hashed)?;
            for (candidate, ordinal) in table.general_index()?.candidates(hash).enumerate() {
                context.check_cancelled_at(candidate)?;
                let (batch_index, build_row) = table.position(ordinal);
                let build_key = self.key(table.page(batch_index), build_row, 0)?;
                if self.equal_keys(&build_key, &probe_key, None)? {
                    matches.push(row, (batch_index, build_row), context)?;
                }
            }
        }
        Ok(())
    }

    /// Joins the probe rows as one range on this thread, or as morsels whose results keep the row order.
    fn probe_ranges<T: Send>(
        &self, rows: usize, join: impl Fn(Range<usize>, &dyn BatchWork) -> Result<T> + Sync,
    ) -> Result<Vec<T>> {
        let context = self.work.as_ref();
        if !self.morsel_config.should_parallelize(rows) { return Ok(vec![join(0..rows, context)?]); }
        let ranges = self.morsel_config.balanced_morsel_ranges(rows, 2, 1);
        run_morsels_ordered(context.workers(), self.morsel_config, &ranges, || context.check_cancelled(), |_, range, aborted| {
            join(range.clone(), &ScopedMorselWork::new(context, aborted))
        })
    }

    /// Joins a probe batch, where `find` gives the build rows of a probe row. `None` keeps every original probe row.
    fn probe_flat<'a>(
        &self, bound: BoundProbe<'a>, unmatched: Option<&[AtomicU8]>, probe: &ColumnBatch,
        find: impl Fn(usize) -> Option<EqualRows<'a>> + Sync,
    ) -> Result<Option<Vec<ColumnBatch>>> {
        match self.kind {
            JoinKind::Inner => self.probe_flat_inner(bound, probe, find).map(Some),
            JoinKind::Semi | JoinKind::Anti => self.probe_flat_members(bound, probe, find),
            JoinKind::Left | JoinKind::Right | JoinKind::Full | JoinKind::Single =>
                self.probe_flat_outer(bound, unmatched, probe, find).map(Some),
            _ => Err(super::broken("A cross join has no key index")),
        }
    }

    fn probe_flat_inner_count<'a>(
        &self, probe: &ColumnBatch, find: impl Fn(usize) -> Option<EqualRows<'a>> + Sync,
    ) -> Result<Vec<ColumnBatch>> {
        let counts = self.probe_ranges(probe.len, |range, work| {
            let mut total = 0usize;
            for row in range {
                work.check_cancelled_at(row)?;
                if let Some(found) = find(row) { total = sum_of(total, found.count()).ok_or_else(size_error)?; }
            }
            Ok(total)
        })?;
        let total = counts.into_iter().try_fold(0, sum_of).ok_or_else(size_error)?;
        if total == 0 { return Ok(Vec::new()); }
        Ok(vec![ColumnBatch::settled(Vec::new(), total, self.work.memory().reserve(256)?)?])
    }

    #[allow(clippy::indexing_slicing, reason = "`bind` admits a key column only with a value for each probe row.")]
    fn probe_flat_inner_words<'a>(
        &self, bound: BoundProbe<'a>, probe: &ColumnBatch, keys: &[i64],
    ) -> Result<Vec<ColumnBatch>> {
        if bound.all_null() { return Ok(Vec::new()); }
        if self.count_only {
            let counts = self.probe_ranges(probe.len, |range, work| {
                if let Some(total) = bound.probe_unique_words_count(keys, range.clone(), work)? {
                    return Ok(total);
                }
                let mut total = 0usize;
                for row in range {
                    work.check_cancelled_at(row)?;
                    if let Some(found) = bound.find_word(keys[row] as u64) {
                        total = sum_of(total, found.count()).ok_or_else(size_error)?;
                    }
                }
                Ok(total)
            })?;
            let total = counts.into_iter().try_fold(0, sum_of).ok_or_else(size_error)?;
            if total == 0 { return Ok(Vec::new()); }
            return Ok(vec![ColumnBatch::settled(Vec::new(), total, self.work.memory().reserve(256)?)?]);
        }
        let (widths, swapped) = (self.widths, self.swapped);
        let outputs = self.probe_ranges(probe.len, |range, work| {
            let mut matches = InnerMatches::new(false);
            let handled = bound.probe_unique_words_range(keys, range.clone(), work, |row, position| {
                matches.push(row, position, work)
            })?;
            if !handled {
                for row in range {
                    work.check_cancelled_at(row)?;
                    if let Some(found) = bound.find_word(keys[row] as u64) {
                        for (_, position) in found.rows() { matches.push(row, position, work)?; }
                    }
                }
            }
            matches.emit_inner_matches(bound.pages(), probe, widths, swapped, work)
        })?;
        Ok(outputs.into_iter().flatten().collect())
    }

    fn probe_flat_inner_bytes<'a>(
        &self, bound: BoundProbe<'a>, probe: &ColumnBatch, offsets: &[i32], values: &[u8],
    ) -> Result<Vec<ColumnBatch>> {
        if bound.all_null() { return Ok(Vec::new()); }
        if self.count_only {
            let counts = self.probe_ranges(probe.len, |range, work| {
                if let Some(total) = bound.probe_bytes_count(offsets, values, range.clone(), work)? {
                    return Ok(total);
                }
                let mut total = 0usize;
                for row in range {
                    work.check_cancelled_at(row)?;
                    if let Some(found) = bound.find(row) {
                        total = sum_of(total, found.count()).ok_or_else(size_error)?;
                    }
                }
                Ok(total)
            })?;
            let total = counts.into_iter().try_fold(0, sum_of).ok_or_else(size_error)?;
            if total == 0 { return Ok(Vec::new()); }
            return Ok(vec![ColumnBatch::settled(Vec::new(), total, self.work.memory().reserve(256)?)?]);
        }
        let (widths, swapped) = (self.widths, self.swapped);
        let outputs = self.probe_ranges(probe.len, |range, work| {
            let mut matches = InnerMatches::new(false);
            let handled = bound.probe_bytes_range(offsets, values, range.clone(), work, |row, position| {
                matches.push(row, position, work)
            })?;
            if !handled {
                for row in range {
                    work.check_cancelled_at(row)?;
                    if let Some(found) = bound.find(row) {
                        for (_, position) in found.rows() { matches.push(row, position, work)?; }
                    }
                }
            }
            matches.emit_inner_matches(bound.pages(), probe, widths, swapped, work)
        })?;
        Ok(outputs.into_iter().flatten().collect())
    }

    fn probe_flat_inner<'a>(
        &self, bound: BoundProbe<'a>, probe: &ColumnBatch, find: impl Fn(usize) -> Option<EqualRows<'a>> + Sync,
    ) -> Result<Vec<ColumnBatch>> {
        if bound.all_null() { return Ok(Vec::new()); }
        if self.count_only { return self.probe_flat_inner_count(probe, find); }
        let (widths, swapped) = (self.widths, self.swapped);
        let outputs = self.probe_ranges(probe.len, |range, work| {
            let mut matches = InnerMatches::new(false);
            for row in range {
                work.check_cancelled_at(row)?;
                if let Some(found) = find(row) {
                    for (_, position) in found.rows() { matches.push(row, position, work)?; }
                }
            }
            matches.emit_inner_matches(bound.pages(), probe, widths, swapped, work)
        })?;
        Ok(outputs.into_iter().flatten().collect())
    }

    /// The probe rows that a semi or anti join keeps, or `None` to return the input after dropping temporary keys.
    fn probe_flat_members<'a>(
        &self, bound: BoundProbe<'a>, probe: &ColumnBatch, find: impl Fn(usize) -> Option<EqualRows<'a>> + Sync,
    ) -> Result<Option<Vec<ColumnBatch>>> {
        let semi = self.kind == JoinKind::Semi;
        let width = self.widths[1];
        let members = |range: Range<usize>, work: &dyn BatchWork| -> Result<KeptRows> {
            let mut kept = KeptRows::new();
            for row in range {
                work.check_cancelled_at(row)?;
                if join_sides::keeps_member(semi, find(row).is_some()) { kept.keep(row, work)?; }
            }
            Ok(kept)
        };
        if bound.all_null() || !self.morsel_config.should_parallelize(probe.len) {
            let context = self.work.as_ref();
            let kept = members(0..probe.len, context)?;
            if width <= probe.columns.len() && kept.is_whole(probe, probe.columns.len()) { return Ok(None); }
            return Ok(Some(kept.gather(probe, width, context)?.into_iter().collect()));
        }
        let outputs = self.probe_ranges(probe.len, |range, work| members(range, work)?.gather(probe, width, work))?;
        Ok(Some(outputs.into_iter().flatten().collect()))
    }

    fn probe_flat_outer<'a>(
        &self, bound: BoundProbe<'a>, unmatched: Option<&[AtomicU8]>, probe: &ColumnBatch,
        find: impl Fn(usize) -> Option<EqualRows<'a>> + Sync,
    ) -> Result<Vec<ColumnBatch>> {
        let (widths, swapped) = (self.widths, self.swapped);
        let preserves_probe = self.preserves_probe();
        let single = self.kind == JoinKind::Single;
        let outputs = self.probe_ranges(probe.len, |range, work| {
            let memory = work.memory();
            let mut build = JoinPositions::new();
            let mut runs = ProbeRuns::new();
            for row in range {
                work.check_cancelled_at(row)?;
                let found = find(row);
                if let Some(found) = found {
                    super::admit_matches(single, 0, found.count())?;
                    for (ordinal, position) in found.rows() {
                        // Morsels share the flags, so one that is already clear is not written again.
                        if let Some(flags) = unmatched {
                            let flag = flags.get(ordinal).ok_or_else(unflagged)?;
                            if flag.load(Ordering::Relaxed) != 0 { flag.store(0, Ordering::Relaxed); }
                        }
                        build.push_outer(Some(position), memory)?;
                    }
                }
                if join_sides::extends_probe(preserves_probe, found.is_some()) { build.push_outer(None, memory)?; }
                runs.end_row(row, build.rows.len(), memory)?;
            }
            gather_matches_with(widths, swapped, work, build.rows.len(), Some((probe, runs)), |position| {
                gather_nullable_column(|batch| bound.page(batch), &build.rows, position, memory)
            })
        })?;
        Ok(outputs.into_iter().flatten().collect())
    }

    fn equal_keys(&self, build: &Key<'_>, probe: &Key<'_>, equality: Option<&rtdb_budget::allocation::AllocationScope>) -> Result<bool> {
        let mut equal = Some(true);
        for (index, build_first) in self.order.iter().enumerate() {
            let (left, right) = if *build_first { (build, probe) } else { (probe, build) };
            equal = rtdb_scalar::truth::and(equal, left.equal_at(right, index, self.hash.equality(), self.work.as_ref(), equality)?);
            if equal == Some(false) {
                break;
            }
        }
        Ok(equal == Some(true))
    }
}

/// The rows of a probe batch that a semi or anti join keeps, as one span while they are adjacent.
pub(crate) struct KeptRows {
    span: Range<usize>,
    /// Every kept row, once two of them are not adjacent.
    picks: JoinPositions<(usize, usize)>,
}

impl KeptRows {
    pub(crate) fn new() -> Self { Self { span: 0..0, picks: JoinPositions::new() } }

    pub(crate) fn keep(&mut self, row: usize, work: &dyn BatchWork) -> Result<()> {
        match batch_join_step::kept_rows_step(self.span.start, self.span.end, self.picks.rows.is_empty(), row) {
            KeptRowsStep::InitSpan => { self.span = row..row + 1; Ok(()) }
            KeptRowsStep::ExtendSpan => { self.span.end += 1; Ok(()) }
            KeptRowsStep::SpillSpanThenPush => { self.pick_span(work)?; self.picks.push((0, row), work.memory()) }
            KeptRowsStep::PushPick => self.picks.push((0, row), work.memory()),
        }
    }

    fn pick_span(&mut self, work: &dyn BatchWork) -> Result<()> {
        for row in self.span.clone() {
            work.check_cancelled_at(row)?;
            self.picks.push((0, row), work.memory())?;
        }
        Ok(())
    }

    /// Every row is kept and `width` columns are all that the probe batch has.
    pub(crate) fn is_whole(&self, probe: &ColumnBatch, width: usize) -> bool {
        batch_join_step::kept_rows_is_whole(self.span.start, self.span.end, probe.len, width, probe.columns.len())
    }

    /// The first `width` columns of the kept rows, or `None` when there is no row.
    pub(crate) fn gather(mut self, probe: &ColumnBatch, width: usize, work: &dyn BatchWork) -> Result<Option<ColumnBatch>> {
        if self.span.is_empty() { return Ok(None); }
        let memory = work.memory();
        let _columns = memory.reserve(array_bytes(width, size_of::<usize>()).ok_or_else(size_error)?)?;
        let columns = (0..width).collect::<Vec<_>>();
        if self.picks.rows.is_empty() {
            if let Some(output) = rtdb_columnar::gather::retain_scalar_span(probe, self.span.clone(), &columns, memory)? {
                return Ok(Some(output));
            }
            self.pick_span(work)?;
        }
        gather_rows(&[probe], &self.picks.rows, &columns, GatherCustody::Compact, memory).map(Some)
    }
}

enum InnerMatches {
    Count(usize),
    Empty,
    Aligned(AlignedMatches),
    Indexed(IndexedMatches),
}

/// One run of pairs on a single build page, with both row numbers advancing together.
struct AlignedMatches {
    page: usize,
    build: Range<usize>,
    probe: Range<usize>,
}

enum BuildMatches {
    Single(JoinPositions<u32>),
    Multi(JoinPositions<(usize, usize)>),
}

impl BuildMatches {
    fn new(page: usize, offset: usize) -> Self {
        if page == 0 && u32::try_from(offset).is_ok() {
            Self::Single(JoinPositions::new())
        } else {
            Self::Multi(JoinPositions::new())
        }
    }

    #[inline(always)]
    fn len(&self) -> usize {
        match self {
            Self::Single(build) => build.rows.len(),
            Self::Multi(build) => build.rows.len(),
        }
    }

    #[inline(always)]
    fn push(&mut self, position: (usize, usize), memory: &Arc<MemoryBudget>) -> Result<()> {
        match self {
            Self::Single(build) => {
                if position.0 == 0 && let Ok(off) = u32::try_from(position.1) {
                    build.push(off, memory)
                } else {
                    self.promote_and_push(position, memory)
                }
            }
            Self::Multi(build) => build.push(position, memory),
        }
    }

    #[cold]
    #[inline(never)]
    fn promote_and_push(&mut self, position: (usize, usize), memory: &Arc<MemoryBudget>) -> Result<()> {
        let Self::Single(single) = self else { return Ok(()); };
        let mut multi = JoinPositions::new();
        for &off in &single.rows {
            multi.push((0, off as usize), memory)?;
        }
        multi.push(position, memory)?;
        *self = Self::Multi(multi);
        Ok(())
    }
}

impl AlignedMatches {
    fn indexed(&self, work: &dyn BatchWork) -> Result<IndexedMatches> {
        let mut indexed = IndexedMatches {
            build: BuildMatches::new(self.page, self.build.start),
            probe: ProbeRuns::new(),
            last: self.probe.start,
        };
        for (row, offset) in self.probe.clone().zip(self.build.clone()) {
            work.check_cancelled_at(row)?;
            indexed.push(row, (self.page, offset), work.memory())?;
        }
        Ok(indexed)
    }

    fn retain(
        &self, pages: &[ColumnBatch], probe: &ColumnBatch, widths: [usize; 2], swapped: bool, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<ColumnBatch>> {
        let build = pages.get(self.page).ok_or_else(|| super::broken("A join match has no build page"))?;
        let sides = batch_join_step::gather_side_order(swapped).map(|side| {
            if side == 1 { (probe, self.probe.clone(), widths[1]) } else { (build, self.build.clone(), widths[0]) }
        });
        retain_join_spans(sides, memory)
    }
}

/// Keep the final probe run open until a different probe row matches or the batch ends.
struct IndexedMatches {
    build: BuildMatches,
    probe: ProbeRuns,
    last: usize,
}

impl IndexedMatches {
    #[inline(always)]
    fn push(&mut self, row: usize, position: (usize, usize), memory: &Arc<MemoryBudget>) -> Result<()> {
        if row != self.last {
            self.probe.end_row(self.last, self.build.len(), memory)?;
            self.last = row;
        }
        self.build.push(position, memory)
    }
}

impl InnerMatches {
    fn new(count_only: bool) -> Self {
        if count_only { Self::Count(0) } else { Self::Empty }
    }

    fn select_candidates(
        &mut self, candidates: &[ResidualCandidate], selection: &PredicateSelection, work: &dyn BatchWork,
    ) -> Result<()> {
        work.check_cancelled()?;
        selection.validate_len(candidates.len())?;
        if let Self::Count(count) = self {
            *count = sum_of(*count, selection.count()).ok_or_else(size_error)?;
            return Ok(());
        }
        for (kept, index) in selection.mask().values().set_indices().enumerate() {
            work.check_cancelled_at(kept)?;
            let candidate = candidates.get(index).ok_or_else(|| super::broken("A residual predicate selected an absent pair"))?;
            self.push(candidate.probe, candidate.build, work)?;
        }
        Ok(())
    }

    #[inline(always)]
    fn push(&mut self, row: usize, (page, offset): (usize, usize), work: &dyn BatchWork) -> Result<()> {
        match self {
            Self::Count(count) => *count = sum_of(*count, 1).ok_or_else(size_error)?,
            Self::Empty => {
                *self = Self::Aligned(AlignedMatches {
                    page, build: offset..sum_of(offset, 1).ok_or_else(size_error)?,
                    probe: row..sum_of(row, 1).ok_or_else(size_error)?,
                });
            }
            Self::Aligned(span) if span.page == page && span.build.end == offset && span.probe.end == row => {
                span.build.end = sum_of(offset, 1).ok_or_else(size_error)?;
                span.probe.end = sum_of(row, 1).ok_or_else(size_error)?;
            }
            Self::Aligned(span) => {
                let mut indexed = span.indexed(work)?;
                indexed.push(row, (page, offset), work.memory())?;
                *self = Self::Indexed(indexed);
            }
            Self::Indexed(indexed) => indexed.push(row, (page, offset), work.memory())?,
        }
        Ok(())
    }

    fn emit_inner_matches(
        self, pages: &[ColumnBatch], probe: &ColumnBatch, widths: [usize; 2], swapped: bool, work: &dyn BatchWork,
    ) -> Result<Option<ColumnBatch>> {
        let memory = work.memory();
        let IndexedMatches { build, probe: mut runs, last } = match self {
            Self::Empty | Self::Count(0) => return Ok(None),
            Self::Count(rows) => return ColumnBatch::settled(Vec::new(), rows, memory.reserve(256)?).map(Some),
            Self::Aligned(span) => {
                work.check_cancelled()?;
                if let Some(output) = span.retain(pages, probe, widths, swapped, memory)? { return Ok(Some(output)); }
                span.indexed(work)?
            }
            Self::Indexed(indexed) => indexed,
        };
        let count = build.len();
        runs.end_row(last, count, memory)?;
        match build {
            BuildMatches::Single(build) => {
                let page0 = pages.first().ok_or_else(|| super::broken("A join match has no build page"))?;
                let validated = SingleBatchRows::new(page0, &build.rows)?;
                gather_matches_with(widths, swapped, work, count, Some((probe, runs)), |position| {
                    validated.gather_column(position, memory)
                })
            }
            BuildMatches::Multi(build) => {
                gather_matches_with(widths, swapped, work, count, Some((probe, runs)), |position| {
                    gather_column_rows(pages, &build.rows, position, memory)
                })
            }
        }
    }
}

impl BatchJoin {
    async fn process_probe_batch(
        &mut self, mut table: Table, probe: KeyedBatches,
        pending: VecDeque<ColumnBatch>, pending_reservation: Option<Arc<MemoryReservation>>,
        batch: ColumnBatch, failed: Option<FailedRows>,
    ) -> Result<Option<ColumnBatch>> {
        self.spec.ask_failed_builds(&batch, failed.as_ref()).await?;
        if let Some(failed) = failed { for build in &table.batches { self.spec.ask_failed(&failed, false, build, None).await?; } }
        let outputs = self.spec.probe_batch(&mut table, batch).await?;
        self.queue_probe_outputs(table, probe, pending, pending_reservation, outputs)
    }

    fn take_pending_output(
        pending: &mut VecDeque<ColumnBatch>, pending_reservation: &mut Option<Arc<MemoryReservation>>,
    ) -> Option<ColumnBatch> {
        let output = pending.pop_front()?;
        if pending.is_empty() { *pending_reservation = None; }
        Some(output)
    }

    async fn step_probe(
        &mut self, table: Table, mut probe: KeyedBatches,
        mut pending: VecDeque<ColumnBatch>, mut pending_reservation: Option<Arc<MemoryReservation>>,
    ) -> Result<Option<ColumnBatch>> {
        if let Some(output) = Self::take_pending_output(&mut pending, &mut pending_reservation) {
            self.state = State::Probe { table, probe, pending, pending_reservation };
            return Ok(Some(output));
        }
        match probe.next().await {
            Ok(Some((batch, failed))) => self.process_probe_batch(table, probe, pending, pending_reservation, batch, failed).await,
            Ok(None) => self.spec.unmatched_build(&table),
            Err(_) if batch_join_step::probe_error_ignored_on_empty_build(table.rows, self.spec.reads_probe_alone()) => {
                self.spec.work.check_cancelled()?;
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    fn queue_probe_outputs(
        &mut self, table: Table, probe: KeyedBatches,
        mut pending: VecDeque<ColumnBatch>, mut pending_reservation: Option<Arc<MemoryReservation>>,
        mut outputs: Vec<ColumnBatch>,
    ) -> Result<Option<ColumnBatch>> {
        if outputs.is_empty() {
            self.state = State::Probe { table, probe, pending, pending_reservation };
            return Ok(None);
        }
        let first = outputs.remove(0);
        if let Some(bytes) = batch_join_step::pending_bytes(outputs.len(), size_of::<ColumnBatch>()) {
            pending_reservation = Some(self.spec.work.memory().reserve(bytes)?);
            pending.extend(outputs);
        }
        self.state = State::Probe { table, probe, pending, pending_reservation };
        Ok(Some(first))
    }
}

#[async_trait::async_trait]
impl BatchCursor for BatchJoin {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        loop {
            self.spec.work.check_cancelled()?;
            match std::mem::replace(&mut self.state, State::Done) {
                State::Build { build, probe, layout } => { self.state = self.spec.build(build, probe, layout).await?; }
                State::Probe { table, probe, pending, pending_reservation } => {
                    if let Some(batch) = self.step_probe(table, probe, pending, pending_reservation).await? {
                        return Ok(Some(batch));
                    }
                    if matches!(self.state, State::Done) { return Ok(None); }
                }
                State::Disk(mut join) => {
                    let output = join.next(&mut self.spec).await?;
                    if output.is_some() { self.state = State::Disk(join); }
                    return Ok(output);
                }
                State::Done => return Ok(None),
            }
        }
    }
}

fn unflagged() -> rtdb_value::error::Anomaly { super::broken("A build row has no match flag") }

fn gather_matches_with(
    widths: [usize; 2],
    swapped: bool,
    context: &dyn rtdb_columnar::BatchWork,
    count: usize,
    mut probe: Option<(&ColumnBatch, ProbeRuns)>,
    mut gather_build: impl FnMut(usize) -> Result<(Column, Arc<MemoryReservation>)>,
) -> Result<Option<ColumnBatch>> {
    if count == 0 { return Ok(None); }
    context.check_cancelled()?;
    let memory = context.memory();
    let width = sum_of(widths[0], widths[1]).ok_or_else(size_error)?;
    let bound = batch_join_step::descriptor_bytes(width, size_of::<Column>()).ok_or_else(size_error)?;
    let mut reservation = memory.reserve(bound)?;
    let lease = super::sole(&mut reservation)?;
    let mut columns = Vec::with_capacity(width);
    for side in batch_join_step::gather_side_order(swapped) {
        if side == 1 {
            gather_join_probe(probe.take(), count, widths[1], &mut columns, lease)?;
        } else {
            for position in 0..widths[0] {
                let (column, mut charge) = gather_build(position)?;
                let bytes = column.retained_bytes()?;
                let charge = super::sole(&mut charge)?;
                charge.settle_to(bytes)?;
                lease.absorb(charge)?;
                columns.push(column);
            }
        }
    }
    ColumnBatch::settled(columns, count, reservation).map(Some)
}

#[cfg(test)]
mod inner_match_tests {
    use super::*;
    use arrow_array::Int64Array;
    use arrow_schema::{DataType, Field};

    struct Work(Arc<MemoryBudget>);
    impl BatchWork for Work {
        fn memory(&self) -> &Arc<MemoryBudget> { &self.0 }
        fn check_cancelled(&self) -> Result<()> { Ok(()) }
    }

    fn page(work: &Work, start: i64, len: usize) -> ColumnBatch {
        let charge = work.memory().reserve(1024 + 8 * len).unwrap();
        let column = Column::Arrow {
            array: Arc::new(Int64Array::from_iter_values((0..len).map(|row| start + row as i64))),
            field: Arc::new(Field::new("x", DataType::Int64, false)),
            logical: Some(LogicalType::Scalar(ScalarType::I64)),
        };
        ColumnBatch::settled(vec![column], len, charge).unwrap()
    }

    fn address(batch: &ColumnBatch, column: usize, start: usize) -> *const i64 {
        let Column::Arrow { array, .. } = &batch.columns[column] else { panic!() };
        array.as_any().downcast_ref::<Int64Array>().unwrap().values()[start..].as_ptr()
    }

    #[test]
    fn aligned_inner_matches_lend_both_sides_without_a_position_vector() {
        let work = Work(MemoryBudget::new(1 << 20));
        let pages = [page(&work, 100, 2048)];
        let probe = page(&work, 5000, 2048);
        let held = work.memory().reserve(work.memory().available_bytes() - 4096).unwrap();
        let before = work.memory().used_bytes();
        for swapped in [false, true] {
            let mut matches = InnerMatches::new(false);
            for i in 0..2000 {
                matches.push(i + 11, (0, i + 3), &work).unwrap();
            }
            assert_eq!(work.memory().used_bytes(), before);
            let output = matches.emit_inner_matches(&pages, &probe, [1, 1], swapped, &work).unwrap().unwrap();
            assert_eq!(output.len, 2000);
            for (position, (source, start)) in [(usize::from(swapped), (&pages[0], 3)), (usize::from(!swapped), (&probe, 11))] {
                assert_eq!(address(&output, position, 0), address(source, 0, start));
                assert!(Arc::ptr_eq(output.column_reservation(position), source.column_reservation(0)));
            }
        }
        drop((pages, probe, held));
        assert_eq!(work.memory().used_bytes(), 0);
    }

    #[test]
    fn a_gap_page_change_or_fanout_replays_the_prefix_and_finishes_the_last_run() {
        let work = Work(MemoryBudget::new(1 << 20));
        let pages = [page(&work, 100, 8), page(&work, 200, 8)];
        let probe = page(&work, 300, 10);
        let before = work.memory().used_bytes();
        for third in [(3, (0, 2)), (4, (0, 5)), (4, (1, 2)), (6, (0, 2))] {
            let pairs = [(2, (0, 0)), (3, (0, 1)), third, (8, (1, 4)), (8, (1, 5))];
            for swapped in [false, true] {
                let mut matches = InnerMatches::new(false);
                for (row, position) in pairs {
                    matches.push(row, position, &work).unwrap();
                }
                let output = matches.emit_inner_matches(&pages, &probe, [1, 1], swapped, &work).unwrap().unwrap();
                assert_eq!(output.len, pairs.len());
                for (at, (row, (page, offset))) in pairs.into_iter().enumerate() {
                    assert_eq!(output.columns[usize::from(swapped)].value(at).unwrap(), pages[page].columns[0].value(offset).unwrap());
                    assert_eq!(output.columns[usize::from(!swapped)].value(at).unwrap(), probe.columns[0].value(row).unwrap());
                }
            }
        }
        assert_eq!(work.memory().used_bytes(), before);
    }

    #[test]
    fn a_single_large_fanout_reuses_one_bounded_candidate_buffer() {
        let limit = batch_join_step::RESIDUAL_PAIRS_PER_PASS;
        let memory = MemoryBudget::new(2 * limit * size_of::<ResidualCandidate>());
        let mut passes = Vec::new();
        let mut ordinal = 0;
        {
            let mut candidates = ResidualCandidates::new(|pairs: &[ResidualCandidate]| {
                passes.push((pairs.len(), pairs.as_ptr()));
                for pair in pairs {
                    assert_eq!(pair.build, (0, ordinal));
                    assert_eq!(pair.probe, usize::from(ordinal >= 2 * limit + 1));
                    ordinal += 1;
                }
                Ok(())
            });
            candidates.flush().unwrap();
            for row in 0..2 * limit + 1 {
                candidates.push(ResidualCandidate { build: (0, row), probe: 0 }, &memory).unwrap();
            }
            candidates.end_row(0, 3).unwrap();
            candidates.push(ResidualCandidate { build: (0, 2 * limit + 1), probe: 1 }, &memory).unwrap();
            candidates.end_row(1, 3).unwrap();
            candidates.end_row(2, 3).unwrap();
        }
        assert_eq!(ordinal, 2 * limit + 2);
        assert_eq!(passes.iter().map(|(len, _)| *len).collect::<Vec<_>>(), [limit, limit, 2]);
        assert!(passes.iter().all(|(_, ptr)| *ptr == passes[0].1));
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn residual_bindings_retry_admission_and_reuse_only_the_program() {
        use crate::operators::{expression_execution::OuterRows, expressions::fixtures::fixture_context};
        use rtdb_eval::parameters::BoundParameters;
        use rtdb_value::timestamp::Timestamp;

        let memory = MemoryBudget::new(1 << 20);
        let execution = |value| ExpressionExecution {
            context: fixture_context(Arc::clone(&memory), "UTC", Timestamp(0)),
            parameters: Arc::new(BoundParameters::infer(vec![Value::Bool(value)], &memory).unwrap()),
            outer: OuterRows::empty(&memory).unwrap(),
        };
        let yes = execution(true);
        let no = execution(false);
        let residual = Residual {
            predicate: PairPredicate::new(rtdb_plan::Schema::default(),
                Expr::Parameter { index: 0, data_type: LogicalType::Scalar(ScalarType::Bool) }),
            sides: Vec::new(), _reservation: memory.reserve(32 << 10).unwrap(),
        };
        let pairs = ColumnBatch::settled(Vec::new(), 129, memory.reserve(256).unwrap()).unwrap();
        let held = memory.reserve(memory.available_bytes()).unwrap();
        assert!(matches!(residual.prepare(&yes).unwrap().comparison, PairProgram::Local(_)));
        assert!(residual.predicate.cached.get().is_none());
        drop(held);
        {
            let first = residual.prepare(&yes).unwrap();
            let after = memory.used_bytes();
            let second = residual.prepare(&no).unwrap();
            assert_eq!(memory.used_bytes(), after);
            assert!(std::ptr::eq(first.comparison.program(), second.comparison.program()));
            let PairProgram::Admitted(bound) = first.comparison else { panic!() };
            assert!(bound.selection(&pairs, &yes).unwrap().is_all());
            assert!(bound.selection(&pairs, &no).unwrap().is_empty());
            yes.context.cancellation().cancel();
            assert!(residual.prepare(&yes).is_err());
        }
        drop((pairs, residual, yes, no));
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn residual_masks_keep_pair_order_and_count_only_their_true_lanes() {
        let work = Work(MemoryBudget::new(1 << 20));
        let pages = [page(&work, 100, 131)];
        let probe = page(&work, 500, 33);
        let candidates: Vec<_> = (0..131).map(|row| ResidualCandidate { build: (0, row), probe: row / 4 }).collect();
        let kept = [0, 62, 63, 64, 65, 127, 128, 130];
        let mask = PredicateSelection::from_bits((0..candidates.len()).map(|i| kept.contains(&i)), work.memory()).unwrap();
        for count_only in [false, true] {
            let mut matches = InnerMatches::new(count_only);
            assert!(matches.select_candidates(&candidates[1..], &mask, &work).is_err());
            matches.select_candidates(&candidates, &mask, &work).unwrap();
            let output = matches.emit_inner_matches(&pages, &probe, [1, 1], false, &work).unwrap().unwrap();
            assert_eq!(output.len, kept.len());
            if count_only {
                assert!(output.columns.is_empty());
            } else {
                for (index, row) in kept.into_iter().enumerate() {
                    assert_eq!(output.columns[0].value(index).unwrap(), Value::I64(100 + row as i64));
                    assert_eq!(output.columns[1].value(index).unwrap(), Value::I64(500 + (row / 4) as i64));
                }
            }
        }
        let mut full = InnerMatches::Count(usize::MAX);
        assert!(full.select_candidates(&candidates, &mask, &work).is_err());
        drop((mask, pages, probe));
        assert_eq!(work.memory().used_bytes(), 0);
    }

    #[test]
    fn tiny_aligned_results_release_large_inputs_and_unsupported_layouts_keep_nulls() {
        let work = Work(MemoryBudget::new(1 << 20));
        let pages = [page(&work, 100, 4096)];
        let probe = page(&work, 10000, 4096);
        let mut matches = InnerMatches::new(false);
        matches.push(19, (0, 11), &work).unwrap();
        let output = matches.emit_inner_matches(&pages, &probe, [1, 1], false, &work).unwrap().unwrap();
        assert_ne!(address(&output, 0, 0), address(&pages[0], 0, 11));
        assert_ne!(address(&output, 1, 0), address(&probe, 0, 19));
        assert_eq!(output.columns[0].value(0).unwrap(), Value::I64(111));
        assert_eq!(output.columns[1].value(0).unwrap(), Value::I64(10019));
        drop((output, probe));

        let selected = rtdb_columnar::SelectedColumn::new(vec![None], Arc::new(vec![(0, 0); 3]));
        let probe = ColumnBatch::settled(vec![Column::Selected(selected)], 3, work.memory().reserve(2048).unwrap()).unwrap();
        let mut matches = InnerMatches::new(false);
        matches.push(1, (0, 5), &work).unwrap();
        matches.push(2, (0, 6), &work).unwrap();
        let output = matches.emit_inner_matches(&pages, &probe, [1, 1], false, &work).unwrap().unwrap();
        drop((pages, probe));
        assert_eq!(output.columns[0].value(1).unwrap(), Value::I64(106));
        assert_eq!(output.columns[1].value(0).unwrap(), Value::Null);
        assert_eq!(output.columns[1].value(1).unwrap(), Value::Null);
        drop(output);
        assert_eq!(work.memory().used_bytes(), 0);
    }
}

#[test]
fn join_probe_positions_keep_identity_gaps_and_fanout_in_output_order() {
    let memory = MemoryBudget::new(1 << 20);
    let mut rows = ProbeRuns::new();
    rows.end_row(0, 1, &memory).unwrap();
    rows.end_row(1, 2, &memory).unwrap();
    assert!(rows.owner().is_none());
    assert!(rows.contiguous(&(0..2)));
    rows.end_row(2, 2, &memory).unwrap();
    rows.end_row(3, 3, &memory).unwrap();
    assert_eq!(rows.input_row(2), 3);
    assert!(!rows.contiguous(&(1..3)));
    assert_eq!(rows.spans(1..3).collect::<Vec<_>>(), [(1, 1), (3, 1)]);

    rows.end_row(4, 5, &memory).unwrap();
    rows.end_row(5, 6, &memory).unwrap();
    assert_eq!((0..6).map(|row| rows.input_row(row)).collect::<Vec<_>>(), [0, 1, 3, 4, 4, 5]);
    assert!(rows.contiguous(&(2..4)));
    assert!(!rows.contiguous(&(3..6)));

    for start in 0..=6 {
        for end in start..=6 {
            let sequential = rows.spans(start..end).flat_map(|(row, count)| std::iter::repeat_n(row, count));
            assert!(sequential.eq((start..end).map(|row| rows.input_row(row))));
        }
    }
}

#[test]
fn slicing_a_skewed_probe_run_retains_its_selected_source_and_null_positions() {
    use arrow_array::{ArrayRef, Int64Array};
    use arrow_schema::{DataType, Field};
    use rtdb_columnar::SelectedColumn;

    let memory = MemoryBudget::new(1 << 13);
    let source = Arc::new(Int64Array::from(vec![Some(10), None, Some(30)])) as ArrayRef;
    let source_owner = memory.reserve(512).unwrap();
    let field = Arc::new(Field::new("payload", DataType::Int64, true));
    let logical = LogicalType::Scalar(ScalarType::I64).maybe();
    let input = Column::Selected(SelectedColumn::new(
        vec![Some((source, field, Some(logical), Some(Arc::clone(&source_owner)))), None],
        Arc::new(vec![(0, 2), (1, 0), (0, 0), (0, 1)]),
    ));
    let input = ColumnBatch::settled(vec![input], 4, memory.reserve(2048).unwrap()).unwrap();
    let mut runs = ProbeRuns::new();
    let skew_end = 1 << 20;
    for (row, end) in [1, skew_end, skew_end + 1, skew_end + 2].into_iter().enumerate() {
        runs.end_row(row, end, &memory).unwrap();
    }
    let run_owner = Arc::downgrade(runs.owner().unwrap());
    let source_lease = Arc::downgrade(&source_owner);
    drop(source_owner);
    let mut columns = Vec::with_capacity(1);
    let mut output_owner = memory.reserve(512).unwrap();
    gather_join_probe(
        Some((&input, runs)), skew_end + 2, 1, &mut columns, Arc::get_mut(&mut output_owner).unwrap(),
    ).unwrap();
    let output = ColumnBatch::settled(columns, skew_end + 2, output_owner).unwrap();
    drop(input);

    let output = output.slice(skew_end - 2, 4, &memory).unwrap();
    let Column::Selected(selected) = &output.columns[0] else { panic!("Expected selected probe payloads"); };
    let offsets = selected.arrow_cells().map(|cell| cell.map(|(_, _, _, row)| row)).collect::<Vec<_>>();
    assert_eq!(offsets, [None, None, Some(0), Some(1)]);
    let from_cells = selected.arrow_cells().map(|cell| {
        cell.map_or(Ok(Value::Null), |(array, field, logical, row)| {
            rtdb_columnar::read_execution_value_as(logical.unwrap(), field, array, row)
        }).unwrap()
    }).collect::<Vec<_>>();
    assert_eq!(from_cells, [Value::Null, Value::Null, Value::I64(10), Value::Null]);
    for (row, expected) in from_cells.into_iter().enumerate().rev() {
        assert_eq!(output.columns[0].value(row).unwrap(), expected);
    }
    assert!(run_owner.upgrade().is_some());
    assert!(source_lease.upgrade().is_some());
    drop(output);
    assert!(run_owner.upgrade().is_none());
    assert!(source_lease.upgrade().is_none());
    assert_eq!(memory.used_bytes(), 0);
}
