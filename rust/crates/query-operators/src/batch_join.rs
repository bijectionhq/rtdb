//! Equi-joins of batch inputs on column equalities.
//! Build rows are indexed in input order and the probe gathers its matches from the saved column positions.
use crate::{BatchInput, BatchShape};
use rtdb_columnar::gather::{GatherCustody, gather_rows};
use std::{borrow::Cow, collections::VecDeque, ops::{ControlFlow, Range}};
use std::{future::Future, pin::Pin, sync::Arc, sync::atomic::{AtomicU8, Ordering}};

use rtdb_columnar::{BatchWork, JoinPositions, ProbeRuns};
use rtdb_budget::{memory::{MemoryBudget, MemoryReservation}, paid::PaidVec};
use rtdb_plan::{BinaryOp, Expr, JoinKind, extends_side};
use rtdb_value::{logical::{LogicalType, ScalarType}, error::Result, period_relation::{Period, contains_point}, value::Value};

use {
    crate::expressions::{ArrowPredicate, ArrowPredicateAdmission},
    rtdb_columnar::{BatchCursor, BoxBatchCursor, Column, ColumnBatch, expression_value, gather_column_rows, gather_column_rows_iter, gather_join_probe, gather_nullable_column, periods, poll_nested_batch},
};
use crate::batch_join_step::{self, KeptRowsStep, ProbeMode};
use crate::expression_execution::ExpressionExecution;
use crate::flat_keys::KeyColumn;
use crate::hash_split::{Step, Walk};
use crate::invalid;
use crate::join_key::{FailedRows, JoinLayout, KeyedBatches};
use crate::join_sides::{self, KeyFamily};
use crate::join_spill::{BlockWriter, Partitions, ReplayStats};
use crate::join_storage::HashIndex;
use crate::morsel::{MorselConfig, ScopedMorselWork, run_morsels_ordered};
use crate::vectorized_join::{BoundProbe, EqualRows, FlatJoinIndex};
use crate::keys::combine_cell_hash;
use crate::join_filters::{JoinProbe, PushdownBuilder, Pushdowns};
use crate::spill::{SpillFile, SpillReader, SpillWriter};
use crate::EmittedRelation;
use crate::{ScalarColumn, ScalarKey};
use crate::theta::{ThetaTests, zoned_microsecond_arrow};
use crate::keys::{KeyHash, Key, KeyColumns, KeyWork, TypedKeys, direct_key_equal};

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
    schema: rtdb_plan::Schema,
    expression: Expr,
    sides: Vec<(bool, usize)>,
    _reservation: Arc<MemoryReservation>,
}

struct PreparedResidual<'a> {
    comparison: rtdb_eval::Program,
    sides: &'a [(bool, usize)],
    period_point: Option<(usize, usize)>,
    _metadata: rtdb_budget::allocation::AllocationScope,
}

struct PeriodProbe {
    point: usize,
    ranges: Vec<Option<Period>>,
    _reservation: Arc<MemoryReservation>,
}

impl PeriodProbe {
    fn new(table: &Table, residual: &PreparedResidual<'_>, context: &dyn KeyWork) -> Result<Option<Self>> {
        let Some((period, point)) = residual.period_point else { return Ok(None); };
        let (Some(&(true, period)), Some(&(false, point))) = (residual.sides.get(period), residual.sides.get(point))
            else { return Ok(None); };
        let bytes = table.rows.checked_mul(size_of::<Option<Period>>()).ok_or_else(size_error)?;
        let Ok(reservation) = context.memory().reserve(bytes) else { return Ok(None); };
        let mut ranges = Vec::with_capacity(table.rows);
        for batch in &table.batches {
            let ranges_column = crate::column_at(batch, period)?;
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
        let Some(point) = periods::timestamp_ticks(crate::column_at(probe, self.point)?, row) else { return Ok(None); };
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
        if on_build { Some((self.build.columns.get(column)?, self.build_row, self.admit_dates[0])) }
        else { Some((self.probe.columns.get(column)?, self.probe_row, self.admit_dates[1])) }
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
        let Some([expression]) = layout.comparisons.get(layout.left.key_count()..) else {
            return Err(invalid(crate::errors::JOIN_KEY, "A residual join requires one predicate"));
        };
        let bytes = rtdb_plan::schema_allocation_bound(&layout.theta_schema)?
            .checked_add(rtdb_plan::expression_allocation_bound(expression)?).ok_or_else(size_error)?;
        let reservation = memory.reserve(bytes.checked_mul(4).and_then(|bytes| bytes.checked_add(1024)).ok_or_else(size_error)?)?;
        let columns = expression.referenced_columns();
        let mut sides = Vec::with_capacity(columns.len());
        let mut fields = Vec::with_capacity(columns.len());
        for id in columns {
            if let Some(position) = layout.left.schema.position(id) {
                fields.push(crate::field_at(&layout.left.schema, position)?.clone());
                sides.push((true, position));
            } else if let Some(position) = layout.right.schema.position(id) {
                fields.push(crate::field_at(&layout.right.schema, position)?.clone());
                sides.push((false, position));
            } else {
                return Err(invalid(crate::errors::JOIN_KEY, "A join predicate column is absent"));
            }
        }
        Ok(Self { schema: rtdb_plan::Schema::new(fields)?, expression: expression.clone(), sides, _reservation: reservation })
    }

    fn prepare(&self, execution: &ExpressionExecution) -> Result<PreparedResidual<'_>> {
        let metadata = execution.scope()?;
        let comparison = execution.prepare_expression(&self.expression, &self.schema, &metadata)?;
        Ok(PreparedResidual { comparison, sides: &self.sides, period_point: self.period_point(), _metadata: metadata })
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

#[async_trait::async_trait]
pub trait JoinWork: KeyWork + JoinProbe + Send {
    fn join_build_rows(&self) -> i64;
    async fn create_spill(&self) -> Result<SpillWriter>;
    async fn spill_reader(&self, file: &Arc<SpillFile>) -> Result<SpillReader>;
}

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
            return Err(crate::join_spill::layout_error());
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
        self.hashes.get(row).copied().ok_or_else(|| crate::broken("A probe row has no hash"))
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
    fn position(&self, ordinal: usize) -> (usize, usize) { crate::run_starts::place(&self.starts, ordinal) }

    /// The page of a row that `position` or the index placed.
    #[allow(clippy::indexing_slicing, reason = "`position` and the index name only pages of the table.")]
    fn page(&self, page: usize) -> &ColumnBatch { &self.batches[page] }

    fn general_index(&self) -> Result<&HashIndex> {
        match &self.index {
            TableIndex::General(index) => Ok(index),
            _ => Err(crate::broken("A general join probe has no hash index")),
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
    async fn ensure_build_table(&mut self, part: usize, spec: &mut Spec) -> Result<&mut Table> {
        if self.table.is_none() {
            let context = spec.work.as_ref();
            let memory = context.memory();
            let count = self.build.frames(part)?;
            let mut batches = PaidVec::with_capacity(memory, count)?;
            let mut rows = 0usize;
            if let Some(stats) = &mut spec.spill_stats { stats.replay.start_build_partition(); }
            for frame in 0..count {
                context.check_cancelled()?;
                let batch = self.build.read(part, frame).await?;
                if let Some(stats) = &mut spec.spill_stats { stats.replay.build_frame(batch.len); }
                rows = rows.checked_add(batch.len).ok_or_else(size_error)?;
                batches.push(batch)?;
            }
            let mut table = spec.table(batches, rows)?;
            spec.init_unmatched_flags(&mut table, rows, memory)?;
            self.table = Some(table);
        }
        self.table.as_mut().ok_or_else(|| crate::broken("The build partition is not loaded"))
    }

    async fn probe_partition(&mut self, part: usize, partition: usize, spec: &mut Spec) -> Result<()> {
        let table = self.ensure_build_table(part, spec).await?;
        let context = spec.work.as_ref();
        let memory = context.memory();
        let count = self.probe.frames(partition)?;
        let inventory = count.checked_mul(2 * std::mem::size_of::<ColumnBatch>())
            .and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
        let reservation = memory.reserve(inventory)?;
        let mut ready = VecDeque::with_capacity(count);
        let mut rows = 0usize;
        // A probe partition's error must surface before any of its matches.
        for frame in 0..count {
            context.check_cancelled()?;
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
        let context = spec.work.as_ref();
        loop {
            context.check_cancelled()?;
            if let Some(batch) = self.ready.as_mut().and_then(|(batches, _)| batches.pop_front()) {
                return Ok(Some(batch));
            }
            self.ready = None;
            let part = self.walk.part();
            match self.walk.step() {
                Step::Done => return Ok(None),
                Step::Close => {
                    let table = self.table.take().ok_or_else(|| crate::broken("The completed partition has no build table"))?;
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
    shape: [BatchShape; 2], swapped: bool, _original_layout_charge: Option<Arc<MemoryReservation>>, theta: ThetaTests, residual: Option<Residual>, execution: ExpressionExecution,
    work: Arc<dyn JoinWork>,
    hash: KeyHash,
    spill_stats: Option<JoinSpillStats>,
    morsel_config: MorselConfig,
    observation: Arc<dyn crate::trace::OperatorObservation>,
}

impl Drop for Spec {
    fn drop(&mut self) {
        if let Some(stats) = &self.spill_stats {
            self.observation.add_counter(crate::trace::OperatorCounter::SpillBytesWritten, stats.bytes_written);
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
            failed: Vec::new(), beside_keys: None, shape, swapped: false, _original_layout_charge: None, theta: ThetaTests::default(), residual: None, execution, work, hash,
            spill_stats, morsel_config: MorselConfig::default(), observation: crate::trace::discarding_operator_observation() } }
    }

    pub fn observing(mut self, observation: Arc<dyn crate::trace::OperatorObservation>) -> Self {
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
    pub fn swapped(mut self, original_layout_charge: Option<Arc<MemoryReservation>>) -> Self {
        self.spec.swapped = original_layout_charge.is_some();
        self.spec._original_layout_charge = original_layout_charge;
        self
    }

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
        let blooms = rtdb_plan::condition_moves(self.kind, self.swapped);
        let mut filters = PushdownBuilder::new(layout.condition.as_ref().filter(|_| self.failed.is_empty()), &layout.left.schema, &layout.right.original,
            probe.runtime.relation(), i64::try_from(rows).map_err(|_| size_error())?, blooms, self.work.as_ref())?;
        if blooms {
            for batch in &table.batches {
                for row in 0..batch.len {
                    self.work.check_cancelled_at(row)?;
                    filters.insert_arrow(&layout.left.schema, batch, row, memory)?;
                }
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
            Ok(None) => return Err(rtdb_value::error::Anomaly::from_code(crate::errors::BATCH_JOIN, "A batch join's probe input did not open as batches")),
        };
        self.init_unmatched_flags(&mut table, rows, memory)?;
        Ok(State::Probe { table, probe: layout.right.project_batches(probe_batches, &self.execution)?, pending: VecDeque::new(), pending_reservation: None })
    }

    fn init_beside_keys(&mut self, layout: &JoinLayout) -> Result<()> {
        if batch_join_step::need_beside_keys_residual(layout.left.can_fail(), layout.right.can_fail(), layout.comparisons.len(), layout.left.key_count()) {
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
            rows = rows.checked_add(batch.len).ok_or_else(size_error)?;
            batches.push(batch)?;
            if batch_join_step::build_exceeds_spill_threshold(rows, threshold) {
                return Ok(self.spill_arrow(batches, build, probe, &layout).await?.map_or(State::Done, State::Disk));
            }
        }
        self.finish_in_memory_build(batches, rows, probe, layout, &memory).await
    }

    fn table(&self, batches: PaidVec<ColumnBatch>, rows: usize) -> Result<Table> {
        let context = self.work.as_ref();
        let starts_bytes = batches.len().checked_mul(std::mem::size_of::<usize>()).and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
        let reservation = context.memory().reserve(starts_bytes)?;
        let mut starts = Vec::with_capacity(batches.len());
        let mut offset = 0usize;
        for batch in &batches {
            starts.push(offset);
            offset = offset.checked_add(batch.len).ok_or_else(size_error)?;
        }
        let index = if batch_join_step::can_use_flat_index(self.build_keys.len(), self.probe_keys.len(), self.theta.is_empty(), self.residual.is_none())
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
        crate::join_key::index_rows(batches, rows, &self.build_keys, self.shape[0], self.hash, self.work.as_ref())
    }

    fn direct_anti_equality(&self) -> bool {
        let in_bounds = self.build_keys.iter().all(|&position| position < self.widths[0])
            && self.probe_keys.iter().all(|&position| position < self.widths[1]);
        batch_join_step::direct_anti_equality_ok(
            self.kind == JoinKind::Anti, self.build_keys.is_empty(), self.theta.is_empty(), self.residual.is_none(), in_bounds,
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
            match crate::column_at(probe, position)?.arrow_cell(row).and_then(ScalarKey::read) {
                Some(ScalarKey::Null) => return Ok(None),
                Some(key) => hash = combine_cell_hash(hash, self.hash.scalar(key) as i32),
                None => return Err(crate::broken("An admitted anti key has no scalar reader")),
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
        let Some(BatchInput { batches: input, .. }) = probe.open().await? else { return Err(crate::join_spill::layout_error()); };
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
        let reservation = context.memory().reserve(probe.len.checked_mul(size_of::<u32>()).ok_or_else(size_error)?)?;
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
        if let Some(bound) = self.probe_keys.first().and_then(|&key| flat.bind(&table.batches, probe, key)) {
            let unmatched = table.unmatched.as_ref().map(|(flags, _)| flags.as_slice());
            #[allow(clippy::indexing_slicing, reason = "`bind` admits a key column only with a value for each probe row.")]
            let joined = match bound.column() {
                KeyColumn::I64(keys, None) => self.probe_flat(bound, unmatched, probe, |row| bound.find_word(keys[row] as u64)),
                KeyColumn::I64(keys, Some(nulls)) => self.probe_flat(bound, unmatched, probe, |row| {
                    if nulls.is_valid(row) { bound.find_word(keys[row] as u64) } else { None }
                }),
                _ => self.probe_flat(bound, unmatched, probe, |row| bound.find(row)),
            }?;
            return Ok(Some(joined));
        }
        table.index = TableIndex::General(self.build_general_index(&table.batches, table.rows)?);
        Ok(None)
    }

    fn try_probe_arrow_residual(
        &self, table: &Table, probe: &ColumnBatch, hashed: Option<&HashedProbe<'_>>,
        has_residual: bool, matches: &mut InnerMatches,
    ) -> Result<bool> {
        let Some(predicates) = self.residual.as_ref() else { return Ok(false); };
        let eligible = batch_join_step::can_use_arrow_residual(
            has_residual, predicates.expression.is_volatile(), self.shape == [BatchShape::Native; 2],
            predicates.schema.fields().iter().all(|field| date_free(&field.data_type)),
        );
        if !eligible { return Ok(false); }
        let ArrowPredicateAdmission::Bound(kernel) = ArrowPredicate::bind(&predicates.expression, &predicates.schema, self.work.memory())? else {
            return Ok(false);
        };
        Ok(self.probe_residual_columns(table, probe, hashed, predicates, &kernel, matches).is_ok())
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
                matches.push(position, context.memory())?;
                Ok(ControlFlow::Continue(()))
            }).await?;
            matches.end_row(row, context.memory())?;
        }
        Ok(())
    }

    fn emit_inner_matches(&self, table: &Table, probe: &ColumnBatch, matches: InnerMatches) -> Result<Vec<ColumnBatch>> {
        let context = self.work.as_ref();
        match matches {
            InnerMatches::Count(0) => Ok(Vec::new()),
            InnerMatches::Count(rows) => Ok(vec![ColumnBatch::settled(Vec::new(), rows, context.memory().reserve(256)?)?]),
            InnerMatches::Positions { build, probe: runs } => self.gather_matches(build.rows.len(), Some((probe, runs)), |position| {
                gather_column_rows(|batch| table.page(batch), &build.rows, position, context.memory())
            }).map(|b| b.into_iter().collect()),
        }
    }

    async fn probe_inner_batch(&self, table: &Table, probe: &ColumnBatch, residual: Option<&PreparedResidual<'_>>) -> Result<Vec<ColumnBatch>> {
        let hashed = self.hash_probe(probe)?;
        let mut matches = InnerMatches::new(self.count_only);
        if self.theta.is_empty() && residual.is_none() {
            self.probe_arrow_keys(table, probe, hashed.as_ref(), &mut matches)?;
        } else if !self.try_probe_arrow_residual(table, probe, hashed.as_ref(), residual.is_some(), &mut matches)? {
            matches = InnerMatches::new(self.count_only);
            self.probe_inner_rows(table, probe, hashed.as_ref(), residual, &mut matches).await?;
        }
        drop(hashed);
        self.emit_inner_matches(table, probe, matches)
    }

    async fn probe_batch(&self, table: &mut Table, probe: ColumnBatch) -> Result<Vec<ColumnBatch>> {
        probe.validate_readable(self.work.as_ref())?;
        if let Some(joined) = self.try_probe_flat(table, &probe)? {
            return Ok(match joined { Some(batches) => batches, None => vec![probe] });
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
        equality: &rtdb_budget::allocation::AllocationScope, candidates: &mut JoinPositions<ResidualCandidate>,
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

    /// An inner join's residual over the key-matched pairs of a probe batch, column-wise, a bounded run of probe rows at a time.
    /// The condition is asked for the pairs whose keys are true. It may fail where the row path does not, and the caller then
    /// takes the row path.
    fn probe_residual_columns(
        &self, table: &Table, probe: &ColumnBatch, hashed: Option<&HashedProbe<'_>>, residual: &Residual,
        kernel: &ArrowPredicate<'_>, matches: &mut InnerMatches,
    ) -> Result<()> {
        let context = self.work.as_ref();
        let equality = self.execution.scope()?;
        let mut candidates = JoinPositions::new();
        let mut first_row = 0;
        for row in 0..probe.len {
            context.check_cancelled_at(row)?;
            self.collect_residual_row_candidates(table, probe, hashed, row, &equality, &mut candidates)?;
            if batch_join_step::residual_pass_ready(candidates.rows.len(), batch_join_step::RESIDUAL_PAIRS_PER_PASS, row, probe.len) {
                self.residual_pass(table, probe, residual, kernel, &candidates.rows, first_row..row + 1, matches)?;
                candidates = JoinPositions::new();
                first_row = row + 1;
            }
        }
        Ok(())
    }

    fn eval_residual_truths(
        &self, table: &Table, probe: &ColumnBatch, residual: &Residual, kernel: &ArrowPredicate<'_>,
        candidates: &[ResidualCandidate],
    ) -> Result<(Vec<Option<bool>>, Option<Arc<MemoryReservation>>)> {
        if candidates.is_empty() { return Ok((Vec::new(), None)); }
        let memory = self.work.memory();
        let bytes = residual.sides.len().checked_mul(size_of::<Column>()).and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
        let mut reservation = memory.reserve(bytes)?;
        let lease = crate::sole(&mut reservation)?;
        let mut columns = Vec::with_capacity(residual.sides.len());
        for &(on_build, position) in &residual.sides {
            let (column, mut charge) = if on_build {
                gather_column_rows_iter(|batch| table.page(batch), candidates.iter().map(|c| c.build), position, memory)?
            } else {
                gather_column_rows_iter(|_| probe, candidates.iter().map(|c| (0, c.probe)), position, memory)?
            };
            lease.absorb(crate::sole(&mut charge)?)?;
            columns.push(column);
        }
        let pairs_batch = ColumnBatch::settled(columns, candidates.len(), reservation)?;
        let (truths, charge) = kernel.truth(&pairs_batch, &self.execution)?;
        Ok((truths, Some(charge)))
    }

    #[allow(clippy::too_many_arguments)]
    fn residual_pass(&self, table: &Table, probe: &ColumnBatch, residual: &Residual, kernel: &ArrowPredicate<'_>,
        candidates: &[ResidualCandidate], rows: Range<usize>, matches: &mut InnerMatches) -> Result<()> {
        let memory = self.work.memory();
        let (truths, _truths) = self.eval_residual_truths(table, probe, residual, kernel, candidates)?;
        let mut kept = candidates.iter().zip(truths).filter_map(|(candidate, truth)| (truth == Some(true)).then_some(candidate)).peekable();
        for row in rows {
            while let Some(candidate) = kept.next_if(|candidate| candidate.probe == row) { matches.push(candidate.build, memory)?; }
            matches.end_row(row, memory)?;
        }
        Ok(())
    }

    async fn probe_membership(&self, table: &Table, probe: ColumnBatch, residual: Option<&PreparedResidual<'_>>) -> Result<Option<ColumnBatch>> {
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
        if kept.is_whole(&probe, width) { return Ok(Some(probe)); }
        kept.gather(&probe, width, context)
    }

    #[allow(clippy::too_many_arguments)]
    fn candidate_accepts(
        &self, build: &ColumnBatch, offset: usize, probe: &ColumnBatch, row: usize,
        key: &mut Option<Key<'_>>, equality: &rtdb_budget::allocation::AllocationScope,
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
        &self, table: &'a Table, probe: &'a ColumnBatch, candidates: ProbeCandidates<'_>, row: usize,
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
            *some_pair = rtdb_value::truth::joined(false, current, || rtdb_lang::of_a_row(accepted.map(Some)))?;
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
        let beside = self.beside_keys.as_ref().map(|predicate| predicate.prepare(&self.execution)).transpose()?;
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
        let passes = self.execution.passes_invocation_row(scratch, &residual.comparison, rtdb_eval::ExpressionRow::Borrowed(&input))?;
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
        let _scratch = self.work.memory().reserve(left_bytes.checked_add(right_bytes).ok_or_else(size_error)?)?;
        let left = self.cell(left, build_row, 0)?;
        let right = match cached { Some(value) => Cow::Borrowed(value), None => Cow::Owned(self.cell(right, probe_row, 1)?) };
        let (left, right) = if build_first { (&left, right.as_ref()) } else { (right.as_ref(), &left) };
        let absent = |value: &Value| matches!(value, Value::Null | Value::Undefined);
        if let Some(decided) = rtdb_value::truth::absent_equality(self.hash.equality(), absent(left), absent(right)) { return Ok(decided); }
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
            let (left, right) = (crate::column_at(build, left)?, crate::column_at(probe, right)?);
            let equal = match direct_key_equal(left, build_row, right, probe_row, nulls) {
                Some(typed) => typed,
                None => self.residual_key_fallback(left, build_row, right, probe_row, probe_key.and_then(|k| k.cached(index)), build_first, equality)?,
            };
            keys = rtdb_value::truth::and(keys, equal);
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
            crate::admit_matches(self.kind == JoinKind::Single, matches, 1)?;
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
                    matches.push((batch_index, build_row), context.memory())?;
                }
            }
            matches.end_row(row, context.memory())?;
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
        run_morsels_ordered(self.morsel_config, &ranges, || context.check_cancelled(), |_, range, aborted| {
            join(range.clone(), &ScopedMorselWork::new(context, aborted))
        })
    }

    /// Joins a probe batch, where `find` gives the build rows of a probe row. `None` when the batch itself is the answer.
    fn probe_flat<'a>(
        &self, bound: BoundProbe<'a>, unmatched: Option<&[AtomicU8]>, probe: &ColumnBatch,
        find: impl Fn(usize) -> Option<EqualRows<'a>> + Sync,
    ) -> Result<Option<Vec<ColumnBatch>>> {
        match self.kind {
            JoinKind::Inner => self.probe_flat_inner(bound, probe, find).map(Some),
            JoinKind::Semi | JoinKind::Anti => self.probe_flat_members(bound, probe, find),
            JoinKind::Left | JoinKind::Right | JoinKind::Full | JoinKind::Single =>
                self.probe_flat_outer(bound, unmatched, probe, find).map(Some),
            _ => Err(crate::broken("A cross join has no key index")),
        }
    }

    fn probe_flat_inner_count<'a>(
        &self, probe: &ColumnBatch, find: impl Fn(usize) -> Option<EqualRows<'a>> + Sync,
    ) -> Result<Vec<ColumnBatch>> {
        let counts = self.probe_ranges(probe.len, |range, work| {
            let mut total = 0usize;
            for row in range {
                work.check_cancelled_at(row)?;
                if let Some(found) = find(row) { total = total.checked_add(found.count()).ok_or_else(size_error)?; }
            }
            Ok(total)
        })?;
        let total = counts.into_iter().try_fold(0, usize::checked_add).ok_or_else(size_error)?;
        if total == 0 { return Ok(Vec::new()); }
        Ok(vec![ColumnBatch::settled(Vec::new(), total, self.work.memory().reserve(256)?)?])
    }

    fn probe_flat_inner<'a>(
        &self, bound: BoundProbe<'a>, probe: &ColumnBatch, find: impl Fn(usize) -> Option<EqualRows<'a>> + Sync,
    ) -> Result<Vec<ColumnBatch>> {
        if bound.all_null() { return Ok(Vec::new()); }
        if self.count_only { return self.probe_flat_inner_count(probe, find); }
        let (widths, swapped) = (self.widths, self.swapped);
        let outputs = self.probe_ranges(probe.len, |range, work| {
            let memory = work.memory();
            let (mut build, mut runs) = (JoinPositions::new(), ProbeRuns::new());
            for row in range {
                work.check_cancelled_at(row)?;
                if let Some(found) = find(row) { for (_, position) in found.rows() { build.push(position, memory)?; } }
                runs.end_row(row, build.rows.len(), memory)?;
            }
            gather_matches_with(widths, swapped, work, build.rows.len(), Some((probe, runs)), |position| {
                gather_column_rows(|batch| bound.page(batch), &build.rows, position, memory)
            })
        })?;
        Ok(outputs.into_iter().flatten().collect())
    }

    /// The probe rows that a semi or anti join keeps, or `None` when the probe batch itself is the answer.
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
            if kept.is_whole(probe, width) { return Ok(None); }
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
                    crate::admit_matches(single, 0, found.count())?;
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
            equal = rtdb_value::truth::and(equal, left.equal_at(right, index, self.hash.equality(), self.work.as_ref(), equality)?);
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
        let _columns = memory.reserve(width.checked_mul(std::mem::size_of::<usize>()).ok_or_else(size_error)?)?;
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
    Positions { build: JoinPositions<(usize, usize)>, probe: ProbeRuns },
}

impl InnerMatches {
    fn new(count_only: bool) -> Self {
        if count_only { Self::Count(0) }
        else { Self::Positions { build: JoinPositions::new(), probe: ProbeRuns::new() } }
    }

    fn push(&mut self, position: (usize, usize), memory: &Arc<MemoryBudget>) -> Result<()> {
        match self {
            Self::Count(count) => { *count = count.checked_add(1).ok_or_else(size_error)?; Ok(()) }
            Self::Positions { build, .. } => build.push(position, memory),
        }
    }

    fn end_row(&mut self, row: usize, memory: &Arc<MemoryBudget>) -> Result<()> {
        match self {
            Self::Count(_) => Ok(()),
            Self::Positions { build, probe } => probe.end_row(row, build.rows.len(), memory),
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
        if !outputs.is_empty() {
            let bytes = outputs.len().saturating_mul(std::mem::size_of::<ColumnBatch>()).saturating_add(256);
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

fn unflagged() -> rtdb_value::error::Anomaly { crate::broken("A build row has no match flag") }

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
    let width = widths[0].checked_add(widths[1]).ok_or_else(size_error)?;
    let bound = width.checked_mul(std::mem::size_of::<Column>()).and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
    let mut reservation = memory.reserve(bound)?;
    let lease = crate::sole(&mut reservation)?;
    let mut columns = Vec::with_capacity(width);
    for side in batch_join_step::gather_side_order(swapped) {
        if side == 1 {
            gather_join_probe(probe.take(), count, widths[1], &mut columns, lease)?;
        } else {
            for position in 0..widths[0] {
                let (column, mut charge) = gather_build(position)?;
                let bytes = column.retained_bytes()?;
                let charge = crate::sole(&mut charge)?;
                charge.settle_to(bytes)?;
                lease.absorb(charge)?;
                columns.push(column);
            }
        }
    }
    ColumnBatch::settled(columns, count, reservation).map(Some)
}

pub(crate) fn size_error() -> rtdb_value::error::Anomaly { invalid(crate::errors::JOIN_SIZE, "Join output exceeds addressable memory") }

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
