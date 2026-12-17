//! Equi-joins of batch inputs on column equalities.
//! Build rows are indexed in input order and the probe gathers its matches from the saved column positions.
use arrow_array::Array;
use crate::{BatchInput, BatchShape};
use rtdb_columnar::gather::{GatherCustody, gather_rows};
use std::{borrow::Cow, collections::VecDeque, ops::{ControlFlow, Range}};
use std::{future::Future, pin::Pin, sync::Arc, sync::atomic::{AtomicU8, Ordering}};

use rtdb_columnar::{BatchWork, JoinPositions, ProbeRuns};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_plan::{BinaryOp, Expr, JoinKind};
use rtdb_value::{logical::{LogicalType, ScalarType}, error::Result, value::Value};

use {
    crate::expressions::{ArrowPredicate, ArrowPredicateAdmission},
    rtdb_columnar::{BatchCursor, BoxBatchCursor, Column, ColumnBatch, expression_value, gather_column_rows, gather_column_rows_iter, gather_join_probe, gather_nullable_column, periods, poll_nested_batch},
};
use crate::expression_execution::ExpressionExecution;
use crate::invalid;
use crate::join_key::JoinLayout;
use crate::join_spill::{BlockWriter, Partitions, ReplayStats};
use crate::join_storage::HashIndex;
use crate::morsel::{MorselConfig, ScopedMorselWork, run_morsels_ordered};
use crate::vectorized_join::{BoundProbeCol, PrimitiveJoinIndex};
use crate::keys::combine_cell_hash;
use crate::join_filters::{JoinProbe, PushdownBuilder, Pushdowns};
use crate::spill::{SpillFile, SpillReader, SpillWriter};
use crate::EmittedRelation;
use crate::{ScalarColumn, ScalarKey};
use crate::theta::{ThetaTests, zoned_microsecond_arrow};
use crate::keys::{JoinHash, Key, KeyColumns, KeyWork, NullEquality, TypedKeys, direct_key_equal};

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
    ranges: Vec<Option<(i64, i64)>>,
    _reservation: Arc<MemoryReservation>,
}

impl PeriodProbe {
    fn new(table: &Table, residual: &PreparedResidual<'_>, context: &dyn KeyWork) -> Result<Option<Self>> {
        let Some((period, point)) = residual.period_point else { return Ok(None); };
        let (Some(&(true, period)), Some(&(false, point))) = (residual.sides.get(period), residual.sides.get(point))
            else { return Ok(None); };
        let bytes = table.rows.checked_mul(size_of::<Option<(i64, i64)>>()).ok_or_else(size_error)?;
        let Ok(reservation) = context.memory().reserve(bytes) else { return Ok(None); };
        let mut ranges = Vec::with_capacity(table.rows);
        for batch in &table.batches {
            let ranges_column = &batch.columns[period];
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
        let Some(point) = periods::timestamp_ticks(&probe.columns[self.point], row) else { return Ok(None); };
        let Some(point) = point else { return Ok(Some(false)); };
        let mut matched = false;
        for (ordinal, bounds) in self.ranges.iter().enumerate() {
            context.check_cancelled_at(ordinal)?;
            if bounds.is_some_and(|(lower, upper)| (lower..upper).contains(&point)) {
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
    known_key: bool,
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
            (Some((lower, upper)), Some(point)) => {
                Some((i128::from(lower)..i128::from(upper)).contains(&point))
            }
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
        let [expression] = &layout.comparisons[layout.left.key_count()..] else {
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
                fields.push(layout.left.schema.fields()[position].clone());
                sides.push((true, position));
            } else if let Some(position) = layout.right.schema.position(id) {
                fields.push(layout.right.schema.fields()[position].clone());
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
        (periods::is_period(&self.schema.fields()[period].data_type)
            && periods::is_zoned_micros(&self.schema.fields()[point].data_type)).then_some((period, point))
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

    async fn open_with(self, pushdowns: Option<Arc<Pushdowns>>) -> Result<Option<BatchInput>> {
        Ok((self.open)(pushdowns).await?.map(|batches| BatchInput { batches, shape: self.shape }))
    }
}

enum State {
    Build { build: BoxBatchCursor, probe: ProbeInput, layout: JoinLayout },
    Probe {
        table: Table,
        probe: BoxBatchCursor,
        pending: VecDeque<ColumnBatch>,
        pending_reservation: Option<Arc<MemoryReservation>>,
    },
    Disk(DiskJoin),
    Done,
}

enum TableIndex {
    Primitive(PrimitiveJoinIndex),
    General(HashIndex),
}

struct Table {
    batches: Vec<ColumnBatch>,
    starts: Vec<usize>,
    index: TableIndex,
    anti_key_layout: Option<usize>,
    rows: usize,
    unmatched: Option<(Vec<AtomicU8>, Arc<MemoryReservation>)>,
    _starts: Arc<MemoryReservation>,
    _inventory: Arc<MemoryReservation>,
}

struct HashedProbe<'a> {
    keys: TypedKeys<'a>,
    hashes: Vec<u32>,
    _reservation: Arc<MemoryReservation>,
}

#[derive(Clone, Copy)]
enum ProbeCandidates<'a> {
    BuildOrder,
    HashBuckets(Option<&'a HashedProbe<'a>>),
    AntiHashBuckets,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AntiKeyKind {
    Null,
    Bool,
    Signed,
    Float,
    Bytes,
}

impl AntiKeyKind {
    fn of(column: &Column) -> Option<Self> {
        let reader = match column {
            Column::Arrow { array, field, logical } => ScalarColumn::bind(array.as_ref(), field, logical.as_ref())?,
            Column::Selected(selected) => {
                let mut sources = selected.source_layouts();
                let Some((array, field, logical)) = sources.next() else { return Some(Self::Null); };
                if sources.next().is_some() { return None; }
                ScalarColumn::bind(array, field, logical)?
            }
        };
        Some(match reader {
            ScalarColumn::Null => Self::Null,
            ScalarColumn::Bool(_) => Self::Bool,
            ScalarColumn::I8(_) | ScalarColumn::I16(_) | ScalarColumn::I32(_) | ScalarColumn::I64(_) => Self::Signed,
            ScalarColumn::F32(_) | ScalarColumn::F64(_) => Self::Float,
            ScalarColumn::Text(_) | ScalarColumn::Bytes(_) => Self::Bytes,
        })
    }
}

impl Table {
    fn position(&self, ordinal: usize) -> (usize, usize) {
        let batch = self.starts.partition_point(|&start| start <= ordinal) - 1;
        (batch, ordinal - self.starts[batch])
    }

    fn general_index(&self) -> &HashIndex {
        let TableIndex::General(index) = &self.index else {
            unreachable!("General join probe requires a HashIndex");
        };
        index
    }
}

struct DiskJoin {
    build: Partitions,
    probe: Partitions,
    table: Option<Table>,
    build_partition: usize,
    probe_partition: usize,
    ready: Option<(VecDeque<ColumnBatch>, Arc<MemoryReservation>)>,
}

impl DiskJoin {
    async fn next(&mut self, spec: &mut Spec) -> Result<Option<ColumnBatch>> {
        let context = spec.work.as_ref();
        let memory = context.memory();
        loop {
            context.check_cancelled()?;
            if let Some(batch) = self.ready.as_mut().and_then(|(batches, _)| batches.pop_front()) {
                return Ok(Some(batch));
            }
            self.ready = None;
            let builds = self.build.count();
            if self.build_partition == builds { return Ok(None); }
            if self.probe_partition == self.probe.count() / builds {
                let table = self.table.take().expect("The completed partition has a build table");
                self.build_partition += 1;
                self.probe_partition = 0;
                if let Some(unmatched) = spec.unmatched_build(&table)? { return Ok(Some(unmatched)); }
                continue;
            }
            let inventory = |frames: usize| frames.checked_mul(2 * std::mem::size_of::<ColumnBatch>())
                .and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error);
            if self.table.is_none() {
                let count = self.build.frames(self.build_partition);
                let reservation = memory.reserve(inventory(count)?)?;
                let mut batches = Vec::with_capacity(count);
                let mut rows = 0usize;
                if let Some(stats) = &mut spec.spill_stats {
                    stats.replay.start_build_partition();
                }
                for frame in 0..count {
                    context.check_cancelled()?;
                    let batch = self.build.read(self.build_partition, frame).await?;
                    if let Some(stats) = &mut spec.spill_stats {
                        stats.replay.build_frame(batch.len);
                    }
                    rows = rows.checked_add(batch.len).ok_or_else(size_error)?;
                    batches.push(batch);
                }
                let mut table = spec.table(batches, rows, reservation)?;
                if spec.tracks_build() {
                    let charge = memory.reserve(rows)?;
                    let flags = (0..rows).map(|_| AtomicU8::new(1)).collect();
                    table.unmatched = Some((flags, charge));
                }
                self.table = Some(table);
            }
            let table = self.table.as_mut().expect("The build partition is loaded");
            let partition = self.probe_partition * builds + self.build_partition;
            let count = self.probe.frames(partition);
            let reservation = memory.reserve(inventory(count)?)?;
            let mut ready = VecDeque::with_capacity(count);
            let mut rows = 0usize;
            // A probe partition's error must surface before any of its matches.
            for frame in 0..count {
                context.check_cancelled()?;
                let batch = self.probe.read(partition, frame).await?;
                if let Some(stats) = &mut spec.spill_stats {
                    stats.replay.probe_frame();
                }
                for batch in spec.probe_batch(table, batch).await? {
                    rows = rows.checked_add(batch.len).filter(|rows| *rows <= i32::MAX as usize).ok_or_else(size_error)?;
                    ready.push_back(batch);
                }
            }
            self.ready = Some((ready, reservation));
            self.probe_partition += 1;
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
    shape: [BatchShape; 2], swapped: bool, _original_layout_charge: Option<Arc<MemoryReservation>>, theta: ThetaTests, residual: Option<Residual>, execution: ExpressionExecution,
    work: Arc<dyn JoinWork>,
    hash: JoinHash,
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
        Self { state: State::Build { build, probe, layout }, spec: Spec { order, build_keys, probe_keys, widths, kind: JoinKind::Inner, count_only: false,
            shape, swapped: false, _original_layout_charge: None, theta: ThetaTests::default(), residual: None, execution, work, hash: JoinHash::Vector,
            spill_stats, morsel_config: MorselConfig::default(), observation: crate::trace::discarding_operator_observation() } }
    }

    pub fn observing(mut self, observation: Arc<dyn crate::trace::OperatorObservation>) -> Self {
        self.spec.observation = observation;
        self
    }

    /// Overrides the morsel-driven intra-query parallelism configuration for this join.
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
    fn preserves_probe(&self) -> bool {
        preserves_probe(self.kind, !self.swapped)
    }
    fn tracks_build(&self) -> bool {
        tracks_build(self.kind, !self.swapped)
    }
    fn cell(&self, column: &Column, row: usize, side: usize) -> Result<Value> {
        let mut value = column.value(row)?;
        if self.shape[side].admits_dates() { value.admit_expression_dates()?; }
        Ok(value)
    }

    async fn build(&mut self, build: BoxBatchCursor, probe: ProbeInput, layout: JoinLayout) -> Result<State> {
        self.hash = self.hash_policy(&layout);
        let mut build = layout.left.project_batches(build, &self.execution)?;
        let memory = Arc::clone(self.work.memory());
        let threshold = self.work.join_build_rows();
        let mut batches = Vec::new();
        let mut rows = 0usize;
        let mut inventory = memory.reserve(256)?;
        while let Some(batch) = poll_nested_batch(build.as_mut()).await? {
            self.work.check_cancelled()?;
            batch.validate_readable(self.work.as_ref())?;
            rows = rows.checked_add(batch.len).ok_or_else(size_error)?;
            let bytes = batches.len().checked_add(1).and_then(|count| count.checked_mul(4 * std::mem::size_of::<ColumnBatch>()))
                .and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
            Arc::get_mut(&mut inventory).expect("The join owns its batch inventory").grow_to(bytes)?;
            batches.push(batch);
            if i64::try_from(rows).map_or(true, |rows| rows > threshold) {
                drop(inventory);
                return self.spill_arrow(batches, build, probe, &layout).await.map(State::Disk);
            }
        }
        let mut table = self.table(batches, rows, inventory)?;
        let blooms = matches!(self.kind, JoinKind::Inner | JoinKind::Semi) || self.tracks_build() && self.kind != JoinKind::Full;
        let mut filters = PushdownBuilder::new(layout.condition.as_ref(), &layout.left.schema, &layout.right.original,
            probe.runtime.relation(), i64::try_from(rows).map_err(|_| size_error())?, blooms, self.work.as_ref())?;
        if blooms {
            for batch in &table.batches {
                for row in 0..batch.len {
                    self.work.check_cancelled_at(row)?;
                    filters.insert_arrow(&layout.left.schema, batch, row, &memory)?;
                }
            }
        }
        let filters = filters.finish(&memory)?;
        let pushdowns = Pushdowns::merge(probe.pushdowns.as_ref(), filters, &memory)?;
        let probe_batches = match probe.open_with(pushdowns).await? {
            Some(input) => input.batches,
            _ => return Err(rtdb_value::error::Anomaly::from_code(crate::errors::BATCH_JOIN, "A batch join's probe input did not open as batches")),
        };
        if self.tracks_build() {
            let charge = memory.reserve(rows)?;
            let flags = (0..rows).map(|_| AtomicU8::new(1)).collect();
            table.unmatched = Some((flags, charge));
        }
        Ok(State::Probe {
            table,
            probe: layout.right.project_batches(probe_batches, &self.execution)?,
            pending: VecDeque::new(),
            pending_reservation: None,
        })
    }

    fn table(&self, batches: Vec<ColumnBatch>, rows: usize, inventory: Arc<MemoryReservation>) -> Result<Table> {
        let context = self.work.as_ref();
        let starts_bytes = batches.len().checked_mul(std::mem::size_of::<usize>()).and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
        let reservation = context.memory().reserve(starts_bytes)?;
        let mut starts = Vec::with_capacity(batches.len());
        let mut offset = 0usize;
        for batch in &batches {
            starts.push(offset);
            offset = offset.checked_add(batch.len).ok_or_else(size_error)?;
        }
        let index = if self.build_keys.len() == 1
            && self.probe_keys.len() == 1
            && self.theta.is_empty()
            && self.residual.is_none()
            && let Some(prim) = PrimitiveJoinIndex::try_build(&batches, self.build_keys[0], rows, context)?
        {
            TableIndex::Primitive(prim)
        } else {
            TableIndex::General(self.build_general_index(&batches, rows)?)
        };
        let anti_key_layout = self.anti_build_layout(&batches);
        Ok(Table { batches, starts, index, anti_key_layout, rows, unmatched: None, _starts: reservation, _inventory: inventory })
    }

    fn build_general_index(&self, batches: &[ColumnBatch], rows: usize) -> Result<HashIndex> {
        let context = self.work.as_ref();
        let _hashes = context.memory().reserve(rows.checked_mul(std::mem::size_of::<u32>()).ok_or_else(size_error)?)?;
        let mut hashes = Vec::with_capacity(rows);
        for batch in batches {
            if batch.len == 0 { continue; }
            if !self.build_keys.is_empty()
                && let Some(keys) = KeyColumns::projection(batch, &self.build_keys).bind_typed(context)? {
                let start = hashes.len();
                hashes.resize(start.checked_add(batch.len).ok_or_else(size_error)?, 0);
                keys.hash_join_into(&mut hashes[start..], context, self.hash)?;
            } else {
                for row in 0..batch.len {
                    context.check_cancelled_at(row)?;
                    hashes.push(crate::join_key::hash_join_row(batch, row, &self.build_keys, self.shape[0], self.hash, context)?);
                }
            }
        }
        HashIndex::new(&hashes, context.memory())
    }

    fn direct_anti_equality(&self) -> bool {
        self.kind == JoinKind::Anti && !self.build_keys.is_empty() && self.theta.is_empty() && self.residual.is_none()
            && self.build_keys.iter().all(|&position| position < self.widths[0])
            && self.probe_keys.iter().all(|&position| position < self.widths[1])
    }

    fn hash_policy(&self, layout: &JoinLayout) -> JoinHash {
        fn scalar(ty: &LogicalType) -> bool {
            match ty {
                LogicalType::Null | LogicalType::Scalar(
                    ScalarType::Bool | ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64
                    | ScalarType::F32 | ScalarType::F64 | ScalarType::Utf8 | ScalarType::Binary
                ) => true,
                LogicalType::Maybe(value) | LogicalType::RunEndEncoded { value, .. } => scalar(value),
                LogicalType::Union(legs) => legs.iter().all(scalar),
                _ => false,
            }
        }
        if (self.kind != JoinKind::Anti || self.direct_anti_equality())
            && self.build_keys.iter().all(|&key| scalar(&layout.left.schema.fields()[key].data_type))
            && self.probe_keys.iter().all(|&key| scalar(&layout.right.schema.fields()[key].data_type))
        {
            JoinHash::CanonicalZero
        } else {
            JoinHash::Vector
        }
    }

    fn anti_build_layout(&self, batches: &[ColumnBatch]) -> Option<usize> {
        if !self.direct_anti_equality() {
            return None;
        }
        let mut batches = batches.iter().enumerate().filter(|(_, batch)| batch.len != 0);
        let (first, layout) = batches.next()?;
        for &position in &self.build_keys {
            let kind = AntiKeyKind::of(layout.columns.get(position)?)?;
            if batches.clone().any(|(_, batch)| batch.columns.get(position).and_then(AntiKeyKind::of) != Some(kind)) {
                return None;
            }
        }
        Some(first)
    }

    fn anti_probe_compatible(&self, table: &Table, probe: &ColumnBatch) -> bool {
        let Some(layout) = table.anti_key_layout else { return false; };
        let build = &table.batches[layout];
        use AntiKeyKind::{Float, Null, Signed};
        self.build_keys.iter().zip(&self.probe_keys).all(|(&left, &right)| {
            match (AntiKeyKind::of(&build.columns[left]), probe.columns.get(right).and_then(AntiKeyKind::of)) {
                (Some(Float), Some(Float | Signed | Null)) | (Some(Signed | Null), Some(Float)) => self.hash == JoinHash::CanonicalZero,
                (Some(Float), _) | (_, Some(Float)) => false,
                (Some(left), Some(right)) => left == right || left == Null || right == Null,
                _ => false,
            }
        })
    }

    fn anti_probe_hash(&self, probe: &ColumnBatch, row: usize) -> Option<u32> {
        self.probe_keys.iter().try_fold(0, |hash, &position| {
            match probe.columns[position].arrow_cell(row).and_then(ScalarKey::read).expect("An admitted anti key has a scalar reader") {
                ScalarKey::Null => None,
                key => Some(combine_cell_hash(hash, self.hash.scalar(key) as i32)),
            }
        })
    }

    async fn spill_arrow(
        &mut self, held: Vec<ColumnBatch>, mut rest: BoxBatchCursor, probe: ProbeInput, layout: &JoinLayout,
    ) -> Result<DiskJoin> {
        let context = self.work.as_ref();
        let mut build = BlockWriter::new(&layout.left.schema, context).await?;
        for batch in held { build.append(batch, context).await?; }
        while let Some(batch) = poll_nested_batch(rest.as_mut()).await? {
            batch.validate_readable(context)?;
            build.append(batch, context).await?;
        }
        drop(rest);
        let mut bytes_written = self.spill_stats.as_mut().map(|stats| &mut stats.bytes_written);
        let build = build.finish_counted(context, bytes_written.as_deref_mut()).await?;
        let build = build.shuffle_keys(1, context, &self.build_keys, self.shape[0], self.hash, bytes_written.as_deref_mut()).await?;
        let Some(BatchInput { batches: input, .. }) = probe.open().await? else {
            return Err(crate::join_spill::layout_error());
        };
        let mut input = layout.right.project_batches(input, &self.execution)?;
        let mut probe = BlockWriter::new(&layout.right.schema, context).await?;
        while let Some(batch) = poll_nested_batch(input.as_mut()).await? {
            batch.validate_readable(context)?;
            probe.append(batch, context).await?;
        }
        let probe = probe.finish_counted(context, bytes_written.as_deref_mut()).await?;
        let probe = probe.shuffle_keys(build.count(), context, &self.probe_keys, self.shape[1], self.hash, bytes_written).await?;
        Ok(DiskJoin { build, probe, table: None, build_partition: 0, probe_partition: 0, ready: None })
    }

    fn key_hash(&self, batch: &ColumnBatch, row: usize, side: usize) -> Result<u32> {
        self.key(batch, row, side)?.join_hash(self.hash)
    }

    fn key<'a>(&'a self, batch: &'a ColumnBatch, row: usize, side: usize) -> Result<Key<'a>> {
        let positions = if side == 0 { &self.build_keys } else { &self.probe_keys };
        Key::for_columns(batch, row, self.shape[side], positions, self.work.as_ref())
    }

    fn hash_probe<'a>(&'a self, probe: &'a ColumnBatch) -> Result<Option<HashedProbe<'a>>> {
        if self.kind == JoinKind::Anti || probe.len == 0 || self.probe_keys.is_empty() { return Ok(None); }
        let context = self.work.as_ref();
        let Some(keys) = KeyColumns::projection(probe, &self.probe_keys).bind_typed(context)? else { return Ok(None); };
        let reservation = context.memory().reserve(probe.len.checked_mul(size_of::<u32>()).ok_or_else(size_error)?)?;
        let mut hashes = vec![0; probe.len];
        keys.hash_join_into(&mut hashes, context, self.hash)?;
        Ok(Some(HashedProbe { keys, hashes, _reservation: reservation }))
    }

    fn hashed_probe_key<'a>(&'a self, probe: &'a ColumnBatch, row: usize, hashed: Option<&'a HashedProbe<'_>>) -> Result<(u32, Key<'a>)> {
        if let Some(hashed) = hashed {
            Ok((hashed.hashes[row], hashed.keys.key(row, self.shape[1])))
        } else {
            let key = self.key(probe, row, 1)?;
            Ok((key.join_hash(self.hash)?, key))
        }
    }

    async fn probe_batch(&self, table: &mut Table, probe: ColumnBatch) -> Result<Vec<ColumnBatch>> {
        let context = self.work.as_ref();
        probe.validate_readable(context)?;
        if matches!(table.index, TableIndex::Primitive(_)) {
            if probe.len == 0 {
                return Ok(Vec::new());
            }
            let bound_ok = {
                let TableIndex::Primitive(prim) = &table.index else { unreachable!() };
                prim.bind_probe(&probe, self.probe_keys[0]).is_some()
            };
            if bound_ok {
                let TableIndex::Primitive(prim) = &table.index else { unreachable!() };
                return match self.kind {
                    JoinKind::Inner => {
                        let bound = prim.bind_probe(&probe, self.probe_keys[0]).expect("verified primitive probe");
                        self.probe_primitive_inner(prim, &table.batches, &probe, bound)
                    }
                    JoinKind::Semi | JoinKind::Anti => {
                        self.probe_primitive_membership(prim, &table.batches, probe)
                    }
                    JoinKind::Left | JoinKind::Right | JoinKind::Full | JoinKind::Single => {
                        let bound = prim.bind_probe(&probe, self.probe_keys[0]).expect("verified primitive probe");
                        self.probe_primitive_outer(prim, &table.batches, &mut table.unmatched, &probe, bound)
                    }
                    _ => unreachable!("JoinKind::Cross does not use BatchJoin"),
                };
            }
            // Probe batch has an incompatible type or layout: seamlessly materialize the general HashIndex.
            table.index = TableIndex::General(self.build_general_index(&table.batches, table.rows)?);
        }
        let residual = self.residual.as_ref().map(|predicate| predicate.prepare(&self.execution)).transpose()?;
        match self.kind {
            JoinKind::Semi | JoinKind::Anti => return self.probe_membership(table, probe, residual.as_ref()).await.map(|b| b.into_iter().collect()),
            JoinKind::Left | JoinKind::Right | JoinKind::Full | JoinKind::Single => return self.probe_outer(table, &probe, residual.as_ref()).await.map(|b| b.into_iter().collect()),
            _ => {}
        }
        let hashed = self.hash_probe(&probe)?;
        let mut matches = InnerMatches::new(self.count_only);
        if self.theta.is_empty() && residual.is_none() {
            self.probe_arrow_keys(table, &probe, hashed.as_ref(), &mut matches)?;
        } else if let Some(predicates) = self.residual.as_ref().filter(|predicates| residual.is_some()
            && (self.shape == [BatchShape::Native; 2] || predicates.schema.fields().iter().all(|field| date_free(&field.data_type))))
            && let ArrowPredicateAdmission::Bound(kernel) = ArrowPredicate::bind(&predicates.expression, &predicates.schema, context.memory())?
            && self.probe_residual_columns(table, &probe, hashed.as_ref(), predicates, &kernel, &mut matches).is_ok()
        {
        } else {
            // A speculative pass can reach a later pair's error before an earlier pair's error.
            matches = InnerMatches::new(self.count_only);
            let equality = self.execution.scope()?;
            for row in 0..probe.len {
                context.check_cancelled_at(row)?;
                self.matching_build_rows(table, &probe, ProbeCandidates::HashBuckets(hashed.as_ref()), row, &equality, residual.as_ref(), |_, position| {
                    matches.push(position, context.memory())?;
                    Ok(ControlFlow::Continue(()))
                }).await?;
                matches.end_row(row, context.memory())?;
            }
        }
        drop(hashed);
        match matches {
            InnerMatches::Count(0) => Ok(Vec::new()),
            InnerMatches::Count(rows) => Ok(vec![ColumnBatch::settled(Vec::new(), rows, context.memory().reserve(256)?)?]),
            InnerMatches::Positions { build, probe: runs } => {
                self.gather_matches(build.rows.len(), Some((&probe, runs)), |position| {
                    gather_column_rows(|batch| &table.batches[batch], &build.rows, position, context.memory())
                }).map(|b| b.into_iter().collect())
            }
        }
    }

    /// An inner join's residual over the key-matched pairs of a probe batch, column-wise, a bounded run of probe rows at a time.
    /// As in the row path, a pair meets each conjunct until one is false; an unknown key or conjunct lets it go on,
    /// for the later conjuncts' errors, but it never matches.
    fn probe_residual_columns(
        &self, table: &Table, probe: &ColumnBatch, hashed: Option<&HashedProbe<'_>>, residual: &Residual,
        kernel: &ArrowPredicate<'_>, matches: &mut InnerMatches,
    ) -> Result<()> {
        const PAIRS_PER_PASS: usize = 1 << 16;
        let context = self.work.as_ref();
        let memory = context.memory();
        let equality = self.execution.scope()?;
        let mut candidates = JoinPositions::new();
        let mut first_row = 0;
        for row in 0..probe.len {
            context.check_cancelled_at(row)?;
            let (hash, probe_key) = match hashed {
                Some(hashed) => (hashed.hashes[row], None),
                None => {
                    let (hash, key) = self.hashed_probe_key(probe, row, None)?;
                    (hash, Some(key))
                }
            };
            for (candidate, ordinal) in table.general_index().candidates(hash).enumerate() {
                context.check_cancelled_at(candidate)?;
                let (batch, offset) = table.position(ordinal);
                let Some(keys) = self.residual_keys(&table.batches[batch], offset, probe, row, probe_key.as_ref(), &equality)? else { continue; };
                candidates.push(ResidualCandidate { build: (batch, offset), probe: row, known_key: keys }, memory)?;
            }
            drop(probe_key);
            if candidates.rows.len() >= PAIRS_PER_PASS || row + 1 == probe.len {
                self.residual_pass(table, probe, residual, kernel, &candidates.rows, first_row..row + 1, matches)?;
                candidates = JoinPositions::new();
                first_row = row + 1;
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn residual_pass(&self, table: &Table, probe: &ColumnBatch, residual: &Residual, kernel: &ArrowPredicate<'_>,
        candidates: &[ResidualCandidate], rows: Range<usize>, matches: &mut InnerMatches) -> Result<()> {
        let memory = self.work.memory();
        let (truths, _truths) = if candidates.is_empty() {
            (Vec::new(), None)
        } else {
            let bytes = residual.sides.len().checked_mul(size_of::<Column>()).and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
            let mut reservation = memory.reserve(bytes)?;
            let lease = Arc::get_mut(&mut reservation).expect("The candidate page owns its reservation");
            let mut columns = Vec::with_capacity(residual.sides.len());
            for &(on_build, position) in &residual.sides {
                let (column, mut charge) = if on_build {
                    let rows = candidates.iter().map(|candidate| candidate.build);
                    gather_column_rows_iter(|batch| &table.batches[batch], rows, position, memory)?
                } else {
                    let rows = candidates.iter().map(|candidate| (0, candidate.probe));
                    gather_column_rows_iter(|_| probe, rows, position, memory)?
                };
                lease.absorb(Arc::get_mut(&mut charge).expect("The gather owns its reservation"))?;
                columns.push(column);
            }
            let pairs_batch = ColumnBatch::settled(columns, candidates.len(), reservation)?;
            let (truths, charge) = kernel.truth(&pairs_batch, &self.execution)?;
            (truths, Some(charge))
        };
        let mut kept = candidates.iter().zip(truths).filter_map(|(candidate, truth)| {
            (candidate.known_key && truth == Some(true)).then_some(candidate)
        }).peekable();
        for row in rows {
            while let Some(candidate) = kept.next_if(|candidate| candidate.probe == row) {
                matches.push(candidate.build, memory)?;
            }
            matches.end_row(row, memory)?;
        }
        Ok(())
    }

    async fn probe_membership(&self, table: &Table, probe: ColumnBatch, residual: Option<&PreparedResidual<'_>>) -> Result<Option<ColumnBatch>> {
        let context = self.work.as_ref();
        let memory = context.memory();
        let mut span = 0..0;
        let mut selected = JoinPositions::new();
        let equality = self.execution.scope()?;
        let hashed = self.hash_probe(&probe)?;
        let candidates = match self.kind {
            JoinKind::Anti if self.anti_probe_compatible(table, &probe) => ProbeCandidates::AntiHashBuckets,
            JoinKind::Anti => ProbeCandidates::BuildOrder,
            _ => ProbeCandidates::HashBuckets(hashed.as_ref()),
        };
        for row in 0..probe.len {
            context.check_cancelled_at(row)?;
            let matched = self.matching_build_rows(table, &probe, candidates, row, &equality, residual, |_, _| Ok(ControlFlow::Break(()))).await?;
            if matched != (self.kind == JoinKind::Semi) { continue; }
            if span.is_empty() {
                span = row..row + 1;
            } else if selected.rows.is_empty() && row == span.end {
                span.end += 1;
            } else {
                if selected.rows.is_empty() {
                    for row in span.clone() {
                        context.check_cancelled_at(row)?;
                        selected.push((0, row), memory)?;
                    }
                }
                selected.push((0, row), memory)?;
            }
        }
        drop(hashed);
        if span.is_empty() { return Ok(None); }
        let width = self.widths[1];
        if span == (0..probe.len) && width == probe.columns.len() {
            return Ok(Some(probe));
        }
        let _columns = memory.reserve(width.checked_mul(std::mem::size_of::<usize>()).ok_or_else(size_error)?)?;
        let columns = (0..width).collect::<Vec<_>>();
        if selected.rows.is_empty() {
            if let Some(output) = rtdb_columnar::gather::retain_scalar_span(&probe, span.clone(), &columns, memory)? { return Ok(Some(output)); }
            for row in span {
                context.check_cancelled_at(row)?;
                selected.push((0, row), memory)?;
            }
        }
        gather_rows(&[&probe], &selected.rows, &columns, GatherCustody::Compact, memory).map(Some)
    }

    #[allow(clippy::too_many_arguments)]
    async fn matching_build_rows(
        &self, table: &Table, probe: &ColumnBatch, candidates: ProbeCandidates<'_>, row: usize, equality: &rtdb_budget::allocation::AllocationScope,
        residual: Option<&PreparedResidual<'_>>,
        mut accept: impl FnMut(usize, (usize, usize)) -> Result<ControlFlow<()>>,
    ) -> Result<bool> {
        let context = self.work.as_ref();
        let checked_before_probe = usize::from(matches!(candidates, ProbeCandidates::AntiHashBuckets));
        let mut key = None;
        let mut hashed = match candidates {
            ProbeCandidates::BuildOrder => None,
            ProbeCandidates::HashBuckets(hashed) => {
                let (hash, probe_key) = self.hashed_probe_key(probe, row, hashed)?;
                key = Some(probe_key);
                Some(table.general_index().candidates(hash))
            }
            ProbeCandidates::AntiHashBuckets => {
                context.check_cancelled()?;
                let Some(hash) = self.anti_probe_hash(probe, row) else { return Ok(false); };
                Some(table.general_index().candidates(hash))
            }
        };
        let mut all = 0..table.rows;
        let candidates = std::iter::from_fn(|| match &mut hashed { Some(rows) => rows.next(), None => all.next() });
        let mut matched = false;
        for (candidate, ordinal) in candidates.enumerate() {
            context.check_cancelled_at(candidate + checked_before_probe)?;
            let (batch, offset) = table.position(ordinal);
            let build = &table.batches[batch];
            let accepted = if let Some(residual) = residual {
                self.matches_residual(residual, build, offset, probe, row, key.as_ref(), equality).await?
            } else if self.theta.requires_residual_keys() {
                let Some(keys) = self.residual_keys(build, offset, probe, row, key.as_ref(), equality)? else { continue; };
                self.theta.matches((build, offset), (probe, row), self.shape, context.memory())? && keys
            } else {
                if key.is_none() { key = Some(self.key(probe, row, 1)?); }
                let probe_key = key.as_ref().expect("The probe key has been read");
                let build_key = self.key(build, offset, 0)?;
                self.equal_keys(&build_key, probe_key, Some(equality))? && self.theta.matches((build, offset), (probe, row), self.shape, context.memory())?
            };
            if accepted {
                matched = true;
                if accept(ordinal, (batch, offset))?.is_break() { break; }
            }
        }
        Ok(matched)
    }

    #[allow(clippy::too_many_arguments)]
    async fn matches_residual(&self, residual: &PreparedResidual<'_>, build: &ColumnBatch, build_row: usize,
        probe: &ColumnBatch, probe_row: usize, probe_key: Option<&Key<'_>>, scratch: &rtdb_budget::allocation::AllocationScope) -> Result<bool> {
        let Some(keys) = self.residual_keys(build, build_row, probe, probe_row, probe_key, scratch)? else { return Ok(false); };
        let input = JoinRow { build, build_row, probe, probe_row, sides: residual.sides, admit_dates: self.shape.map(BatchShape::admits_dates) };
        if let Some((period, point)) = residual.period_point
            && let Some(matched) = input.period_contains_point(period, point)
        {
            return Ok(keys && matched);
        }
        let value = self.execution.evaluate_invocation_row(scratch, &residual.comparison, rtdb_eval::ExpressionRow::Borrowed(&input)).await?;
        let matched = !matches!(value, Value::Null | Value::Undefined) && rtdb_lang::is_true(&value)?;
        drop(value);
        scratch.reset()?;
        Ok(keys && matched)
    }

    /// The equality keys of a residual join's pair: `None` when a key is unequal, `Some(false)` when one is unknown.
    fn residual_keys(&self, build: &ColumnBatch, build_row: usize, probe: &ColumnBatch, probe_row: usize,
        probe_key: Option<&Key<'_>>, equality: &rtdb_budget::allocation::AllocationScope)
        -> Result<Option<bool>> {
        let memory = self.work.memory();
        let mut unknown = false;
        for (index, ((&left, &right), &build_first)) in self.build_keys.iter().zip(&self.probe_keys).zip(&self.order).enumerate() {
            let (left, right) = (&build.columns[left], &probe.columns[right]);
            let equal = if let Some(typed) = direct_key_equal(left, build_row, right, probe_row, self.key_null_equality()) {
                typed
            } else {
                let left_bytes = left.bound(build_row)?;
                let cached = probe_key.and_then(|key| key.cached(index));
                let right_bytes = if cached.is_some() { 0 } else { right.bound(probe_row)? };
                let _scratch = memory.reserve(left_bytes.checked_add(right_bytes).ok_or_else(size_error)?)?;
                let left = self.cell(left, build_row, 0)?;
                let right = match cached {
                    Some(value) => Cow::Borrowed(value),
                    None => Cow::Owned(self.cell(right, probe_row, 1)?),
                };
                let (left, right) = if build_first { (&left, right.as_ref()) } else { (right.as_ref(), &left) };
                let left_null = matches!(left, Value::Null | Value::Undefined);
                let right_null = matches!(right, Value::Null | Value::Undefined);
                if self.preserves_probe() && (left_null || right_null) {
                    Some(left_null && right_null)
                } else {
                    let equal = rtdb_lang::sql_eq_in_timezone(left, right, self.work.timezone(), equality)?;
                    equality.reset()?;
                    equal
                }
            };
            match equal { Some(false) => return Ok(None), None => unknown = true, Some(true) => {} }
        }
        Ok(Some(!unknown))
    }

    async fn probe_outer(&self, table: &mut Table, probe: &ColumnBatch, residual: Option<&PreparedResidual<'_>>) -> Result<Option<ColumnBatch>> {
        let context = self.work.as_ref();
        let periods = if let Some(residual) = residual.filter(|_| {
            self.kind == JoinKind::Left && self.build_keys.is_empty() && probe.len > 1
        }) {
            PeriodProbe::new(table, residual, context)?
        } else { None };
        let mut build = JoinPositions::new();
        let mut runs = ProbeRuns::new();
        let equality = self.execution.scope()?;
        let hashed = self.hash_probe(probe)?;
        let mut unmatched = table.unmatched.take();
        for row in 0..probe.len {
            context.check_cancelled_at(row)?;
            let mut matched_once = false;
            let mut accept = |ordinal: usize, position| {
                if matched_once && self.kind == JoinKind::Single { return Err(crate::cardinality_violation()); }
                matched_once = true;
                if let Some((unmatched, _)) = &mut unmatched { *unmatched[ordinal].get_mut() = 0; }
                build.push_outer(Some(position), context.memory())?;
                Ok(ControlFlow::Continue(()))
            };
            let matched = if let Some(periods) = &periods
                && let Some(matched) = periods.matching_rows(probe, row, table, context, &mut accept)?
            {
                matched
            } else {
                self.matching_build_rows(table, probe, ProbeCandidates::HashBuckets(hashed.as_ref()), row, &equality, residual, accept).await?
            };
            if !matched && self.preserves_probe() { build.push_outer(None, context.memory())?; }
            runs.end_row(row, build.rows.len(), context.memory())?;
        }
        drop(hashed);
        drop(periods);
        table.unmatched = unmatched;
        self.gather_matches(build.rows.len(), Some((probe, runs)), |position| {
            gather_nullable_column(|batch| &table.batches[batch], &build.rows, position, context.memory())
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
            gather_nullable_column(|batch| &table.batches[batch], &build.rows, position, context.memory())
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
            for (candidate, ordinal) in table.general_index().candidates(hash).enumerate() {
                context.check_cancelled_at(candidate)?;
                let (batch_index, build_row) = table.position(ordinal);
                let build_key = self.key(&table.batches[batch_index], build_row, 0)?;
                if self.equal_keys(&build_key, &probe_key, None)? {
                    matches.push((batch_index, build_row), context.memory())?;
                }
            }
            matches.end_row(row, context.memory())?;
        }
        Ok(())
    }

    fn probe_primitive_inner(
        &self,
        prim: &PrimitiveJoinIndex,
        build_batches: &[ColumnBatch],
        probe: &ColumnBatch,
        bound: BoundProbeCol<'_>,
    ) -> Result<Vec<ColumnBatch>> {
        if matches!(bound, BoundProbeCol::AllNull) {
            // Inner join uses NullEquality::Unknown: NULL never matches.
            return Ok(Vec::new());
        }
        let context = self.work.as_ref();
        let memory = context.memory();

        if self.morsel_config.should_parallelize(probe.len) {
            let ranges = self.morsel_config.balanced_morsel_ranges(probe.len, 2, 1);
            if self.count_only {
                let counts = run_morsels_ordered(
                    self.morsel_config,
                    &ranges,
                    || context.check_cancelled(),
                    |_, range, aborted| -> Result<usize> {
                        let work = ScopedMorselWork::new(context, aborted);
                        let mut total = 0usize;
                        match bound {
                            BoundProbeCol::I64(vals, nulls) => {
                                for row in range.start..range.end {
                                    work.check_cancelled_at(row)?;
                                    if !nulls.is_some_and(|n| !n.is_valid(row))
                                        && let Some((_, count)) = prim.lookup_i64(vals[row])
                                    {
                                        total = total.checked_add(count as usize).ok_or_else(size_error)?;
                                    }
                                }
                            }
                            BoundProbeCol::Utf8(arr) => {
                                let nulls = arr.nulls().filter(|n| n.null_count() > 0);
                                for row in range.start..range.end {
                                    work.check_cancelled_at(row)?;
                                    if !nulls.is_some_and(|n| !n.is_valid(row))
                                        && let Some((_, count)) = prim.lookup_bytes(arr.value(row).as_bytes(), build_batches)
                                    {
                                        total = total.checked_add(count as usize).ok_or_else(size_error)?;
                                    }
                                }
                            }
                            BoundProbeCol::Binary(arr) => {
                                let nulls = arr.nulls().filter(|n| n.null_count() > 0);
                                for row in range.start..range.end {
                                    work.check_cancelled_at(row)?;
                                    if !nulls.is_some_and(|n| !n.is_valid(row))
                                        && let Some((_, count)) = prim.lookup_bytes(arr.value(row), build_batches)
                                    {
                                        total = total.checked_add(count as usize).ok_or_else(size_error)?;
                                    }
                                }
                            }
                            BoundProbeCol::AllNull => unreachable!(),
                        }
                        Ok(total)
                    },
                )?;
                let mut total = 0usize;
                for c in counts {
                    total = total.checked_add(c).ok_or_else(size_error)?;
                }
                return if total == 0 {
                    Ok(Vec::new())
                } else {
                    Ok(vec![ColumnBatch::settled(Vec::new(), total, memory.reserve(256)?)?])
                };
            }

            let widths = self.widths;
            let swapped = self.swapped;
            let morsel_batches = run_morsels_ordered(
                self.morsel_config,
                &ranges,
                || context.check_cancelled(),
                |_, range, aborted| -> Result<Option<ColumnBatch>> {
                    let work = ScopedMorselWork::new(context, aborted);
                    let mut build = JoinPositions::new();
                    let mut runs = ProbeRuns::new();
                    let mut emit_match = |found: Option<(u32, u32)>, row: usize| -> Result<()> {
                        if let Some((head, _)) = found {
                            for ord in prim.chain(head) {
                                build.push(prim.position(ord), memory)?;
                            }
                        }
                        runs.end_row(row, build.rows.len(), memory)
                    };
                    match bound {
                        BoundProbeCol::I64(vals, nulls) => {
                            for row in range.start..range.end {
                                work.check_cancelled_at(row)?;
                                let found = if nulls.is_some_and(|n| !n.is_valid(row)) {
                                    None
                                } else {
                                    prim.lookup_i64(vals[row])
                                };
                                emit_match(found, row)?;
                            }
                        }
                        BoundProbeCol::Utf8(arr) => {
                            let nulls = arr.nulls().filter(|n| n.null_count() > 0);
                            for row in range.start..range.end {
                                work.check_cancelled_at(row)?;
                                let found = if nulls.is_some_and(|n| !n.is_valid(row)) {
                                    None
                                } else {
                                    prim.lookup_bytes(arr.value(row).as_bytes(), build_batches)
                                };
                                emit_match(found, row)?;
                            }
                        }
                        BoundProbeCol::Binary(arr) => {
                            let nulls = arr.nulls().filter(|n| n.null_count() > 0);
                            for row in range.start..range.end {
                                work.check_cancelled_at(row)?;
                                let found = if nulls.is_some_and(|n| !n.is_valid(row)) {
                                    None
                                } else {
                                    prim.lookup_bytes(arr.value(row), build_batches)
                                };
                                emit_match(found, row)?;
                            }
                        }
                        BoundProbeCol::AllNull => unreachable!(),
                    }
                    gather_matches_with(widths, swapped, &work, build.rows.len(), Some((probe, runs)), |position| {
                        gather_column_rows(|batch| &build_batches[batch], &build.rows, position, memory)
                    })
                },
            )?;
            return Ok(morsel_batches.into_iter().flatten().collect());
        }

        let mut matches = InnerMatches::new(self.count_only);

        let mut emit_match = |found: Option<(u32, u32)>, row: usize| -> Result<()> {
            if let Some((head, count)) = found {
                match &mut matches {
                    InnerMatches::Count(total) => {
                        *total = total.checked_add(count as usize).ok_or_else(size_error)?;
                    }
                    InnerMatches::Positions { build, .. } => {
                        for ord in prim.chain(head) {
                            build.push(prim.position(ord), memory)?;
                        }
                    }
                }
            }
            matches.end_row(row, memory)
        };

        match bound {
            BoundProbeCol::AllNull => unreachable!(),
            BoundProbeCol::I64(vals, nulls) => {
                for (row, &val) in vals.iter().enumerate() {
                    context.check_cancelled_at(row)?;
                    let found = if nulls.is_some_and(|n| !n.is_valid(row)) {
                        None
                    } else {
                        prim.lookup_i64(val)
                    };
                    emit_match(found, row)?;
                }
            }
            BoundProbeCol::Utf8(arr) => {
                let nulls = arr.nulls().filter(|n| n.null_count() > 0);
                for row in 0..probe.len {
                    context.check_cancelled_at(row)?;
                    let found = if nulls.is_some_and(|n| !n.is_valid(row)) {
                        None
                    } else {
                        prim.lookup_bytes(arr.value(row).as_bytes(), build_batches)
                    };
                    emit_match(found, row)?;
                }
            }
            BoundProbeCol::Binary(arr) => {
                let nulls = arr.nulls().filter(|n| n.null_count() > 0);
                for row in 0..probe.len {
                    context.check_cancelled_at(row)?;
                    let found = if nulls.is_some_and(|n| !n.is_valid(row)) {
                        None
                    } else {
                        prim.lookup_bytes(arr.value(row), build_batches)
                    };
                    emit_match(found, row)?;
                }
            }
        }

        match matches {
            InnerMatches::Count(0) => Ok(Vec::new()),
            InnerMatches::Count(rows) => Ok(vec![ColumnBatch::settled(Vec::new(), rows, memory.reserve(256)?)?]),
            InnerMatches::Positions { build, probe: runs } => {
                self.gather_matches(build.rows.len(), Some((probe, runs)), |position| {
                    gather_column_rows(|batch| &build_batches[batch], &build.rows, position, memory)
                })
                .map(|b| b.into_iter().collect())
            }
        }
    }

    fn probe_primitive_membership(
        &self,
        prim: &PrimitiveJoinIndex,
        build_batches: &[ColumnBatch],
        probe: ColumnBatch,
    ) -> Result<Vec<ColumnBatch>> {
        let context = self.work.as_ref();
        let memory = context.memory();
        let want_match = self.kind == JoinKind::Semi;

        if self.morsel_config.should_parallelize(probe.len) {
            let bound = prim.bind_probe(&probe, self.probe_keys[0]).expect("verified primitive probe");
            if !matches!(bound, BoundProbeCol::AllNull) {
                let width = self.widths[1];
                let _columns_res = memory.reserve(width.checked_mul(std::mem::size_of::<usize>()).ok_or_else(size_error)?)?;
                let columns: Vec<usize> = (0..width).collect();
                let ranges = self.morsel_config.balanced_morsel_ranges(probe.len, 2, 1);
                let morsel_batches = run_morsels_ordered(
                    self.morsel_config,
                    &ranges,
                    || context.check_cancelled(),
                    |_, range, aborted| -> Result<Option<ColumnBatch>> {
                        let work = ScopedMorselWork::new(context, aborted);
                        let mut span = 0..0;
                        let mut selected = JoinPositions::new();
                        let mut record_row = |row: usize, matched: bool| -> Result<()> {
                            if matched != want_match {
                                return Ok(());
                            }
                            if span.is_empty() {
                                span = row..row + 1;
                            } else if selected.rows.is_empty() && row == span.end {
                                span.end += 1;
                            } else {
                                if selected.rows.is_empty() {
                                    for r in span.clone() {
                                        work.check_cancelled_at(r)?;
                                        selected.push((0, r), memory)?;
                                    }
                                }
                                selected.push((0, row), memory)?;
                            }
                            Ok(())
                        };
                        match bound {
                            BoundProbeCol::I64(vals, nulls) => {
                                for row in range.start..range.end {
                                    work.check_cancelled_at(row)?;
                                    let matched = !nulls.is_some_and(|n| !n.is_valid(row))
                                        && prim.lookup_i64(vals[row]).is_some();
                                    record_row(row, matched)?;
                                }
                            }
                            BoundProbeCol::Utf8(arr) => {
                                let nulls = arr.nulls().filter(|n| n.null_count() > 0);
                                for row in range.start..range.end {
                                    work.check_cancelled_at(row)?;
                                    let matched = !nulls.is_some_and(|n| !n.is_valid(row))
                                        && prim.lookup_bytes(arr.value(row).as_bytes(), build_batches).is_some();
                                    record_row(row, matched)?;
                                }
                            }
                            BoundProbeCol::Binary(arr) => {
                                let nulls = arr.nulls().filter(|n| n.null_count() > 0);
                                for row in range.start..range.end {
                                    work.check_cancelled_at(row)?;
                                    let matched = !nulls.is_some_and(|n| !n.is_valid(row))
                                        && prim.lookup_bytes(arr.value(row), build_batches).is_some();
                                    record_row(row, matched)?;
                                }
                            }
                            BoundProbeCol::AllNull => unreachable!(),
                        }
                        if span.is_empty() {
                            return Ok(None);
                        }
                        if selected.rows.is_empty() {
                            if let Some(output) = rtdb_columnar::gather::retain_scalar_span(&probe, span.clone(), &columns, memory)? {
                                return Ok(Some(output));
                            }
                            for r in span {
                                work.check_cancelled_at(r)?;
                                selected.push((0, r), memory)?;
                            }
                        }
                        gather_rows(&[&probe], &selected.rows, &columns, GatherCustody::Compact, memory).map(Some)
                    },
                )?;
                return Ok(morsel_batches.into_iter().flatten().collect());
            }
        }

        let mut span = 0..0;
        let mut selected = JoinPositions::new();

        {
            let bound = prim.bind_probe(&probe, self.probe_keys[0]).expect("verified primitive probe");
            let mut record_row = |row: usize, matched: bool| -> Result<()> {
                if matched != want_match {
                    return Ok(());
                }
                if span.is_empty() {
                    span = row..row + 1;
                } else if selected.rows.is_empty() && row == span.end {
                    span.end += 1;
                } else {
                    if selected.rows.is_empty() {
                        for r in span.clone() {
                            context.check_cancelled_at(r)?;
                            selected.push((0, r), memory)?;
                        }
                    }
                    selected.push((0, row), memory)?;
                }
                Ok(())
            };

            match bound {
                BoundProbeCol::AllNull => {
                    // Both Semi and Anti use NullEquality::Unknown: NULL never matches.
                    if !want_match {
                        span = 0..probe.len;
                    }
                }
                BoundProbeCol::I64(vals, nulls) => {
                    for (row, &val) in vals.iter().enumerate() {
                        context.check_cancelled_at(row)?;
                        let matched = !nulls.is_some_and(|n| !n.is_valid(row)) && prim.lookup_i64(val).is_some();
                        record_row(row, matched)?;
                    }
                }
                BoundProbeCol::Utf8(arr) => {
                    let nulls = arr.nulls().filter(|n| n.null_count() > 0);
                    for row in 0..probe.len {
                        context.check_cancelled_at(row)?;
                        let matched = !nulls.is_some_and(|n| !n.is_valid(row))
                            && prim.lookup_bytes(arr.value(row).as_bytes(), build_batches).is_some();
                        record_row(row, matched)?;
                    }
                }
                BoundProbeCol::Binary(arr) => {
                    let nulls = arr.nulls().filter(|n| n.null_count() > 0);
                    for row in 0..probe.len {
                        context.check_cancelled_at(row)?;
                        let matched = !nulls.is_some_and(|n| !n.is_valid(row))
                            && prim.lookup_bytes(arr.value(row), build_batches).is_some();
                        record_row(row, matched)?;
                    }
                }
            }
        }

        if span.is_empty() {
            return Ok(Vec::new());
        }
        let width = self.widths[1];
        if span == (0..probe.len) && width == probe.columns.len() {
            return Ok(vec![probe]);
        }
        let _columns = memory.reserve(width.checked_mul(std::mem::size_of::<usize>()).ok_or_else(size_error)?)?;
        let columns = (0..width).collect::<Vec<_>>();
        if selected.rows.is_empty() {
            if let Some(output) = rtdb_columnar::gather::retain_scalar_span(&probe, span.clone(), &columns, memory)? {
                return Ok(vec![output]);
            }
            for row in span {
                context.check_cancelled_at(row)?;
                selected.push((0, row), memory)?;
            }
        }
        gather_rows(&[&probe], &selected.rows, &columns, GatherCustody::Compact, memory).map(|b| vec![b])
    }

    fn probe_primitive_outer(
        &self,
        prim: &PrimitiveJoinIndex,
        build_batches: &[ColumnBatch],
        unmatched: &mut Option<(Vec<AtomicU8>, Arc<MemoryReservation>)>,
        probe: &ColumnBatch,
        bound: BoundProbeCol<'_>,
    ) -> Result<Vec<ColumnBatch>> {
        let context = self.work.as_ref();
        let memory = context.memory();
        let preserves_probe = self.preserves_probe();
        let nulls_match = self.key_null_equality() == NullEquality::Equal;
        let is_single = self.kind == JoinKind::Single;
        let null_match = if nulls_match { prim.lookup_null() } else { None };

        if self.morsel_config.should_parallelize(probe.len) {
            let widths = self.widths;
            let swapped = self.swapped;
            let unmatched_flags: Option<&[AtomicU8]> = unmatched.as_ref().map(|(flags, _)| flags.as_slice());
            let ranges = self.morsel_config.balanced_morsel_ranges(probe.len, 2, 1);
            let morsel_batches = run_morsels_ordered(
                self.morsel_config,
                &ranges,
                || context.check_cancelled(),
                |_, range, aborted| -> Result<Option<ColumnBatch>> {
                    let work = ScopedMorselWork::new(context, aborted);
                    let mut build = JoinPositions::new();
                    let mut runs = ProbeRuns::new();
                    let handle_found = |row: usize,
                                        found: Option<(u32, u32)>,
                                        build: &mut JoinPositions<Option<(usize, usize)>>,
                                        runs: &mut ProbeRuns|
                     -> Result<()> {
                        let mut matched = false;
                        if let Some((head, count)) = found {
                            if is_single && count > 1 {
                                return Err(crate::cardinality_violation());
                            }
                            for ord in prim.chain(head) {
                                matched = true;
                                if let Some(flags) = unmatched_flags
                                    && flags[ord as usize].load(Ordering::Relaxed) != 0
                                {
                                    flags[ord as usize].store(0, Ordering::Relaxed);
                                }
                                build.push_outer(Some(prim.position(ord)), memory)?;
                            }
                        }
                        if !matched && preserves_probe {
                            build.push_outer(None, memory)?;
                        }
                        runs.end_row(row, build.rows.len(), memory)
                    };

                    match bound {
                        BoundProbeCol::AllNull => {
                            for row in range.start..range.end {
                                work.check_cancelled_at(row)?;
                                handle_found(row, null_match, &mut build, &mut runs)?;
                            }
                        }
                        BoundProbeCol::I64(vals, nulls) => {
                            for row in range.start..range.end {
                                work.check_cancelled_at(row)?;
                                if nulls.is_some_and(|n| !n.is_valid(row)) {
                                    handle_found(row, null_match, &mut build, &mut runs)?;
                                } else {
                                    handle_found(row, prim.lookup_i64(vals[row]), &mut build, &mut runs)?;
                                }
                            }
                        }
                        BoundProbeCol::Utf8(arr) => {
                            let nulls = arr.nulls().filter(|n| n.null_count() > 0);
                            for row in range.start..range.end {
                                work.check_cancelled_at(row)?;
                                if nulls.is_some_and(|n| !n.is_valid(row)) {
                                    handle_found(row, null_match, &mut build, &mut runs)?;
                                } else {
                                    let found = prim.lookup_bytes(arr.value(row).as_bytes(), build_batches);
                                    handle_found(row, found, &mut build, &mut runs)?;
                                }
                            }
                        }
                        BoundProbeCol::Binary(arr) => {
                            let nulls = arr.nulls().filter(|n| n.null_count() > 0);
                            for row in range.start..range.end {
                                work.check_cancelled_at(row)?;
                                if nulls.is_some_and(|n| !n.is_valid(row)) {
                                    handle_found(row, null_match, &mut build, &mut runs)?;
                                } else {
                                    let found = prim.lookup_bytes(arr.value(row), build_batches);
                                    handle_found(row, found, &mut build, &mut runs)?;
                                }
                            }
                        }
                    }

                    gather_matches_with(widths, swapped, &work, build.rows.len(), Some((probe, runs)), |position| {
                        gather_nullable_column(|batch| &build_batches[batch], &build.rows, position, memory)
                    })
                },
            )?;
            return Ok(morsel_batches.into_iter().flatten().collect());
        }

        let mut build = JoinPositions::new();
        let mut runs = ProbeRuns::new();

        let handle_found = |row: usize, found: Option<(u32, u32)>, build: &mut JoinPositions<Option<(usize, usize)>>, runs: &mut ProbeRuns, unmatched: &mut Option<(Vec<AtomicU8>, Arc<MemoryReservation>)>| -> Result<()> {
            let mut matched = false;
            if let Some((head, count)) = found {
                if is_single && count > 1 {
                    return Err(crate::cardinality_violation());
                }
                for ord in prim.chain(head) {
                    matched = true;
                    if let Some((flags, _)) = unmatched.as_mut() {
                        *flags[ord as usize].get_mut() = 0;
                    }
                    build.push_outer(Some(prim.position(ord)), memory)?;
                }
            }
            if !matched && preserves_probe {
                build.push_outer(None, memory)?;
            }
            runs.end_row(row, build.rows.len(), memory)
        };

        match bound {
            BoundProbeCol::AllNull => {
                for row in 0..probe.len {
                    context.check_cancelled_at(row)?;
                    handle_found(row, null_match, &mut build, &mut runs, unmatched)?;
                }
            }
            BoundProbeCol::I64(vals, nulls) => {
                for (row, &val) in vals.iter().enumerate() {
                    context.check_cancelled_at(row)?;
                    if nulls.is_some_and(|n| !n.is_valid(row)) {
                        handle_found(row, null_match, &mut build, &mut runs, unmatched)?;
                    } else {
                        handle_found(row, prim.lookup_i64(val), &mut build, &mut runs, unmatched)?;
                    }
                }
            }
            BoundProbeCol::Utf8(arr) => {
                let nulls = arr.nulls().filter(|n| n.null_count() > 0);
                for row in 0..probe.len {
                    context.check_cancelled_at(row)?;
                    if nulls.is_some_and(|n| !n.is_valid(row)) {
                        handle_found(row, null_match, &mut build, &mut runs, unmatched)?;
                    } else {
                        let found = prim.lookup_bytes(arr.value(row).as_bytes(), build_batches);
                        handle_found(row, found, &mut build, &mut runs, unmatched)?;
                    }
                }
            }
            BoundProbeCol::Binary(arr) => {
                let nulls = arr.nulls().filter(|n| n.null_count() > 0);
                for row in 0..probe.len {
                    context.check_cancelled_at(row)?;
                    if nulls.is_some_and(|n| !n.is_valid(row)) {
                        handle_found(row, null_match, &mut build, &mut runs, unmatched)?;
                    } else {
                        let found = prim.lookup_bytes(arr.value(row), build_batches);
                        handle_found(row, found, &mut build, &mut runs, unmatched)?;
                    }
                }
            }
        }

        self.gather_matches(build.rows.len(), Some((probe, runs)), |position| {
            gather_nullable_column(|batch| &build_batches[batch], &build.rows, position, memory)
        })
        .map(|b| b.into_iter().collect())
    }

    fn key_null_equality(&self) -> NullEquality {
        if self.preserves_probe() { NullEquality::Equal } else { NullEquality::Unknown }
    }

    fn equal_keys(&self, build: &Key<'_>, probe: &Key<'_>, equality: Option<&rtdb_budget::allocation::AllocationScope>) -> Result<bool> {
        let mut unknown = false;
        for (index, build_first) in self.order.iter().enumerate() {
            let (left, right) = if *build_first { (build, probe) } else { (probe, build) };
            match left.equal_at(right, index, self.key_null_equality(), self.work.as_ref(), equality)? {
                None => unknown = true,
                Some(false) => return Ok(false),
                Some(true) => {}
            }
        }
        Ok(!unknown)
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



#[async_trait::async_trait]
impl BatchCursor for BatchJoin {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        loop {
            self.spec.work.check_cancelled()?;
            match std::mem::replace(&mut self.state, State::Done) {
                State::Build { build, probe, layout } => { self.state = self.spec.build(build, probe, layout).await?; }
                State::Probe { mut table, mut probe, mut pending, mut pending_reservation } => {
                    if let Some(output) = pending.pop_front() {
                        if pending.is_empty() {
                            pending_reservation = None;
                        }
                        self.state = State::Probe { table, probe, pending, pending_reservation };
                        return Ok(Some(output));
                    }
                    let Some(batch) = poll_nested_batch(probe.as_mut()).await? else { return self.spec.unmatched_build(&table) };
                    let mut outputs = self.spec.probe_batch(&mut table, batch).await?;
                    if outputs.is_empty() {
                        self.state = State::Probe { table, probe, pending, pending_reservation };
                        continue;
                    }
                    let first = outputs.remove(0);
                    if !outputs.is_empty() {
                        let bytes = outputs
                            .len()
                            .saturating_mul(std::mem::size_of::<ColumnBatch>())
                            .saturating_add(256);
                        pending_reservation = Some(self.spec.work.memory().reserve(bytes)?);
                        pending.extend(outputs);
                    }
                    self.state = State::Probe { table, probe, pending, pending_reservation };
                    return Ok(Some(first));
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
    let lease = Arc::get_mut(&mut reservation).expect("The join owns its output reservation");
    let mut columns = Vec::with_capacity(width);
    for side in if swapped { [1, 0] } else { [0, 1] } {
        if side == 1 {
            gather_join_probe(probe.take(), count, widths[1], &mut columns, lease)?;
        } else {
            for position in 0..widths[0] {
                let (column, mut charge) = gather_build(position)?;
                let bytes = column.retained_bytes()?;
                let charge = Arc::get_mut(&mut charge).expect("The gather owns its output reservation");
                if bytes <= charge.bytes() { charge.shrink_to(bytes)?; } else { charge.grow_to(bytes)?; }
                lease.absorb(charge)?;
                columns.push(column);
            }
        }
    }
    ColumnBatch::settled(columns, count, reservation).map(Some)
}

fn size_error() -> rtdb_value::error::Anomaly { invalid(crate::errors::JOIN_SIZE, "Join output exceeds addressable memory") }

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
    assert_eq!(rows.picks().flatten().map(|(_, row)| row).collect::<Vec<_>>(), [0, 1, 3, 4, 4, 5]);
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


fn tracks_build(kind: JoinKind, build_left: bool) -> bool {
    kind == JoinKind::Full || kind == JoinKind::Left && build_left || kind == JoinKind::Right && !build_left
}

fn preserves_probe(kind: JoinKind, build_left: bool) -> bool {
    matches!(kind, JoinKind::Full | JoinKind::Single)
        || kind == JoinKind::Left && !build_left || kind == JoinKind::Right && build_left
}
