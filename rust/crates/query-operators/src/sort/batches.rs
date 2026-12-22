//! Stable sorting of batch positions using exact `rtdb-value::order::OrderKey` and sealed spill
//! run states (Pass I §3.4, §3.6, I06-17, I06-41).

use crate::{BatchInput, BatchShape};
use std::{borrow::Cow, cmp::Ordering, mem::size_of, sync::Arc};

use async_trait::async_trait;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_plan::{Expr, Schema, SortExpr};
use rtdb_columnar::gather::{GatherCustody, gather_rows};
use {rtdb_columnar::{BatchCursor, BoxBatchCursor, Column, ColumnBatch}, crate::{ScalarColumn, ScalarKey}};
use rtdb_value::{
    error::Result,
    id::Iid,
    logical::{LogicalType, ScalarType},
    order::{Direction, OrderBound, OrderKey, OwnedOrderKey},
    value::Value,
    zone::ZoneId,
};

use crate::morsel::MorselConfig;
use crate::sort::{bound_cutoff, sort_scratch_bytes, sort_size_error, stable_sort, top_k::TopKHeap};

use super::{
    BLOCK_ROWS, KeyObservation, KeyTypes, MERGE_FAN_IN, RunFile, RunReader, SortPlan, SortWork,
    invalid, orders_consistently,
};

pub struct BatchSort {
    plan: SortPlan,
    key_columns: Vec<usize>,
    projection: Vec<usize>,
    shape: BatchShape,
    offset: u64,
    input: Option<BoxBatchCursor>,
    output: Option<Sorted>,
    spilled: bool,
    semantic_page_rows: Option<usize>,
    spill_pending: Option<(Arc<ColumnBatch>, usize)>,
    /// Sorts one block in memory however large, never spilling: the in-memory sort of an operator
    /// XTDB never spills.
    in_memory: bool,
    morsel_config: MorselConfig,
    observation: Arc<dyn crate::trace::OperatorObservation>,
}

impl BatchSort {
    pub fn supports(schema: &Schema, order: &[SortExpr]) -> bool {
        !order.is_empty()
            && order
                .iter()
                .all(|key| matches!(&key.expr, Expr::Column { id, .. } if schema.position(*id).is_some()))
    }

    pub fn new(
        input: BatchInput,
        schema: Schema,
        order: Vec<SortExpr>,
        work: Arc<dyn SortWork>,
        offset: u64,
        limit: u64,
    ) -> Result<Self> {
        let key_columns = order
            .iter()
            .map(|key| match &key.expr {
                Expr::Column { id, .. } => schema.position(*id),
                _ => None,
            })
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| invalid(crate::errors::SORT_STATE, "Expected sort key columns"))?;
        let BatchInput { batches: input, shape } = input;
        let projection = (0..schema.len()).collect();
        Ok(Self {
            plan: SortPlan { schema: Arc::new(schema), order, limit, work },
            key_columns,
            projection,
            shape,
            offset,
            input: Some(input),
            output: None,
            spilled: false,
            semantic_page_rows: None,
            spill_pending: None,
            in_memory: false,
            morsel_config: MorselConfig::default(),
            observation: crate::trace::discarding_operator_observation(),
        })
    }

    /// Overrides the morsel-driven intra-query parallelism configuration for this sort.
    pub fn with_morsel_config(mut self, config: MorselConfig) -> Self {
        self.morsel_config = config;
        self
    }

    pub fn observing(mut self, observation: Arc<dyn crate::trace::OperatorObservation>) -> Self {
        use crate::trace::OperatorFlag;
        observation.set_flag(OperatorFlag::SortColumnar, true);
        observation.set_flag(OperatorFlag::SortColumnarSpill, false);
        self.observation = observation;
        self
    }

    pub fn preserving_pages(mut self) -> Self {
        self.semantic_page_rows = Some(0);
        self
    }

    /// Holds every row in one block and sorts it there, as XTDB sorts the rows of an ordered
    /// `ARRAY_AGG` in memory; a budget that cannot hold them fails the query.
    pub fn in_memory(mut self) -> Self {
        self.in_memory = true;
        self
    }

    async fn sort(&mut self, mut input: BoxBatchCursor) -> Result<Sorted> {
        let context = self.plan.work.as_ref();
        let mut block = Block::new(context.memory())?;
        let mut runs = Runs::new(context.memory())?;
        let mut key_types = KeyTypes::declared(&self.plan)?;
        let mut logical_runs = 0;
        let mut logical_run_rows = 0;
        let mut total_rows = 0usize;
        let limit = usize::try_from(self.plan.limit).unwrap_or(usize::MAX);
        let retained_rows = (limit != 0 && limit <= context.options().top_k_rows)
            .then(|| limit.saturating_mul(2).max(context.options().batch_rows));
        let mut top_k = if self.semantic_page_rows.is_none()
            && retained_rows.is_some()
            && orders_consistently(&key_types.values)
        {
            TopKHeap::try_new(limit, &key_types.values, &self.plan, &self.key_columns)?
        } else {
            None
        };

        while let Some(batch) = input.next_batch().await? {
            context.check_cancelled()?;
            if batch.len == 0 {
                continue;
            }
            let batch = if let Some(heap) = &mut top_k {
                match heap.push_batch(batch, &self.plan, self.morsel_config)? {
                    None => {
                        if heap.len() >= limit
                            && let Some(bound) = input.remaining()
                            && heap.cutoff_precedes(&self.plan, self.shape, &bound)?
                        {
                            key_types.validate()?;
                            let heap = top_k.take().expect("active TopK heap");
                            let offset = usize::try_from(std::mem::take(&mut self.offset)).unwrap_or(usize::MAX);
                            return Ok(Sorted::Memory(heap.finish(offset, &self.plan)?));
                        }
                        rtdb_effects::consume_budget().await;
                        continue;
                    }
                    Some(fallback_batch) => {
                        let heap = top_k.take().expect("active TopK heap");
                        if let Some(surviving) = heap.into_fallback_batch(&self.plan)? {
                            let row_bytes = sort_input_bytes(&surviving, &self.key_columns, context)?;
                            block.append(
                                surviving,
                                row_bytes,
                                &self.key_columns,
                                self.shape,
                                &mut key_types,
                                &self.plan,
                            )?;
                        }
                        fallback_batch
                    }
                }
            } else {
                batch
            };
            if self.semantic_page_rows.is_some() {
                total_rows = total_rows.checked_add(batch.len).ok_or_else(sort_size_error)?;
                logical_run_rows += batch.len;
                if logical_run_rows > BLOCK_ROWS {
                    logical_runs += 1;
                    logical_run_rows = 0;
                }
            }
            let row_bytes = sort_input_bytes(&batch, &self.key_columns, context)?;
            let rows = block.positions.len().saturating_add(batch.len);
            if !self.in_memory
                && !block.positions.is_empty()
                && (block.working_set().saturating_add(row_bytes).saturating_add(ordering_bytes(rows))
                    > context.options().memory_bytes
                    || (retained_rows.is_none() || !orders_consistently(&key_types.values))
                        && rows > BLOCK_ROWS)
            {
                key_types.validate()?;
                let full = std::mem::replace(&mut block, Block::new(context.memory())?);
                runs.push(
                    Self::spill(
                        &self.plan,
                        &self.projection,
                        full.order(&self.plan, &self.key_columns, self.shape)?,
                    )
                    .await?,
                )?;
            }
            block.append(
                batch,
                row_bytes,
                &self.key_columns,
                self.shape,
                &mut key_types,
                &self.plan,
            )?;
            let remaining = (runs.files.is_empty()
                && self.semantic_page_rows.is_none()
                && retained_rows.is_some()
                && block.positions.len() >= limit)
                .then(|| input.remaining())
                .flatten();
            if let Some(retained_rows) = retained_rows
                && (remaining.is_some() || block.positions.len() >= retained_rows)
                && orders_consistently(&key_types.values)
            {
                key_types.validate()?;
                let full = std::mem::replace(&mut block, Block::new(context.memory())?);
                let mut candidates = full.order(&self.plan, &self.key_columns, self.shape)?;
                if let Some(bound) = remaining
                    && candidates.prefix_precedes(&self.plan, &self.key_columns, self.shape, limit, &bound)?
                {
                    return Ok(Sorted::Memory(candidates));
                }
                while let Some(rows) = candidates.next(&self.plan, &self.projection, limit)? {
                    let row_bytes = sort_input_bytes(&rows, &self.key_columns, context)?;
                    block.append(
                        rows,
                        row_bytes,
                        &self.key_columns,
                        self.shape,
                        &mut key_types,
                        &self.plan,
                    )?;
                }
            }
            rtdb_effects::consume_budget().await;
        }
        drop(input);
        if let Some(heap) = top_k.take() {
            if heap.len() > 0 {
                key_types.validate()?;
            }
            let offset = usize::try_from(std::mem::take(&mut self.offset)).unwrap_or(usize::MAX);
            return Ok(Sorted::Memory(heap.finish(offset, &self.plan)?));
        }
        if let Some(page_rows) = &mut self.semantic_page_rows {
            logical_runs += usize::from(logical_run_rows != 0);
            *page_rows = if logical_runs > 1 { BLOCK_ROWS + 1 } else { total_rows };
        }
        if !block.positions.is_empty() || !runs.files.is_empty() {
            key_types.validate()?;
        }
        let spill_tail =
            !self.in_memory && !block.positions.is_empty() && block.working_set().saturating_add(ordering_bytes(block.positions.len())) > context.options().memory_bytes;
        let tail = block.order(&self.plan, &self.key_columns, self.shape)?;
        if runs.files.is_empty() && !spill_tail {
            return Ok(Sorted::Memory(tail));
        }
        if tail.order.len() != 0 {
            runs.push(Self::spill(&self.plan, &self.projection, tail).await?)?;
        }
        self.spilled = true;
        self.observation.set_flag(crate::trace::OperatorFlag::SortColumnarSpill, true);
        while runs.files.len() > 1 {
            let Runs { files, reservation: _inputs } = runs;
            let mut files = files.into_iter();
            let mut merged = Runs::new(context.memory())?;
            while files.len() > 0 {
                context.check_cancelled()?;
                let count = files.len().min(MERGE_FAN_IN);
                if count == 1 {
                    merged.push(files.next().expect("the last run remains"))?;
                } else {
                    let file = Self::merge(
                        &self.plan,
                        &self.projection,
                        &self.key_columns,
                        &files.as_slice()[..count],
                    )
                    .await?;
                    for _ in 0..count {
                        drop(files.next());
                    }
                    merged.push(file)?;
                }
                rtdb_effects::yield_now().await;
            }
            runs = merged;
        }
        let file = runs
            .files
            .pop()
            .ok_or_else(|| invalid(crate::errors::SORT_STATE, "Sort spill has no output run"))?;
        Ok(Sorted::Spill(file.reader().await?))
    }

    async fn spill(
        plan: &SortPlan,
        projection: &[usize],
        mut run: MemoryRun,
    ) -> Result<Box<dyn RunFile>> {
        let mut writer = plan.work.create_run().await?;
        while let Some(batch) = run.next(plan, projection, plan.work.options().batch_rows)? {
            writer.write_columns(batch, Arc::clone(&plan.schema)).await?;
            rtdb_effects::consume_budget().await;
        }
        writer.finish().await
    }

    async fn merge(
        plan: &SortPlan,
        projection: &[usize],
        key_columns: &[usize],
        files: &[Box<dyn RunFile>],
    ) -> Result<Box<dyn RunFile>> {
        let context = plan.work.as_ref();
        let mut writer = context.create_run().await?;
        let _scratch = context.memory().reserve(
            context
                .options()
                .batch_rows
                .saturating_mul(64)
                .saturating_add(8192),
        )?;
        let mut runs = Vec::with_capacity(files.len());
        for file in files { runs.push(Run::new(file.reader().await?)); }
        let mut remaining = plan.limit;
        while remaining != 0 {
            for run in &mut runs {
                run.fill(plan, key_columns).await?;
            }
            let size = context
                .options()
                .batch_rows
                .min(usize::try_from(remaining).unwrap_or(usize::MAX));
            let mut positions = Vec::with_capacity(size);
            let mut comparisons = [[None; MERGE_FAN_IN]; MERGE_FAN_IN];
            while positions.len() < size {
                context.check_cancelled()?;
                let mut winner: Option<usize> = None;
                for lane in 0..runs.len() {
                    let Some((run_row, run_key)) = runs[lane].head() else {
                        continue;
                    };
                    if let Some(first) = winner {
                        let (other_row, other_key) = runs[first]
                            .head()
                            .expect("winning lane holds a ready run state");
                        let rows = (run_row, other_row);
                        let cached = &mut comparisons[lane][first];
                        let comparison = match *cached {
                            Some((previous, comparison)) if previous == rows => comparison,
                            _ => {
                                let comparison = run_key.compare(other_key, plan)?;
                                *cached = Some((rows, comparison));
                                comparison
                            }
                        };
                        if !comparison.is_lt() {
                            continue;
                        }
                    }
                    winner = Some(lane);
                }
                let Some(lane) = winner else {
                    break;
                };
                let (row, reached_end) = runs[lane].advance(plan, key_columns)?;
                positions.push((lane, row));
                // Keep every source batch alive until this output page has been gathered.
                if reached_end {
                    break;
                }
            }
            if positions.is_empty() {
                break;
            }
            let batch = gather(positions.iter().copied(), projection, context.memory(), |lane| {
                runs[lane]
                    .batch()
                    .expect("a selected lane owns its batch")
            })?;
            for run in &mut runs {
                run.release_if_drained();
            }
            remaining -= batch.len as u64;
            writer.write_columns(batch, Arc::clone(&plan.schema)).await?;
            rtdb_effects::consume_budget().await;
        }
        writer.finish().await
    }
}

#[async_trait]
impl BatchCursor for BatchSort {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        if let Some(input) = self.input.take() {
            self.output = Some(self.sort(input).await?);
        }
        let context = self.plan.work.as_ref();
        while let Some(output) = &mut self.output {
            context.check_cancelled()?;
            let batch = match output {
                Sorted::Memory(run) => run.next(
                    &self.plan,
                    &self.projection,
                    self.semantic_page_rows.unwrap_or(context.options().batch_rows),
                )?,
                Sorted::Spill(reader) => match self.semantic_page_rows {
                    Some(rows) => read_semantic_page(
                        reader,
                        &mut self.spill_pending,
                        rows,
                        self.projection.len(),
                        context,
                    ).await?,
                    None => reader.read_columns(self.projection.len()).await?,
                },
            };
            let Some(batch) = batch else {
                self.output = None;
                break;
            };
            if self.offset >= batch.len as u64 {
                self.offset -= batch.len as u64;
                continue;
            }
            let start = std::mem::take(&mut self.offset) as usize;
            if start == 0 {
                return Ok(Some(batch));
            }
            let _mask = context.memory().reserve(batch.len.saturating_add(256))?;
            let mask: Vec<_> = (0..batch.len).map(|row| row >= start).collect();
            return batch.select(&mask, context.memory()).map(Some);
        }
        Ok(None)
    }
}

enum Sorted {
    Memory(MemoryRun),
    Spill(Box<dyn RunReader>),
}

/// The scratch ordering a block of `rows` takes beside the block itself, which counts against the
/// sort's share so that a block spills before ordering it could outgrow that share.
fn sort_input_bytes(batch: &ColumnBatch, keys: &[usize], work: &dyn SortWork) -> Result<usize> {
    let payload = batch.working_set_bytes(work.memory())?;
    (0..batch.len).try_fold(payload, |bytes, row| {
        work.check_cancelled_at(row)?;
        let key = key_bound(batch, keys, row, size_of::<OwnedOrderKey>())?;
        bytes.checked_add(key).ok_or_else(sort_size_error)
    })
}

fn ordering_bytes(rows: usize) -> usize {
    rows.saturating_mul(4 * size_of::<usize>() + size_of::<Option<Key>>())
}

struct Block {
    batches: Vec<Option<Source>>,
    positions: Vec<(usize, usize)>,
    row_bytes: usize,
    scratch: Arc<MemoryReservation>,
}

pub(super) struct Source {
    pub(super) batch: ColumnBatch,
    pub(super) remaining: usize,
}

impl Block {
    fn new(memory: &Arc<MemoryBudget>) -> Result<Self> {
        Ok(Self {
            batches: vec![],
            positions: vec![],
            row_bytes: 0,
            scratch: memory.reserve(256)?,
        })
    }

    fn working_set(&self) -> usize {
        self.row_bytes.saturating_add(self.scratch.bytes())
    }

    fn append(
        &mut self,
        batch: ColumnBatch,
        row_bytes: usize,
        columns: &[usize],
        shape: BatchShape,
        types: &mut KeyTypes,
        plan: &SortPlan,
    ) -> Result<()> {
        let base = batch
            .len
            .checked_mul(size_of::<(usize, usize)>() + size_of::<usize>())
            .and_then(|size| size.checked_add(256))
            .ok_or_else(sort_size_error)?;
        let scratch = Arc::get_mut(&mut self.scratch).expect("sort block owns its reservation");
        scratch.grow_to(scratch.bytes().checked_add(base).ok_or_else(sort_size_error)?)?;
        observe_scalar_keys(&batch, columns, shape, types, plan)?;
        self.positions.reserve_exact(batch.len);
        let source = self.batches.len();
        self.positions.extend((0..batch.len).map(|row| (source, row)));
        self.row_bytes = self.row_bytes.saturating_add(row_bytes);
        self.batches.push(Some(Source { remaining: batch.len, batch }));
        Ok(())
    }

    fn order(self, plan: &SortPlan, key_columns: &[usize], shape: BatchShape) -> Result<MemoryRun> {
        let context = plan.work.as_ref();
        let len = self.positions.len();
        let row_at = |index: usize| {
            let (source, row) = self.positions[index];
            (
                &self.batches[source].as_ref().expect("block holds every input page").batch,
                row,
            )
        };
        let limit = usize::try_from(plan.limit).unwrap_or(usize::MAX);
        let bytes = sort_scratch_bytes(len)?;
        let _temporary = context.memory().reserve(bytes)?;
        let mut keys = BlockKeys::new(len, context.memory())?;
        let mut comparisons = 0usize;
        let compare = |left_index, right_index| {
            context.check_cancelled_at(comparisons)?;
            comparisons += 1;
            keys.compare(left_index, right_index, plan, &|index| {
                let (batch, row) = row_at(index);
                comparison_key(batch, row, plan, key_columns, shape)
            })
        };
        let mut order: Vec<_> = (0..len).collect();
        stable_sort(&mut order, compare)?;
        order.truncate(limit);

        let Self { mut batches, positions, mut scratch, .. } = self;
        if order.len() < len {
            for source in batches.iter_mut().flatten() {
                source.remaining = 0;
            }
            for &index in &order {
                let (source, _) = positions[index];
                batches[source].as_mut().expect("selected page still exists").remaining += 1;
            }
            for source in &mut batches {
                if source.as_ref().is_some_and(|source| source.remaining == 0) {
                    *source = None;
                }
            }
        }
        let bytes = positions
            .capacity()
            .saturating_mul(size_of::<(usize, usize)>())
            .saturating_add(order.capacity().saturating_mul(size_of::<usize>()))
            .saturating_add(batches.capacity().saturating_mul(size_of::<Option<Source>>()))
            .saturating_add(256);
        let scratch_size = Arc::get_mut(&mut scratch).expect("sort block owns its reservation");
        if bytes > scratch_size.bytes() {
            scratch_size.grow_to(bytes)?;
        } else {
            scratch_size.shrink_to(bytes)?;
        }
        Ok(MemoryRun {
            batches,
            positions,
            order: order.into_iter(),
            _scratch: scratch,
        })
    }
}

fn observe_scalar_keys(
    batch: &ColumnBatch,
    columns: &[usize],
    shape: BatchShape,
    types: &mut KeyTypes,
    plan: &SortPlan,
) -> Result<()> {
    let context = plan.work.as_ref();
    if columns.len() == types.values.len()
        && columns
            .iter()
            .zip(&types.values)
            .all(|(&column, known)| covered_arrow_key(&batch.columns[column], batch.len, known, context.memory()))
    {
        return context.check_cancelled();
    }
    for row in 0..batch.len {
        context.check_cancelled_at(row)?;
        let _scratch = context
            .memory()
            .reserve(key_bound(batch, columns, row, size_of::<KeyObservation>())?)?;
        let values = columns
            .iter()
            .map(|&column| observe_key(&batch.columns[column], row, shape))
            .collect::<Result<Vec<_>>>()?;
        types.observe(&values, plan)?;
    }
    Ok(())
}

fn observe_key(column: &Column, row: usize, shape: BatchShape) -> Result<KeyObservation> {
    if let Some(Some((array, field, logical, offset))) = column.arrow_cell(row)
        && matches!(field.data_type(), arrow_schema::DataType::Utf8 | arrow_schema::DataType::Binary)
        && let Some(reader) = ScalarColumn::bind(array, field, logical)
    {
        match reader.read(offset) {
            ScalarKey::Text(value) => return Ok(KeyObservation::Utf8(value.len())),
            ScalarKey::Bytes(value) => return Ok(KeyObservation::Binary(value.len())),
            ScalarKey::Null => return Ok(KeyObservation::Decoded(Value::Null)),
            _ => (),
        }
    }
    column.execution_value(row, shape.admits_dates()).map(KeyObservation::Decoded)
}

fn covered_arrow_key(
    column: &Column,
    rows: usize,
    known: &LogicalType,
    memory: &Arc<MemoryBudget>,
) -> bool {
    let covered = |array: &dyn arrow_array::Array, field: &arrow_schema::Field, logical: Option<&LogicalType>| {
        covered_arrow_layout(array, field, logical, known, memory)
    };
    match column {
        Column::Arrow { array, field, logical } => {
            array.len() == rows && covered(array.as_ref(), field, logical.as_ref())
        }
        Column::Selected(selected) => {
            if !selected
                .source_layouts()
                .all(|(array, field, logical)| covered(array, field, logical))
            {
                return false;
            }
            let mut cells = selected.arrow_cells();
            (0..rows).all(|_| {
                cells
                    .next()
                    .is_some_and(|cell| cell.is_none_or(|(array, _, _, row)| row < array.len()))
            }) && cells.next().is_none()
        }
    }
}

fn covered_arrow_layout(
    array: &dyn arrow_array::Array,
    field: &arrow_schema::Field,
    logical: Option<&LogicalType>,
    known: &LogicalType,
    memory: &Arc<MemoryBudget>,
) -> bool {
    if array.data_type() != field.data_type() || field.data_type().is_nested() {
        return false;
    }
    let Ok(_metadata) = memory.reserve(field.size().saturating_mul(4)) else {
        return false;
    };
    let Ok(physical) = rtdb_columnar::from_field(field) else {
        return false;
    };
    if logical.is_some_and(|logical| *logical != physical) {
        return false;
    }
    let execution = rtdb_columnar::execution_type(&physical);
    let observed = match &execution {
        LogicalType::Maybe(inner) => inner,
        other => other,
    };
    match observed {
        LogicalType::Null => true,
        // URI decoding validates the reached spelling before the sort checks its comparator.
        LogicalType::Scalar(scalar) if *scalar != ScalarType::Uri => types_cover_scalar(known, scalar),
        _ => false,
    }
}

fn types_cover_scalar(known: &LogicalType, scalar: &ScalarType) -> bool {
    match known {
        LogicalType::Scalar(known) => known == scalar,
        LogicalType::Maybe(inner) | LogicalType::RunEndEncoded { value: inner, .. } => {
            types_cover_scalar(inner, scalar)
        }
        LogicalType::Union(legs) => legs.iter().any(|leg| types_cover_scalar(leg, scalar)),
        _ => false,
    }
}

fn is_bound_comparable_type(ty: &LogicalType) -> bool {
    ty.legs().iter().all(|leg| {
        matches!(
            leg,
            LogicalType::Null
                | LogicalType::Scalar(
                    ScalarType::Bool
                        | ScalarType::I8
                        | ScalarType::I16
                        | ScalarType::I32
                        | ScalarType::I64
                        | ScalarType::U8
                        | ScalarType::U16
                        | ScalarType::U32
                        | ScalarType::U64
                        | ScalarType::F16
                        | ScalarType::F32
                        | ScalarType::F64
                        | ScalarType::Decimal { .. }
                        | ScalarType::Utf8
                        | ScalarType::Binary
                        | ScalarType::FixedSizeBinary(_)
                        | ScalarType::Uuid
                        | ScalarType::DateDay
                        | ScalarType::DateMilli
                )
        )
    })
}

pub(super) struct MemoryRun {
    pub(super) batches: Vec<Option<Source>>,
    pub(super) positions: Vec<(usize, usize)>,
    pub(super) order: std::vec::IntoIter<usize>,
    pub(super) _scratch: Arc<MemoryReservation>,
}

/// The bound as the sort compares it, or `None` for a day the session's zone cannot place.
/// An index states a day without a zone, while the sort places a day at its start in the session's zone.
/// Two days can start at one instant there, so a moved bound covers every row at its key and names no `_iid`.
fn in_session(bound: &OrderBound, zone: ZoneId) -> Option<Cow<'_, OrderBound>> {
    let OrderKey::Day(day) = bound.key() else { return Some(Cow::Borrowed(bound)) };
    Some(match OrderKey::from_day(*day, zone).ok()? {
        OrderKey::Day(_) => Cow::Borrowed(bound),
        moved => Cow::Owned(OrderBound::new(moved, None, bound.direction())),
    })
}

pub(super) fn cutoff_precedes<'a>(
    plan: &SortPlan,
    columns: &[usize],
    shape: BatchShape,
    limit: usize,
    ordered: usize,
    bound: &OrderBound,
    at: impl FnOnce(usize) -> (&'a ColumnBatch, usize),
) -> Result<bool> {
    let [key, tail @ ..] = plan.order.as_slice() else {
        return Ok(false);
    };
    let direction = Direction::new(key.descending, key.nulls_first);
    let key_type = &plan.schema.fields()[columns[0]].data_type;
    if !bound_cutoff::consults(
        direction == bound.direction(),
        is_bound_comparable_type(key_type),
        limit,
        ordered,
    ) {
        return Ok(false);
    }
    let (batch, row) = at(limit - 1);
    if matches!(bound.key(), OrderKey::Float(value) if !value.get().is_finite()) {
        return Ok(false);
    }
    let _scratch = plan
        .work
        .memory()
        .reserve(key_bound(batch, columns, row, size_of::<Value>())?)?;
    let value = batch.columns[columns[0]].execution_value(row, shape.admits_dates())?;
    let zone = ZoneId::parse(plan.work.timezone())?;
    let key = OrderKey::from_value(&value, zone)?;
    let Some(bound) = in_session(bound, zone) else { return Ok(false) };
    if matches!(&key, OrderKey::Float(value) if !value.get().is_finite()) {
        return Ok(false);
    }
    let order = bound_cutoff::Comparison::from(direction.compare_key(&key, bound.key()));
    let row_iid = match (order, tail) {
        (bound_cutoff::Comparison::Less | bound_cutoff::Comparison::Greater, _) => None,
        (_, []) => None,
        (_, [tie]) => {
            let iid_column = columns[1];
            let field = &plan.schema.fields()[iid_column];
            let is_iid = field.name == rtdb_format::system_column::SystemColumn::Iid.name()
                && field.data_type == LogicalType::Scalar(ScalarType::FixedSizeBinary(16));
            if !bound_cutoff::iid_tie(direction.descending, tie.descending, is_iid) {
                return Ok(false);
            }
            let Value::FixedSizeBinary(iid) = batch.columns[iid_column].execution_value(row, shape.admits_dates())? else {
                return Ok(false);
            };
            Some(u128::from_be_bytes(*Iid::from_slice(&iid)?.as_bytes()))
        }
        _ => return Ok(false),
    };
    let bound_iid = bound.iid().map(|iid| u128::from_be_bytes(*iid.as_bytes()));
    Ok(bound_cutoff::precedes(direction.descending, order, row_iid, bound_iid))
}

impl MemoryRun {
    fn prefix_precedes(
        &self,
        plan: &SortPlan,
        columns: &[usize],
        shape: BatchShape,
        limit: usize,
        bound: &OrderBound,
    ) -> Result<bool> {
        cutoff_precedes(plan, columns, shape, limit, self.order.len(), bound, |index| {
            let (source, row) = self.positions[self.order.as_slice()[index]];
            (&self.batches[source].as_ref().expect("selected page still exists").batch, row)
        })
    }

    fn next(
        &mut self,
        plan: &SortPlan,
        columns: &[usize],
        maximum: usize,
    ) -> Result<Option<ColumnBatch>> {
        if self.order.len() == 0 {
            return Ok(None);
        }
        let context = plan.work.as_ref();
        let count = self.order.len().min(maximum);
        let _scratch = context.memory().reserve(256 + count.saturating_mul(std::mem::size_of::<(usize, usize)>()))?;
        let positions = self.order.as_slice()[..count]
            .iter()
            .map(|&index| self.positions[index]);
        let batch = gather(positions, columns, context.memory(), |source| {
            &self.batches[source].as_ref().expect("selected page still exists").batch
        })?;
        for index in self.order.by_ref().take(count) {
            let (source, _) = self.positions[index];
            let slot = &mut self.batches[source];
            let page = slot.as_mut().expect("selected page still exists");
            page.remaining -= 1;
            if page.remaining == 0 {
                *slot = None;
            }
        }
        Ok(Some(batch))
    }
}

fn gather<'a>(
    positions: impl ExactSizeIterator<Item = (usize, usize)> + Clone,
    columns: &[usize],
    memory: &Arc<MemoryBudget>,
    batch: impl Fn(usize) -> &'a ColumnBatch,
) -> Result<ColumnBatch> {
    if let Some((source, start)) = positions.clone().next()
        && let Some(end) = start.checked_add(positions.len())
        && positions.clone().zip(start..end).all(|(position, row)| position == (source, row))
        && let Some(page) = rtdb_columnar::gather::retain_scalar_span(
            batch(source),
            start..end,
            columns,
            memory,
        )?
    {
        return Ok(page);
    }
    let mut slots = std::collections::BTreeMap::new();
    let mut sources = Vec::new();
    let rows = positions
        .map(|(source, row)| {
            let slot = *slots.entry(source).or_insert_with(|| {
                let slot = sources.len();
                sources.push(batch(source));
                slot
            });
            (slot, row)
        })
        .collect::<Vec<_>>();
    gather_rows(&sources, &rows, columns, GatherCustody::Compact, memory)
}

fn key_bound(batch: &ColumnBatch, columns: &[usize], row: usize, slot: usize) -> Result<usize> {
    let base = columns
        .len()
        .checked_mul(slot)
        .and_then(|bytes| bytes.checked_add(256))
        .ok_or_else(sort_size_error)?;
    columns.iter().try_fold(base, |bytes, &column| {
        bytes
            .checked_add(batch.columns[column].bound(row)?)
            .ok_or_else(sort_size_error)
    })
}

struct Runs {
    files: Vec<Box<dyn RunFile>>,
    reservation: Arc<MemoryReservation>,
}
impl Runs {
    fn new(memory: &Arc<MemoryBudget>) -> Result<Self> {
        Ok(Self {
            files: vec![],
            reservation: memory.reserve(256)?,
        })
    }
    fn push(&mut self, file: Box<dyn RunFile>) -> Result<()> {
        if self.files.len() == self.files.capacity() {
            let capacity = self
                .files
                .len()
                .checked_mul(2)
                .ok_or_else(sort_size_error)?
                .max(8);
            let bytes = capacity
                .checked_mul(256)
                .and_then(|bytes| bytes.checked_add(256))
                .ok_or_else(sort_size_error)?;
            Arc::get_mut(&mut self.reservation)
                .expect("run list owns its reservation")
                .grow_to(bytes)?;
            self.files.reserve_exact(capacity - self.files.len());
        }
        self.files.push(file);
        Ok(())
    }
}

/// Exact structural sort key backed by `rtdb_value::order::OwnedOrderKey` (Pass I §3.4, I06-17).
struct Key {
    cells: Vec<OwnedOrderKey>,
    _reservation: Arc<MemoryReservation>,
}

impl Key {
    fn compare(&self, other: &Self, plan: &SortPlan) -> Result<Ordering> {
        for (index, order) in plan.order.iter().enumerate() {
            let dir = Direction::new(order.descending, order.nulls_first);
            let comparison = dir.compare_scalar(&self.cells[index], &other.cells[index])?;
            if !comparison.is_eq() {
                return Ok(comparison);
            }
        }
        Ok(Ordering::Equal)
    }
}

struct BlockKeys {
    keys: Vec<Option<Key>>,
    _reservation: Arc<MemoryReservation>,
}

impl BlockKeys {
    fn new(rows: usize, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let bytes = rows.checked_mul(size_of::<Option<Key>>()).ok_or_else(sort_size_error)?;
        let reservation = memory.reserve(bytes)?;
        let keys = std::iter::repeat_with(|| None).take(rows).collect();
        Ok(Self { keys, _reservation: reservation })
    }

    fn load(&mut self, index: usize, read: &impl Fn(usize) -> Result<Key>) -> Result<()> {
        if self.keys[index].is_none() {
            self.keys[index] = Some(read(index)?);
        }
        Ok(())
    }

    fn compare(
        &mut self,
        left: usize,
        right: usize,
        plan: &SortPlan,
        read: &impl Fn(usize) -> Result<Key>,
    ) -> Result<Ordering> {
        self.load(left, read)?;
        self.load(right, read)?;
        self.keys[left]
            .as_ref()
            .expect("loaded sort key")
            .compare(self.keys[right].as_ref().expect("loaded sort key"), plan)
    }
}

/// Sealed state of one spill run during k-way merge (Pass I §3.6, I06-41).
/// Eliminates loose optional fields and any "page still exists without key" state.
enum RunState {
    Empty,
    Ready {
        batch: ColumnBatch,
        row: usize,
        key: Key,
    },
    /// Batch has reached `batch.len`, retained until the current output gather completes.
    Drained {
        batch: ColumnBatch,
    },
    Exhausted,
}

struct Run {
    reader: Box<dyn RunReader>,
    state: RunState,
}

impl Run {
    fn new(reader: Box<dyn RunReader>) -> Self {
        Self { reader, state: RunState::Empty }
    }

    async fn fill(&mut self, plan: &SortPlan, columns: &[usize]) -> Result<()> {
        if !matches!(self.state, RunState::Empty) {
            return Ok(());
        }
        loop {
            self.state = match self.reader.read_columns(plan.schema.len()).await? {
                Some(batch) if batch.len > 0 => {
                    let key = comparison_key(&batch, 0, plan, columns, BatchShape::Native)?;
                    RunState::Ready { batch, row: 0, key }
                }
                Some(_) => continue,
                None => RunState::Exhausted,
            };
            return Ok(());
        }
    }

    fn head(&self) -> Option<(usize, &Key)> {
        match &self.state {
            RunState::Ready { row, key, .. } => Some((*row, key)),
            RunState::Empty | RunState::Drained { .. } | RunState::Exhausted => None,
        }
    }

    fn batch(&self) -> Option<&ColumnBatch> {
        match &self.state {
            RunState::Ready { batch, .. } | RunState::Drained { batch } => Some(batch),
            RunState::Empty | RunState::Exhausted => None,
        }
    }

    /// Consumes the current head row and returns `(row_index, reached_end_of_batch)`.
    fn advance(&mut self, plan: &SortPlan, columns: &[usize]) -> Result<(usize, bool)> {
        let state = std::mem::replace(&mut self.state, RunState::Empty);
        let RunState::Ready { batch, row, .. } = state else {
            return Err(invalid(crate::errors::SORT_STATE, "Attempted to advance a non-ready spill run"));
        };
        let next_row = row + 1;
        if next_row == batch.len {
            self.state = RunState::Drained { batch };
            Ok((row, true))
        } else {
            let key = comparison_key(&batch, next_row, plan, columns, BatchShape::Native)?;
            self.state = RunState::Ready { batch, row: next_row, key };
            Ok((row, false))
        }
    }

    fn release_if_drained(&mut self) {
        if matches!(self.state, RunState::Drained { .. }) {
            self.state = RunState::Empty;
        }
    }
}

fn comparison_key(
    batch: &ColumnBatch,
    row: usize,
    plan: &SortPlan,
    columns: &[usize],
    shape: BatchShape,
) -> Result<Key> {
    let reservation = plan
        .work
        .memory()
        .reserve(key_bound(batch, columns, row, size_of::<OwnedOrderKey>())?)?;
    let zone = ZoneId::parse(plan.work.timezone())?;
    let cells = columns
        .iter()
        .map(|&column| {
            let value = batch.columns[column].execution_value(row, shape.admits_dates())?;
            Ok(OrderKey::from_value(&value, zone)?.into_owned())
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Key { cells, _reservation: reservation })
}

async fn read_semantic_page(
    reader: &mut Box<dyn RunReader>,
    pending: &mut Option<(Arc<ColumnBatch>, usize)>,
    limit: usize,
    width: usize,
    context: &dyn SortWork,
) -> Result<Option<ColumnBatch>> {
    let mut sources = Vec::new();
    let mut spans = Vec::new();
    let mut rows = 0;
    let mut reservation = context.memory().reserve(256)?;
    while rows < limit {
        context.check_cancelled()?;
        let (batch, offset) = match pending.take() {
            Some(next) => next,
            None => {
                let Some(batch) = reader.read_columns(width).await? else {
                    break;
                };
                if rows == 0 && batch.len == limit {
                    return Ok(Some(batch));
                }
                (Arc::new(batch), 0)
            }
        };
        let count = (batch.len - offset).min(limit - rows);
        if offset + count < batch.len {
            *pending = Some((Arc::clone(&batch), offset + count));
        }
        let bytes = (sources.len() + 1)
            .checked_mul(256)
            .and_then(|bytes| bytes.checked_add(256))
            .ok_or_else(sort_size_error)?;
        Arc::get_mut(&mut reservation)
            .expect("The sort owns its spill page inventory")
            .grow_to(bytes)?;
        sources.push(batch);
        spans.push(offset..offset + count);
        rows += count;
    }
    rtdb_columnar::gather::gather_batch_spans(sources, &spans, rows, context.memory())
}

#[test]
fn sorted_span_shares_one_source_charge_and_preserves_projection_layout() {
    use arrow_array::Int64Array;
    use arrow_schema::{DataType, Field};
    use rtdb_columnar::Column;
    use rtdb_value::logical::{LogicalType, ScalarType};

    let memory = MemoryBudget::new(1 << 20);
    let logical = LogicalType::Scalar(ScalarType::I64).maybe();
    let key = Int64Array::from_iter_values(0..1024);
    let value = Int64Array::from_iter_values(2000..3024);
    let first = value.values()[256..].as_ptr();
    let second = key.values()[256..].as_ptr();
    let field = |name: &str| {
        Arc::new(
            Field::new(name, DataType::Int64, true)
                .with_metadata(std::collections::HashMap::from([("origin".into(), name.to_owned())])),
        )
    };
    let columns = [key, value]
        .into_iter()
        .zip(["key", "value"])
        .map(|(array, name)| Column::Arrow {
            array: Arc::new(array),
            field: field(name),
            logical: Some(logical.clone()),
        })
        .collect();
    let source = ColumnBatch::settled(columns, 1024, memory.reserve(1 << 16).unwrap()).unwrap();
    let original = memory.used_bytes();
    let page = gather((256..768).map(|row| (0, row)), &[1, 0, 1], &memory, |_| &source).unwrap();
    assert_eq!(page.len, 512);
    assert!(memory.used_bytes() < 2 * original);
    drop(source);
    assert!(memory.used_bytes() > original);
    assert_eq!(page.working_set_bytes(&memory).unwrap(), memory.used_bytes());
    for (column, (name, pointer)) in
        page.columns.iter().zip([("value", first), ("key", second), ("value", first)])
    {
        let Column::Arrow { array, field: actual, logical: ty } = column else {
            panic!("Expected a projected Arrow view")
        };
        assert_eq!(actual, &field(name));
        assert_eq!(ty.as_ref(), Some(&logical));
        let values = array.as_any().downcast_ref::<Int64Array>().unwrap().values();
        assert_eq!(values.as_ptr(), pointer);
    }
    drop(page);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn sparse_sorted_span_releases_large_variable_width_backing() {
    use arrow_array::StringArray;
    use arrow_schema::{DataType, Field};
    use rtdb_columnar::Column;
    use rtdb_value::logical::{LogicalType, ScalarType};

    let memory = MemoryBudget::new(1 << 22);
    let unused = "x".repeat(1 << 18);
    let array = StringArray::from(vec![unused.as_str(), "kept"]);
    let logical = LogicalType::Scalar(ScalarType::Utf8);
    let column = Column::Arrow {
        array: Arc::new(array),
        field: Arc::new(Field::new("payload", DataType::Utf8, false)),
        logical: Some(logical),
    };
    let source = ColumnBatch::settled(vec![column], 2, memory.reserve(1 << 19).unwrap()).unwrap();
    let page = gather(std::iter::once((0, 1)), &[0], &memory, |_| &source).unwrap();
    drop(source);
    assert!(memory.used_bytes() < 8192);
    assert_eq!(page.columns[0].value(0).unwrap(), Value::Utf8("kept".into()));
    drop(page);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn limited_block_drops_unselected_payload_and_releases_each_consumed_source() {
    use rtdb_plan::{ColumnId, Field};
    use rtdb_columnar::Column;
    use rtdb_value::logical::{LogicalType, ScalarType};

    let memory = &MemoryBudget::new(1 << 24);
    let work = Arc::new(TestWork(Arc::clone(memory), "UTC"));
    let key = Field {
        id: ColumnId(0),
        name: "key".into(),
        qualifier: None,
        qualified_only: false,
        unnamed: false,
        data_type: LogicalType::Scalar(ScalarType::I64),
    };
    let payload = Field {
        id: ColumnId(1),
        name: "payload".into(),
        data_type: LogicalType::Scalar(ScalarType::Utf8),
        ..key.clone()
    };
    let plan = SortPlan {
        schema: Arc::new(Schema::new(vec![key.clone(), payload]).unwrap()),
        limit: 2,
        order: vec![SortExpr { expr: key.expression(), descending: false, nulls_first: false }],
        work,
    };
    let mut key_types = KeyTypes::declared(&plan).unwrap();
    let mut block = Block::new(memory).unwrap();
    for key in [0, 2, 1] {
        let batch = ColumnBatch::from_rows(
            &[vec![Value::I64(key), Value::Utf8("p".repeat(1 << 18))]],
            memory,
        )
        .unwrap();
        let bytes = batch.working_set_bytes(memory).unwrap();
        block.append(batch, bytes, &[0], BatchShape::Native, &mut key_types, &plan).unwrap();
    }
    let before_prune = memory.used_bytes();
    let mut run = block.order(&plan, &[0], BatchShape::Native).unwrap();
    assert!(before_prune - memory.used_bytes() >= 1 << 18);
    let before_gather = memory.used_bytes();
    let first = run.next(&plan, &[0, 1], 1).unwrap().unwrap();
    assert_eq!(first.columns[0].value(0).unwrap(), Value::I64(0));
    drop(first);
    assert!(before_gather - memory.used_bytes() >= 1 << 18);
    let last = run.next(&plan, &[0, 1], 1).unwrap().unwrap();
    assert_eq!(last.columns[0].value(0).unwrap(), Value::I64(1));
}

#[test]
fn arrow_wave4_sort_reads_each_cached_key_once() {
    use std::cell::Cell;

    let memory = MemoryBudget::new(1 << 20);
    let mut keys = BlockKeys::new(2, &memory).unwrap();
    let reads = Cell::new(0);
    let read = |index| {
        reads.set(reads.get() + 1);
        Ok(Key {
            cells: vec![OwnedOrderKey::Int(index as i128)],
            _reservation: memory.reserve(64)?,
        })
    };
    for index in [1, 0, 0, 1, 0] {
        keys.load(index, &read).unwrap();
    }
    assert_eq!(reads.get(), 2);
    drop(keys);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn sort_keys_compare_high_precision_decimals_exactly_without_f64_rounding() {
    use rtdb_plan::{ColumnId, Field};
    use rtdb_value::decimal_text::DecimalValue;

    let memory = &MemoryBudget::new(1 << 24);
    let work = Arc::new(TestWork(Arc::clone(memory), "UTC"));
    let dec_ty = LogicalType::Scalar(ScalarType::Decimal { precision: 38, scale: 0, bit_width: 128 });
    let key = Field {
        id: ColumnId(0),
        name: "k".into(),
        qualifier: None,
        qualified_only: false,
        unnamed: false,
        data_type: dec_ty,
    };
    let plan = SortPlan {
        schema: Arc::new(Schema::new(vec![key.clone()]).unwrap()),
        limit: 10,
        order: vec![SortExpr { expr: key.expression(), descending: false, nulls_first: false }],
        work,
    };
    let dec = |v: i128| {
        Value::Decimal(DecimalValue {
            unscaled: v.to_be_bytes().into(),
            precision: 38,
            scale: 0,
            bit_width: 128,
        })
    };
    // 2^53 + 1 vs 2^53 + 2 collide under f64 narrowing, but OrderKey compares them exactly.
    let base: i128 = (1i128 << 53) + 1;
    let (col, lease) = rtdb_columnar::pack_evaluated_column(&[dec(base + 1), dec(base)], memory).unwrap();
    let batch = ColumnBatch::settled(vec![col], 2, lease).unwrap();
    let k0 = comparison_key(&batch, 0, &plan, &[0], BatchShape::Native).unwrap();
    let k1 = comparison_key(&batch, 1, &plan, &[0], BatchShape::Native).unwrap();
    assert_eq!(k1.compare(&k0, &plan).unwrap(), Ordering::Less);
}

#[cfg(test)]
struct TestWork(Arc<MemoryBudget>, &'static str);

#[cfg(test)]
impl rtdb_columnar::BatchWork for TestWork {
    fn memory(&self) -> &Arc<MemoryBudget> { &self.0 }
    fn check_cancelled(&self) -> Result<()> { Ok(()) }
}

#[cfg(test)]
impl crate::keys::KeyWork for TestWork {
    fn timezone(&self) -> &str { self.1 }
    fn compare_key_values(
        &self,
        left: &rtdb_value::value::Value,
        right: &rtdb_value::value::Value,
        scope: &rtdb_budget::allocation::AllocationScope,
    ) -> Result<Option<bool>> {
        rtdb_lang::sql_eq_in_timezone(left, right, self.timezone(), scope)
    }
}

#[cfg(test)]
#[async_trait]
impl SortWork for TestWork {
    fn options(&self) -> super::SortOptions {
        super::SortOptions { batch_rows: 100, memory_bytes: 1 << 20, top_k_rows: 100 }
    }

    fn declared_key_types(&self, schema: &Schema, order: &[SortExpr]) -> Result<Vec<LogicalType>> {
        order
            .iter()
            .map(|order| {
                let Expr::Column { id, .. } = &order.expr else {
                    return Err(invalid(crate::errors::SORT_STATE, "Expected sort key columns"));
                };
                Ok(schema
                    .get(*id)
                    .ok_or_else(|| invalid(crate::errors::SORT_STATE, "Sort key is absent"))?
                    .data_type
                    .clone())
            })
            .collect()
    }

    async fn create_run(&self) -> Result<Box<dyn super::RunWriter>> {
        panic!("this kernel fixture sorts a block without spill")
    }
}

#[cfg(test)]
mod bound_tests {
    use std::{collections::VecDeque, sync::atomic::{AtomicUsize, Ordering}};

    use super::*;

    struct Pages {
        pages: VecDeque<(ColumnBatch, Option<OrderBound>)>,
        remaining: Option<OrderBound>,
        polls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl BatchCursor for Pages {
        async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
            self.polls.fetch_add(1, Ordering::Relaxed);
            let Some((page, remaining)) = self.pages.pop_front() else { return Ok(None); };
            self.remaining = remaining;
            Ok(Some(page))
        }

        fn remaining(&self) -> Option<OrderBound> { self.remaining.clone() }
    }

    fn page(values: &[i64], memory: &Arc<MemoryBudget>) -> ColumnBatch {
        let rows: Vec<Vec<Value>> = values.iter().copied().map(|v| vec![Value::I64(v)]).collect();
        ColumnBatch::from_rows(&rows, memory).unwrap()
    }

    #[tokio::test]
    async fn limited_sort_stops_only_when_its_prefix_strictly_precedes_the_bound() {
        let memory = MemoryBudget::new(1 << 20);
        let key = rtdb_plan::Field {
            id: rtdb_plan::ColumnId(0), name: "key".into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64),
        };
        let schema = Schema::new(vec![key.clone()]).unwrap();
        let order = vec![SortExpr { expr: key.expression(), descending: false, nulls_first: false }];
        let bound = |key| Some(OrderBound::new(OrderKey::Int(key), None, Direction::ASC_NULLS_LAST));
        for (remaining, expected_polls) in [(None, 3), (bound(3), 3), (bound(4), 1)] {
            let polls = Arc::new(AtomicUsize::new(0));
            let pages = Pages {
                pages: VecDeque::from([(page(&[3, 1, 2], &memory), remaining), (page(&[4, 5], &memory), None)]),
                remaining: None,
                polls: Arc::clone(&polls),
            };
            let mut sort = BatchSort::new(BatchInput::native(Box::new(pages)), schema.clone(), order.clone(), Arc::new(TestWork(Arc::clone(&memory), "UTC")), 1, 3).unwrap();
            let result = sort.next_batch().await.unwrap().unwrap();
            assert_eq!(result.len, 2);
            assert_eq!(result.columns[0].value(0).unwrap(), Value::I64(2));
            assert_eq!(result.columns[0].value(1).unwrap(), Value::I64(3));
            assert!(sort.next_batch().await.unwrap().is_none());
            assert_eq!(polls.load(Ordering::Relaxed), expected_polls);
        }
    }

    #[tokio::test]
    async fn a_day_bound_ties_with_rows_of_its_day_in_any_session_zone() {
        const DAY: i32 = 20_454;
        let memory = MemoryBudget::new(1 << 20);
        let fields = [ScalarType::DateDay, ScalarType::I64].into_iter().zip(["day", "id"]).enumerate()
            .map(|(i, (data_type, name))| rtdb_plan::Field {
                id: rtdb_plan::ColumnId(i as u32), name: name.into(), qualifier: None, qualified_only: false, unnamed: false,
                data_type: LogicalType::Scalar(data_type),
            }).collect::<Vec<_>>();
        let schema = Schema::new(fields.clone()).unwrap();
        let rows = |ids: &[i64]| ColumnBatch::from_rows(&ids.iter().map(|id|
            vec![Value::DateDay(DAY), Value::I64(*id)]).collect::<Vec<_>>(), &memory).unwrap();
        for zone in ["UTC", "Asia/Tokyo", "America/New_York"] {
            for descending in [false, true] {
                let order = fields.iter().enumerate().map(|(i, field)| SortExpr {
                    expr: field.expression(), descending: i == 0 && descending, nulls_first: false,
                }).collect::<Vec<_>>();
                for (day, expected, reads) in [
                    (DAY, [1, 2], 3), (if descending { DAY - 1 } else { DAY + 1 }, [2, 3], 1),
                ] {
                    let polls = Arc::new(AtomicUsize::new(0));
                    let bound = OrderBound::new(OrderKey::Day(day.into()), Some(Iid([9; 16])), Direction::new(descending, false));
                    let pages = Pages {
                        pages: VecDeque::from([(rows(&[2, 3]), Some(bound)), (rows(&[1]), None)]),
                        remaining: None, polls: Arc::clone(&polls),
                    };
                    let mut sort = BatchSort::new(BatchInput::native(Box::new(pages)), schema.clone(), order.clone(),
                        Arc::new(TestWork(Arc::clone(&memory), zone)), 0, 2).unwrap();
                    let result = sort.next_batch().await.unwrap().unwrap();
                    assert_eq!([0, 1].map(|row| result.columns[1].value(row).unwrap()), expected.map(Value::I64), "{zone}");
                    assert_eq!(polls.load(Ordering::Relaxed), reads, "{zone}");
                }
            }
        }
    }

    #[tokio::test]
    async fn infinite_frontier_requires_exhaustion() {
        let memory = MemoryBudget::new(1 << 20);
        let key = rtdb_plan::Field {
            id: rtdb_plan::ColumnId(0), name: "score".into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::F64),
        };
        let order = vec![SortExpr { expr: key.expression(), descending: false, nulls_first: false }];
        let polls = Arc::new(AtomicUsize::new(0));
        let page = |score| ColumnBatch::from_rows(&[vec![Value::F64(score)]], &memory).unwrap();
        let bound = OrderBound::new(OrderKey::Float(rtdb_value::order::TotalF64::new(f64::INFINITY)),
            None, Direction::ASC_NULLS_LAST);
        let pages = Pages {
            pages: VecDeque::from([(page(2.0), Some(bound)), (page(f64::INFINITY), None)]),
            remaining: None, polls: Arc::clone(&polls),
        };
        let mut sort = BatchSort::new(BatchInput::native(Box::new(pages)), Schema::new(vec![key]).unwrap(),
            order, Arc::new(TestWork(Arc::clone(&memory), "UTC")), 0, 1).unwrap();
        let result = sort.next_batch().await.unwrap().unwrap();
        assert_eq!(result.columns[0].value(0).unwrap(), Value::F64(2.0));
        assert_eq!(polls.load(Ordering::Relaxed), 3);
    }

    #[tokio::test]
    async fn full_worker_prefix_cannot_replace_an_unavailable_tail() {
        struct Interrupted(Option<ColumnBatch>);

        #[async_trait]
        impl BatchCursor for Interrupted {
            async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
                self.0.take().map(Some).ok_or_else(crate::expression_execution::cancelled)
            }
        }

        let memory = MemoryBudget::new(1 << 20);
        let key = rtdb_plan::Field {
            id: rtdb_plan::ColumnId(0), name: "score".into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64),
        };
        let order = vec![SortExpr { expr: key.expression(), descending: true, nulls_first: false }];
        let input = Interrupted(Some(page(&[8; 64], &memory)));
        let config = MorselConfig::with_threads(2).with_morsel_rows(2).with_min_parallel_rows(1);
        let mut sort = BatchSort::new(BatchInput::native(Box::new(input)), Schema::new(vec![key]).unwrap(),
            order, Arc::new(TestWork(memory, "UTC")), 1, 4).unwrap().with_morsel_config(config);
        let Err(error) = sort.next_batch().await else { panic!("expected input cancellation") };
        assert_eq!(error.code, crate::errors::QUERY_CANCELLED);
    }

    #[tokio::test]
    async fn worker_heap_order_preserves_occurrences_through_offset_and_full_ties() {
        let memory = MemoryBudget::new(1 << 20);
        let fields = ["score", "group", "arrival"].into_iter().enumerate().map(|(i, name)| rtdb_plan::Field {
            id: rtdb_plan::ColumnId(i as u32), name: name.into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64),
        }).collect::<Vec<_>>();
        let schema = Schema::new(fields.clone()).unwrap();
        let rows = |start: i64, end: i64| ColumnBatch::from_rows(&(start..end).map(|i| {
            vec![Value::I64(if i == 0 { 10 } else { 9 }), Value::I64(i % 2), Value::I64(i)]
        }).collect::<Vec<_>>(), &memory).unwrap();
        for threads in [1, 2, 4] {
            for (keys, expected) in [(1, [1, 2, 3]), (2, [2, 4, 6])] {
                let order = fields[..keys].iter().enumerate().map(|(i, field)| SortExpr {
                    expr: field.expression(), descending: i == 0, nulls_first: false,
                }).collect();
                let pages = Pages {
                    pages: VecDeque::from([(rows(0, 2), None), (rows(2, 66), None)]),
                    remaining: None,
                    polls: Arc::new(AtomicUsize::new(0)),
                };
                let config = MorselConfig::with_threads(threads).with_morsel_rows(2).with_min_parallel_rows(1);
                let mut sort = BatchSort::new(BatchInput::native(Box::new(pages)), schema.clone(), order,
                    Arc::new(TestWork(Arc::clone(&memory), "UTC")), 1, 4).unwrap().with_morsel_config(config);
                let result = sort.next_batch().await.unwrap().unwrap();
                assert_eq!(result.len, expected.len());
                for (row, arrival) in expected.into_iter().enumerate() {
                    assert_eq!(result.columns[2].value(row).unwrap(), Value::I64(arrival));
                }
                assert!(sort.next_batch().await.unwrap().is_none());
            }
        }
    }

    #[tokio::test]
    async fn a_late_secondary_winner_competes_with_both_equal_occurrences() {
        let memory = MemoryBudget::new(1 << 20);
        let fields = ["score", "secondary"].into_iter().enumerate().map(|(i, name)| rtdb_plan::Field {
            id: rtdb_plan::ColumnId(i as u32), name: name.into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64),
        }).collect::<Vec<_>>();
        let order = fields.iter().enumerate().map(|(i, field)| SortExpr {
            expr: field.expression(), descending: i == 0, nulls_first: false,
        }).collect::<Vec<_>>();
        let schema = Schema::new(fields).unwrap();
        let rows = |score, ids: &[i64]| ColumnBatch::from_rows(&ids.iter().map(|id|
            vec![Value::I64(score), Value::I64(*id)]).collect::<Vec<_>>(), &memory).unwrap();
        for (late, expected, reads) in [(8_i64, 1, 3), (7, 2, 1)] {
            let polls = Arc::new(AtomicUsize::new(0));
            let bound = OrderBound::new(OrderKey::Int(late.into()), Some(Iid([0; 16])), Direction::DESC_NULLS_LAST);
            let pages = Pages {
                pages: VecDeque::from([(rows(8, &[2, 2]), Some(bound)), (rows(late, &[1]), None)]),
                remaining: None, polls: Arc::clone(&polls),
            };
            let mut sort = BatchSort::new(BatchInput::native(Box::new(pages)), schema.clone(), order.clone(),
                Arc::new(TestWork(Arc::clone(&memory), "UTC")), 0, 2).unwrap();
            let result = sort.next_batch().await.unwrap().unwrap();
            assert_eq!(result.columns[1].value(0).unwrap(), Value::I64(expected));
            assert_eq!(result.columns[1].value(1).unwrap(), Value::I64(2));
            assert_eq!(polls.load(Ordering::Relaxed), reads);
        }
    }

    #[tokio::test]
    async fn a_matching_iid_breaks_a_tie_only_when_the_bound_names_an_iid() {
        let memory = MemoryBudget::new(1 << 20);
        let key = rtdb_plan::Field {
            id: rtdb_plan::ColumnId(0), name: "key".into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64),
        };
        let iid = rtdb_plan::Field {
            id: rtdb_plan::ColumnId(1), name: "_iid".into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::FixedSizeBinary(16)),
        };
        let schema = Schema::new(vec![key.clone(), iid.clone()]).unwrap();
        let order = [key, iid].into_iter().map(|field| SortExpr {
            expr: field.expression(), descending: true, nulls_first: false,
        }).collect::<Vec<_>>();
        let page = |iids: &[u8]| {
            let rows: Vec<Vec<Value>> = iids
                .iter()
                .map(|iid| vec![Value::I64(10), Value::FixedSizeBinary(vec![*iid; 16])])
                .collect();
            ColumnBatch::from_rows(&rows, &memory).unwrap()
        };
        for (bound_iid, expected_polls) in [(None, 3), (Some(Iid([1; 16])), 1)] {
            let polls = Arc::new(AtomicUsize::new(0));
            let bound = OrderBound::new(OrderKey::Int(10), bound_iid, Direction::DESC_NULLS_LAST);
            let pages = Pages {
                pages: VecDeque::from([(page(&[2, 5]), Some(bound)), (page(&[1, 0]), None)]),
                remaining: None,
                polls: Arc::clone(&polls),
            };
            let mut sort = BatchSort::new(BatchInput::native(Box::new(pages)), schema.clone(), order.clone(), Arc::new(TestWork(Arc::clone(&memory), "UTC")), 0, 2).unwrap();
            let result = sort.next_batch().await.unwrap().unwrap();
            assert_eq!(result.columns[1].value(0).unwrap(), Value::FixedSizeBinary(vec![5; 16]));
            assert_eq!(result.columns[1].value(1).unwrap(), Value::FixedSizeBinary(vec![2; 16]));
            assert_eq!(polls.load(Ordering::Relaxed), expected_polls);
        }
    }
}
