//! Stable sorting of batch positions using exact `rtdb-value::order::OrderKey` and sealed spill
//! run states (Pass I §3.4, §3.6, I06-17, I06-41).

use super::super::{BatchInput, BatchShape};
use std::{cmp::Ordering, mem::size_of, sync::Arc};

use async_trait::async_trait;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_plan::{Expr, Schema, SortExpr};
use rtdb_columnar::{gather::{GatherCustody, gather_rows}, picks::{self, Pick}};
use {rtdb_columnar::{BatchCursor, BoxBatchCursor, Column, ColumnBatch}, super::super::{ScalarColumn, ScalarKey}};
use rtdb_storage_encoding::{algebra::heap, id::Iid, order::OrderBound};
use {rtdb_value::error::Result, rtdb_storage_encoding::{
    logical::{LogicalType, ScalarType},
    order::{Direction, OrderKey, OwnedOrderKey},
    value::Value,
    zone::ZoneId,
}};

use super::super::flat_keys::covered_selected_rows;
use super::super::morsel::MorselConfig;
use super::super::sort::{bound_cutoff, sort_scratch_bytes, sort_size_error, stable_sort, top_k::TopKHeap};

use super::sort_step;
use super::flat_order::{FlatKey, FlatLayout, SortColumn, SortKey, SortKind};
use super::batches_step::{self, OffsetBatchStep, RunAdvanceStep, SemanticRows};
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
    observation: Arc<dyn super::super::trace::OperatorObservation>,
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
            .ok_or_else(|| invalid(super::super::errors::SORT_STATE, "Expected sort key columns"))?;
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
            observation: super::super::trace::discarding_operator_observation(),
        })
    }

    /// Overrides the morsel-driven intra-query parallelism configuration for this sort.
    #[cfg(test)]
    pub fn with_morsel_config(mut self, config: MorselConfig) -> Self {
        self.morsel_config = config;
        self
    }

    pub fn observing(mut self, observation: Arc<dyn super::super::trace::OperatorObservation>) -> Self {
        use super::super::trace::OperatorFlag;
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

    fn take_offset_usize(&mut self) -> usize {
        match usize::try_from(std::mem::take(&mut self.offset)) {
            Ok(v) => v,
            Err(_) => usize::MAX,
        }
    }

    fn plan_limit_usize(&self) -> usize {
        match usize::try_from(self.plan.limit) {
            Ok(v) => v,
            Err(_) => usize::MAX,
        }
    }

    fn push_top_k_batch(
        &mut self,
        top_k: &mut Option<TopKHeap>,
        batch: ColumnBatch,
        limit: usize,
        input: &dyn BatchCursor,
        block: &mut Block,
        key_types: &mut KeyTypes,
    ) -> Result<TopKStep> {
        let Some(heap) = top_k.as_mut() else { return Ok(TopKStep::Pass(batch)); };
        match heap.push_batch(batch, &self.plan, self.morsel_config)? {
            None => self.finish_top_k_if_precedes(top_k, limit, input, key_types),
            Some(fallback_batch) => {
                self.drain_top_k_fallback(top_k, block, key_types)?;
                Ok(TopKStep::Pass(fallback_batch))
            }
        }
    }

    fn finish_top_k_if_precedes(
        &mut self,
        top_k: &mut Option<TopKHeap>,
        limit: usize,
        input: &dyn BatchCursor,
        key_types: &KeyTypes,
    ) -> Result<TopKStep> {
        let Some(heap) = top_k.as_ref() else { return Ok(TopKStep::Consumed); };
        if heap.len() >= limit
            && let Some(bound) = input.remaining()
            && heap.cutoff_precedes(&self.plan, self.shape, &bound)?
        {
            key_types.validate()?;
            let heap = top_k.take().ok_or_else(|| super::super::broken("The Top-K heap is gone"))?;
            let offset = self.take_offset_usize();
            return Ok(TopKStep::Finished(Sorted::Memory(heap.finish(offset, &self.plan)?)));
        }
        Ok(TopKStep::Consumed)
    }

    fn drain_top_k_fallback(
        &self,
        top_k: &mut Option<TopKHeap>,
        block: &mut Block,
        key_types: &mut KeyTypes,
    ) -> Result<()> {
        let heap = top_k.take().ok_or_else(|| super::super::broken("The Top-K heap is gone"))?;
        if let Some(surviving) = heap.into_fallback_batch(&self.plan)? {
            let size = block.including(&surviving, &self.key_columns, key_types, &self.plan)?;
            block.append(surviving, size, &self.key_columns, self.shape, key_types, &self.plan)?;
        }
        Ok(())
    }

    async fn spill_block_if_needed(
        &mut self,
        block: &mut Block,
        runs: &mut Runs,
        batch: &ColumnBatch,
        retained_rows: Option<usize>,
        key_types: &KeyTypes,
    ) -> Result<BlockSize> {
        let context = self.plan.work.as_ref();
        let size = block.including(batch, &self.key_columns, key_types, &self.plan)?;
        let next_rows = block.positions.len().saturating_add(batch.len);
        let projected = size.projected(next_rows, self.key_columns.len(), block.scratch.bytes());
        let spill = batches_step::should_spill_block(
            self.in_memory,
            !block.positions.is_empty(),
            projected,
            context.options().memory_bytes,
            retained_rows.is_some(),
            orders_consistently(&key_types.values),
            next_rows,
            BLOCK_ROWS,
        );
        if spill {
            key_types.validate()?;
            let full = std::mem::replace(block, Block::new(context.memory())?);
            let ordered = full.order(&self.plan, &self.key_columns, self.shape, key_types)?;
            runs.push(Self::spill(&self.plan, &self.projection, ordered).await?)?;
            return block.including(batch, &self.key_columns, key_types, &self.plan);
        }
        Ok(size)
    }

    fn maybe_order_retained(
        &self,
        block: &mut Block,
        has_remaining: bool,
        retained_rows: Option<usize>,
        key_types: &KeyTypes,
    ) -> Result<Option<MemoryRun>> {
        if !batches_step::should_prune_retained_block(
            retained_rows,
            has_remaining,
            block.positions.len(),
            orders_consistently(&key_types.values),
        ) {
            return Ok(None);
        }
        key_types.validate()?;
        let full = std::mem::replace(block, Block::new(self.plan.work.memory())?);
        Ok(Some(full.order(&self.plan, &self.key_columns, self.shape, key_types)?))
    }

    async fn append_sort_batch(
        &mut self,
        batch: ColumnBatch,
        block: &mut Block,
        runs: &mut Runs,
        retained_rows: Option<usize>,
        key_types: &mut KeyTypes,
        semantic: &mut SemanticRows,
    ) -> Result<()> {
        *semantic = batches_step::track_semantic_batch(self.semantic_page_rows, *semantic, batch.len, BLOCK_ROWS)
            .ok_or_else(sort_size_error)?;
        let size = self.spill_block_if_needed(block, runs, &batch, retained_rows, key_types).await?;
        block.append(batch, size, &self.key_columns, self.shape, key_types, &self.plan)
    }

    fn reappend_pruned_candidates(
        &self,
        block: &mut Block,
        candidates: &mut MemoryRun,
        limit: usize,
        key_types: &mut KeyTypes,
    ) -> Result<()> {
        while let Some(rows) = candidates.next(&self.plan, &self.projection, limit)? {
            let size = block.including(&rows, &self.key_columns, key_types, &self.plan)?;
            block.append(rows, size, &self.key_columns, self.shape, key_types, &self.plan)?;
        }
        Ok(())
    }

    async fn finish_sort_runs(&mut self, block: Block, mut runs: Runs, key_types: &KeyTypes) -> Result<Sorted> {
        if !block.positions.is_empty() || !runs.files.is_empty() {
            key_types.validate()?;
        }
        let tail_bytes = block.size.projected(block.positions.len(), self.key_columns.len(), block.scratch.bytes());
        let spill_tail = batches_step::should_spill_tail(
            self.in_memory,
            !block.positions.is_empty(),
            tail_bytes,
            self.plan.work.options().memory_bytes,
        );
        let tail = block.order(&self.plan, &self.key_columns, self.shape, key_types)?;
        if runs.files.is_empty() && !spill_tail {
            return Ok(Sorted::Memory(tail));
        }
        if tail.order.len() != 0 {
            runs.push(Self::spill(&self.plan, &self.projection, tail).await?)?;
        }
        self.spilled = true;
        self.observation.set_flag(super::super::trace::OperatorFlag::SortColumnarSpill, true);
        self.merge_all_runs(runs).await
    }

    async fn merge_all_runs(&mut self, mut runs: Runs) -> Result<Sorted> {
        while runs.files.len() > 1 {
            runs = self.merge_run_pass(runs).await?;
        }
        let file = runs.files.pop().ok_or_else(|| invalid(super::super::errors::SORT_STATE, "Sort spill has no output run"))?;
        Ok(Sorted::Spill(file.reader().await?))
    }

    async fn merge_run_pass(&mut self, runs: Runs) -> Result<Runs> {
        let context = self.plan.work.as_ref();
        let Runs { files, reservation: _inputs } = runs;
        let mut files = files.into_iter();
        let mut merged = Runs::new(context.memory())?;
        while files.len() > 0 {
            context.check_cancelled()?;
            let count = files.len().min(MERGE_FAN_IN);
            if count == 1 && let Some(file) = files.next() {
                merged.push(file)?;
            } else {
                let inputs = files.as_slice().get(..count).ok_or_else(|| super::super::broken("A merge has no input runs"))?;
                let file = Self::merge(&self.plan, &self.projection, &self.key_columns, inputs).await?;
                for _ in 0..count { drop(files.next()); }
                merged.push(file)?;
            }
            rtdb_effects::yield_now().await;
        }
        Ok(merged)
    }

    fn init_top_k(&self, limit: usize, retained_rows: Option<usize>, key_types: &KeyTypes) -> Result<Option<TopKHeap>> {
        let eligible = batches_step::top_k_heap_eligible(
            self.semantic_page_rows,
            retained_rows,
            orders_consistently(&key_types.values),
        );
        if eligible {
            TopKHeap::try_new(limit, &key_types.values, &self.plan, &self.key_columns)
        } else {
            Ok(None)
        }
    }

    fn finish_top_k_end(&mut self, top_k: TopKHeap, key_types: &KeyTypes) -> Result<Sorted> {
        if top_k.len() > 0 { key_types.validate()?; }
        let offset = self.take_offset_usize();
        Ok(Sorted::Memory(top_k.finish(offset, &self.plan)?))
    }

    async fn finalize_sort(
        &mut self,
        top_k: Option<TopKHeap>,
        block: Block,
        runs: Runs,
        key_types: &KeyTypes,
        semantic: SemanticRows,
    ) -> Result<Sorted> {
        if let Some(heap) = top_k { return self.finish_top_k_end(heap, key_types); }
        if let Some(page_rows) = &mut self.semantic_page_rows {
            *page_rows = batches_step::semantic_page_row_count(semantic, BLOCK_ROWS);
        }
        self.finish_sort_runs(block, runs, key_types).await
    }

    async fn sort_batch_step(
        &mut self,
        batch: ColumnBatch,
        top_k: &mut Option<TopKHeap>,
        block: &mut Block,
        runs: &mut Runs,
        input: &mut dyn BatchCursor,
        limit: usize,
        retained_rows: Option<usize>,
        key_types: &mut KeyTypes,
        semantic: &mut SemanticRows,
    ) -> Result<BatchAdvance> {
        if batch.len == 0 { return Ok(BatchAdvance::Continue); }
        let batch = match self.push_top_k_batch(top_k, batch, limit, input, block, key_types)? {
            TopKStep::Finished(sorted) => return Ok(BatchAdvance::Done(sorted)),
            TopKStep::Consumed => return Ok(BatchAdvance::Continue),
            TopKStep::Pass(batch) => batch,
        };
        self.append_sort_batch(batch, block, runs, retained_rows, key_types, semantic).await?;
        let remaining = batches_step::block_bound_source(
            &*input, runs.files.len(), self.semantic_page_rows, retained_rows, block.positions.len(), limit,
        ).and_then(|source| source.remaining());
        let candidates = self.maybe_order_retained(block, remaining.is_some(), retained_rows, key_types)?;
        Ok(BatchAdvance::Candidates(candidates, remaining))
    }

    async fn sort(&mut self, mut input: BoxBatchCursor) -> Result<Sorted> {
        let context = self.plan.work.as_ref();
        let (mut block, mut runs) = (Block::new(context.memory())?, Runs::new(context.memory())?);
        let mut key_types = KeyTypes::declared(&self.plan)?;
        let mut semantic = SemanticRows { total: 0, completed: 0, tail: 0 };
        let limit = self.plan_limit_usize();
        let retained_rows = batches_step::top_k_retained_rows(limit, context.options().top_k_rows, context.options().batch_rows);
        let mut top_k = self.init_top_k(limit, retained_rows, &key_types)?;
        while let Some(batch) = input.next_batch().await? {
            self.plan.work.check_cancelled()?;
            match self.sort_batch_step(batch, &mut top_k, &mut block, &mut runs, input.as_mut(), limit, retained_rows, &mut key_types, &mut semantic).await? {
                BatchAdvance::Done(sorted) => return Ok(sorted),
                BatchAdvance::Continue => {}
                BatchAdvance::Candidates(Some(mut candidates), remaining) => {
                    if let Some(bound) = remaining
                        && candidates.prefix_precedes(&self.plan, &self.key_columns, self.shape, limit, &bound)?
                    {
                        return Ok(Sorted::Memory(candidates));
                    }
                    self.reappend_pruned_candidates(&mut block, &mut candidates, limit, &mut key_types)?;
                }
                BatchAdvance::Candidates(None, _) => {}
            }
            rtdb_effects::consume_budget().await;
        }
        drop(input);
        self.finalize_sort(top_k, block, runs, &key_types, semantic).await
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

    fn merge_collect_page_positions(
        runs: &mut [Run],
        size: usize,
        plan: &SortPlan,
        key_columns: &[usize],
    ) -> Result<Vec<(usize, usize)>> {
        let context = plan.work.as_ref();
        let mut positions = Vec::with_capacity(size);
        let mut lanes: Vec<usize> = runs.iter().enumerate().filter(|(_, run)| run.key().is_some()).map(|(lane, _)| lane).collect();
        heap::arrange(&mut lanes, |lane| (runs.get(lane).and_then(Run::key), lane), |left, right| Run::precedes(left, right, plan));
        while positions.len() < size {
            context.check_cancelled()?;
            let Some(&lane) = lanes.first() else { break };
            let (row, reached_end) = runs.get_mut(lane).ok_or_else(|| super::super::broken("The winning run is absent"))?
                .advance(plan, key_columns)?;
            positions.push((lane, row));
            // Keep every source batch alive until this output page has been gathered.
            if reached_end { break; }
            heap::sift(&mut lanes, 0, |lane| (runs.get(lane).and_then(Run::key), lane), |left, right| Run::precedes(left, right, plan));
        }
        Ok(positions)
    }

    async fn merge(
        plan: &SortPlan,
        projection: &[usize],
        key_columns: &[usize],
        files: &[Box<dyn RunFile>],
    ) -> Result<Box<dyn RunFile>> {
        let context = plan.work.as_ref();
        let mut writer = context.create_run().await?;
        let _scratch = context.memory().reserve(batches_step::merge_scratch_bytes(context.options().batch_rows))?;
        let mut runs = Vec::with_capacity(files.len());
        for file in files { runs.push(Run::new(file.reader().await?)); }
        let mut remaining = plan.limit;
        while remaining != 0 {
            for run in &mut runs { run.fill(plan, key_columns).await?; }
            let size = batches_step::merge_batch_size(context.options().batch_rows, remaining);
            let positions = Self::merge_collect_page_positions(&mut runs, size, plan, key_columns)?;
            if positions.is_empty() { break; }
            #[allow(clippy::indexing_slicing, clippy::expect_used, reason = "`positions` names runs that gave a row to this page, and a run keeps its batch until the page is gathered.")]
            let source = |lane: usize| runs[lane].batch().expect("a selected lane owns its batch");
            let batch = gather(positions, runs.len(), projection, context.memory(), source)?;
            for run in &mut runs { run.release_if_drained(); }
            remaining -= batch.len as u64;
            writer.write_columns(batch, Arc::clone(&plan.schema)).await?;
            rtdb_effects::consume_budget().await;
        }
        writer.finish().await
    }

    async fn read_sorted_batch(&mut self) -> Result<Option<ColumnBatch>> {
        let context = self.plan.work.as_ref();
        let Some(output) = &mut self.output else { return Ok(None); };
        match output {
            Sorted::Memory(run) => {
                let rows = match self.semantic_page_rows { Some(r) => r, None => context.options().batch_rows };
                run.next(&self.plan, &self.projection, rows)
            }
            Sorted::Spill(reader) => match self.semantic_page_rows {
                Some(rows) => read_semantic_page(reader, &mut self.spill_pending, rows, self.projection.len(), context).await,
                None => reader.read_columns(self.projection.len()).await,
            },
        }
    }
}

enum TopKStep {
    Pass(ColumnBatch),
    Consumed,
    Finished(Sorted),
}

enum BatchAdvance {
    Continue,
    Done(Sorted),
    Candidates(Option<MemoryRun>, Option<OrderBound>),
}

#[async_trait]
impl BatchCursor for BatchSort {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        if let Some(input) = self.input.take() {
            self.output = Some(self.sort(input).await?);
        }
        while self.output.is_some() {
            self.plan.work.check_cancelled()?;
            let Some(batch) = self.read_sorted_batch().await? else {
                self.output = None;
                break;
            };
            match batches_step::offset_batch_step(self.offset, batch.len) {
                OffsetBatchStep::Skip { remaining_offset } => { self.offset = remaining_offset; continue; }
                OffsetBatchStep::EmitAll => return Ok(Some(batch)),
                OffsetBatchStep::SliceFrom { start } => {
                    self.offset = 0;
                    let memory = self.plan.work.memory();
                    let _mask = memory.reserve(batch.len.saturating_add(256))?;
                    let mask: Vec<_> = (0..batch.len).map(|row| row >= start).collect();
                    return batch.select(&mask, memory).map(Some);
                }
            }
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

/// Payload and key storage for the whole block. A page that cannot bind makes
/// every row use structural keys, including rows already held by the block.
#[derive(Clone, Copy)]
enum BlockSize {
    Flat { payload: usize, layout: FlatLayout, readers: usize },
    Structural(usize),
}

impl BlockSize {
    fn projected(self, rows: usize, width: usize, scratch: usize) -> usize {
        let (held, keys) = match self {
            Self::Flat { payload, layout, readers } => (payload, layout.key_bytes(rows, width, readers)),
            Self::Structural(bytes) => (bytes, sort_step::slots(rows, size_of::<Option<Key>>())),
        };
        sort_step::block_storage(held, keys, rows, size_of::<usize>(), scratch)
    }
}

struct Block {
    batches: Vec<Option<Source>>,
    positions: Vec<(usize, usize)>,
    size: BlockSize,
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
            size: BlockSize::Flat { payload: 0, layout: FlatLayout::DenseWords, readers: 0 },
            scratch: memory.reserve(256)?,
        })
    }

    fn including(&self, batch: &ColumnBatch, columns: &[usize], types: &KeyTypes, plan: &SortPlan) -> Result<BlockSize> {
        let work = plan.work.as_ref();
        let held = match self.size {
            BlockSize::Structural(bytes) => bytes,
            BlockSize::Flat { payload, layout, readers } => {
                if sort_step::flat_shape(columns.len(), types.values.len(), plan.order.len())
                    && let Some((layout, readers)) = flat_batch(batch, columns, types, layout, readers, work)?
                {
                    let payload = sort_step::charge(payload, batch.working_set_bytes(work.memory())?);
                    return Ok(BlockSize::Flat { payload, layout, readers });
                }
                // Charge the earlier pages once on transition, before the spill decision.
                let mut total = 0usize;
                for source in self.batches.iter().flatten() {
                    total = sort_step::charge(total, sort_input_bytes(&source.batch, columns, work)?);
                }
                total
            }
        };
        Ok(BlockSize::Structural(sort_step::charge(held, sort_input_bytes(batch, columns, work)?)))
    }

    fn append(
        &mut self,
        batch: ColumnBatch,
        size: BlockSize,
        columns: &[usize],
        shape: BatchShape,
        types: &mut KeyTypes,
        plan: &SortPlan,
    ) -> Result<()> {
        let base = batches_step::block_append_scratch_bytes(
            batch.len,
            size_of::<(usize, usize)>(),
            size_of::<usize>(),
        )
        .ok_or_else(sort_size_error)?;
        let scratch = super::super::sole(&mut self.scratch)?;
        scratch.extend(base)?;
        match size {
            BlockSize::Flat { .. } => plan.work.check_cancelled()?,
            BlockSize::Structural(_) => observe_scalar_keys(&batch, columns, shape, types, plan)?,
        }
        self.positions.reserve_exact(batch.len);
        let source = self.batches.len();
        self.positions.extend((0..batch.len).map(|row| (source, row)));
        self.size = size;
        self.batches.push(Some(Source { remaining: batch.len, batch }));
        Ok(())
    }

    fn prune_unselected_sources(
        batches: &mut [Option<Source>],
        positions: &[(usize, usize)],
        order: &[usize],
    ) -> Result<()> {
        for source in batches.iter_mut().flatten() { source.remaining = 0; }
        for &index in order {
            let &(source, _) = positions.get(index).ok_or_else(absent_row)?;
            batches.get_mut(source).and_then(Option::as_mut).ok_or_else(absent_row)?.remaining += 1;
        }
        for source in batches {
            if source.as_ref().is_some_and(|s| s.remaining == 0) { *source = None; }
        }
        Ok(())
    }

    fn settle_ordered_scratch(
        scratch: &mut Arc<MemoryReservation>,
        positions_cap: usize,
        order_cap: usize,
        batches_cap: usize,
    ) -> Result<()> {
        let bytes = positions_cap
            .saturating_mul(size_of::<(usize, usize)>())
            .saturating_add(order_cap.saturating_mul(size_of::<usize>()))
            .saturating_add(batches_cap.saturating_mul(size_of::<Option<Source>>()))
            .saturating_add(256);
        super::super::sole(scratch)?.settle_to(bytes)
    }

    fn flat_order(
        &self, plan: &SortPlan, columns: &[usize], types: &KeyTypes, layout: FlatLayout, source_count: usize,
    ) -> Result<Vec<usize>> {
        let len = self.positions.len();
        if sort_step::already_ordered(len) { return Ok((0..len).collect()); }
        let work = plan.work.as_ref();
        work.check_cancelled()?;
        ZoneId::parse(work.timezone())?;
        let _storage = work.memory().reserve(layout.key_bytes(len, columns.len(), source_count))?;
        let mut readers = Vec::with_capacity(source_count);
        let mut keys = Vec::with_capacity(columns.len());
        for ((&index, ty), expr) in columns.iter().zip(&types.values).zip(&plan.order) {
            let kind = SortKind::of(ty).ok_or_else(absent_row)?;
            let sort = SortKey { kind, descending: expr.descending, nulls_first: expr.nulls_first };
            let mut key = FlatKey::new(sort, len, layout);
            for source in &self.batches {
                let batch = &source.as_ref().ok_or_else(absent_row)?.batch;
                let column = super::super::column_at(batch, index)?;
                match column {
                    Column::Arrow { .. } => {
                        let reader = SortColumn::bind(column, batch.len, kind).ok_or_else(absent_row)?;
                        key.append(batch.len, work, |row| (reader, row))?;
                    }
                    Column::Selected(selected) => {
                        readers.clear();
                        for (i, source) in selected.sources.iter().enumerate() {
                            work.check_cancelled_at(i)?;
                            readers.push(SortColumn::bind_source(source.as_ref(), kind).ok_or_else(absent_row)?);
                        }
                        #[allow(clippy::expect_used, clippy::indexing_slicing, reason = "flat_batch checked every source and offset.")]
                        match &selected.cells {
                            rtdb_columnar::SelectedRows::Span(span) if batch.len != 0 => {
                                let reader = readers[0];
                                key.append(batch.len, work, |row| (reader, span.start + row))?;
                            }
                            rtdb_columnar::SelectedRows::Picks(picks) => key.append(batch.len, work, |row| {
                                let (source, offset) = picks[row];
                                (readers[source], offset)
                            })?,
                            cells => key.append(batch.len, work, |row| {
                                let (source, offset) = cells.get(row).expect("a bound selection covers the batch");
                                (readers[source], offset)
                            })?,
                        }
                    }
                }
            }
            keys.push(key);
        }
        FlatKey::order(&keys, len, work)
    }

    fn structural_order(&self, plan: &SortPlan, key_columns: &[usize], shape: BatchShape) -> Result<Vec<usize>> {
        let context = plan.work.as_ref();
        let len = self.positions.len();
        let row_at = |index: usize| -> Result<(&ColumnBatch, usize)> {
            let &(source, row) = self.positions.get(index).ok_or_else(absent_row)?;
            let source = self.batches.get(source).and_then(Option::as_ref).ok_or_else(absent_row)?;
            Ok((&source.batch, row))
        };
        let mut keys = BlockKeys::new(len, context.memory())?;
        let mut comparisons = 0usize;
        let compare = |left_index, right_index| {
            context.check_cancelled_at(comparisons)?;
            comparisons = sort_step::retained_bytes(comparisons, 1).ok_or_else(sort_size_error)?;
            keys.compare(left_index, right_index, plan, &|index| {
                let (batch, row) = row_at(index)?;
                comparison_key(batch, row, plan, key_columns, shape)
            })
        };
        stable_sort(len, compare)
    }

    fn order(mut self, plan: &SortPlan, key_columns: &[usize], shape: BatchShape, types: &KeyTypes) -> Result<MemoryRun> {
        let len = self.positions.len();
        let limit = match usize::try_from(plan.limit) { Ok(v) => v, Err(_) => usize::MAX };
        if self.batches.len() > 4 && len > 0 && matches!(self.size, BlockSize::Flat { .. }) {
            let refs: Option<Vec<&ColumnBatch>> = self.batches.iter().map(|slot| slot.as_ref().map(|s| &s.batch)).collect();
            if let Some(refs) = refs
                && let Some(coalesced) = rtdb_columnar::coalesce_uniform_batches(&refs, plan.work.memory())?
                && coalesced.len == len
            {
                self.batches = vec![Some(Source { remaining: len, batch: coalesced })];
                for (row, slot) in self.positions.iter_mut().enumerate() {
                    *slot = (0, row);
                }
            }
        }
        let _temporary = plan.work.memory().reserve(sort_scratch_bytes(len)?)?;
        let mut order = match self.size {
            BlockSize::Flat { layout, readers, .. } => self.flat_order(plan, key_columns, types, layout, readers)?,
            BlockSize::Structural(_) => self.structural_order(plan, key_columns, shape)?,
        };
        order.truncate(limit);

        let Self { mut batches, positions, mut scratch, .. } = self;
        if order.len() < len {
            Self::prune_unselected_sources(&mut batches, &positions, &order)?;
        }
        Self::settle_ordered_scratch(&mut scratch, positions.capacity(), order.capacity(), batches.capacity())?;
        let single_identity = batches.len() == 1
            && batches.first().and_then(Option::as_ref).is_some_and(|s| s.batch.len == positions.len());
        Ok(MemoryRun {
            batches,
            positions,
            order: order.into_iter(),
            single_identity,
            _scratch: scratch,
        })
    }
}

/// A block reuses one source-reader buffer across columns and pages. Charge the largest binding
/// before a spill is chosen. A missing source widens every word in the block just like a NULL page.
fn flat_batch(
    batch: &ColumnBatch, positions: &[usize], types: &KeyTypes,
    mut layout: FlatLayout, mut readers: usize, work: &dyn SortWork,
) -> Result<Option<(FlatLayout, usize)>> {
    for (&at, ty) in positions.iter().zip(&types.values) {
        let Some(kind) = SortKind::of(ty) else { return Ok(None) };
        let Some(column) = batch.columns.get(at) else { return Ok(None) };
        match column {
            Column::Arrow { .. } => {
                let Some(reader) = SortColumn::bind(column, batch.len, kind) else { return Ok(None) };
                layout = layout.including(reader);
            }
            Column::Selected(selected) => {
                readers = readers.max(selected.sources.len());
                for (i, source) in selected.sources.iter().enumerate() {
                    work.check_cancelled_at(i)?;
                    let Some(reader) = SortColumn::bind_source(source.as_ref(), kind) else { return Ok(None) };
                    layout = layout.including(reader);
                }
            }
        }
    }
    Ok(covered_arrow_keys(batch, positions, types, work)?.then_some((layout, readers)))
}

fn observe_scalar_keys(
    batch: &ColumnBatch,
    columns: &[usize],
    shape: BatchShape,
    types: &mut KeyTypes,
    plan: &SortPlan,
) -> Result<()> {
    let context = plan.work.as_ref();
    if covered_arrow_keys(batch, columns, types, context)? {
        return context.check_cancelled();
    }
    for row in 0..batch.len {
        context.check_cancelled_at(row)?;
        let _scratch = context
            .memory()
            .reserve(key_bound(batch, columns, row, size_of::<KeyObservation>())?)?;
        let values = columns
            .iter()
            .map(|&column| observe_key(super::super::column_at(batch, column)?, row, shape))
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

fn covered_arrow_keys(
    batch: &ColumnBatch, positions: &[usize], types: &KeyTypes, work: &dyn SortWork,
) -> Result<bool> {
    if positions.len() != types.values.len() { return Ok(false); }
    for (&at, known) in positions.iter().zip(&types.values) {
        let Some(column) = batch.columns.get(at) else { return Ok(false) };
        match column {
            Column::Arrow { array, field, logical } => {
                if array.len() != batch.len
                    || !covered_arrow_layout(array.as_ref(), field, logical.as_ref(), known, work.memory())
                {
                    return Ok(false);
                }
            }
            Column::Selected(selected) => {
                for (i, (array, field, logical)) in selected.source_layouts().enumerate() {
                    work.check_cancelled_at(i)?;
                    if !covered_arrow_layout(array, field, logical, known, work.memory()) { return Ok(false); }
                }
                if !covered_selected_rows(selected, batch.len, work)? { return Ok(false); }
            }
        }
    }
    Ok(true)
}

fn physical_field_type(
    field: &arrow_schema::Field,
    logical: Option<&LogicalType>,
    memory: &Arc<MemoryBudget>,
) -> Option<LogicalType> {
    let _metadata = memory.reserve(field.size().saturating_mul(4)).ok()?;
    let physical = rtdb_columnar::from_field(field).ok()?;
    if logical.is_some_and(|logical| *logical != physical) {
        return None;
    }
    Some(physical)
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
    let Some(physical) = physical_field_type(field, logical, memory) else { return false; };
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
    pub(super) single_identity: bool,
    pub(super) _scratch: Arc<MemoryReservation>,
}

fn order_key_is_non_finite(key: &OrderKey<'_>) -> bool {
    matches!(key, OrderKey::Float(value) if !value.get().is_finite())
}

fn cutoff_read_key(
    plan: &SortPlan,
    batch: &ColumnBatch,
    columns: &[usize],
    column: usize,
    row: usize,
    shape: BatchShape,
) -> Result<Option<OwnedOrderKey>> {
    let _scratch = plan.work.memory().reserve(key_bound(batch, columns, row, size_of::<Value>())?)?;
    let value = super::super::column_at(batch, column)?.execution_value(row, shape.admits_dates())?;
    let zone = ZoneId::parse(plan.work.timezone())?;
    let key = OrderKey::from_value(&value, zone)?;
    if order_key_is_non_finite(&key) { return Ok(None); }
    Ok(Some(key.into_owned()))
}

fn cutoff_tie_is_iid(plan: &SortPlan, iid_column: usize) -> Result<bool> {
    let field = super::super::field_at(&plan.schema, iid_column)?;
    Ok(field.name == rtdb_schema_vocab::system_column::SystemColumn::Iid.name()
        && field.data_type == LogicalType::Scalar(ScalarType::FixedSizeBinary(16)))
}

fn cutoff_read_iid(batch: &ColumnBatch, iid_column: usize, row: usize, shape: BatchShape) -> Result<Option<u128>> {
    let Value::FixedSizeBinary(iid) = super::super::column_at(batch, iid_column)?.execution_value(row, shape.admits_dates())? else {
        return Ok(None);
    };
    Ok(Some(u128::from_be_bytes(*Iid::from_slice(&iid)?.as_bytes())))
}

fn cutoff_resolve_tie_iid(
    plan: &SortPlan,
    direction: Direction,
    order: rtdb_scalar::truth::Order,
    tail: &[SortExpr],
    tie_columns: &[usize],
    batch: &ColumnBatch,
    row: usize,
    shape: BatchShape,
    row_iid: &mut Option<u128>,
) -> Result<bool> {
    match (order, tail) {
        (rtdb_scalar::truth::Order::Less | rtdb_scalar::truth::Order::Greater, _) | (_, []) => Ok(true),
        (_, [tie]) => {
            let Some(&iid_column) = tie_columns.first() else { return Ok(false); };
            let is_iid = cutoff_tie_is_iid(plan, iid_column)?;
            if !bound_cutoff::iid_tie(direction.descending, tie.descending, is_iid) {
                return Ok(false);
            }
            let Some(iid) = cutoff_read_iid(batch, iid_column, row, shape)? else { return Ok(false); };
            *row_iid = Some(iid);
            Ok(true)
        }
        _ => Ok(false),
    }
}

pub(super) fn cutoff_precedes<'a>(
    plan: &SortPlan,
    columns: &[usize],
    shape: BatchShape,
    limit: usize,
    ordered: usize,
    bound: &OrderBound,
    at: impl FnOnce(usize) -> Option<(&'a ColumnBatch, usize)>,
) -> Result<bool> {
    let ([key, tail @ ..], [column, tie_columns @ ..]) = (plan.order.as_slice(), columns) else {
        return Ok(false);
    };
    let direction = Direction::new(key.descending, key.nulls_first);
    let key_type = &super::super::field_at(&plan.schema, *column)?.data_type;
    if !bound_cutoff::consults(
        direction == bound.direction(),
        is_bound_comparable_type(key_type),
        limit,
        ordered,
    ) {
        return Ok(false);
    }
    let Some((batch, row)) = at(limit - 1) else { return Ok(false); };
    if order_key_is_non_finite(bound.key()) { return Ok(false); }
    let Some(key) = cutoff_read_key(plan, batch, columns, *column, row, shape)? else { return Ok(false); };
    let order = rtdb_scalar::truth::Order::from(direction.compare_key(&key, bound.key()));
    let mut row_iid = None;
    if !cutoff_resolve_tie_iid(plan, direction, order, tail, tie_columns, batch, row, shape, &mut row_iid)? {
        return Ok(false);
    }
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
            let &(source, row) = self.positions.get(*self.order.as_slice().get(index)?)?;
            Some((&self.batches.get(source)?.as_ref()?.batch, row))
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
        let count = batches_step::memory_run_next_count(self.order.len(), maximum);
        if self.single_identity
            && let Some(Some(source)) = self.batches.first()
        {
            let order_slice = &self.order.as_slice()[..count];
            let batch = rtdb_columnar::gather_single_batch(&source.batch, order_slice, columns, context.memory())?;
            for _ in self.order.by_ref().take(count) {}
            if let Some(slot) = self.batches.first_mut()
                && let Some(page) = slot.as_mut()
            {
                page.remaining = page.remaining.saturating_sub(count);
                if page.remaining == 0 {
                    *slot = None;
                }
            }
            return Ok(Some(batch));
        }
        let _scratch = context.memory().reserve(256 + count.saturating_mul(2 * std::mem::size_of::<(usize, usize)>()))?;
        #[allow(clippy::indexing_slicing, reason = "`order` holds places in `positions`.")]
        let positions: Vec<_> = self.order.as_slice().iter().take(count).map(|&index| self.positions[index]).collect();
        #[allow(clippy::indexing_slicing, clippy::expect_used, reason = "A page stays until the last of its rows in `order` is out.")]
        let page = |source: usize| &self.batches[source].as_ref().expect("selected page still exists").batch;
        let batch = gather(positions, self.batches.len(), columns, context.memory(), page)?;
        for index in self.order.by_ref().take(count) {
            let &(source, _) = self.positions.get(index).ok_or_else(absent_row)?;
            let slot = self.batches.get_mut(source).ok_or_else(absent_row)?;
            let page = slot.as_mut().ok_or_else(absent_row)?;
            page.remaining -= 1;
            if page.remaining == 0 {
                *slot = None;
            }
        }
        Ok(Some(batch))
    }
}

fn gather<'a>(
    mut positions: Vec<Pick>,
    source_slots: usize,
    columns: &[usize],
    memory: &Arc<MemoryBudget>,
    batch: impl Fn(usize) -> &'a ColumnBatch,
) -> Result<ColumnBatch> {
    if let Some((source, span)) = picks::run_of(&positions)
        && let Some(page) = rtdb_columnar::gather::retain_scalar_span(
            batch(source),
            span,
            columns,
            memory,
        )?
    {
        return Ok(page);
    }
    // Rewrite the output picks in place when the slot table and the source
    // references fit in the scratch space for one more Pick per output row.
    // A drained slot must never be dereferenced just because it is in range.
    if source_slots <= positions.len() {
        let mut slots = vec![usize::MAX; source_slots];
        let mut sources = Vec::with_capacity(source_slots);
        for (page, _) in &mut positions {
            let slot = slots.get_mut(*page).ok_or_else(absent_row)?;
            if *slot == usize::MAX {
                *slot = sources.len();
                sources.push(batch(*page));
            }
            *page = *slot;
        }
        return gather_rows(&sources, &positions, columns, GatherCustody::Compact, memory);
    }
    let (pages, rows) = picks::by_first_use(&positions);
    let sources: Vec<_> = pages.into_iter().map(batch).collect();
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
            .checked_add(super::super::column_at(batch, column)?.bound(row)?)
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
            let (capacity, bytes) = batches_step::runs_next_capacity_bytes(self.files.len())
                .ok_or_else(sort_size_error)?;
            super::super::sole(&mut self.reservation)?.cover(bytes)?;
            self.files.reserve_exact(capacity - self.files.len());
        }
        self.files.push(file);
        Ok(())
    }
}

/// Exact structural sort key backed by `rtdb_storage_encoding::order::OwnedOrderKey` (Pass I §3.4, I06-17).
struct Key {
    cells: Vec<OwnedOrderKey>,
    _reservation: Arc<MemoryReservation>,
}

impl Key {
    fn compare(&self, other: &Self, plan: &SortPlan) -> Ordering {
        plan.order.iter().zip(self.cells.iter().zip(&other.cells))
            .map(|(order, (left, right))| Direction::new(order.descending, order.nulls_first).compare_key(left, right))
            .find(|comparison| !comparison.is_eq())
            .unwrap_or(Ordering::Equal)
    }
}

fn absent_row() -> rtdb_value::error::Anomaly { super::super::broken("A sorted row has no key or page") }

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
        let slot = self.keys.get_mut(index).ok_or_else(absent_row)?;
        if slot.is_none() { *slot = Some(read(index)?); }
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
        match (self.keys.get(left), self.keys.get(right)) {
            (Some(Some(left)), Some(Some(right))) => Ok(left.compare(right, plan)),
            _ => Err(absent_row()),
        }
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

    /// The key of the next row, or `None` until the run holds one.
    fn key(&self) -> Option<&Key> {
        match &self.state {
            RunState::Ready { key, .. } => Some(key),
            RunState::Empty | RunState::Drained { .. } | RunState::Exhausted => None,
        }
    }

    /// Whether the left run gives the next row. Among equal keys the earlier run does, which keeps the sort stable.
    #[allow(clippy::unreachable, reason = "The heap holds only runs with a next row: a run that ends its batch ends the page.")]
    fn precedes(left: (Option<&Key>, usize), right: (Option<&Key>, usize), plan: &SortPlan) -> bool {
        let ((Some(left_key), left), (Some(right_key), right)) = (left, right) else {
            unreachable!("a merge compares runs that hold a row")
        };
        left_key.compare(right_key, plan).then(left.cmp(&right)).is_lt()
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
            return Err(invalid(super::super::errors::SORT_STATE, "Attempted to advance a non-ready spill run"));
        };
        match batches_step::run_advance_next_row(row, batch.len) {
            RunAdvanceStep::Drained => {
                self.state = RunState::Drained { batch };
                Ok((row, true))
            }
            RunAdvanceStep::NextRow(next_row) => {
                let key = comparison_key(&batch, next_row, plan, columns, BatchShape::Native)?;
                self.state = RunState::Ready { batch, row: next_row, key };
                Ok((row, false))
            }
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
            let value = super::super::column_at(batch, column)?.execution_value(row, shape.admits_dates())?;
            Ok(OrderKey::from_value(&value, zone)?.into_owned())
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Key { cells, _reservation: reservation })
}

async fn next_semantic_source(
    reader: &mut Box<dyn RunReader>,
    pending: &mut Option<(Arc<ColumnBatch>, usize)>,
    rows: usize,
    limit: usize,
    width: usize,
) -> Result<Option<SemanticSource>> {
    if let Some(next) = pending.take() { return Ok(Some(SemanticSource::Slice(next))); }
    let Some(batch) = reader.read_columns(width).await? else { return Ok(None); };
    if rows == 0 && batch.len == limit { return Ok(Some(SemanticSource::Whole(batch))); }
    Ok(Some(SemanticSource::Slice((Arc::new(batch), 0))))
}

enum SemanticSource {
    Whole(ColumnBatch),
    Slice((Arc<ColumnBatch>, usize)),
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
        let (batch, offset) = match next_semantic_source(reader, pending, rows, limit, width).await? {
            Some(SemanticSource::Whole(batch)) => return Ok(Some(batch)),
            Some(SemanticSource::Slice(next)) => next,
            None => break,
        };
        let slice = batches_step::semantic_slice_step(offset, batch.len, rows, limit);
        if slice.has_pending { *pending = Some((Arc::clone(&batch), slice.next_offset)); }
        let bytes = batches_step::semantic_source_cover_bytes(sources.len() + 1).ok_or_else(sort_size_error)?;
        super::super::sole(&mut reservation)?.cover(bytes)?;
        sources.push(batch);
        spans.push(offset..slice.next_offset);
        rows += slice.count;
    }
    rtdb_columnar::gather::gather_batch_spans(sources, &spans, rows, context.memory())
}

#[test]
fn sorted_span_shares_one_source_charge_and_preserves_projection_layout() {
    use arrow_array::Int64Array;
    use arrow_schema::{DataType, Field};
    use rtdb_columnar::Column;
    use rtdb_storage_encoding::logical::{LogicalType, ScalarType};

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
    let page = gather(picks::laid_out(std::slice::from_ref(&(256..768)), 512), 1, &[1, 0, 1], &memory, |_| &source).unwrap();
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
    use rtdb_storage_encoding::logical::{LogicalType, ScalarType};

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
    let page = gather(vec![(0, 1)], 1, &[0], &memory, |_| &source).unwrap();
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
    use rtdb_storage_encoding::logical::{LogicalType, ScalarType};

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
        let size = block.including(&batch, &[0], &key_types, &plan).unwrap();
        block.append(batch, size, &[0], BatchShape::Native, &mut key_types, &plan).unwrap();
    }
    let before_prune = memory.used_bytes();
    let mut run = block.order(&plan, &[0], BatchShape::Native, &key_types).unwrap();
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
    use rtdb_storage_encoding::decimal_text::DecimalValue;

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
    assert_eq!(k1.compare(&k0, &plan), Ordering::Less);
}

#[cfg(test)]
struct TestWork(Arc<MemoryBudget>, &'static str);

#[cfg(test)]
impl rtdb_columnar::BatchWork for TestWork {
    fn memory(&self) -> &Arc<MemoryBudget> { &self.0 }
    fn check_cancelled(&self) -> Result<()> { Ok(()) }
}

#[cfg(test)]
impl super::super::keys::KeyWork for TestWork {
    fn timezone(&self) -> &str { self.1 }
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
                    return Err(invalid(super::super::errors::SORT_STATE, "Expected sort key columns"));
                };
                Ok(schema
                    .get(*id)
                    .ok_or_else(|| invalid(super::super::errors::SORT_STATE, "Sort key is absent"))?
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

    #[test]
    fn dense_and_sparse_gathers_visit_only_named_pages_once_in_first_use_order() {
        let memory = MemoryBudget::new(1 << 20);
        let first = page(&[11, 12], &memory);
        let last = page(&[41, 42], &memory);
        for slots in [5, 1_000_000] {
            let visits = std::cell::RefCell::new(Vec::new());
            let rows = vec![(4, 1), (1, 0), (1, 1), (4, 0), (1, 0), (4, 1)];
            let result = gather(rows, slots, &[0, 0], &memory, |slot| {
                visits.borrow_mut().push(slot);
                match slot {
                    1 => &first,
                    4 => &last,
                    _ => panic!("read a drained source slot"),
                }
            }).unwrap();
            assert_eq!(visits.into_inner(), [4, 1]);
            assert_eq!(result.columns.len(), 2);
            for column in &result.columns {
                for (i, v) in [42, 11, 12, 41, 11, 42].into_iter().enumerate() {
                    assert_eq!(column.value(i).unwrap(), Value::I64(v));
                }
            }
        }
        drop((first, last));
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn flat_sort_stays_in_its_share_and_preserves_nulls_and_ties_across_pages() {
        let fields: Vec<_> = (0..2).map(|i| rtdb_plan::Field {
            id: rtdb_plan::ColumnId(i), name: format!("k{i}"), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64).maybe(),
        }).collect();
        let schema = Schema::new(fields.clone()).unwrap();
        let rows: Vec<_> = (0..8192i64).map(|i| {
            let first = (i % 7 != 0).then_some((i % 3) - 1);
            let second = (i % 11 != 0).then_some(match i % 5 {
                0 => i64::MIN,
                1 => i64::MAX,
                _ => (i % 127) * 65537,
            });
            (first, second)
        }).collect();
        for descending in [false, true] {
            for nulls_first in [false, true] {
                let memory = MemoryBudget::new(1 << 20);
                let mut expected: Vec<_> = (0..rows.len()).collect();
                let direction = Direction::new(descending, nulls_first);
                let compare = |a: Option<i64>, b: Option<i64>| {
                    let key = |n: Option<i64>| n.map_or(OrderKey::Null, |v| OrderKey::Int(i128::from(v)));
                    direction.compare_key(&key(a), &key(b))
                };
                expected.sort_by(|&a, &b| compare(rows[a].0, rows[b].0).then_with(|| compare(rows[a].1, rows[b].1)));
                let pages = Pages {
                    pages: rows.chunks(512).map(|chunk| {
                        let cells: Vec<_> = chunk.iter().map(|&(a, b)| {
                            vec![a.map_or(Value::Null, Value::I64), b.map_or(Value::Null, Value::I64)]
                        }).collect();
                        (ColumnBatch::from_rows(&cells, &memory).unwrap(), None)
                    }).collect(),
                    remaining: None,
                    polls: Arc::new(AtomicUsize::new(0)),
                };
                let order = fields.iter().map(|field| SortExpr { expr: field.expression(), descending, nulls_first }).collect();
                let mut sort = BatchSort::new(BatchInput::native(Box::new(pages)), schema.clone(), order,
                    Arc::new(TestWork(Arc::clone(&memory), "UTC")), 0, u64::MAX).unwrap();
                let input = sort.input.take().unwrap();
                let Sorted::Memory(block) = sort.sort(input).await.unwrap() else { panic!("unexpected spill") };
                assert_eq!(block.order.as_slice(), expected);
                drop(block);
                assert_eq!(memory.used_bytes(), 0);
            }
        }
    }

    #[test]
    fn serial_top_k_keeps_tied_keys_in_order_across_dense_nullable_and_sliced_pages() {
        check_serial_ties(ScalarType::I64, &[i64::MIN, -9, 0, 1, i64::MAX], Value::I64);
        check_serial_ties(ScalarType::Utf8, &["customer", "customer\0", "customer\0a", "customer\0b", "customer-b"], |s| Value::Utf8(s.into()));
        let bytes: &[&[u8]] = &[b"", b"\0", b"customer", b"customer\0", b"customer\xff", b"customer\xff\0", b"\xff"];
        check_serial_ties(ScalarType::Binary, bytes, |b| Value::Binary(b.to_vec()));
    }

    fn check_serial_ties<T: Copy + Ord>(ty: ScalarType, values: &[T], value: fn(T) -> Value) {
        let fields: Vec<_> = [ty, ScalarType::I64].into_iter().enumerate().map(|(i, ty)| rtdb_plan::Field {
            id: rtdb_plan::ColumnId(i as u32), name: format!("k{i}"), qualifier: None, qualified_only: false,
            unnamed: false, data_type: LogicalType::Scalar(ty).maybe(),
        }).collect();
        let schema = Arc::new(Schema::new(fields.clone()).unwrap());
        let keys: Vec<_> = (0..703).map(|i| {
            // Alternate dense and nullable pages so a NULL cutoff can face a dense page.
            (i / 37 % 2 == 1 || i % 23 != 0).then_some(values[(i * 13) % values.len()])
        }).collect();
        for (descending, nulls_first) in [(false, true), (true, false), (true, true), (false, false)] {
            for width in [1, 2] {
                let memory = MemoryBudget::new(1 << 20);
                let plan = SortPlan {
                    schema: Arc::clone(&schema), work: Arc::new(TestWork(Arc::clone(&memory), "UTC")), limit: 47,
                    order: fields[..width].iter().enumerate().map(|(i, field)| SortExpr {
                        expr: field.expression(), descending: i == 1 || descending, nulls_first,
                    }).collect(),
                };
                let types = KeyTypes::declared(&plan).unwrap();
                let mut heap = TopKHeap::try_new(47, &types.values, &plan, &[0, 1][..width]).unwrap().unwrap();
                drop(types);
                let rows: Vec<_> = keys.iter().enumerate().map(|(i, key)| {
                    vec![key.map_or(Value::Null, value), Value::I64(i as i64)]
                }).collect();
                for (i, page) in rows.chunks(37).enumerate() {
                    let batch = if i % 4 == 1 {
                        use rtdb_columnar::{SelectedColumn, SelectedRows};
                        let start = i * 37;
                        let source = ColumnBatch::from_rows(&rows[start - 1..start + page.len()], &memory).unwrap();
                        let selected = source.columns.iter().map(|column| {
                            let Column::Arrow { array, field, logical } = column else { panic!("expected an Arrow source") };
                            let stored = (array.clone(), field.clone(), logical.clone(), None);
                            Column::Selected(SelectedColumn {
                                sources: Arc::new(vec![Some(stored)]), cells: SelectedRows::Span(1..page.len() + 1),
                            })
                        }).collect();
                        ColumnBatch::settled(selected, page.len(), memory.reserve(1024).unwrap()).unwrap()
                    } else {
                        ColumnBatch::from_rows(page, &memory).unwrap()
                    };
                    assert!(heap.push_batch(batch, &plan, MorselConfig::default()).unwrap().is_none());
                }
                let mut expected: Vec<_> = (0..keys.len()).collect();
                expected.sort_by(|&a, &b| {
                    let first = match (keys[a], keys[b]) {
                        (Some(a), Some(b)) => if descending { b.cmp(&a) } else { a.cmp(&b) },
                        (a, b) => if nulls_first { a.cmp(&b) } else { b.cmp(&a) },
                    };
                    if width == 1 { first } else { first.then(b.cmp(&a)) }
                });
                let mut run = heap.finish(5, &plan).unwrap();
                let mut seen = Vec::new();
                while let Some(page) = run.next(&plan, &[1], 13).unwrap() {
                    for row in 0..page.len { seen.push(page.columns[0].value(row).unwrap()); }
                }
                let wanted: Vec<_> = expected[5..47].iter().map(|&i| Value::I64(i as i64)).collect();
                assert_eq!(seen, wanted);
                drop(run);
                assert_eq!(memory.used_bytes(), 0);
            }
        }
    }

    #[test]
    fn serial_top_k_resolves_tied_suffixes_before_discarding_later_occurrences() {
        let fields: Vec<_> = [ScalarType::I64, ScalarType::Utf8, ScalarType::I64].into_iter().enumerate().map(|(i, ty)| {
            rtdb_plan::Field {
                id: rtdb_plan::ColumnId(i as u32), name: format!("k{i}"), qualifier: None, qualified_only: false,
                unnamed: false, data_type: LogicalType::Scalar(ty).maybe(),
            }
        }).collect();
        let rows: Vec<_> = (0..1211).map(|i| {
            let suffix = (i % 7 != 0).then(|| format!("customer-{}", (i / 9) % 4));
            vec![Value::I64(i % 3), suffix.map_or(Value::Null, Value::Utf8), Value::I64(i)]
        }).collect();
        for width in [2, 3] {
            let memory = MemoryBudget::new(1 << 20);
            let plan = SortPlan {
                schema: Arc::new(Schema::new(fields.clone()).unwrap()),
                work: Arc::new(TestWork(Arc::clone(&memory), "UTC")), limit: 53,
                order: fields[..width].iter().enumerate().map(|(i, field)| SortExpr {
                    expr: field.expression(), descending: i != 0, nulls_first: false,
                }).collect(),
            };
            let types = KeyTypes::declared(&plan).unwrap();
            let mut heap = TopKHeap::try_new(53, &types.values, &plan, &[0, 1, 2][..width]).unwrap().unwrap();
            for page in rows.chunks(83) {
                let batch = ColumnBatch::from_rows(page, &memory).unwrap();
                assert!(heap.push_batch(batch, &plan, MorselConfig::default()).unwrap().is_none());
            }
            let mut expected: Vec<_> = (0..rows.len()).collect();
            expected.sort_by_key(|&i| (
                i % 3, i % 7 == 0, std::cmp::Reverse(if i % 7 == 0 { 0 } else { (i / 9) % 4 }),
                std::cmp::Reverse(if width == 3 { i } else { 0 }),
            ));
            let mut run = heap.finish(9, &plan).unwrap();
            let page = run.next(&plan, &[2], 53).unwrap().unwrap();
            let actual: Vec<_> = (0..page.len).map(|row| page.columns[0].value(row).unwrap()).collect();
            let wanted: Vec<_> = expected[9..53].iter().map(|&i| Value::I64(i as i64)).collect();
            assert_eq!(actual, wanted);
        }
    }

    fn integer_plan(memory: &Arc<MemoryBudget>) -> SortPlan {
        let field = rtdb_plan::Field {
            id: rtdb_plan::ColumnId(0), name: "key".into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64),
        };
        SortPlan {
            order: vec![SortExpr { expr: field.expression(), descending: false, nulls_first: false }],
            schema: Arc::new(Schema::new(vec![field]).unwrap()),
            limit: u64::MAX,
            work: Arc::new(TestWork(Arc::clone(memory), "UTC")),
        }
    }

    #[test]
    fn selected_top_k_preserves_ties_and_source_offsets_as_pages_are_evicted() {
        use rtdb_columnar::SelectedColumn;
        let fields: Vec<_> = [ScalarType::Utf8, ScalarType::I64, ScalarType::I64].into_iter().enumerate().map(|(i, ty)| {
            rtdb_plan::Field {
                id: rtdb_plan::ColumnId(i as u32), name: format!("k{i}"), qualifier: None, qualified_only: false,
                unnamed: false, data_type: LogicalType::Scalar(ty).maybe(),
            }
        }).collect();
        let schema = Arc::new(Schema::new(fields.clone()).unwrap());
        for positions in [&[0usize][..], &[1], &[0, 1], &[1, 0], &[0, 1, 2]] {
            let memory = MemoryBudget::new(1 << 22);
            let plan = SortPlan {
                schema: Arc::clone(&schema), work: Arc::new(TestWork(Arc::clone(&memory), "UTC")), limit: 53,
                order: positions.iter().map(|&at| SortExpr {
                    expr: fields[at].expression(), descending: at == 1, nulls_first: at == 0,
                }).collect(),
            };
            let types = KeyTypes::declared(&plan).unwrap();
            let mut heap = TopKHeap::try_new(53, &types.values, &plan, positions).unwrap().unwrap();
            drop(types);
            let labels = ["customer", "customer\0", "customer\0a", "customer-b"];
            let mut keys = Vec::new();
            for page in 0..24 {
                let picks = Arc::new((0..37).map(|row| {
                    if (row + page) % 29 == 0 { (2, row) } else { (row % 2, (13 * row + page) % 19) }
                }).collect::<Vec<_>>());
                let text = |part: usize, row: usize| labels[(row + page * 7 + part) % labels.len()];
                let number = |part: usize, row: usize| ((row * 3 + part + page) % 11) as i64;
                let column = |at: usize, arrays: [arrow_array::ArrayRef; 2]| {
                    let ty = fields[at].data_type.clone();
                    let field = Arc::new(rtdb_columnar::to_field(&fields[at].name, &ty).unwrap());
                    let mut sources: Vec<_> = arrays.into_iter().map(|a| Some((a, Arc::clone(&field), Some(ty.clone()), None))).collect();
                    sources.push(None);
                    Column::Selected(SelectedColumn::new(sources, Arc::clone(&picks)))
                };
                let names = column(0, std::array::from_fn(|part| {
                    Arc::new(arrow_array::StringArray::from_iter_values((0..19).map(|row| text(part, row)))) as arrow_array::ArrayRef
                }));
                let scores = column(1, std::array::from_fn(|part| {
                    Arc::new(arrow_array::Int64Array::from_iter_values((0..19).map(|row| number(part, row)))) as arrow_array::ArrayRef
                }));
                let arrival = page * 37;
                let ty = fields[2].data_type.clone();
                let id = Column::Arrow {
                    array: Arc::new(arrow_array::Int64Array::from_iter_values(arrival as i64..arrival as i64 + 37)),
                    field: Arc::new(rtdb_columnar::to_field("k2", &ty).unwrap()), logical: Some(ty),
                };
                let input = ColumnBatch::settled(vec![names, scores, id], picks.len(), memory.reserve(1024).unwrap()).unwrap();
                for &(part, row) in picks.iter() {
                    let label = (part < 2).then(|| text(part, row));
                    let score = (part < 2).then(|| number(part, row));
                    keys.push((label, score));
                }
                assert!(heap.push_batch(input, &plan, MorselConfig::default()).unwrap().is_none());
            }
            let mut expected: Vec<_> = (0..keys.len()).collect();
            expected.sort_by(|&a, &b| positions.iter().map(|&at| match at {
                0 => keys[a].0.cmp(&keys[b].0),
                1 => keys[b].1.cmp(&keys[a].1),
                _ => a.cmp(&b),
            }).find(|order| !order.is_eq()).unwrap_or(std::cmp::Ordering::Equal));
            let mut run = heap.finish(9, &plan).unwrap();
            let out = run.next(&plan, &[2], 53).unwrap().unwrap();
            let rows: Vec<_> = (0..out.len).map(|row| out.columns[0].value(row).unwrap()).collect();
            assert_eq!(rows, expected[9..53].iter().map(|&row| Value::I64(row as i64)).collect::<Vec<_>>());
            drop((run, out, plan));
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[test]
    fn selected_top_k_can_decline_a_page_without_losing_its_prior_winners() {
        use rtdb_columnar::SelectedColumn;
        let memory = MemoryBudget::new(1 << 20);
        let plan = integer_plan(&memory);
        let types = KeyTypes::declared(&plan).unwrap();
        let mut heap = TopKHeap::try_new(2, &types.values, &plan, &[0]).unwrap().unwrap();
        assert!(heap.push_batch(page(&[4, 1, 3], &memory), &plan, MorselConfig::default()).unwrap().is_none());
        let keys = page(&[-1], &memory);
        let Column::Arrow { array, field, logical } = &keys.columns[0] else { panic!() };
        let source = Some((Arc::clone(array), Arc::clone(field), logical.clone(), None));
        let input = SelectedColumn::new(vec![source; 5], Arc::new(vec![(0, 0), (4, 0)]));
        let batch = ColumnBatch::settled(vec![Column::Selected(input)], 2, memory.reserve(1024).unwrap()).unwrap();
        let pressure = memory.reserve(memory.available_bytes()).unwrap();
        let declined = heap.push_batch(batch, &plan, MorselConfig::default()).unwrap().unwrap();
        drop(pressure);
        assert_eq!(declined.len, 2);
        let held = heap.into_fallback_batch(&plan).unwrap().unwrap();
        let values = (0..held.len).map(|row| held.columns[0].value(row).unwrap()).collect::<Vec<_>>();
        assert_eq!(values, [Value::I64(1), Value::I64(3)]);
        drop(held);

        let mut next = TopKHeap::try_new(2, &types.values, &plan, &[0]).unwrap().unwrap();
        assert!(next.push_batch(declined, &plan, MorselConfig::default()).unwrap().is_none());
        let winners = next.into_fallback_batch(&plan).unwrap().unwrap();
        assert_eq!(winners.len, 2);
        for row in 0..winners.len { assert_eq!(winners.columns[0].value(row).unwrap(), Value::I64(-1)); }
    }

    #[test]
    fn top_k_checks_both_sides_of_a_winning_tail_and_preserves_arrival_across_pages() {
        let memory = MemoryBudget::new(1 << 20);
        for (index, replacement) in [(0, 63), (0, 4), (58, -1), (63, 90)] {
            let mut plan = integer_plan(&memory);
            plan.limit = 5;
            let mut fields = plan.schema.fields().to_vec();
            fields.push(rtdb_plan::Field { id: rtdb_plan::ColumnId(1), name: "arrival".into(), ..fields[0].clone() });
            plan.schema = Arc::new(Schema::new(fields).unwrap());
            let types = KeyTypes::declared(&plan).unwrap();
            let mut heap = TopKHeap::try_new(5, &types.values, &plan, &[0]).unwrap().unwrap();
            let mut keys: Vec<i64> = (0..64).rev().collect();
            keys[index] = replacement;
            keys.extend([if index == 63 { 5 } else { 4 }, 8, 9]);
            let rows: Vec<_> = keys.iter().enumerate().map(|(i, &v)| vec![Value::I64(v), Value::I64(i as i64)]).collect();
            for chunk in rows.chunks(64) {
                let batch = ColumnBatch::from_rows(chunk, &memory).unwrap();
                assert!(heap.push_batch(batch, &plan, MorselConfig::default()).unwrap().is_none());
            }
            let mut expected: Vec<_> = (0..keys.len()).collect();
            expected.sort_by_key(|&i| keys[i]);
            let mut run = heap.finish(1, &plan).unwrap();
            let page = run.next(&plan, &[1], 5).unwrap().unwrap();
            let actual: Vec<_> = (0..page.len).map(|row| page.columns[0].value(row).unwrap()).collect();
            let wanted: Vec<_> = expected[1..5].iter().map(|&i| Value::I64(i as i64)).collect();
            assert_eq!(actual, wanted);
        }
    }

    #[test]
    fn selected_sort_keys_keep_source_offsets_missing_cells_and_ties_across_pages() {
        use rtdb_columnar::{SelectedColumn, SelectedRows};
        let memory = MemoryBudget::new(1 << 20);
        for text in [false, true] {
            for descending in [false, true] {
                for nulls_first in [false, true] {
                    let mut plan = integer_plan(&memory);
                    let mut field = plan.schema.fields()[0].clone();
                    let ty = LogicalType::Scalar(if text { ScalarType::Utf8 } else { ScalarType::I64 }).maybe();
                    field.data_type = ty.clone();
                    plan.order[0] = SortExpr { expr: field.expression(), descending, nulls_first };
                    plan.schema = Arc::new(Schema::new(vec![field]).unwrap());
                    let mut types = KeyTypes::declared(&plan).unwrap();
                    let mut block = Block::new(&memory).unwrap();
                    let source = |values: &[Option<i64>]| {
                        let array: arrow_array::ArrayRef = if text {
                            let strings: Vec<_> = values.iter().map(|n| n.map(|n| format!("shared-prefix-{n}"))).collect();
                            Arc::new(arrow_array::StringArray::from(strings))
                        } else {
                            Arc::new(arrow_array::Int64Array::from(values.to_vec()))
                        };
                        Some((array, Arc::new(rtdb_columnar::to_field("key", &ty).unwrap()), Some(ty.clone()), None))
                    };
                    let selected = |sources, cells: SelectedRows| {
                        let rows = cells.len();
                        let column = Column::Selected(SelectedColumn { sources: Arc::new(sources), cells });
                        ColumnBatch::settled(vec![column], rows, memory.reserve(1024).unwrap()).unwrap()
                    };
                    let span = selected(vec![source(&[None, Some(5), Some(1), Some(2)])], SelectedRows::Span(1..4));
                    let picks = selected(
                        vec![source(&[Some(2), Some(1)]), None, source(&[Some(3), None])],
                        SelectedRows::Picks(Arc::new(vec![(0, 1), (2, 0), (1, 99), (0, 0), (2, 1), (0, 1)])),
                    );
                    let last = selected(vec![source(&[Some(4), Some(2)])], SelectedRows::Span(0..2));
                    for page in [span, picks, last] {
                        let size = block.including(&page, &[0], &types, &plan).unwrap();
                        block.append(page, size, &[0], BatchShape::Native, &mut types, &plan).unwrap();
                    }
                    let BlockSize::Flat { payload, layout: FlatLayout::General, readers: 3 } = block.size else {
                        panic!("expected nullable words or borrowed bytes with three source slots");
                    };
                    let key_bytes = FlatLayout::General.key_bytes(11, 1, 0) + 3 * size_of::<SortColumn<'_>>();
                    assert_eq!(block.size.projected(11, 1, 0), sort_step::block_storage(payload, key_bytes, 11, size_of::<usize>(), 0));
                    let run = block.order(&plan, &[0], BatchShape::Native, &types).unwrap();
                    let mut expected = if descending { vec![0, 9, 4, 2, 6, 10, 1, 3, 8] } else { vec![1, 3, 8, 2, 6, 10, 4, 9, 0] };
                    if nulls_first { expected.splice(..0, [5, 7]); } else { expected.extend([5, 7]); }
                    assert_eq!(run.order.as_slice(), expected);
                }
            }
        }
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn a_selected_sort_checks_unused_sources_and_the_last_offset_before_admission() {
        use rtdb_columnar::SelectedColumn;
        let memory = MemoryBudget::new(1 << 20);
        let plan = integer_plan(&memory);
        let types = KeyTypes::declared(&plan).unwrap();
        let source = |array: arrow_array::ArrayRef, ty: ScalarType| {
            let ty = LogicalType::Scalar(ty);
            Some((array, Arc::new(rtdb_columnar::to_field("key", &ty).unwrap()), Some(ty), None))
        };
        let number = source(Arc::new(arrow_array::Int64Array::from(vec![8, 4])), ScalarType::I64);
        let text = source(Arc::new(arrow_array::StringArray::from(vec!["four"])), ScalarType::Utf8);
        for (extra, offset) in [(text, 1), (number.clone(), 2)] {
            let column = SelectedColumn::new(vec![number.clone(), extra], Arc::new(vec![(0, 0), (0, offset)]));
            let page = ColumnBatch::settled(vec![Column::Selected(column)], 2, memory.reserve(1024).unwrap()).unwrap();
            assert!(flat_batch(&page, &[0], &types, FlatLayout::DenseWords, 0, plan.work.as_ref()).unwrap().is_none());
        }
    }

    #[test]
    fn a_null_page_widens_all_earlier_words_before_the_spill_decision() {
        let memory = MemoryBudget::new(1 << 20);
        let plan = integer_plan(&memory);
        let mut types = KeyTypes::declared(&plan).unwrap();
        let mut block = Block::new(&memory).unwrap();
        let first = page(&[3, 1, 2], &memory);
        let size = block.including(&first, &[0], &types, &plan).unwrap();
        assert!(matches!(size, BlockSize::Flat { layout: FlatLayout::DenseWords, .. }));
        block.append(first, size, &[0], BatchShape::Native, &mut types, &plan).unwrap();
        let next = ColumnBatch::from_rows(&[vec![Value::Null]], &memory).unwrap();
        let size = block.including(&next, &[0], &types, &plan).unwrap();
        let BlockSize::Flat { payload, layout: FlatLayout::General, readers: 0 } = size else { panic!("expected nullable words") };
        assert_eq!(size.projected(4, 1, 0), sort_step::block_storage(
            payload, FlatLayout::General.key_bytes(4, 1, 0), 4, size_of::<usize>(), 0,
        ));
        block.append(next, size, &[0], BatchShape::Native, &mut types, &plan).unwrap();
        let run = block.order(&plan, &[0], BatchShape::Native, &types).unwrap();
        assert_eq!(run.order.as_slice(), [1, 2, 0, 3]);
    }

    #[test]
    fn a_late_mixed_page_reprices_all_keys_and_keeps_exact_numeric_order() {
        let memory = MemoryBudget::new(1 << 20);
        let plan = integer_plan(&memory);
        let mut types = KeyTypes::declared(&plan).unwrap();
        let mut block = Block::new(&memory).unwrap();
        let first = page(&[9_007_199_254_740_993, 1], &memory);
        let next = ColumnBatch::from_rows(&[vec![Value::F64(9_007_199_254_740_992.0)], vec![Value::I64(1)]], &memory).unwrap();
        let full = [&first, &next].into_iter().map(|batch| sort_input_bytes(batch, &[0], plan.work.as_ref()).unwrap()).sum::<usize>();
        let size = block.including(&first, &[0], &types, &plan).unwrap();
        assert!(matches!(size, BlockSize::Flat { layout: FlatLayout::DenseWords, .. }));
        block.append(first, size, &[0], BatchShape::Native, &mut types, &plan).unwrap();
        let size = block.including(&next, &[0], &types, &plan).unwrap();
        assert!(matches!(size, BlockSize::Structural(bytes) if bytes == full));
        block.append(next, size, &[0], BatchShape::Native, &mut types, &plan).unwrap();
        let run = block.order(&plan, &[0], BatchShape::Native, &types).unwrap();
        assert_eq!(run.order.as_slice(), [1, 3, 2, 0]);
    }

    #[tokio::test]
    #[ignore = "local release measurement of full block ordering and output"]
    async fn profile_full_block_order() {
        profile_block_order(None).await;
    }

    #[tokio::test]
    #[ignore = "local release measurement of bounded ordering and output"]
    async fn profile_top_100_order() {
        profile_block_order(Some(100)).await;
    }

    async fn profile_block_order(fetch: Option<usize>) {
        const ROWS: usize = 65_536;
        const PAGE_ROWS: usize = 2048;
        for (name, ty) in [("integer", ScalarType::I64), ("text", ScalarType::Utf8), ("ties", ScalarType::I64)] {
            let value = |i: usize| ((i as u64).wrapping_mul(0x9e3779b97f4a7c15) >> 32) as i64;
            // Top-K compacts the surviving rows. Carry their original ordinals through compaction.
            let types = [ty, ScalarType::I64].into_iter().chain(fetch.map(|_| ScalarType::I64));
            let fields: Vec<_> = types.enumerate().map(|(i, ty)| rtdb_plan::Field {
                id: rtdb_plan::ColumnId(i as u32), name: format!("k{i}"), qualifier: None, qualified_only: false,
                unnamed: false, data_type: LogicalType::Scalar(ty),
            }).collect();
            let schema = Schema::new(fields.clone()).unwrap();
            let width = if name == "ties" { 2 } else { 1 };
            let order: Vec<_> = fields[..width].iter().enumerate().map(|(i, field)| SortExpr {
                expr: field.expression(), descending: i == 1, nulls_first: false,
            }).collect();
            let mut expected: Vec<_> = (0..ROWS).collect();
            expected.sort_by_key(|&i| if name == "ties" { (value(i) % 8, -(value(i) % 127)) } else { (value(i), 0) });
            expected.truncate(fetch.unwrap_or(ROWS));
            let source = MemoryBudget::new(1 << 28);
            let pages: Vec<_> = (0..ROWS).step_by(PAGE_ROWS).map(|start| {
                let rows: Vec<_> = (start..start + PAGE_ROWS).map(|i| {
                    let v = value(i);
                    let first = match name {
                        "text" => Value::Utf8(format!("customer-{v:010}")),
                        "ties" => Value::I64(v % 8),
                        _ => Value::I64(v),
                    };
                    let mut row = vec![first, Value::I64(v % 127)];
                    if fetch.is_some() { row.push(Value::I64(i as i64)); }
                    row
                }).collect();
                ColumnBatch::from_rows(&rows, &source).unwrap()
            }).collect();
            let mut samples = Vec::new();
            let mut output_samples = Vec::new();
            for run in 0..8 {
                let memory = MemoryBudget::new(1 << 28);
                let input = Pages {
                    pages: pages.iter().map(|page| (page.try_clone(&memory).unwrap(), None)).collect(),
                    remaining: None,
                    polls: Arc::new(AtomicUsize::new(0)),
                };
                let mut sort = BatchSort::new(BatchInput::native(Box::new(input)), schema.clone(), order.clone(),
                    Arc::new(TestWork(Arc::clone(&memory), "UTC")), 0, fetch.map_or(u64::MAX, |n| n as u64)).unwrap().in_memory();
                let input = sort.input.take().unwrap();
                let start = std::time::Instant::now();
                let Sorted::Memory(mut block) = sort.sort(input).await.unwrap() else { panic!("unexpected spill") };
                let elapsed = start.elapsed();
                if fetch.is_none() { assert_eq!(block.order.as_slice(), expected); }
                if run != 0 { samples.push(elapsed); }
                let order_peak = memory.peak_bytes();
                let mut emitted = 0;
                let mut output_time = std::time::Duration::ZERO;
                loop {
                    let start = std::time::Instant::now();
                    let page = block.next(&sort.plan, &sort.projection, PAGE_ROWS).unwrap();
                    output_time += start.elapsed();
                    let Some(page) = page else { break };
                    assert_eq!(page.columns.len(), fields.len());
                    for row in 0..page.len {
                        let input = expected[emitted];
                        for (column, source) in page.columns.iter().zip(&pages[input / PAGE_ROWS].columns) {
                            assert_eq!(column.value(row).unwrap(), source.value(input % PAGE_ROWS).unwrap());
                        }
                        emitted += 1;
                    }
                }
                assert_eq!(emitted, expected.len());
                if run != 0 { output_samples.push(output_time); }
                drop(block);
                assert_eq!(memory.used_bytes(), 0);
                if run == 7 {
                    samples.sort_unstable();
                    output_samples.sort_unstable();
                    println!("{name}: median={:?} peak={order_peak} samples={samples:?}", samples[3]);
                    println!("{name} output: median={:?} peak={} samples={output_samples:?}", output_samples[3], memory.peak_bytes());
                }
            }
        }
    }

    #[test]
    fn a_retained_block_needs_its_threshold_or_a_bound_on_every_missing_row() {
        use batches_step::{block_bound_source, should_prune_retained_block, top_k_retained_rows};
        let retained = top_k_retained_rows(3, 100, 8);
        assert_eq!(retained, Some(8));
        assert_eq!(top_k_retained_rows(5, 100, 8), Some(10));
        assert_eq!(top_k_retained_rows(usize::MAX, usize::MAX, 8), Some(usize::MAX));
        assert_eq!(block_bound_source(7, 0, None, retained, 3, 3), Some(7));
        assert_eq!(block_bound_source(7, 0, None, retained, 2, 3), None);
        assert_eq!(block_bound_source(7, 1, None, retained, 3, 3), None);
        assert_eq!(block_bound_source(7, 0, Some(0), retained, 3, 3), None);
        assert_eq!(block_bound_source(7, 0, None, None, 3, 3), None);
        assert!(!should_prune_retained_block(None, true, 8, true));
        assert!(!should_prune_retained_block(retained, true, 8, false));
        assert!(!should_prune_retained_block(retained, false, 7, true));
        assert!(should_prune_retained_block(retained, false, 8, true));
        assert!(should_prune_retained_block(retained, true, 3, true));
    }

    #[test]
    fn a_semantic_run_closes_after_the_batch_that_crosses_the_boundary() {
        use batches_step::{semantic_page_row_count, semantic_slice_step, track_semantic_batch};
        let empty = SemanticRows { total: 0, completed: 0, tail: 0 };
        let exact = track_semantic_batch(Some(0), empty, 4, 4).unwrap();
        assert_eq!(exact, SemanticRows { total: 4, completed: 0, tail: 4 });
        let closed = track_semantic_batch(Some(0), exact, 3, 4).unwrap();
        assert_eq!(closed, SemanticRows { total: 7, completed: 1, tail: 0 });
        assert_eq!(semantic_page_row_count(closed, 4), 7);
        let partial = track_semantic_batch(Some(0), closed, 1, 4).unwrap();
        assert_eq!(semantic_page_row_count(partial, 4), 5);
        let second = track_semantic_batch(Some(0), partial, 4, 4).unwrap();
        assert_eq!(semantic_page_row_count(second, 4), 5);
        assert_eq!(track_semantic_batch(None, second, usize::MAX, 4), Some(second));
        assert_eq!(track_semantic_batch(Some(0), second, usize::MAX, 4), None);
        let first = semantic_slice_step(2, 9, 3, 5);
        assert_eq!((first.count, first.next_offset, first.has_pending), (2, 4, true));
        let rest = semantic_slice_step(first.next_offset, 9, 0, 5);
        assert_eq!((rest.count, rest.next_offset, rest.has_pending), (5, 9, false));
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
        for (remaining, preserve, expected_polls) in [
            (None, false, 3), (bound(3), false, 3), (bound(4), false, 1), (bound(4), true, 3),
        ] {
            let polls = Arc::new(AtomicUsize::new(0));
            let pages = Pages {
                pages: VecDeque::from([(page(&[3, 1, 2], &memory), remaining), (page(&[4, 5], &memory), None)]),
                remaining: None,
                polls: Arc::clone(&polls),
            };
            let sort = BatchSort::new(BatchInput::native(Box::new(pages)), schema.clone(), order.clone(), Arc::new(TestWork(Arc::clone(&memory), "UTC")), 1, 3).unwrap();
            let mut sort = if preserve { sort.preserving_pages() } else { sort };
            let types = KeyTypes::declared(&sort.plan).unwrap();
            assert_eq!(sort.init_top_k(3, Some(100), &types).unwrap().is_some(), !preserve);
            drop(types);
            let result = sort.next_batch().await.unwrap().unwrap();
            assert_eq!(sort.semantic_page_rows, preserve.then_some(5));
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
        let bound = OrderBound::new(OrderKey::Float(rtdb_storage_encoding::order::TotalF64::new(f64::INFINITY)),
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
                self.0.take().map(Some).ok_or_else(super::super::super::errors::cancelled)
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
        assert_eq!(error.code, super::super::super::errors::QUERY_CANCELLED);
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
