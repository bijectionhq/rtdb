#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod aggregate_step;
pub(super) use aggregate_step::selection_reused;

use super::{BatchInput, BatchShape};
use std::{collections::BTreeSet, mem::size_of, sync::Arc};

use arrow_buffer::BooleanBufferBuilder;
use async_trait::async_trait;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_lang::aggregate::SpatialAggregate;
use rtdb_storage_encoding::numeric::number;
use rtdb_plan::{AggregateExpr, AggregateFunction, Binder, NamedExpr, PercentileFraction, PercentileKind, Schema};
use {rtdb_storage_encoding::{logical::{IntervalUnit, LogicalType, ScalarType, TimeUnit}, value::Value}, rtdb_value::error::Result};

use rtdb_columnar::{BatchCursor, Column, ColumnBatch};
use super::{
    AggregateTypes, percentile_ranks, validate_aggregate_input,
};
use super::grouped::{GroupMapping, GroupStates, Rows, ScalarGroups, count_is_present, state_at};
use rtdb_columnar::PredicateSelection;
#[cfg(test)]
use super::{decimal128_value, vector_float};
#[cfg(test)]
use rtdb_plan::EmissionMode;
use super::keys::{BatchKeyIndex, KeyColumns, compact_group_key_columns};
use super::morsel::MorselConfig;
use super::aggregate_rules::shows_list;
use super::group_admission::Admission;
use super::group_table::GroupIndex;
use super::vectorized_agg::{
    ParallelAggTarget, TargetState, VectorizedAccumulator, try_accumulate_counts,
    try_accumulate_global_parallel, try_accumulate_grouped_parallel,
};
use rtdb_columnar::gather::{SelectionCustody, project_columns};
use super::invalid;
use super::{hash_spill::{self, HashLayout, HashPartitions, HashWriter}, spill::SpillAccess};

pub trait AggregateSchema: Send + Sync {
    fn schema(&self) -> &Schema;
    fn aggregates(&self) -> Result<&[AggregateTypes]>;
}

pub use super::operator_work::AggregateWork;
use super::operator_work::PageFilters;

pub struct AggregateCursor<W: AggregateWork> {
    input: Option<BatchInput>,
    partitions: Option<(HashPartitions<1>, BatchShape)>,
    schema: Schema, groups: Vec<NamedExpr>, aggregates: Vec<AggregateExpr>,
    filters: Vec<Option<Arc<rtdb_eval::Program>>>,
    runtime: Arc<dyn AggregateSchema>, execution: W,
    morsel_config: MorselConfig,
}

/// Identity of a bound program authorizes reuse of its selection only within one page.
/// Share consecutive, identical filters in one pass so only one mask ever needs to be held.
fn bind_aggregate_filters(aggregates: &[AggregateExpr], schema: &Schema) -> Result<Vec<Option<Arc<rtdb_eval::Program>>>> {
    let mut bound: Vec<Option<Arc<rtdb_eval::Program>>> = Vec::with_capacity(aggregates.len());
    let mut previous = None;
    for aggregate in aggregates {
        let Some(expr) = &aggregate.filter else {
            previous = None;
            bound.push(None);
            continue;
        };
        if previous == Some(expr) && let Some(Some(program)) = bound.last() {
            let shared = Arc::clone(program);
            bound.push(Some(shared));
            continue;
        }
        let program = rtdb_eval::Program::bind_builtin(expr, schema)?;
        previous = aggregate_step::filter_shared(program.draws(), expr.is_volatile()).then_some(expr);
        bound.push(Some(Arc::new(program)));
    }
    Ok(bound)
}

struct ReducedGroups {
    keys: ColumnBatch,
    columns: Vec<AggregateColumn>,
    _reservation: Arc<rtdb_budget::memory::MemoryReservation>,
}
struct GroupSpill {
    layout: HashLayout,
    access: SpillAccess,
    limit: usize,
    baseline: usize,
    writer: Option<HashWriter>,
}

/// Until the first change of destination, the whole page goes to the same place.
enum AdmittedRows {
    Whole,
    Deferred,
    Mixed { bits: BooleanBufferBuilder, charge: Arc<MemoryReservation> },
}

impl AdmittedRows {
    fn record(&mut self, row: usize, keep: bool, len: usize, memory: &Arc<MemoryBudget>) -> Result<()> {
        let prior = match self {
            Self::Whole => true,
            Self::Deferred => false,
            Self::Mixed { bits, .. } => {
                bits.append(keep);
                return Ok(());
            }
        };
        match aggregate_step::uniform_destination(prior, row, keep) {
            Some(true) => *self = Self::Whole,
            Some(false) => *self = Self::Deferred,
            None => {
                let charge = memory.reserve(PredicateSelection::bitmap_bound(len))?;
                let mut bits = BooleanBufferBuilder::new(len);
                bits.append_n(row, prior);
                bits.append(keep);
                *self = Self::Mixed { bits, charge };
            }
        }
        Ok(())
    }
}

impl GroupSpill {
    async fn append(&mut self, batch: ColumnBatch, context: &impl AggregateWork) -> Result<()> {
        let writer = match &mut self.writer {
            Some(writer) => writer,
            empty => empty.insert(HashWriter::new(self.layout.clone(), &self.access, context.memory()).await?),
        };
        writer.append(batch, context).await
    }
}

impl<W: AggregateWork> AggregateCursor<W> {
    fn resolve_fraction(fraction: &mut PercentileFraction, execution: &W) -> Result<()> {
        if let PercentileFraction::Integer(value) = *fraction { *fraction = PercentileFraction::Literal(value as f64); }
        if let PercentileFraction::Parameter { index } = *fraction {
            let _scratch = execution.memory().reserve(4096)?;
            let value = execution.parameter(index)?.unwrap_or(&Value::Null);
            let resolved = number(value).ok_or_else(|| rtdb_value::error::Anomaly::from_code(rtdb_lang::errors::EXPECTED_NUMBER, "Percentile fraction parameter must be a number").with_context("param", serde_json::json!(format!("?_{}", index))))?;
            *fraction = PercentileFraction::Literal(resolved);
        }
        if let PercentileFraction::Literal(value) = *fraction && !(0.0..=1.0).contains(&value) {
            return Err(rtdb_value::error::Anomaly::from_code(super::errors::PERCENTILE_FRACTION_OUT_OF_RANGE, format!("percentile fraction must be between 0 and 1, got: {}", rtdb_scalar::float_text::java_f64_text(value))).with_context("fraction", serde_json::json!(value)));
        }
        Ok(())
    }

    pub fn from_batches(input: BatchInput, schema: Schema, groups: Vec<NamedExpr>, mut aggregates: Vec<AggregateExpr>, runtime: Arc<dyn AggregateSchema>, execution: W) -> Result<Self> {
        if !aggregate_step::factory_count_matches(runtime.aggregates()?.len(), aggregates.len()) { return Err(invalid(super::errors::RUNTIME_PLAN, "Aggregate factories disagree with their expressions")); }
        for aggregate in &mut aggregates {
            if let AggregateFunction::Percentile { fraction, .. } = &mut aggregate.function {
                Self::resolve_fraction(fraction, &execution)?;
            }
        }
        let filters = bind_aggregate_filters(&aggregates, &schema)?;
        Ok(Self { input: Some(input), partitions: None, schema, groups, aggregates, filters, runtime, execution, morsel_config: MorselConfig::default() })
    }

    /// Overrides the morsel-driven intra-query parallelism configuration for this aggregate cursor.
    #[cfg(test)]
    pub fn with_morsel_config(mut self, config: MorselConfig) -> Self {
        self.morsel_config = config;
        self
    }
    fn group_positions(schema: &Schema, groups: &[NamedExpr]) -> Option<Vec<usize>> {
        let mut positions = Vec::new();
        for group in groups {
            let rtdb_plan::Expr::Column { id, .. } = &group.expr else { return None };
            positions.push(schema.position(*id)?);
        }
        Some(positions)
    }

    fn positions(schema: &Schema, groups: &[NamedExpr], aggregates: &[AggregateExpr]) -> Option<Vec<usize>> {
        let mut positions = Self::group_positions(schema, groups)?;
        let mut arguments = BTreeSet::new();
        let mut add_argument = |argument: &rtdb_plan::Expr| {
            let position = argument_position(argument, schema).ok()?;
            if arguments.insert(position) { positions.push(position); }
            Some(())
        };
        for aggregate in aggregates {
            if aggregate_step::collection_step(aggregate.function.id()) {
                for order in &aggregate.order_by {
                    add_argument(&order.expr)?;
                }
            }
            if let Some(argument) = &aggregate.argument { add_argument(argument)?; }
        }
        Some(positions)
    }

    fn validate_inputs(&self) -> Result<()> {
        for (aggregate, types) in self.aggregates.iter().zip(self.runtime.aggregates()?) {
            validate_aggregate_input(aggregate, types)?;
        }
        Ok(())
    }

    async fn reduce_global(&mut self, input: BatchInput) -> Result<(Vec<AggregateColumn>, Arc<rtdb_budget::memory::MemoryReservation>)> {
        let BatchInput { mut batches, shape } = input;
        let (mut columns, reservation) = self.accumulators()?;
        let positions = Self::positions(&self.schema, &self.groups, &self.aggregates);
        while let Some(batch) = batches.next_batch().await? {
            let mapping = GroupMapping::Global(batch.len);
            let positions = positions.as_ref().ok_or_else(|| invalid(super::errors::AGGREGATE_INPUT, "A batch input reached an aggregate that reads whole rows"))?;
            let rows = Rows::columns(&batch, positions, shape, &self.execution)?;
            self.execution.check_cancelled()?;
            if aggregate_step::global_parallel(self.morsel_config.should_parallelize(batch.len), columns.len())
                && let Some(mut targets) = parallel_targets(&mut columns, &self.aggregates, &self.filters, &self.schema)
            {
                self.validate_inputs()?;
                if try_accumulate_global_parallel(&batch, &mut targets, &self.execution, self.morsel_config)? { continue; }
            }
            self.accumulate_page(&mut columns, rows, mapping, 1)?;
        }
        Ok((columns, reservation))
    }

    fn accumulate_page(&self, columns: &mut [AggregateColumn], rows: Rows<'_>, mapping: GroupMapping<'_>, groups: usize) -> Result<()> {
        let mut filters = PageFilters::new(rows.batch, &self.execution);
        for (((column, aggregate), filter), types) in columns.iter_mut().zip(&self.aggregates).zip(&self.filters).zip(self.runtime.aggregates()?) {
            let selection = filters.select(filter.as_deref())?;
            column.aggregate(rows, mapping, groups, aggregate, selection, types, &self.schema, &self.execution)?;
        }
        Ok(())
    }

    fn accumulators(&self) -> Result<(Vec<AggregateColumn>, Arc<rtdb_budget::memory::MemoryReservation>)> {
        let bytes = self.aggregates.len().checked_mul(std::mem::size_of::<AggregateColumn>())
            .ok_or_else(|| invalid(super::errors::AGGREGATE_SIZE, "Aggregate column container overflow"))?;
        let reservation = self.execution.memory().reserve(bytes)?;
        let columns = self.aggregates.iter()
            .zip(self.runtime.aggregates()?)
            .map(|(aggregate, types)| AggregateColumn::new(aggregate, types, &self.schema, &self.execution))
            .collect::<Result<_>>()?;
        Ok((columns, reservation))
    }

    async fn select_admitted(batch: ColumnBatch, admitted: AdmittedRows,
        spill: Option<&mut GroupSpill>, context: &W) -> Result<Option<ColumnBatch>> {
        let (bits, charge) = match admitted {
            AdmittedRows::Whole => return Ok(Some(batch)),
            AdmittedRows::Deferred => {
                let spill = spill.ok_or_else(|| super::broken("A grouping without a spill deferred a key"))?;
                spill.append(batch, context).await?;
                return Ok(None);
            }
            AdmittedRows::Mixed { bits, charge } => (bits, charge),
        };
        let memory = context.memory();
        let spill = spill.ok_or_else(|| super::broken("A grouping without a spill deferred a key"))?;
        let selection = PredicateSelection::settled(bits.build(), charge)?;
        selection.validate_len(batch.len)?;
        let deferred = {
            let charge = memory.reserve(PredicateSelection::bitmap_bound(batch.len))?;
            let mask = PredicateSelection::settled(!selection.mask().values(), charge)?;
            batch.try_clone(memory)?.select_predicate(&mask, memory)?
        };
        spill.append(deferred, context).await?;
        batch.select_predicate(&selection, memory).map(Some)
    }

    async fn finish_spill(spill: Option<GroupSpill>, context: &W) -> Result<Option<HashPartitions<1>>> {
        let memory = context.memory();
        let partitions = match spill {
            Some(GroupSpill { layout, access, limit, writer: Some(writer), .. }) => {
                let file = writer.finish(context).await?;
                Some(HashPartitions::new([file], [layout], access, limit, memory)?)
            }
            _ => None,
        };
        Ok(partitions)
    }

    fn initial_admission(spill: Option<&GroupSpill>) -> Admission {
        if spill.is_some() { Admission::Room(0) } else { Admission::Free }
    }

    fn measure_admission(admission: Admission, spill: Option<&GroupSpill>, context: &W) -> Admission {
        match spill {
            Some(spill) => admission.measured(aggregate_step::spill_room(spill.limit, context.memory().used_bytes(), spill.baseline)),
            None => admission,
        }
    }

    async fn reduce_grouped(
        &mut self, input: BatchInput, mut spill: Option<GroupSpill>,
    ) -> Result<(Option<ReducedGroups>, Option<HashPartitions<1>>)> {
        fn batch_complete<W: AggregateWork>(cursor: &AggregateCursor<W>, batch: &ColumnBatch, index: &mut GroupIndex,
            columns: &mut [AggregateColumn], admission: Admission, group_positions: &[usize],
            arguments: &[usize], shape: BatchShape) -> Result<bool> {
            if batch.len == 0 { return Ok(true); }
            if aggregate_step::group_parallel(cursor.morsel_config.should_parallelize(batch.len), admission.is_closed())
                && let GroupIndex::Vectorized(table) = index
                && let Some(mut targets) = parallel_targets(columns, &cursor.aggregates, &cursor.filters, &cursor.schema)
            {
                Rows::columns(batch, arguments, shape, &cursor.execution)?;
                cursor.validate_inputs()?;
                return try_accumulate_grouped_parallel(
                    batch, group_positions, table, &mut targets, admission.room(), &cursor.execution, cursor.morsel_config,
                );
            }
            Ok(false)
        }

        fn map_rows(index: &mut GroupIndex, batch: &ColumnBatch, shape: BatchShape, context: &impl AggregateWork,
            key_schema: &Schema, group_positions: &[usize], num_aggs: usize, admission: &mut Admission,
            mapping: &mut Vec<i32>, admitted: &mut AdmittedRows) -> Result<()> {
            let memory = context.memory();
            index.admit(batch, group_positions, key_schema, shape, context, |row, ordinal, first| {
                let bytes = if first {
                    match *admission {
                        Admission::Room(_) => group_positions.iter().try_fold(192 + 64 * num_aggs, |bytes, &position| {
                            Ok::<_, rtdb_value::error::Anomaly>(bytes.saturating_add(2usize.saturating_mul(super::column_at(batch, position)?.bound(row)?)))
                        })?,
                        Admission::Free | Admission::Closed => 0,
                    }
                } else { 0 };
                let (behind, keep) = admission.takes(first, ordinal == 0, bytes);
                *admission = behind;
                admitted.record(row, keep, batch.len, memory)?;
                if keep {
                    if !aggregate_step::ordinal_fits(ordinal) {
                        return Err(invalid(super::errors::GROUP_COUNT, "Aggregate group count exceeds the reference vector limit"));
                    }
                    if num_aggs != 0 { mapping.push(ordinal as i32); }
                }
                Ok(keep)
            })
        }

        let BatchInput { mut batches, shape } = input;
        let context = &self.execution;
        let memory = context.memory();
        let group_width = self.groups.len();
        let key_schema = Schema::new(self.runtime.schema().fields().get(..group_width)
            .ok_or_else(|| invalid(super::errors::AGGREGATE_STATE, "An aggregate schema is narrower than its keys"))?.to_vec())?;
        let positions = Self::positions(&self.schema, &self.groups, &self.aggregates).ok_or_else(|| invalid(super::errors::AGGREGATE_INPUT, "Arrow group key column is absent"))?;
        let (group_positions, arguments) = positions.split_at(group_width);
        let mut index = GroupIndex::start(&key_schema, context)?;
        let (mut columns, reservation) = self.accumulators()?;
        let mut admission = Self::initial_admission(spill.as_ref());
        loop {
            admission = Self::measure_admission(admission, spill.as_ref(), context);
            let Some(batch) = rtdb_columnar::poll_nested_batch(batches.as_mut()).await? else { break; };
            context.check_cancelled()?;
            super::keys::validate_distinct_types(&key_schema)?;
            if batch_complete(self, &batch, &mut index, &mut columns, admission, group_positions, arguments, shape)? {
                continue;
            }
            let capacity = if columns.is_empty() { 0 } else { batch.len };
            let _mapping = if capacity == 0 { None } else {
                let bytes = capacity.checked_mul(size_of::<i32>())
                    .ok_or_else(|| invalid(super::errors::AGGREGATE_SIZE, "Group mapping exceeds addressable memory"))?;
                Some(memory.reserve(bytes)?)
            };
            let mut mapping = Vec::with_capacity(capacity);
            let mut admitted = AdmittedRows::Whole;
            map_rows(&mut index, &batch, shape, context, &key_schema, group_positions,
                self.aggregates.len(), &mut admission, &mut mapping, &mut admitted)?;
            let Some(batch) = Self::select_admitted(batch, admitted, spill.as_mut(), context).await? else { continue; };
            if columns.is_empty() { continue; }
            if !aggregate_step::whole_batch(mapping.len(), batch.len) {
                return Err(super::broken("Group numbers do not cover the retained rows"));
            }
            let mapping = GroupMapping::Grouped(&mapping);
            let rows = Rows::columns(&batch, arguments, shape, context)?;
            self.accumulate_page(&mut columns, rows, mapping, index.len())?;
        }
        drop(batches);
        let partitions = Self::finish_spill(spill, context).await?;
        let keys = index.finish(&key_schema, group_width, context)?;
        let groups = keys.map(|keys| ReducedGroups { keys, columns, _reservation: reservation });
        Ok((groups, partitions))
    }
}

#[async_trait]
impl<W: AggregateWork> BatchCursor for AggregateCursor<W> {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        self.execution.check_cancelled()?;
        if let Some(input) = self.input.take() {
            if self.groups.is_empty() {
                let (columns, _reservation) = self.reduce_global(input).await?;
                let keys = ColumnBatch::settled(vec![], 1, self.execution.memory().reserve(256)?)?;
                return self.finish_groups(Some(ReducedGroups { keys, columns, _reservation })).await;
            }
            if let Some(output) = self.start_grouped(input).await? { return Ok(Some(output)); }
        }
        while let Some((partitions, shape)) = &mut self.partitions {
            let Some([batches]) = partitions.next(&self.execution).await? else { self.partitions = None; break; };
            let input = BatchInput { batches, shape: *shape };
            let (groups, _) = self.reduce_grouped(input, None).await?;
            if let Some(output) = self.finish_groups(groups).await? { return Ok(Some(output)); }
        }
        Ok(None)
    }
}

impl<W: AggregateWork> AggregateCursor<W> {
    async fn start_grouped(&mut self, input: BatchInput) -> Result<Option<ColumnBatch>> {
        let positions = Self::positions(&self.schema, &self.groups, &self.aggregates)
            .ok_or_else(|| invalid(super::errors::AGGREGATE_INPUT, "Arrow group key column is absent"))?;
        let shape = input.shape;
        let memory = self.execution.memory();
        let spill = GroupSpill {
            layout: HashLayout::groups(Arc::new(self.schema.clone()), positions.get(..self.groups.len())
                .ok_or_else(|| invalid(super::errors::AGGREGATE_INPUT, "Arrow group key column is absent"))?.into(),
                shape, self.aggregates.len()),
            access: self.execution.spill_access(), limit: hash_spill::hash_memory(memory), baseline: memory.used_bytes(),
            writer: None,
        };
        let (groups, partitions) = self.reduce_grouped(input, Some(spill)).await?;
        self.partitions = partitions.map(|partitions| (partitions, shape));
        self.finish_groups(groups).await
    }

    async fn append_result(context: &W, schema: &Schema, batch: &mut ColumnBatch, column: AggregateColumn, aggregate: &AggregateExpr,
        field: &rtdb_plan::Field, types: &AggregateTypes) -> Result<()> {
        context.check_cancelled()?;
        let mut states = match column.accumulation {
            Accumulation::Counts(mut counts) => {
                counts.ensure(batch.len)?;
                for _ in (0..batch.len).step_by(1024) {
                    context.check_cancelled()?;
                }
                let logical = field.data_type.clone();
                let field = Arc::new(rtdb_columnar::to_field(&field.name, &logical)?);
                let (counts, charge) = counts.into_parts();
                let array = Arc::new(arrow_array::Int64Array::from(counts));
                batch.append_column(Column::Arrow { array, field, logical: Some(logical) }, charge, context.memory())?;
                return Ok(());
            }
            Accumulation::Vectorized(vectorized) => {
                let (column, charge) = vectorized.finish(batch.len, field, context)?;
                batch.append_column(column, charge, context.memory())?;
                return Ok(());
            }
            Accumulation::Scalar(states) => states,
            Accumulation::Vectors(vectors) => {
                validate_collection_order(aggregate, types, schema, context)?;
                let (column, charge) = vectors.finish(batch.len, aggregate, field, context).await?;
                if charge.backing().is_empty() {
                    batch.append_column(column, charge, context.memory())?;
                } else {
                    batch.append_funded_column(column, charge, context.memory())?;
                }
                return Ok(());
            }
        };
        Self::append_scalar(context, batch, &mut states, aggregate, field, types)
    }

    fn append_scalar(context: &W, batch: &mut ColumnBatch, states: &mut ScalarGroups, aggregate: &AggregateExpr,
        field: &rtdb_plan::Field, types: &AggregateTypes) -> Result<()> {
        states.ensure(batch.len)?;
        let bytes = batch.len.checked_mul(std::mem::size_of::<Value>().max(40)).and_then(|bytes| bytes.checked_add(field.name.len()))
            .and_then(|bytes| bytes.checked_add(512)).ok_or_else(|| invalid(super::errors::AGGREGATE_SIZE, "Aggregate output exceeds addressable memory"))?;
        let reservation = context.memory().reserve(bytes)?;
        let scope = context.scope()?;
        let mut reservation = reservation;
        let lease = super::sole(&mut reservation)?;
        let mut values = Vec::with_capacity(batch.len);
        for (row, state) in states.values.iter().enumerate() {
            context.check_cancelled_at(row)?;
            let value = state.finish(aggregate, types.output_type(), &scope)?;
            lease.extend(value.retained_bytes()?)?;
            values.push(value);
            scope.reset()?;
        }
        let (column, scratch) = pack_scalar_results(&values, field, context.memory())?;
        drop((values, reservation));
        batch.append_column(column, scratch, context.memory())?;
        Ok(())
    }

    async fn finish_groups(&mut self, groups: Option<ReducedGroups>) -> Result<Option<ColumnBatch>> {
        let Some(ReducedGroups { keys: mut batch, columns, _reservation }) = groups else {
            for (aggregate, types) in self.aggregates.iter().zip(self.runtime.aggregates()?) {
                validate_collection_order(aggregate, types, &self.schema, &self.execution)?;
            }
            return Ok(None);
        };
        let schema = self.runtime.schema();
        let fields = schema.fields().get(self.groups.len()..)
            .ok_or_else(|| invalid(super::errors::AGGREGATE_STATE, "An aggregate schema is narrower than its keys"))?;
        for (((column, aggregate), field), types) in columns.into_iter().zip(&self.aggregates).zip(fields).zip(self.runtime.aggregates()?) {
            Self::append_result(&self.execution, &self.schema, &mut batch, column, aggregate, field, types).await?;
        }
        Ok(Some(batch))
    }
}

fn nullable_result(values: &[Value], logical: LogicalType) -> LogicalType {
    if values.iter().any(Value::is_null) { logical.maybe() } else { logical }
}

fn uri_results(values: &[Value]) -> bool {
    let present = values.iter().filter(|value| !value.is_null());
    present.clone().count() > 0 && present.into_iter().all(|value| matches!(value, Value::Uri(_)))
}

fn matches_declared_scalar(values: &[Value], declared: Option<&ScalarType>) -> bool {
    values.iter().filter(|value| !value.is_null()).all(|value| {
        rtdb_columnar::plain_scalar(&value.logical_type()) == declared && !value.has_calendar_object()
    })
}

fn pack_scalar_results(
    values: &[Value], field: &rtdb_plan::Field, memory: &Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    use ScalarType as S;

    let declared = rtdb_columnar::plain_scalar(&field.data_type);
    let mut name = field.name.as_str();
    let logical = match declared {
        Some(S::Uri) if uri_results(values) => {
            name = "value";
            let uri = LogicalType::Scalar(S::Uri);
            nullable_result(values, uri)
        }
        Some(S::Bool | S::I8 | S::I16 | S::I32 | S::I64 | S::U8 | S::U16 | S::U32 | S::U64
            | S::F32 | S::F64 | S::Time { .. } | S::Timestamp { .. } | S::Duration(_) | S::Decimal { .. }
            | S::DateDay | S::DateMilli) if matches_declared_scalar(values, declared) => {
                nullable_result(values, field.data_type.clone())
            }
        _ => return rtdb_columnar::pack_evaluated_column(values, memory),
    };
    let field = Arc::new(rtdb_columnar::to_field(name, &logical)?);
    let array = rtdb_columnar::copy_funded_column(&logical, values, memory)?;
    Ok((Column::Arrow { array: Arc::clone(array.array()), field, logical: Some(logical) }, memory.reserve(0)?))
}

struct AggregateColumn {
    accumulation: Accumulation,
    /// The arguments that each group of a DISTINCT aggregate has taken so far.
    distinct: Option<Box<BatchKeyIndex>>,
}

/// What the workers of a parallel pass compute, one target for each aggregate in order. `None` when one of them is DISTINCT, has
/// no flat states, or has an argument that is no column.
fn parallel_targets<'a>(
    columns: &'a mut [AggregateColumn],
    aggregates: &[AggregateExpr],
    filters: &'a [Option<Arc<rtdb_eval::Program>>],
    schema: &Schema,
) -> Option<Vec<ParallelAggTarget<'a>>> {
    columns.iter_mut().zip(aggregates).zip(filters).map(|((column, aggregate), filter)| {
        if column.distinct.is_some() { return None; }
        let state = match &mut column.accumulation {
            Accumulation::Counts(counts) => TargetState::Counts { counts, all: aggregate.function == AggregateFunction::CountStar },
            Accumulation::Vectorized(acc) => TargetState::Vectorized(acc),
            _ => return None,
        };
        let argument = aggregate.argument.as_ref().map(|argument| argument_position(argument, schema)).transpose().ok()?;
        Some(ParallelAggTarget { state, argument, filter: filter.as_deref() })
    }).collect()
}

fn kept(filter: Option<&PredicateSelection>, row: usize) -> bool {
    aggregate_step::row_kept(filter.map(|selection| selection.contains(row)))
}

/// Record first arguments in a private bitmap. The filter remains valid for the next aggregate.
#[allow(clippy::too_many_arguments)]
fn select_distinct(
    seen: &mut BatchKeyIndex, input: Rows<'_>, mapping: GroupMapping<'_>, filter: Option<&PredicateSelection>,
    argument: usize, types: &AggregateTypes, execution: &impl AggregateWork,
) -> Result<PredicateSelection> {
    let Rows { batch, shape, memory } = input;
    PredicateSelection::build(batch.len, memory, |bits| {
        let mut retained_source = None;
        let mut admitted = false;
        let positions = [argument];
        let mut typed = None;
        for (row, group) in mapping.iter().enumerate() {
            execution.check_cancelled()?;
            if !kept(filter, row) {
                bits.append(false);
                continue;
            }
            if !admitted {
                rtdb_plan::validate_equality_types(types.input(), types.input())?;
                match KeyColumns::projection(batch, &positions).bind_typed(execution) {
                    Ok(readers) => typed = readers,
                    Err(error) if error.is_memory_exhausted() => {},
                    Err(error) => return Err(error),
                }
                admitted = true;
            }
            bits.append(seen.insert_distinct_argument(batch, argument, row, group, shape, typed.as_ref(), &mut retained_source, execution)?);
        }
        seen.finish_distinct_argument(retained_source, execution)
    })
}

enum Accumulation {
    Counts(GroupStates<i64>),
    Vectorized(VectorizedAccumulator),
    Scalar(ScalarGroups),
    Vectors(CollectionVectors),
}
impl AggregateColumn {
    fn new(aggregate: &AggregateExpr, types: &AggregateTypes, schema: &Schema, execution: &impl AggregateWork) -> Result<Self> {
        // A second equal value changes no MIN or MAX, and without an argument there is nothing to compare.
        let distinct = if aggregate_step::distinct_needed(aggregate.distinct, aggregate.argument.is_some(),
            matches!(aggregate.function, AggregateFunction::Min | AggregateFunction::Max))
        {
            Some(Box::new(BatchKeyIndex::groups(execution)?))
        } else {
            None
        };
        let accumulation = match aggregate.function {
            AggregateFunction::Count | AggregateFunction::CountStar =>
                Accumulation::Counts(GroupStates::new(execution.memory())?),
            AggregateFunction::ArrayAgg | AggregateFunction::VecAgg | AggregateFunction::Percentile { .. }
            | AggregateFunction::StExtent | AggregateFunction::StCollect | AggregateFunction::StUnion | AggregateFunction::StMakeLine => {
                let order = CollectionOrder::new(aggregate, schema)?;
                Accumulation::Vectors(CollectionVectors::new(execution.memory(), order)?)
            }
            _ => {
                if distinct.is_none()
                    && let Some(vectorized) = VectorizedAccumulator::try_new(aggregate, types, execution.memory())?
                {
                    Accumulation::Vectorized(vectorized)
                } else {
                    Accumulation::Scalar(ScalarGroups::new(execution.memory())?)
                }
            }
        };
        Ok(Self { accumulation, distinct })
    }

    fn count_rows(counts: &mut GroupStates<i64>, input: Rows<'_>, mapping: GroupMapping<'_>, group_count: usize,
        aggregate: &AggregateExpr, argument: Option<usize>, mask: Option<&PredicateSelection>, execution: &impl AggregateWork) -> Result<()> {
        counts.ensure(group_count)?;
        let all = aggregate.function == AggregateFunction::CountStar;
        if !try_accumulate_counts(&mut counts.values, input.batch, mapping, all, argument, mask, execution)? {
            for (row, group) in mapping.iter().enumerate() {
                execution.check_cancelled_at(row)?;
                if kept(mask, row) && (all || count_is_present(input, row, argument)?) {
                    let count = state_at(&mut counts.values, group)?;
                    *count = count.wrapping_add(1);
                }
            }
        }
        Ok(())
    }

    fn append_vectors(vectors: &mut CollectionVectors, input: Rows<'_>, mapping: GroupMapping<'_>, group_count: usize,
        aggregate: &AggregateExpr, argument: Option<usize>, mask: Option<&PredicateSelection>, execution: &impl AggregateWork) -> Result<()> {
        let Rows { batch, shape, memory } = input;
        let argument = argument.ok_or_else(|| invalid(super::errors::AGGREGATE_STATE, "Collected aggregate argument is absent"))?;
        let present = if matches!(aggregate.function, AggregateFunction::Percentile { .. }
            | AggregateFunction::StExtent | AggregateFunction::StCollect | AggregateFunction::StUnion | AggregateFunction::StMakeLine)
        {
            Some(PredicateSelection::build(input.len(), memory, |bits| {
                for row in 0..input.len() {
                    execution.check_cancelled_at(row)?;
                    bits.append(kept(mask, row) && count_is_present(input, row, Some(argument))?);
                }
                Ok(())
            })?)
        } else {
            None
        };
        let mask = present.as_ref().or(mask);
        vectors.append(batch, argument, mapping, |row| kept(mask, row), group_count, shape, execution)
    }

    #[allow(clippy::too_many_arguments)]
    fn aggregate(
        &mut self, input: Rows<'_>, mapping: GroupMapping<'_>, group_count: usize, aggregate: &AggregateExpr,
        filter: Option<&PredicateSelection>, types: &AggregateTypes, schema: &Schema, execution: &impl AggregateWork,
    ) -> Result<()> {
        let argument = aggregate.argument.as_ref().map(|argument| argument_position(argument, schema)).transpose()?;
        let distinct = match (&mut self.distinct, argument) {
            (Some(seen), Some(argument)) => Some(select_distinct(seen, input, mapping, filter, argument, types, execution)?),
            _ => None,
        };
        validate_aggregate_input(aggregate, types)?;
        let mask = distinct.as_ref().or(filter);
        match &mut self.accumulation {
            Accumulation::Counts(counts) => {
                Self::count_rows(counts, input, mapping, group_count, aggregate, argument, mask, execution)?;
            }
            Accumulation::Vectorized(vectorized) => {
                if !vectorized.try_accumulate(input.batch, argument, mapping, mask, group_count, execution)? {
                    let placeholder = Accumulation::Scalar(ScalarGroups::new(execution.memory())?);
                    let Accumulation::Vectorized(vectorized) = std::mem::replace(&mut self.accumulation, placeholder) else {
                        return Err(super::broken("A vectorized accumulation changed its kind"));
                    };
                    let mut states = vectorized.into_scalar_groups()?;
                    states.aggregate(input, mapping, |row| kept(mask, row), group_count, argument, aggregate, types,
                        &execution.scope()?, execution, execution.timezone())?;
                    self.accumulation = Accumulation::Scalar(states);
                }
            }
            Accumulation::Scalar(states) => {
                states.aggregate(input, mapping, |row| kept(mask, row), group_count, argument, aggregate, types,
                    &execution.scope()?, execution, execution.timezone())?;
            }
            Accumulation::Vectors(vectors) => {
                Self::append_vectors(vectors, input, mapping, group_count, aggregate, argument, mask, execution)?;
            }
        }
        Ok(())
    }
}

fn validate_collection_order(aggregate: &AggregateExpr, types: &AggregateTypes, _schema: &Schema, _execution: &impl AggregateWork) -> Result<()> {
    if matches!(aggregate.function, AggregateFunction::Percentile { .. }) {
        let declared = aggregate.argument.as_ref().map_or(LogicalType::Null, rtdb_plan::Expr::data_type);
        let joined = declared.join(types.input());
        rtdb_lang::types::validate_percentile_order_types(&joined)?;
    }
    if !aggregate.order_by.is_empty() {
        for order in &aggregate.order_by {
            let ty = order.expr.data_type();
            rtdb_plan::validate_comparison_types(&ty, &ty)?;
        }
    }
    Ok(())
}

/// The selected non-null rows, in final group order. Only one group at a
/// time holds decoded geometry and its scratch lease.
struct SpatialGroups {
    operation: SpatialAggregate,
    vectors: CollectionVectors,
}

impl SpatialGroups {
    fn finish(self, groups: usize, output: &rtdb_plan::Field, execution: &impl AggregateWork) -> Result<(Column, Arc<MemoryReservation>)> {
        let memory = execution.memory();
        let mut reservation = memory.reserve(groups.saturating_mul(size_of::<Value>()))?;
        let mut values = Vec::with_capacity(groups);
        for group in 0..groups {
            execution.check_cancelled_at(group)?;
            let picks = self.vectors.groups.get(group).map_or(&[][..], Vec::as_slice);
            let rows = picks.iter().enumerate().map(|(index, &(page, row))| {
                execution.check_cancelled_at(index)?;
                let batch = self.vectors.batches.get(page).ok_or_else(|| super::broken("Spatial aggregate page is absent"))?;
                Rows { batch, shape: self.vectors.shape, memory }.value(row, Some(0))
            });
            let value = self.operation.reduce(rows, memory)?;
            super::sole(&mut reservation)?.extend(value.retained_bytes()?)?;
            values.push(value);
        }
        let logical = output.data_type.clone();
        let field = Arc::new(rtdb_columnar::to_field(&output.name, &logical)?);
        let funded = rtdb_columnar::build_funded_column(&logical, &values, memory)?;
        Ok((Column::Arrow { array: Arc::clone(funded.array()), field, logical: Some(logical) }, memory.reserve(0)?))
    }
}

struct CollectionVectors {
    batches: Vec<ColumnBatch>,
    groups: Vec<Vec<(usize, usize)>>,
    selected: usize,
    present: bool,
    reservation: Arc<rtdb_budget::memory::MemoryReservation>,
    order: Option<CollectionOrder>,
    shape: BatchShape,
}

impl CollectionVectors {
    fn new(memory: &Arc<rtdb_budget::memory::MemoryBudget>, order: Option<CollectionOrder>) -> Result<Self> {
        Ok(Self { batches: Vec::new(), groups: Vec::new(), selected: 0, present: false, reservation: memory.reserve(4096)?, order, shape: BatchShape::Native })
    }

    fn append(&mut self, batch: &ColumnBatch, position: usize, mapping: GroupMapping<'_>, selected: impl Fn(usize) -> bool + Copy, groups: usize, shape: BatchShape, context: &impl AggregateWork) -> Result<()> {
        self.present |= batch.len != 0;
        self.shape = self.shape.merge(shape);
        if let Some(order) = &self.order {
            if batch.len == 0 { return Ok(()); }
            let batch = order.page(batch, mapping, selected, context)?;
            self.account_pages(self.selected, groups)?;
            self.batches.push(batch);
            return Ok(());
        }
        self.collect(batch, position, mapping.iter().enumerate()
            .filter_map(move |(row, group)| selected(row).then_some((row, group))), groups, context)
    }

    fn collect(&mut self, batch: &ColumnBatch, position: usize, picks: impl Iterator<Item = (usize, usize)> + Clone, groups: usize, context: &impl AggregateWork) -> Result<()> {
        let count = picks.clone().count();
        if count == 0 { return Ok(()); }
        self.admit_positions(count, groups)?;
        let page = self.batches.len();
        self.batches.push(project_columns(batch, &[position], SelectionCustody::Copy, context.memory())?);
        for (row, group) in picks {
            self.push_position(group, page, row)?;
        }
        Ok(())
    }

    fn admit_positions(&mut self, count: usize, groups: usize) -> Result<()> {
        self.selected = aggregate_step::selected_total(self.selected, count)
            .ok_or_else(|| invalid(super::errors::AGGREGATE_SIZE, "List aggregate result exceeds signed Arrow offsets"))?;
        self.account_pages(self.selected, groups)?;
        self.groups.resize_with(groups, Vec::new);
        Ok(())
    }

    fn push_position(&mut self, group: usize, page: usize, row: usize) -> Result<()> {
        self.groups.get_mut(group).ok_or_else(|| invalid(super::errors::AGGREGATE_GROUP, "List aggregate group is absent"))?.push((page, row));
        Ok(())
    }

    fn account_pages(&mut self, positions: usize, groups: usize) -> Result<()> {
        let bytes = positions.checked_mul(4 * std::mem::size_of::<(usize, usize)>())
            .and_then(|bytes| bytes.checked_add(groups.checked_mul(96)?))
            .and_then(|bytes| bytes.checked_add((self.batches.len() + 1).checked_mul(4 * std::mem::size_of::<ColumnBatch>())?))
            .and_then(|bytes| bytes.checked_add(4096)).ok_or_else(|| invalid(super::errors::AGGREGATE_SIZE, "List aggregate allocation overflow"))?;
        super::sole(&mut self.reservation)?.cover(bytes)
    }

    async fn finish(mut self, groups: usize, aggregate: &AggregateExpr, output: &rtdb_plan::Field,
        execution: &impl AggregateWork) -> Result<(Column, Arc<rtdb_budget::memory::MemoryReservation>)> {
        if let AggregateFunction::Percentile { kind, fraction: PercentileFraction::Literal(fraction), descending } = aggregate.function {
            let input = aggregate.argument.as_ref().map_or(LogicalType::Nothing, rtdb_plan::Expr::data_type);
            return self.percentiles(groups, kind, fraction, descending, input, output, execution).await;
        }
        if let Some(order) = self.order.take() {
            self = order.sort(self, groups, &aggregate.order_by, execution).await?;
        }
        if let Some(operation) = aggregate.function.spatial() {
            return SpatialGroups { operation, vectors: self }.finish(groups, output, execution);
        }
        let context = execution;
        let memory = context.memory();
        let base = aggregate_step::list_bytes(groups)
            .ok_or_else(|| invalid(super::errors::AGGREGATE_SIZE, "List aggregate allocation overflow"))?;
        let _scratch = memory.reserve(base)?;
        let mut offsets = Vec::with_capacity(groups + 1);
        let mut valid = Vec::with_capacity(groups);
        let mut end = 0i32;
        offsets.push(0);
        for group in 0..groups {
            context.check_cancelled_at(group)?;
            let rows = self.groups.get(group).map_or(&[][..], Vec::as_slice);
            end += rows.len() as i32;
            offsets.push(end);
            valid.push(shows_list(rows.len(), aggregate.function == AggregateFunction::VecAgg, self.present));
        }
        let picks = self.groups.iter().flatten().copied();
        super::list_collection::collect_lists_from_rows(&self.batches, picks, self.selected, offsets, valid, output, memory)
    }

    fn borrow_winners(continuous: bool, output: &rtdb_plan::Field) -> bool {
        aggregate_step::borrow_winner(continuous, match rtdb_columnar::plain_scalar(&output.data_type) {
            None | Some(ScalarType::Keyword | ScalarType::Uri | ScalarType::Utf8 | ScalarType::Binary
                | ScalarType::Interval(IntervalUnit::MonthDayNano) | ScalarType::IntervalMonthDayMicro) => true,
            _ => false,
        })
    }

    async fn ranked_rows(rows: Vec<(usize, usize)>, batches: &Arc<Vec<ColumnBatch>>, shape: BatchShape,
        ranking: Option<PercentileRanking>, descending: bool, low: u64, high: u64,
        input_type: &LogicalType, zone: rtdb_storage_encoding::zone::ZoneId, reservation: &Arc<MemoryReservation>,
        execution: &impl AggregateWork) -> Result<((usize, usize), (usize, usize))> {
        let context = execution;
        let memory = context.memory();
        let read = |(batch, row): (usize, usize)| {
            Rows { batch: percentile_page(batches, batch)?, shape, memory }.value(row, Some(0))
        };
        Ok(if let [only] = rows.as_slice() {
            (*only, *only)
        } else if rows.len().saturating_mul(std::mem::size_of::<usize>()) > context.sort_options().memory_bytes {
            let input = PercentileInput {
                batches: Arc::clone(batches),
                rows: Arc::new(rows),
                work: execution.clone(),
                start: 0,
                ranking,
                shape,
                _reservation: Arc::clone(reservation),
            };
            Self::spilled_ranks(input, low, high, descending, input_type).await?
        } else {
            let row_at = |ordinal: usize| rows.get(ordinal).copied()
                .ok_or_else(|| invalid(super::errors::PERCENTILE_STATE, "Sorted percentile position is outside its group"));
            let indices = super::sort::sort_ordinals(rows.len(), context, |left, right| {
                let (left, right) = aggregate_step::ordered_pair(left, right, descending);
                let left = read(row_at(left)?)?;
                let right = read(row_at(right)?)?;
                let (left_key, right_key);
                let (left, right) = if let Some(ranking) = ranking {
                    left_key = ranking.key(left.as_ref())?;
                    right_key = ranking.key(right.as_ref())?;
                    (&left_key, &right_key)
                } else {
                    (left.as_ref(), right.as_ref())
                };
                rtdb_storage_encoding::order::compare_values(left, right, rtdb_storage_encoding::order::Direction::ASC_NULLS_LAST, zone)
            })?;
            let ranked = |rank: u64| indices.values.get(rank as usize).copied()
                .ok_or_else(|| invalid(super::errors::PERCENTILE_STATE, "A percentile rank is outside its group")).and_then(row_at);
            (ranked(low)?, ranked(high)?)
        })
    }

    fn interpolate(low: u64, high: u64, weight: f64, lower: (usize, usize), upper: (usize, usize),
        read_number: impl Fn((usize, usize)) -> Result<f64>) -> Result<Value> {
        let lower = read_number(lower)?;
        let value = if low == high {
            lower
        } else {
            let upper = read_number(upper)?;
            lower + weight * (upper - lower)
        };
        Ok(Value::F64(value))
    }

    fn record_winner(batches: &[ColumnBatch], shape: BatchShape, lower: (usize, usize), borrow_winners: bool,
        winners: &mut Vec<Option<(usize, usize)>>, values: &mut Vec<Value>, reservation: &mut Arc<MemoryReservation>,
        memory: &Arc<rtdb_budget::memory::MemoryBudget>) -> Result<()> {
        let (batch, row) = lower;
        if let Some(Some((array, field, _, row))) = super::column_at(percentile_page(batches, batch)?, 0)?.arrow_cell(row) {
            rtdb_columnar::ArrowCell { array, field, row }.physical()?.validate_decimal_precision()?;
        }
        if borrow_winners {
            winners.push(Some(lower));
        } else {
            let selected = Rows { batch: percentile_page(batches, batch)?, shape, memory }.value(row, Some(0))?;
            let value = selected.as_ref();
            let lease = super::sole(reservation)?;
            lease.extend(value.retained_bytes()?)?;
            values.push(value.clone());
        }
        Ok(())
    }

    fn reserve_percentiles(groups: usize, borrow_winners: bool, memory: &Arc<rtdb_budget::memory::MemoryBudget>)
        -> Result<Arc<MemoryReservation>> {
        let item_bytes = if borrow_winners { std::mem::size_of::<Option<(usize, usize)>>() } else { std::mem::size_of::<Value>() };
        let bytes = groups.checked_mul(item_bytes).and_then(|bytes| bytes.checked_add(512))
            .ok_or_else(|| invalid(super::errors::AGGREGATE_SIZE, "Percentile results exceed addressable memory"))?;
        memory.reserve(bytes)
    }

    fn pack_percentiles(borrow_winners: bool, batches: &[ColumnBatch], winners: &[Option<(usize, usize)>],
        values: &[Value], memory: &Arc<rtdb_budget::memory::MemoryBudget>) -> Result<(Column, Arc<MemoryReservation>)> {
        if borrow_winners {
            #[allow(clippy::indexing_slicing, reason = "The rows of a group name only pages of `batches`.")]
            let source = |batch: usize| &batches[batch];
            rtdb_columnar::gather_nullable_column(source, winners, 0, memory)
        } else {
            rtdb_columnar::pack_evaluated_column(values, memory)
        }
    }

    async fn percentiles(self, groups: usize, kind: PercentileKind, fraction: f64, descending: bool, input_type: LogicalType,
        output: &rtdb_plan::Field, execution: &impl AggregateWork) -> Result<(Column, Arc<rtdb_budget::memory::MemoryReservation>)> {
        let context = execution;
        let memory = context.memory();
        let continuous = kind == PercentileKind::Continuous;
        let borrow_winners = Self::borrow_winners(continuous, output);
        let mut reservation = Self::reserve_percentiles(groups, borrow_winners, memory)?;
        let (owned, borrowed) = aggregate_step::result_capacities(borrow_winners, groups);
        let mut values = Vec::with_capacity(owned);
        let mut winners = Vec::with_capacity(borrowed);
        let batches = Arc::new(self.batches);
        let positions = self.groups.into_iter().chain(std::iter::repeat_with(Vec::new));
        let read = |(batch, row): (usize, usize)| {
            Rows { batch: percentile_page(&batches, batch)?, shape: self.shape, memory }.value(row, Some(0))
        };
        let read_number = |position: (usize, usize)| -> Result<f64> {
            let cell = read(position)?;
            number(cell.as_ref()).ok_or_else(|| invalid(super::errors::PERCENTILE_INPUT, "Continuous percentile requires numeric values"))
        };
        let zone = rtdb_storage_encoding::zone::ZoneId::parse(context.timezone())?;
        let ranking = PercentileRanking::for_input(&input_type);
        for (group, rows) in positions.take(groups).enumerate() {
            context.check_cancelled_at(group)?;
            if rows.is_empty() {
                if borrow_winners { winners.push(None); } else { values.push(Value::Null); }
                continue;
            }
            let (low, high, weight) = percentile_ranks(kind, fraction, rows.len())?;
            let (lower, upper) = Self::ranked_rows(rows, &batches, self.shape, ranking, descending, low, high,
                &input_type, zone, &self.reservation, execution).await?;
            if continuous {
                values.push(Self::interpolate(low, high, weight, lower, upper, &read_number)?);
            } else {
                Self::record_winner(&batches, self.shape, lower, borrow_winners,
                    &mut winners, &mut values, &mut reservation, memory)?;
            }
        }
        let result = Self::pack_percentiles(borrow_winners, &batches, &winners, &values, memory);
        drop(reservation);
        result
    }

    async fn spilled_ranks<W: AggregateWork>(input: PercentileInput<W>, low: u64, high: u64,
        descending: bool, ty: &LogicalType) -> Result<((usize, usize), (usize, usize))> {
        use super::sort::BatchSort;
        use rtdb_plan::SortExpr;

        let mut binder = Binder::default();
        let ranked_type = input.ranking.map_or_else(|| ty.clone(), PercentileRanking::logical_type);
        let key = binder.field("value", None, ranked_type)?;
        let ordinal = binder.field("position", None, LogicalType::Scalar(ScalarType::I64))?;
        let schema = Schema::new(vec![key.clone(), ordinal])?;
        let rows = Arc::clone(&input.rows);
        let order = vec![SortExpr { expr: key.expression(), descending, nulls_first: false }];
        let work = input.work.sort_work();
        let shape = input.shape;
        let mut sorted = BatchSort::new(BatchInput { batches: Box::new(input), shape }, schema, order, work, low, high + 1)?;
        let mut first = None;
        let mut last = None;
        while let Some(batch) = sorted.next_batch().await? {
            for row in 0..batch.len {
                let Value::I64(ordinal) = super::column_at(&batch, 1)?.value(row)? else {
                    return Err(invalid(super::errors::PERCENTILE_STATE, "Sorted percentile position is absent"));
                };
                let value = rows.get(ordinal as usize).copied()
                    .ok_or_else(|| invalid(super::errors::PERCENTILE_STATE, "Sorted percentile position is outside its group"))?;
                first.get_or_insert(value);
                last = Some(value);
            }
        }
        first.zip(last).ok_or_else(|| invalid(super::errors::PERCENTILE_STATE, "Sorted percentile has no ranks"))
    }
}

fn percentile_page(batches: &[ColumnBatch], page: usize) -> Result<&ColumnBatch> {
    batches.get(page).ok_or_else(|| invalid(super::errors::PERCENTILE_STATE, "A percentile row names an absent page"))
}

/// Percentile-specific comparison keys. The selected row still supplies the exact result.
#[derive(Clone, Copy)]
enum PercentileRanking {
    Timestamp(TimeUnit),
    MonthDay,
}

impl PercentileRanking {
    fn for_input(input: &LogicalType) -> Option<Self> {
        let legs = input.legs();
        let present = || legs.iter().filter(|ty| **ty != LogicalType::Null);
        if present().count() > 0 && present().all(|ty| matches!(ty, LogicalType::Scalar(
            ScalarType::Interval(IntervalUnit::MonthDayNano) | ScalarType::IntervalMonthDayMicro)))
        {
            return Some(Self::MonthDay);
        }
        Self::timestamp_ranking(present)
    }

    fn timestamp_ranking<'a, I: Iterator<Item = &'a LogicalType>>(present: impl Fn() -> I) -> Option<Self> {
        let LogicalType::Scalar(ScalarType::Timestamp { timezone, .. }) = present().next()? else { return None; };
        let units = || present().map(|ty| match ty {
            LogicalType::Scalar(ScalarType::Timestamp { unit, timezone: zone }) if timezone.is_some() == zone.is_some() => Some(*unit),
            _ => None,
        });
        let widest = units().try_fold(TimeUnit::Second, |widest, unit| Some(widest.max(unit?)))?;
        units().any(|unit| unit != Some(widest)).then_some(Self::Timestamp(widest))
    }

    fn logical_type(self) -> LogicalType {
        LogicalType::Scalar(match self {
            Self::Timestamp(_) => ScalarType::I64,
            Self::MonthDay => ScalarType::Interval(IntervalUnit::MonthDayNano),
        })
    }

    fn key(self, value: &Value) -> Result<Value> {
        match (self, value) {
            (Self::Timestamp(target), Value::Timestamp { value, unit, .. }) => {
                return unit.rescale_ticks(*value, target).map(Value::I64);
            }
            (Self::MonthDay, Value::IntervalMonthDayMicro { months, days, nanoseconds }
                | Value::IntervalMonthDayNano { months, days, nanoseconds }) => {
                if *months != 0 {
                    return Err(invalid(rtdb_value::errors::INTERVAL_MONTHS_UNCOMPARABLE,
                        "Cannot compare month-day-micro/nano intervals when month component is non-zero."));
                }
                Some(Value::IntervalMonthDayNano { months: 0, days: *days, nanoseconds: *nanoseconds })
            }
            _ => None,
        }.ok_or_else(|| invalid(super::errors::PERCENTILE_INPUT, "Value does not match the percentile ranking type"))
    }
}

struct PercentileInput<W: AggregateWork> {
    batches: Arc<Vec<ColumnBatch>>,
    rows: Arc<Vec<(usize, usize)>>,
    work: W,
    start: usize,
    ranking: Option<PercentileRanking>,
    shape: BatchShape,
    _reservation: Arc<MemoryReservation>,
}

#[async_trait]
impl<W: AggregateWork> BatchCursor for PercentileInput<W> {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        self.work.check_cancelled()?;
        if self.start == self.rows.len() {
            return Ok(None);
        }
        let bytes_per_row = size_of::<(usize, usize)>() + size_of::<i64>();
        let run_rows = aggregate_step::run_size(self.work.sort_options().memory_bytes / bytes_per_row);
        let end = (self.start + run_rows).min(self.rows.len());
        let memory = self.work.memory();
        let rows = self.rows.get(self.start..end)
            .ok_or_else(|| invalid(super::errors::PERCENTILE_STATE, "A percentile page is outside its group"))?;
        let (column, charge) = if let Some(ranking) = self.ranking {
            let _key_reservation = memory.reserve(rows.len() * size_of::<Value>())?;
            let keys = rows.iter().map(|&(page, row)| {
                let batch = percentile_page(&self.batches, page)?;
                ranking.key(Rows { batch, shape: self.shape, memory }.value(row, Some(0))?.as_ref())
            }).collect::<Result<Vec<_>>>()?;
            rtdb_columnar::pack_evaluated_column(&keys, memory)?
        } else {
            #[allow(clippy::indexing_slicing, reason = "The rows of a group name only pages of `batches`.")]
            let source = |page: usize| &self.batches[page];
            rtdb_columnar::gather_nullable_column_iter(source, rows.iter().copied().map(Some), 0, memory)?
        };
        let mut batch = ColumnBatch::settled(vec![column], end - self.start, charge)?;
        let (column, charge) = rtdb_columnar::ordinal_column(batch.len, self.start as i64, "position", &self.work)?;
        batch.append_column(column, charge, memory)?;
        self.start = end;
        Ok(Some(batch))
    }
}

struct CollectionOrder {
    positions: Vec<usize>,
    schema: Schema,
    group: rtdb_plan::Field,
}

impl CollectionOrder {
    fn new(aggregate: &AggregateExpr, input: &Schema) -> Result<Option<Self>> {
        let ordered = aggregate_step::collection_step(aggregate.function.id());
        if !aggregate_step::ordered_collection(!aggregate.order_by.is_empty(), ordered) { return Ok(None); }
        let argument = aggregate.argument.as_ref().ok_or_else(|| invalid(super::errors::AGGREGATE_STATE, "Ordered aggregate argument is absent"))?;
        let argument = argument_position(argument, input)?;
        let mut positions = vec![argument];
        for order in &aggregate.order_by {
            let position = argument_position(&order.expr, input)?;
            if !positions.contains(&position) { positions.push(position); }
        }
        let group = Binder::after(input)?.field("_aggregate_group", None, LogicalType::Scalar(ScalarType::I64).maybe())?;
        let schema = Schema::new(positions.iter().map(|&position| super::field_at(input, position).cloned())
            .chain(std::iter::once(Ok(group.clone()))).collect::<Result<_>>()?)?;
        Ok(Some(Self { positions, schema, group }))
    }

    fn page(&self, batch: &ColumnBatch, mapping: GroupMapping<'_>, selected: impl Fn(usize) -> bool, context: &impl AggregateWork) -> Result<ColumnBatch> {
        let memory = context.memory();
        let mut output = project_columns(batch, &self.positions, SelectionCustody::Copy, memory)?;
        let bytes = aggregate_step::order_page_bytes(batch.len)
            .ok_or_else(|| invalid(super::errors::AGGREGATE_SIZE, "Ordered list aggregate group vector overflow"))?;
        let reservation = memory.reserve(bytes)?;
        let mut groups = arrow_array::builder::Int64Builder::with_capacity(batch.len);
        for (row, group) in mapping.iter().enumerate() {
            context.check_cancelled_at(row)?;
            if selected(row) { groups.append_value(group as i64); } else { groups.append_null(); }
        }
        let logical = self.group.data_type.clone();
        let field = Arc::new(rtdb_columnar::to_field(&self.group.name, &logical)?);
        output.append_column(Column::Arrow { array: Arc::new(groups.finish()), field, logical: Some(logical) }, reservation, memory)?;
        Ok(output)
    }

    fn group_at(numbers: &Column, row: usize) -> Result<Option<usize>> {
        use super::ScalarKey;
        Ok(match numbers.arrow_cell(row).and_then(ScalarKey::read) {
            Some(ScalarKey::Signed(value)) => Some(value as usize),
            Some(ScalarKey::Null) => None,
            _ => match numbers.value(row)? {
                Value::I64(value) => Some(value as usize),
                Value::Null | Value::Undefined => None,
                _ => return Err(invalid(super::errors::AGGREGATE_GROUP, "Expected a group index for an ordered aggregate")),
            },
        })
    }

    fn group_span(numbers: &Column, len: usize, context: &impl AggregateWork) -> Result<(std::ops::Range<usize>, usize)> {
        let (span, count) = if let Column::Arrow { array, .. } = numbers
            && aggregate_step::dense_groups(array.data_type() == &arrow_schema::DataType::Int64, array.null_count())
        {
            context.check_cancelled()?;
            (0..len, len)
        } else {
            let mut span = 0..0;
            let mut count = 0;
            for row in 0..len {
                context.check_cancelled_at(row)?;
                if Self::group_at(numbers, row)?.is_some() {
                    if count == 0 { span.start = row; }
                    span.end = row + 1;
                    count += 1;
                }
            }
            (span, count)
        };
        Ok((span, count))
    }

    fn ordered_rows(numbers: &Column, span: std::ops::Range<usize>, count: usize, compact: bool,
        output: &mut CollectionVectors, page: usize, context: &impl AggregateWork) -> Result<Vec<(usize, usize)>> {
        let mut rows = if compact { Vec::with_capacity(count) } else { Vec::new() };
        let mut offset = 0;
        for row in span {
            context.check_cancelled_at(row)?;
            if let Some(group) = Self::group_at(numbers, row)? {
                output.push_position(group, page, offset)?;
                if compact { rows.push((0, row)); }
                offset += 1;
            }
        }
        Ok(rows)
    }

    fn append_ordered(batch: &ColumnBatch, numbers: &Column, span: std::ops::Range<usize>, count: usize,
        output: &mut CollectionVectors, groups: usize, context: &impl AggregateWork) -> Result<()> {
        let memory = context.memory();
        output.admit_positions(count, groups)?;
        let page = output.batches.len();
        let retained = if span.len() == count { super::list_collection::retain_ordered_list_span(batch, span.clone(), memory)? } else { None };
        let _positions = if retained.is_none() {
            Some(memory.reserve(count.checked_mul(size_of::<(usize, usize)>())
                .ok_or_else(|| invalid(super::errors::AGGREGATE_SIZE, "Ordered list positions overflow"))?)?)
        } else {
            None
        };
        let rows = Self::ordered_rows(numbers, span, count, retained.is_none(), output, page, context)?;
        let arguments = match retained {
            Some(arguments) => arguments,
            None => compact_group_key_columns(batch, &rows, Some(&[0]), memory)?,
        };
        output.batches.push(arguments);
        Ok(())
    }

    async fn sort(self, input: CollectionVectors, groups: usize, order: &[rtdb_plan::SortExpr], execution: &impl AggregateWork) -> Result<CollectionVectors> {
        use super::sort::BatchSort;
        let context = execution;
        let memory = context.memory();
        let group = self.positions.len();
        let mut output = CollectionVectors::new(memory, None)?;
        output.present = input.present;
        let source = Box::new(CollectionInput { batches: input.batches.into_iter(), _reservation: input.reservation });
        let mut sorted = BatchSort::new(BatchInput { batches: source, shape: input.shape }, self.schema, order.to_vec(), execution.sort_work(), 0, i64::MAX as u64)?.in_memory();
        while let Some(batch) = sorted.next_batch().await? {
            let numbers = super::column_at(&batch, group)?;
            let (span, count) = Self::group_span(numbers, batch.len, context)?;
            if count != 0 {
                Self::append_ordered(&batch, numbers, span, count, &mut output, groups, context)?;
            }
        }
        Ok(output)
    }
}

struct CollectionInput {
    batches: std::vec::IntoIter<ColumnBatch>,
    _reservation: Arc<rtdb_budget::memory::MemoryReservation>,
}

#[async_trait]
impl BatchCursor for CollectionInput {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> { Ok(self.batches.next()) }
}


fn argument_position(argument: &rtdb_plan::Expr,schema: &Schema) -> Result<usize> {
    match argument { rtdb_plan::Expr::Column { id,.. } => schema.position(*id).ok_or_else(||invalid(super::errors::AGGREGATE_COLUMN,"Aggregate argument column is absent")),_ => Err(invalid(super::errors::AGGREGATE_COLUMN,"Aggregate argument must be projected before aggregation")) }
}

#[cfg(test)]
mod page_tests;

#[cfg(test)]
mod admission_tests {
    use super::*;
    use super::fixtures::{EmittedRelation, TestExecution, TestOptions};
    use rtdb_plan::{ColumnId, Field, Relation, RelationNode};

    #[test]
    fn only_adjacent_stable_filters_share_a_program_and_a_page_local_selection() {
        use rtdb_plan::{BinaryOp, Expr, ScalarId};

        let field = Field {
            id: ColumnId(0), name: "value".into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64),
        };
        let schema = Schema::new(vec![field.clone()]).unwrap();
        let positive = Expr::binary(BinaryOp::Gt, field.expression(), Expr::Literal(Value::I64(0)));
        let drawn = || Expr::call(ScalarId::GenRandomUuid, vec![]).unwrap();
        let random = Expr::binary(BinaryOp::Eq, drawn(), drawn());
        let aggregates = [
            Some(positive.clone()), Some(positive.clone()), None, Some(positive),
            Some(Expr::Literal(Value::Bool(false))), Some(random.clone()), Some(random),
        ].map(|filter| AggregateExpr {
            field: field.clone(), function: AggregateFunction::CountStar, argument: None, distinct: false,
            filter, order_by: vec![],
        });
        let bound = bind_aggregate_filters(&aggregates, &schema).unwrap();
        let program = |at: usize| bound[at].as_ref().unwrap();
        assert!(Arc::ptr_eq(program(0), program(1)));
        assert!(bound[2].is_none());
        assert!(!Arc::ptr_eq(program(1), program(3)));
        assert!(!Arc::ptr_eq(program(3), program(4)));
        assert!(!Arc::ptr_eq(program(5), program(6)));

        let work = TestExecution::new(TestOptions::default(), 1 << 24);
        let memory = &work.context.memory;
        for values in [[-2, 0, 3], [3, 0, -2]] {
            let rows = values.map(|value| vec![Value::I64(value)]);
            let batch = ColumnBatch::from_rows(&rows, memory).unwrap();
            let baseline = memory.used_bytes();
            let mut filters = PageFilters::new(&batch, &work);
            let first = filters.select(bound[0].as_deref()).unwrap().unwrap();
            let bits = first.mask().values().inner().as_ptr();
            assert_eq!(first.count(), 1);
            assert_eq!(first.contains(0), values[0] > 0);
            let held = memory.reserve(memory.available_bytes()).unwrap();
            let again = filters.select(bound[1].as_deref()).unwrap().unwrap();
            assert_eq!(again.mask().values().inner().as_ptr(), bits);
            assert_eq!(again.contains(2), values[2] > 0);
            drop(held);
            assert!(filters.select(None).unwrap().is_none());
            assert_eq!(memory.used_bytes(), baseline);
            assert!(filters.select(bound[4].as_deref()).unwrap().unwrap().is_empty());
        }
        let batch = ColumnBatch::from_rows(&[vec![Value::I64(1)]], memory).unwrap();
        let mut filters = PageFilters::new(&batch, &work);
        assert!(filters.select(bound[0].as_deref()).unwrap().unwrap().is_all());
        work.expressions.context.cancellation().cancel();
        assert!(filters.select(bound[1].as_deref()).is_err());
    }

    #[test]
    fn uniform_pages_need_no_mask_and_a_change_of_destination_recovers_the_prefix() {
        let len = 137;
        for first in [false, true] {
            let empty = MemoryBudget::new(0);
            let mut rows = AdmittedRows::Whole;
            for row in 0..len { rows.record(row, first, len, &empty).unwrap(); }
            assert!(matches!((rows, first), (AdmittedRows::Whole, true) | (AdmittedRows::Deferred, false)));

            for split in [1, 63, 64, 65, len - 1] {
                let memory = MemoryBudget::new(PredicateSelection::bitmap_bound(len));
                let keep = |row: usize| first != (row >= split && (row - split) % 3 == 0);
                let mut rows = AdmittedRows::Whole;
                for row in 0..len {
                    rows.record(row, keep(row), len, &memory).unwrap();
                    assert_eq!(memory.used_bytes() == 0, row < split);
                }
                let AdmittedRows::Mixed { bits, charge } = rows else { panic!() };
                let mask = PredicateSelection::settled(bits.build(), charge).unwrap();
                mask.validate_len(len).unwrap();
                for row in 0..len { assert_eq!(mask.contains(row), keep(row)); }
                drop(mask);
                assert_eq!(memory.used_bytes(), 0);
            }
        }
    }

    #[test]
    fn distinct_count_intersects_first_occurrences_and_validity_without_changing_the_filter() {
        let work = TestExecution::new(TestOptions::default(), 1 << 24);
        let memory = &work.context.memory;
        let baseline = memory.used_bytes();
        let integer = LogicalType::Scalar(ScalarType::I64);
        let field = Field {
            id: ColumnId(0), name: "value".into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: integer.clone().maybe(),
        };
        let agg = AggregateExpr {
            field: Field { id: ColumnId(1), name: "n".into(), data_type: integer, ..field.clone() },
            function: AggregateFunction::Count, argument: Some(field.expression()), distinct: true,
            filter: Some(rtdb_plan::Expr::Literal(Value::Bool(true))), order_by: vec![],
        };
        let types = super::super::reduction::aggregate_types(&agg, field.data_type.clone(), false, EmissionMode::Execution).unwrap();
        let schema = Schema::new(vec![field]).unwrap();
        let mut column = AggregateColumn::new(&agg, &types, &schema, &work).unwrap();
        let mut expected = [BTreeSet::new(), BTreeSet::new()];
        for start in [0usize, 137] {
            let rows = (start..start + 137).map(|i| {
                vec![if i % 7 == 0 { Value::Null } else { Value::I64((i % 43) as i64) }]
            }).collect::<Vec<_>>();
            let batch = ColumnBatch::from_rows(&rows, memory).unwrap();
            let input = Rows::columns(&batch, &[0], BatchShape::Native, &work).unwrap();
            let groups = (start..start + 137).map(|i| (i % 2) as i32).collect::<Vec<_>>();
            let filter = PredicateSelection::from_bits((0..137).map(|row| row % 3 != 0), memory).unwrap();
            column.aggregate(input, GroupMapping::Grouped(&groups), 2, &agg, Some(&filter), &types, &schema, &work).unwrap();
            for row in 0..137 {
                assert_eq!(filter.contains(row), row % 3 != 0);
                let i = start + row;
                if row % 3 != 0 && i % 7 != 0 { expected[i % 2].insert(i % 43); }
            }
            let Accumulation::Counts(counts) = &column.accumulation else { panic!() };
            assert_eq!(counts.values, expected.each_ref().map(|set| set.len() as i64));
        }
        drop(column);
        assert_eq!(memory.used_bytes(), baseline);
    }

    #[tokio::test]
    async fn keys_without_reductions_keep_first_seen_order() {
        let work = TestExecution::new(TestOptions::default(), 1 << 24);
        let memory = &work.context.memory;
        let baseline = memory.used_bytes();
        let field = Field {
            id: ColumnId(0), name: "key".into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64),
        };
        let schema = Schema::new(vec![field.clone()]).unwrap();
        let groups = vec![NamedExpr { expr: field.expression(), field }];
        let input = Arc::new(Relation::new(schema.clone(), RelationNode::Values { rows: vec![] }).unwrap());
        let plan = Relation::new(schema.clone(), RelationNode::Aggregate {
            input, groups: groups.clone(), aggregates: vec![],
        }).unwrap();
        let runtime = EmittedRelation::derive(Arc::new(plan), &[], memory).unwrap();
        let rows = [9, 3, 9, 7, 3].map(|key| vec![Value::I64(key)]);
        let batch = ColumnBatch::from_rows(&rows, memory).unwrap();
        let input = BatchInput::native(super::super::single_batch(Some(batch), Arc::clone(&work.context)));
        let mut cursor = AggregateCursor::from_batches(input, schema, groups, vec![], runtime, work.clone()).unwrap();
        let result = cursor.next_batch().await.unwrap().unwrap();
        assert_eq!(result.to_rows(memory).unwrap(), [rows[0].clone(), rows[1].clone(), rows[3].clone()]);
        assert!(cursor.next_batch().await.unwrap().is_none());
        drop((cursor, result));
        assert_eq!(memory.used_bytes(), baseline);
    }
}

#[cfg(test)]
pub(crate) mod fixtures;
