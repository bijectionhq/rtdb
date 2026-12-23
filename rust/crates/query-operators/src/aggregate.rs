use crate::{BatchInput, BatchShape};
use std::{collections::BTreeSet, mem::size_of, sync::Arc};

use async_trait::async_trait;
use rtdb_budget::memory::MemoryReservation;
use rtdb_lang::same_group_in_timezone;
use rtdb_value::numeric::number;
use rtdb_plan::{AggregateExpr, AggregateFunction, Binder, NamedExpr, PercentileFraction, PercentileKind, Schema};
use rtdb_value::{logical::{IntervalUnit, LogicalType, ScalarType, TimeUnit}, error::Result, value::Value};

use rtdb_columnar::{BatchCursor, Column, ColumnBatch};
use crate::keys::KeyWork;
use crate::{
    AggregateTypes, percentile_ranks, validate_aggregate_input,
};
use crate::grouped::{GroupMapping, GroupStates, Rows, ScalarGroups, count_is_present, state_at};
use rtdb_columnar::PredicateSelection;
#[cfg(test)]
use crate::{decimal128_value, vector_float};
#[cfg(test)]
use rtdb_plan::EmissionMode;
use crate::keys::{BatchKeyIndex, KeyColumns, KeyHash, compact_group_key_columns};
use crate::morsel::MorselConfig;
use crate::group_table::GroupTable;
use crate::vectorized_agg::{
    ParallelAggTarget, VectorizedAccumulator, try_accumulate_counts,
    try_accumulate_global_parallel, try_accumulate_grouped_parallel,
};
use rtdb_columnar::gather::{SelectionCustody, project_columns};
use crate::{invalid, sort::{SortOptions, SortWork}};
use crate::{hash_spill::{self, HashLayout, HashPartitions, HashWriter}, spill::SpillAccess};

pub trait AggregateSchema: Send + Sync {
    fn schema(&self) -> &Schema;
    fn aggregates(&self) -> Result<&[AggregateTypes]>;
}

#[async_trait]
pub trait AggregateWork: KeyWork + Send + Clone + 'static {
    fn parameter(&self, index: usize) -> Result<Option<&Value>>;
    fn sort_options(&self) -> SortOptions;
    fn sort_work(&self) -> Arc<dyn SortWork>;
    fn spill_access(&self) -> SpillAccess;
    /// The rows of `batch` an aggregate's bound `FILTER` program selects.
    fn filter_selection(&self, batch: &ColumnBatch, filter: &rtdb_eval::Program) -> Result<PredicateSelection>;
    async fn evaluate_constant(&self, scope: &rtdb_budget::allocation::AllocationScope, expression: &rtdb_plan::Expr) -> Result<Value>;

    fn scope(&self) -> Result<rtdb_budget::allocation::AllocationScope> { rtdb_budget::allocation::AllocationScope::new(self.memory()) }
}

pub struct AggregateCursor<W: AggregateWork> {
    input: Option<BatchInput>,
    partitions: Option<(HashPartitions<1>, BatchShape)>,
    schema: Schema, groups: Vec<NamedExpr>, aggregates: Vec<AggregateExpr>,
    /// Each aggregate's `FILTER`, bound once when the operator is built; a bind error fails the build.
    filters: Vec<Option<rtdb_eval::Program>>,
    runtime: Arc<dyn AggregateSchema>, execution: W,
    morsel_config: MorselConfig,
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

impl<W: AggregateWork> AggregateCursor<W> {
    pub fn from_batches(input: BatchInput, schema: Schema, groups: Vec<NamedExpr>, mut aggregates: Vec<AggregateExpr>, runtime: Arc<dyn AggregateSchema>, execution: W) -> Result<Self> {
        if runtime.aggregates()?.len() != aggregates.len() { return Err(invalid(crate::errors::RUNTIME_PLAN, "Aggregate factories disagree with their expressions")); }
        for aggregate in &mut aggregates {
            if let AggregateFunction::Percentile { fraction, .. } = &mut aggregate.function {
                if let PercentileFraction::Integer(value) = *fraction { *fraction = PercentileFraction::Literal(value as f64); }
                if let PercentileFraction::Parameter { index } = *fraction {
                    let _scratch = execution.memory().reserve(4096)?;
                    let value = execution.parameter(index)?.unwrap_or(&Value::Null);
                    let resolved = number(value).ok_or_else(|| rtdb_value::error::Anomaly::from_code(crate::errors::EXPECTED_NUMBER, "Percentile fraction parameter must be a number").with_context("param", serde_json::json!(format!("?_{}", index))))?;
                    *fraction = PercentileFraction::Literal(resolved);
                }
                if let PercentileFraction::Literal(value) = *fraction && !(0.0..=1.0).contains(&value) {
                    return Err(rtdb_value::error::Anomaly::from_code(crate::errors::PERCENTILE_FRACTION_OUT_OF_RANGE, format!("percentile fraction must be between 0 and 1, got: {}", rtdb_value::float_text::java_f64_text(value))).with_context("fraction", serde_json::json!(value)));
                }
            }
        }
        let filters = aggregates.iter()
            .map(|aggregate| aggregate.filter.as_ref().map(|filter| rtdb_eval::Program::bind_builtin(filter, &schema)).transpose())
            .collect::<Result<_>>()?;
        Ok(Self { input: Some(input), partitions: None, schema, groups, aggregates, filters, runtime, execution, morsel_config: MorselConfig::default() })
    }

    /// Overrides the morsel-driven intra-query parallelism configuration for this aggregate cursor.
    #[cfg(test)]
    pub fn with_morsel_config(mut self, config: MorselConfig) -> Self {
        self.morsel_config = config;
        self
    }
    fn positions(schema: &Schema, groups: &[NamedExpr], aggregates: &[AggregateExpr]) -> Option<Vec<usize>> {
        let mut positions = Vec::new();
        for group in groups {
            let rtdb_plan::Expr::Column { id, .. } = &group.expr else { return None };
            positions.push(schema.position(*id)?);
        }
        let mut arguments = BTreeSet::new();
        let mut add_argument = |argument: &rtdb_plan::Expr| {
            let position = argument_position(argument, schema).ok()?;
            if arguments.insert(position) { positions.push(position); }
            Some(())
        };
        for aggregate in aggregates {
            if aggregate.function == AggregateFunction::ArrayAgg {
                for order in &aggregate.order_by {
                    add_argument(&order.expr)?;
                }
            }
            if let Some(argument) = &aggregate.argument { add_argument(argument)?; }
        }
        Some(positions)
    }

    async fn reduce_global(&mut self, input: BatchInput) -> Result<(Vec<AggregateColumn>, Arc<rtdb_budget::memory::MemoryReservation>)> {
        let BatchInput { mut batches, shape } = input;
        let (mut columns, reservation) = self.accumulators()?;
        let positions = Self::positions(&self.schema, &self.groups, &self.aggregates);
        while let Some(batch) = batches.next_batch().await? {
            let mapping = GroupMapping::Global(batch.len);
            let positions = positions.as_ref().ok_or_else(|| invalid(crate::errors::AGGREGATE_INPUT, "A batch input reached an aggregate that reads whole rows"))?;
            let rows = Rows::columns(&batch, positions, shape, &self.execution)?;
            self.execution.check_cancelled()?;
            if self.morsel_config.should_parallelize(batch.len)
                && !columns.is_empty()
                && columns.iter().all(|c| {
                    c.distinct.is_none()
                        && matches!(c.accumulation, Accumulation::Counts(_) | Accumulation::Vectorized(_))
                })
            {
                let mut valid_inputs = true;
                for (aggregate, types) in self.aggregates.iter().zip(self.runtime.aggregates()?) {
                    validate_aggregate_input(aggregate, types)?;
                }
                let mut arg_positions = Vec::with_capacity(self.aggregates.len());
                for aggregate in &self.aggregates {
                    match aggregate.argument.as_ref().map(|arg| argument_position(arg, &self.schema)).transpose() {
                        Ok(pos) => arg_positions.push(pos),
                        Err(_) => {
                            valid_inputs = false;
                            break;
                        }
                    }
                }
                if valid_inputs {
                    let targets: Option<Vec<ParallelAggTarget<'_>>> = columns
                        .iter_mut()
                        .zip(&self.aggregates)
                        .zip(&self.filters)
                        .zip(&arg_positions)
                        .map(|(((column, aggregate), filter), &argument)| Some(match &mut column.accumulation {
                            Accumulation::Counts(counts) => ParallelAggTarget::Counts {
                                counts,
                                all: aggregate.function == AggregateFunction::CountStar,
                                argument,
                                filter: filter.as_ref(),
                            },
                            Accumulation::Vectorized(acc) => ParallelAggTarget::Vectorized {
                                acc,
                                argument,
                                filter: filter.as_ref(),
                            },
                            _ => return None,
                        }))
                        .collect::<Option<_>>();
                    if let Some(mut targets) = targets
                        && try_accumulate_global_parallel(&batch, &mut targets, &self.execution, self.morsel_config)? {
                        continue;
                    }
                }
            }
            for (((column, aggregate), filter), types) in columns.iter_mut().zip(&self.aggregates).zip(&self.filters).zip(self.runtime.aggregates()?) {
                column.aggregate(rows, mapping, 1, aggregate, filter.as_ref(), types, &self.schema, &self.execution).await?;
            }
        }
        Ok((columns, reservation))
    }

    fn accumulators(&self) -> Result<(Vec<AggregateColumn>, Arc<rtdb_budget::memory::MemoryReservation>)> {
        let bytes = self.aggregates.len().checked_mul(std::mem::size_of::<AggregateColumn>())
            .ok_or_else(|| invalid(crate::errors::AGGREGATE_SIZE, "Aggregate column container overflow"))?;
        let reservation = self.execution.memory().reserve(bytes)?;
        let columns = self.aggregates.iter()
            .zip(self.runtime.aggregates()?)
            .map(|(aggregate, types)| AggregateColumn::new(aggregate, types, &self.schema, &self.execution))
            .collect::<Result<_>>()?;
        Ok((columns, reservation))
    }

    async fn reduce_grouped(
        &mut self, input: BatchInput, mut spill: Option<GroupSpill>,
    ) -> Result<(Option<ReducedGroups>, Option<HashPartitions<1>>)> {
        enum GroupIndex {
            Vectorized(GroupTable),
            General(BatchKeyIndex),
        }

        impl GroupIndex {
            fn len(&self) -> usize {
                match self {
                    Self::Vectorized(table) => table.len(),
                    Self::General(index) => index.len(),
                }
            }
        }

        let BatchInput { mut batches, shape } = input;
        let context = &self.execution;
        let memory = context.memory();
        let group_width = self.groups.len();
        let key_schema = Schema::new(self.runtime.schema().fields().get(..group_width)
            .ok_or_else(|| invalid(crate::errors::AGGREGATE_STATE, "An aggregate schema is narrower than its keys"))?.to_vec())?;
        let positions = Self::positions(&self.schema, &self.groups, &self.aggregates).ok_or_else(|| invalid(crate::errors::AGGREGATE_INPUT, "Arrow group key column is absent"))?;
        let (group_positions, arguments) = positions.split_at(group_width);
        let mut index = match GroupTable::try_new(&key_schema, memory)? {
            Some(table) => GroupIndex::Vectorized(table),
            None => GroupIndex::General(BatchKeyIndex::groups(context)?),
        };
        let (mut columns, reservation) = self.accumulators()?;
        loop {
            let mut allowance = spill.as_ref().map(|spill| {
                if spill.writer.is_some() { 0 }
                else { spill.limit.saturating_sub(memory.used_bytes().saturating_sub(spill.baseline)) }
            });
            let Some(batch) = rtdb_columnar::poll_nested_batch(batches.as_mut()).await? else { break; };
            context.check_cancelled()?;
            crate::keys::validate_distinct_types(&key_schema)?;
            if batch.len == 0 { continue; }
            if self.morsel_config.should_parallelize(batch.len)
                && spill.as_ref().is_none_or(|s| s.writer.is_none())
                && columns.iter().all(|c| {
                    c.distinct.is_none()
                        && matches!(c.accumulation, Accumulation::Counts(_) | Accumulation::Vectorized(_))
                })
                && let GroupIndex::Vectorized(table) = &mut index
            {
                let mut valid_inputs = true;
                let mut arg_positions = Vec::with_capacity(self.aggregates.len());
                for aggregate in &self.aggregates {
                    match aggregate.argument.as_ref().map(|arg| argument_position(arg, &self.schema)).transpose() {
                        Ok(pos) => arg_positions.push(pos),
                        Err(_) => {
                            valid_inputs = false;
                            break;
                        }
                    }
                }
                if valid_inputs {
                    // Validate argument columns (O(1) for flat Arrow columns) and aggregate input types.
                    let _ = Rows::columns(&batch, arguments, shape, context)?;
                    for (aggregate, types) in self.aggregates.iter().zip(self.runtime.aggregates()?) {
                        validate_aggregate_input(aggregate, types)?;
                    }
                    let targets: Option<Vec<ParallelAggTarget<'_>>> = columns
                        .iter_mut()
                        .zip(&self.aggregates)
                        .zip(&self.filters)
                        .zip(&arg_positions)
                        .map(|(((column, aggregate), filter), &argument)| Some(match &mut column.accumulation {
                            Accumulation::Counts(counts) => ParallelAggTarget::Counts {
                                counts,
                                all: aggregate.function == AggregateFunction::CountStar,
                                argument,
                                filter: filter.as_ref(),
                            },
                            Accumulation::Vectorized(acc) => ParallelAggTarget::Vectorized {
                                acc,
                                argument,
                                filter: filter.as_ref(),
                            },
                            _ => return None,
                        }))
                        .collect::<Option<_>>();
                    if let Some(mut targets) = targets && try_accumulate_grouped_parallel(
                        &batch,
                        group_positions,
                        table,
                        &mut targets,
                        allowance,
                        context,
                        self.morsel_config,
                    )? {
                        continue;
                    }
                }
            }
            let _mapping = memory.reserve(batch.len.checked_mul(size_of::<i32>() + size_of::<bool>())
                .ok_or_else(|| invalid(crate::errors::AGGREGATE_SIZE, "Group mapping exceeds addressable memory"))?)?;
            let mut mapping = Vec::with_capacity(batch.len);
            let mut admitted = Vec::with_capacity(batch.len);
            let num_aggs = self.aggregates.len();
            let mut admit_row = |row: usize, ordinal: usize, first: bool| -> Result<bool> {
                // Once a key is deferred, freeze admissions so its later rows also go to spill.
                let keep = if let Some(allowance) = &mut allowance && first {
                    let bytes = group_positions.iter().try_fold(192 + 64 * num_aggs, |bytes, &position| {
                        Ok::<_, rtdb_value::error::Anomaly>(bytes.saturating_add(2usize.saturating_mul(crate::column_at(&batch, position)?.bound(row)?)))
                    })?;
                    let keep = ordinal == 0 || bytes <= *allowance;
                    *allowance = if keep { allowance.saturating_sub(bytes) } else { 0 };
                    keep
                } else { true };
                admitted.push(keep);
                if keep {
                    if ordinal >= i32::MAX as usize {
                        return Err(invalid(crate::errors::GROUP_COUNT, "Aggregate group count exceeds the reference vector limit"));
                    }
                    mapping.push(ordinal as i32);
                }
                Ok(keep)
            };
            let used_vectorized = match &mut index {
                GroupIndex::Vectorized(table) => {
                    table.try_admit_batch(&batch, group_positions, context, &mut admit_row)?
                }
                GroupIndex::General(_) => false,
            };
            index = match index {
                GroupIndex::Vectorized(table) if !used_vectorized => {
                    let mut general = BatchKeyIndex::groups(context)?;
                    if let Some(existing_keys) = table.into_group_keys(&key_schema)? {
                        general.admit_groups(
                            KeyColumns::from(&existing_keys),
                            BatchShape::Native,
                            context,
                            &key_schema,
                            |_, _, _| Ok(true),
                        )?;
                    }
                    GroupIndex::General(general)
                }
                index => index,
            };
            if let GroupIndex::General(general) = &mut index {
                let keys = KeyColumns::projection(&batch, group_positions);
                general.admit_groups(keys, shape, context, &key_schema, admit_row)?;
            }
            let batch = if mapping.len() == batch.len { batch } else {
                let spill = spill.as_mut().ok_or_else(|| crate::broken("A grouping without a spill deferred a key"))?;
                let deferred = PredicateSelection::build(batch.len, memory, |bits| {
                    for &keep in &admitted { bits.append(!keep); }
                    Ok(())
                })?;
                let deferred = batch.try_clone(memory)?.select_predicate(&deferred, memory)?;
                let writer = match &mut spill.writer {
                    Some(writer) => writer,
                    empty => empty.insert(HashWriter::new(spill.layout.clone(), &spill.access, memory).await?),
                };
                writer.append(deferred, context).await?;
                if mapping.is_empty() { continue; }
                let selection = PredicateSelection::build(batch.len, memory, |bits| {
                    for &keep in &admitted { bits.append(keep); }
                    Ok(())
                })?;
                batch.select_predicate(&selection, memory)?
            };
            let mapping = GroupMapping::Grouped(&mapping);
            let rows = Rows::columns(&batch, arguments, shape, context)?;
            for (((column, aggregate), filter), types) in columns.iter_mut().zip(&self.aggregates).zip(&self.filters).zip(self.runtime.aggregates()?) {
                column.aggregate(rows, mapping, index.len(), aggregate, filter.as_ref(), types, &self.schema, context).await?;
            }
        }
        drop(batches);
        let partitions = match spill {
            Some(GroupSpill { layout, access, limit, writer: Some(writer), .. }) => {
                let file = writer.finish(context).await?;
                Some(HashPartitions::new([file], [layout], access, limit, memory)?)
            }
            _ => None,
        };
        let keys = match index {
            GroupIndex::Vectorized(table) => table.into_group_keys(&key_schema)?,
            GroupIndex::General(index) => index.into_group_keys(group_width, context)?,
        };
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
            let positions = Self::positions(&self.schema, &self.groups, &self.aggregates)
                .ok_or_else(|| invalid(crate::errors::AGGREGATE_INPUT, "Arrow group key column is absent"))?;
            let shape = input.shape;
            let memory = self.execution.memory();
            let spill = GroupSpill {
                layout: HashLayout::groups(Arc::new(self.schema.clone()), positions.get(..self.groups.len())
                    .ok_or_else(|| invalid(crate::errors::AGGREGATE_INPUT, "Arrow group key column is absent"))?.into(),
                    shape, self.aggregates.len()),
                access: self.execution.spill_access(), limit: hash_spill::hash_memory(memory), baseline: memory.used_bytes(),
                writer: None,
            };
            let (groups, partitions) = self.reduce_grouped(input, Some(spill)).await?;
            self.partitions = partitions.map(|partitions| (partitions, shape));
            if let Some(output) = self.finish_groups(groups).await? { return Ok(Some(output)); }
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
    async fn finish_groups(&mut self, groups: Option<ReducedGroups>) -> Result<Option<ColumnBatch>> {
        let Some(ReducedGroups { keys: mut batch, columns, _reservation }) = groups else {
            for (aggregate, types) in self.aggregates.iter().zip(self.runtime.aggregates()?) {
                validate_collection_order(aggregate, types, &self.schema, &self.execution)?;
            }
            return Ok(None);
        };
        let context = &self.execution;
        let schema = self.runtime.schema();
        let fields = schema.fields().get(self.groups.len()..)
            .ok_or_else(|| invalid(crate::errors::AGGREGATE_STATE, "An aggregate schema is narrower than its keys"))?;
        for (((column, aggregate), field), types) in columns.into_iter().zip(&self.aggregates).zip(fields).zip(self.runtime.aggregates()?) {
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
                    continue;
                }
                Accumulation::Vectorized(vectorized) => {
                    let (column, charge) = vectorized.finish(batch.len, field, context)?;
                    batch.append_column(column, charge, context.memory())?;
                    continue;
                }
                Accumulation::Scalar(states) => states,
                Accumulation::Vectors(vectors) => {
                    validate_collection_order(aggregate, types, &self.schema, &self.execution)?;
                    let (column, charge) = vectors.finish(batch.len, aggregate, field, &self.execution).await?;
                    if charge.backing().is_empty() {
                        batch.append_column(column, charge, context.memory())?;
                    } else {
                        batch.append_funded_column(column, charge, context.memory())?;
                    }
                    continue;
                }
            };
            states.ensure(batch.len)?;
            let bytes = batch.len.checked_mul(std::mem::size_of::<Value>().max(40)).and_then(|bytes| bytes.checked_add(field.name.len()))
                .and_then(|bytes| bytes.checked_add(512)).ok_or_else(|| invalid(crate::errors::AGGREGATE_SIZE, "Aggregate output exceeds addressable memory"))?;
            let reservation = context.memory().reserve(bytes)?;
            let scope = self.execution.scope()?;
            let mut reservation = reservation;
            let lease = crate::sole(&mut reservation)?;
            let mut values = Vec::with_capacity(batch.len);
            for (row, state) in states.values.iter().enumerate() {
                context.check_cancelled_at(row)?;
                let value = state.finish(aggregate, types.output_type(), &scope)?;
                lease.grow_to(lease.bytes().checked_add(value.retained_bytes()?)
                    .ok_or_else(|| invalid(crate::errors::AGGREGATE_SIZE, "Aggregate output exceeds addressable memory"))?)?;
                values.push(value);
                scope.reset()?;
            }
            let (column, scratch) = pack_scalar_results(&values, field, context.memory())?;
            drop((values, reservation));
            batch.append_column(column, scratch, context.memory())?;
        }
        Ok(Some(batch))
    }
}

fn pack_scalar_results(
    values: &[Value], field: &rtdb_plan::Field, memory: &Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    use ScalarType as S;

    let declared = rtdb_columnar::plain_scalar(&field.data_type);
    let nonnull = values.iter().filter(|value| !value.is_null());
    let mut name = field.name.as_str();
    let logical = match declared {
        Some(S::Uri) if nonnull.clone().count() > 0 && nonnull.clone().all(|value| matches!(value, Value::Uri(_))) => {
            name = "value";
            let uri = LogicalType::Scalar(S::Uri);
            if values.iter().any(Value::is_null) { uri.maybe() } else { uri }
        }
        Some(S::Bool | S::I8 | S::I16 | S::I32 | S::I64 | S::U8 | S::U16 | S::U32 | S::U64
            | S::F32 | S::F64 | S::Time { .. } | S::Timestamp { .. } | S::Duration(_) | S::Decimal { .. }
            | S::DateDay | S::DateMilli) if nonnull.clone().all(|value| {
                rtdb_columnar::plain_scalar(&value.logical_type()) == declared && !value.has_calendar_object()
            }) => {
                if values.iter().any(Value::is_null) { field.data_type.clone().maybe() } else { field.data_type.clone() }
            }
        _ => return rtdb_columnar::pack_evaluated_column(values, memory),
    };
    let field = Arc::new(rtdb_columnar::to_field(name, &logical)?);
    let array = rtdb_columnar::copy_funded_column(&logical, values, memory)?;
    Ok((Column::Arrow { array: Arc::clone(array.array()), field, logical: Some(logical) }, memory.reserve(0)?))
}

struct AggregateColumn { accumulation: Accumulation, distinct: Option<DistinctSeen> }
/// The distinct arguments each group has taken so far, by the group and the hash of the argument.
#[allow(clippy::disallowed_types, reason = "arguments are looked up by group and hash and never walked")]
enum DistinctSeen {
    FirstBatch,
    Rows { index: std::collections::HashMap<(usize, u32), Vec<usize>>, values: Vec<(Value, Arc<rtdb_budget::memory::MemoryReservation>)> },
    Columns(Box<BatchKeyIndex>),
}

impl DistinctSeen {
    fn select(
        &mut self, input: Rows<'_>, mapping: GroupMapping<'_>, mask: &mut [bool], argument: Option<usize>,
        types: &AggregateTypes, execution: &impl AggregateWork,
    ) -> Result<()> {
        if matches!(self, Self::FirstBatch) {
            *self = match (input, argument) {
                (_, Some(_)) => Self::Columns(Box::new(BatchKeyIndex::groups(execution)?)),
                _ => Self::Rows { index: Default::default(), values: Vec::new() },
            };
        }
        let mut retained_source = None;
        let mut admitted = false;
        let positions = [argument.unwrap_or_default()];
        let grouping = KeyHash::group(execution.timezone());
        let mut typed = None;
        for (row, (group, selected)) in mapping.iter().zip(mask).enumerate() {
            execution.check_cancelled()?;
            if !*selected { continue; }
            if !admitted {
                rtdb_plan::validate_equality_types(types.input(), types.input())?;
                if argument.is_some() {
                    match KeyColumns::projection(input.batch, &positions).bind_typed(execution) {
                        Ok(readers) => typed = readers,
                        Err(error) if error.is(&rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted)) => {},
                        Err(error) => return Err(error),
                    }
                }
                admitted = true;
            }
            match self {
                Self::Columns(index) => {
                    let (Rows { batch, shape, .. }, Some(argument)) = (input, argument) else {
                        return Err(invalid(crate::errors::AGGREGATE_INPUT, "A distinct batch argument is absent"));
                    };
                    *selected = index.insert_distinct_argument(batch, argument, row, group, shape, typed.as_ref(), &mut retained_source, execution)?;
                }
                Self::Rows { index, values } => {
                    let cell = input.value(row, argument)?;
                    let value = cell.as_ref();
                    let hash = grouping.value(value)?;
                    let candidates = index.entry((group, hash)).or_default();
                    // A NULL argument equals no other.
                    if !matches!(value, Value::Null | Value::Undefined) {
                        for &candidate in candidates.iter() {
                            let (held, _) = values.get(candidate).ok_or_else(|| crate::broken("A distinct candidate has no value"))?;
                            if same_group_in_timezone(value, held, execution.timezone())? {
                                *selected = false;
                                break;
                            }
                        }
                    }
                    if *selected {
                        candidates.push(values.len());
                        let charge = value.retained_bytes()?
                            .checked_add(std::mem::size_of::<Value>() + 256)
                            .ok_or_else(|| invalid(crate::errors::AGGREGATE_SIZE, "Distinct aggregate value exceeds addressable memory"))?;
                        let reservation = execution.memory().reserve(charge)?;
                        values.push((value.clone(), reservation));
                    }
                }
                Self::FirstBatch => return Err(crate::broken("A distinct argument has no index")),
            }
        }
        if let Self::Columns(index) = self {
            index.finish_distinct_argument(retained_source, execution)?;
        }
        Ok(())
    }
}

enum AggregateMask {
    All,
    Bitmap(PredicateSelection),
    Flags(Vec<bool>),
}

impl AggregateMask {
    #[allow(clippy::indexing_slicing, reason = "The flags have one entry for each row of the page.")]
    fn contains(&self, row: usize) -> bool {
        match self {
            Self::All => true,
            Self::Bitmap(selection) => selection.contains(row),
            Self::Flags(flags) => flags[row],
        }
    }

    fn flags(&mut self, len: usize, scope: &rtdb_budget::allocation::AllocationScope) -> Result<&mut [bool]> {
        if !matches!(self, Self::Flags(_)) {
            scope.reserve(len)?;
            *self = Self::Flags((0..len).map(|row| self.contains(row)).collect());
        }
        match self {
            Self::Flags(flags) => Ok(flags),
            _ => Err(crate::broken("The aggregate mask has no flags")),
        }
    }
}

enum Accumulation {
    Counts(GroupStates<i64>),
    Vectorized(VectorizedAccumulator),
    Scalar(ScalarGroups),
    Vectors(CollectionVectors),
}
impl AggregateColumn {
    fn new(aggregate: &AggregateExpr, types: &AggregateTypes, schema: &Schema, execution: &impl AggregateWork) -> Result<Self> {
        let distinct = if aggregate.distinct && !matches!(aggregate.function, AggregateFunction::Min | AggregateFunction::Max) {
            Some(DistinctSeen::FirstBatch)
        } else {
            None
        };
        let accumulation = match aggregate.function {
            AggregateFunction::Count | AggregateFunction::CountStar =>
                Accumulation::Counts(GroupStates::new(execution.memory())?),
            AggregateFunction::ArrayAgg | AggregateFunction::VecAgg | AggregateFunction::Percentile { .. } => {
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
    #[allow(clippy::too_many_arguments)]
    async fn aggregate(&mut self,input: Rows<'_>,mapping: GroupMapping<'_>,group_count: usize,aggregate: &AggregateExpr,filter: Option<&rtdb_eval::Program>,types: &AggregateTypes,schema: &Schema,execution: &impl AggregateWork) -> Result<()> {
        let scope = execution.scope()?;
        let mut mask = AggregateMask::All;
        if let Some(filter) = filter {
            execution.check_cancelled()?;
            mask = AggregateMask::Bitmap(execution.filter_selection(input.batch, filter)?);
        }
        let argument = aggregate.argument.as_ref().map(|argument|argument_position(argument,schema)).transpose()?;
        if let Some(seen) = &mut self.distinct {
            seen.select(input, mapping, mask.flags(input.len(), &scope)?, argument, types, execution)?;
        }
        validate_aggregate_input(aggregate,types)?;
        match &mut self.accumulation {
            Accumulation::Counts(counts) => {
                counts.ensure(group_count)?;
                let all = aggregate.function == AggregateFunction::CountStar;
                let fast_done = match &mask {
                    AggregateMask::All => {
                        try_accumulate_counts(&mut counts.values, input.batch, mapping, all, argument, None, execution)?
                    }
                    AggregateMask::Bitmap(selection) => {
                        try_accumulate_counts(&mut counts.values, input.batch, mapping, all, argument, Some(selection), execution)?
                    }
                    AggregateMask::Flags(_) => false,
                };
                if !fast_done {
                    for (row, group) in mapping.iter().enumerate() {
                        execution.check_cancelled_at(row)?;
                        if mask.contains(row) && (all || count_is_present(input, row, argument)?) {
                            let count = state_at(&mut counts.values, group)?;
                            *count = count.wrapping_add(1);
                        }
                    }
                }
            }
            Accumulation::Vectorized(vectorized) => {
                let fast_done = match &mask {
                    AggregateMask::All => {
                        vectorized.try_accumulate(input.batch, argument, mapping, None, group_count, execution)?
                    }
                    AggregateMask::Bitmap(selection) => {
                        vectorized.try_accumulate(input.batch, argument, mapping, Some(selection), group_count, execution)?
                    }
                    AggregateMask::Flags(_) => false,
                };
                if !fast_done {
                    let placeholder = Accumulation::Scalar(ScalarGroups::new(execution.memory())?);
                    let Accumulation::Vectorized(vectorized) = std::mem::replace(&mut self.accumulation, placeholder) else {
                        return Err(crate::broken("A vectorized accumulation changed its kind"));
                    };
                    let mut states = vectorized.into_scalar_groups()?;
                    states.aggregate(input, mapping, |row| mask.contains(row), group_count, argument, aggregate, types, &scope, execution, execution.timezone())?;
                    self.accumulation = Accumulation::Scalar(states);
                }
            }
            Accumulation::Scalar(states) => {
                states.aggregate(input,mapping,|row| mask.contains(row),group_count,argument,aggregate,types,&scope,execution,execution.timezone())?;
            }
            Accumulation::Vectors(vectors) => {
                let Rows { batch, shape, .. } = input;
                let argument = argument.ok_or_else(|| invalid(crate::errors::AGGREGATE_STATE, "Collected aggregate argument is absent"))?;
                if matches!(aggregate.function, AggregateFunction::Percentile { .. }) {
                    for (row, selected) in mask.flags(input.len(), &scope)?.iter_mut().enumerate() {
                        execution.check_cancelled_at(row)?;
                        if *selected { *selected = count_is_present(input, row, Some(argument))?; }
                    }
                }
                vectors.append(batch, argument, mapping, |row| mask.contains(row), group_count, shape, execution)?;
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
        self.selected = self.selected.checked_add(count).filter(|count| *count <= i32::MAX as usize)
            .ok_or_else(|| invalid(crate::errors::AGGREGATE_SIZE, "List aggregate result exceeds signed Arrow offsets"))?;
        self.account_pages(self.selected, groups)?;
        self.groups.resize_with(groups, Vec::new);
        Ok(())
    }

    fn push_position(&mut self, group: usize, page: usize, row: usize) -> Result<()> {
        self.groups.get_mut(group).ok_or_else(|| invalid(crate::errors::AGGREGATE_GROUP, "List aggregate group is absent"))?.push((page, row));
        Ok(())
    }

    fn account_pages(&mut self, positions: usize, groups: usize) -> Result<()> {
        let bytes = positions.checked_mul(4 * std::mem::size_of::<(usize, usize)>())
            .and_then(|bytes| bytes.checked_add(groups.checked_mul(96)?))
            .and_then(|bytes| bytes.checked_add((self.batches.len() + 1).checked_mul(4 * std::mem::size_of::<ColumnBatch>())?))
            .and_then(|bytes| bytes.checked_add(4096)).ok_or_else(|| invalid(crate::errors::AGGREGATE_SIZE, "List aggregate allocation overflow"))?;
        crate::sole(&mut self.reservation)?.grow_to(bytes)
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
        let context = execution;
        let memory = context.memory();
        let base = groups.checked_mul(64).and_then(|bytes| bytes.checked_add(4096))
            .ok_or_else(|| invalid(crate::errors::AGGREGATE_SIZE, "List aggregate allocation overflow"))?;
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
            valid.push(!rows.is_empty() || (aggregate.function == AggregateFunction::VecAgg && !self.present));
        }
        let picks = self.groups.iter().flatten().copied();
        crate::list_collection::collect_lists_from_rows(&self.batches, picks, self.selected, offsets, valid, output, memory)
    }

    async fn percentiles(self, groups: usize, kind: PercentileKind, fraction: f64, descending: bool, input_type: LogicalType,
        output: &rtdb_plan::Field, execution: &impl AggregateWork) -> Result<(Column, Arc<rtdb_budget::memory::MemoryReservation>)> {
        let context = execution;
        let memory = context.memory();
        let continuous = kind == PercentileKind::Continuous;
        let borrow_winners = !continuous && match rtdb_columnar::plain_scalar(&output.data_type) {
            None | Some(ScalarType::Keyword | ScalarType::Uri | ScalarType::Utf8 | ScalarType::Binary
                | ScalarType::Interval(IntervalUnit::MonthDayNano) | ScalarType::IntervalMonthDayMicro) => true,
            _ => false,
        };
        let item_bytes = if borrow_winners { std::mem::size_of::<Option<(usize, usize)>>() } else { std::mem::size_of::<Value>() };
        let bytes = groups.checked_mul(item_bytes).and_then(|bytes| bytes.checked_add(512))
            .ok_or_else(|| invalid(crate::errors::AGGREGATE_SIZE, "Percentile results exceed addressable memory"))?;
        let mut reservation = memory.reserve(bytes)?;
        let mut values = Vec::with_capacity(if borrow_winners { 0 } else { groups });
        let mut winners = Vec::with_capacity(if borrow_winners { groups } else { 0 });
        let batches = Arc::new(self.batches);
        let mut positions = self.groups.into_iter();
        let read = |(batch, row): (usize, usize)| {
            Rows { batch: percentile_page(&batches, batch)?, shape: self.shape, memory }.value(row, Some(0))
        };
        let read_number = |position: (usize, usize)| -> Result<f64> {
            let cell = read(position)?;
            number(cell.as_ref()).ok_or_else(|| invalid(crate::errors::PERCENTILE_INPUT, "Continuous percentile requires numeric values"))
        };
        let zone = rtdb_value::zone::ZoneId::parse(context.timezone())?;
        let ranking = PercentileRanking::for_input(&input_type);
        for group in 0..groups {
            context.check_cancelled_at(group)?;
            let rows = positions.next().unwrap_or_default();
            if rows.is_empty() {
                if borrow_winners { winners.push(None); } else { values.push(Value::Null); }
                continue;
            }
            let (low, high, weight) = percentile_ranks(kind, fraction, rows.len())?;
            let (lower, upper) = if let [only] = rows.as_slice() {
                (*only, *only)
            } else if rows.len().saturating_mul(std::mem::size_of::<usize>()) > context.sort_options().memory_bytes {
                let input = PercentileInput {
                    batches: Arc::clone(&batches),
                    rows: Arc::new(rows),
                    work: execution.clone(),
                    start: 0,
                    ranking,
                    shape: self.shape,
                    _reservation: Arc::clone(&self.reservation),
                };
                Self::spilled_ranks(input, low, high, descending, &input_type).await?
            } else {
                let row_at = |ordinal: usize| rows.get(ordinal).copied()
                    .ok_or_else(|| invalid(crate::errors::PERCENTILE_STATE, "Sorted percentile position is outside its group"));
                let indices = crate::sort::sort_ordinals(rows.len(), context, |left, right| {
                    let (left, right) = if descending { (right, left) } else { (left, right) };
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
                    rtdb_value::order::compare_values(left, right, rtdb_value::order::Direction::ASC_NULLS_LAST, zone)
                })?;
                let ranked = |rank: u64| indices.values.get(rank as usize).copied()
                    .ok_or_else(|| invalid(crate::errors::PERCENTILE_STATE, "A percentile rank is outside its group")).and_then(row_at);
                (ranked(low)?, ranked(high)?)
            };
            if continuous {
                let lower = read_number(lower)?;
                let value = if low == high {
                    lower
                } else {
                    let upper = read_number(upper)?;
                    lower + weight * (upper - lower)
                };
                values.push(Value::F64(value));
                continue;
            }
            let (batch, row) = lower;
            if let Some(Some((array, field, _, row))) = crate::column_at(percentile_page(&batches, batch)?, 0)?.arrow_cell(row) {
                rtdb_columnar::ArrowCell { array, field, row }.physical()?.validate_decimal_precision()?;
            }
            if borrow_winners {
                winners.push(Some(lower));
            } else {
                let selected = read(lower)?;
                let value = selected.as_ref();
                let lease = crate::sole(&mut reservation)?;
                lease.grow_to(lease.bytes().checked_add(value.retained_bytes()?)
                    .ok_or_else(|| invalid(crate::errors::AGGREGATE_SIZE, "Percentile output overflow"))?)?;
                values.push(value.clone());
            }
        }
        let result = if borrow_winners {
            #[allow(clippy::indexing_slicing, reason = "The rows of a group name only pages of `batches`.")]
            let source = |batch: usize| &batches[batch];
            rtdb_columnar::gather_nullable_column(source, &winners, 0, memory)
        } else {
            rtdb_columnar::pack_evaluated_column(&values, memory)
        };
        drop(reservation);
        result
    }

    async fn spilled_ranks<W: AggregateWork>(input: PercentileInput<W>, low: u64, high: u64,
        descending: bool, ty: &LogicalType) -> Result<((usize, usize), (usize, usize))> {
        use crate::sort::BatchSort;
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
                let Value::I64(ordinal) = crate::column_at(&batch, 1)?.value(row)? else {
                    return Err(invalid(crate::errors::PERCENTILE_STATE, "Sorted percentile position is absent"));
                };
                let value = rows.get(ordinal as usize).copied()
                    .ok_or_else(|| invalid(crate::errors::PERCENTILE_STATE, "Sorted percentile position is outside its group"))?;
                first.get_or_insert(value);
                last = Some(value);
            }
        }
        first.zip(last).ok_or_else(|| invalid(crate::errors::PERCENTILE_STATE, "Sorted percentile has no ranks"))
    }
}

fn percentile_page(batches: &[ColumnBatch], page: usize) -> Result<&ColumnBatch> {
    batches.get(page).ok_or_else(|| invalid(crate::errors::PERCENTILE_STATE, "A percentile row names an absent page"))
}

/// Percentile-specific comparison keys. The selected row still supplies the exact result.
#[derive(Clone, Copy)]
enum PercentileRanking {
    Decimal,
    Timestamp(TimeUnit),
    MonthDay,
}

impl PercentileRanking {
    fn for_input(input: &LogicalType) -> Option<Self> {
        let legs = input.legs();
        let present = || legs.iter().filter(|ty| **ty != LogicalType::Null);
        if present().any(|ty| matches!(ty, LogicalType::Scalar(ScalarType::Decimal { .. })))
            && present().all(|ty| matches!(ty, LogicalType::Scalar(scalar) if rtdb_lang::types::is_numeric_scalar(scalar)) )
        {
            return Some(Self::Decimal);
        }
        if present().count() > 0 && present().all(|ty| matches!(ty, LogicalType::Scalar(
            ScalarType::Interval(IntervalUnit::MonthDayNano) | ScalarType::IntervalMonthDayMicro)))
        {
            return Some(Self::MonthDay);
        }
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
            Self::Decimal => ScalarType::F64,
            Self::Timestamp(_) => ScalarType::I64,
            Self::MonthDay => ScalarType::Interval(IntervalUnit::MonthDayNano),
        })
    }

    fn key(self, value: &Value) -> Result<Value> {
        match (self, value) {
            (Self::Decimal, value) => number(value).map(Value::F64),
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
        }.ok_or_else(|| invalid(crate::errors::PERCENTILE_INPUT, "Value does not match the percentile ranking type"))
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
        let run_rows = (self.work.sort_options().memory_bytes / bytes_per_row).clamp(1, 4096);
        let end = (self.start + run_rows).min(self.rows.len());
        let memory = self.work.memory();
        let rows = self.rows.get(self.start..end)
            .ok_or_else(|| invalid(crate::errors::PERCENTILE_STATE, "A percentile page is outside its group"))?;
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
        if aggregate.order_by.is_empty() || aggregate.function != AggregateFunction::ArrayAgg { return Ok(None); }
        let argument = aggregate.argument.as_ref().ok_or_else(|| invalid(crate::errors::AGGREGATE_STATE, "Ordered aggregate argument is absent"))?;
        let argument = argument_position(argument, input)?;
        let mut positions = vec![argument];
        for order in &aggregate.order_by {
            let position = argument_position(&order.expr, input)?;
            if !positions.contains(&position) { positions.push(position); }
        }
        let group = Binder::after(input)?.field("_aggregate_group", None, LogicalType::Scalar(ScalarType::I64).maybe())?;
        let schema = Schema::new(positions.iter().map(|&position| crate::field_at(input, position).cloned())
            .chain(std::iter::once(Ok(group.clone()))).collect::<Result<_>>()?)?;
        Ok(Some(Self { positions, schema, group }))
    }

    fn page(&self, batch: &ColumnBatch, mapping: GroupMapping<'_>, selected: impl Fn(usize) -> bool, context: &impl AggregateWork) -> Result<ColumnBatch> {
        let memory = context.memory();
        let mut output = project_columns(batch, &self.positions, SelectionCustody::Copy, memory)?;
        let bytes = batch.len.checked_mul(16).and_then(|bytes| bytes.checked_add(512))
            .ok_or_else(|| invalid(crate::errors::AGGREGATE_SIZE, "Ordered list aggregate group vector overflow"))?;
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

    async fn sort(self, input: CollectionVectors, groups: usize, order: &[rtdb_plan::SortExpr], execution: &impl AggregateWork) -> Result<CollectionVectors> {
        use crate::sort::BatchSort;
        use crate::ScalarKey;
        let context = execution;
        let memory = context.memory();
        let group = self.positions.len();
        let mut output = CollectionVectors::new(memory, None)?;
        output.present = input.present;
        let source = Box::new(CollectionInput { batches: input.batches.into_iter(), _reservation: input.reservation });
        let mut sorted = BatchSort::new(BatchInput { batches: source, shape: input.shape }, self.schema, order.to_vec(), execution.sort_work(), 0, i64::MAX as u64)?.in_memory();
        while let Some(batch) = sorted.next_batch().await? {
            let numbers = crate::column_at(&batch, group)?;
            let group_at = |row| -> Result<Option<usize>> {
                Ok(match numbers.arrow_cell(row).and_then(ScalarKey::read) {
                    Some(ScalarKey::Signed(value)) => Some(value as usize),
                    Some(ScalarKey::Null) => None,
                    _ => match numbers.value(row)? {
                        Value::I64(value) => Some(value as usize),
                        Value::Null | Value::Undefined => None,
                        _ => return Err(invalid(crate::errors::AGGREGATE_GROUP, "Expected a group index for an ordered aggregate")),
                    },
                })
            };
            let (span, count) = if let Column::Arrow { array, .. } = numbers
                && array.data_type() == &arrow_schema::DataType::Int64 && array.null_count() == 0
            {
                context.check_cancelled()?;
                (0..batch.len, batch.len)
            } else {
                let mut span = 0..0;
                let mut count = 0;
                for row in 0..batch.len {
                    context.check_cancelled_at(row)?;
                    if group_at(row)?.is_some() {
                        if count == 0 { span.start = row; }
                        span.end = row + 1;
                        count += 1;
                    }
                }
                (span, count)
            };
            if count == 0 { continue; }
            output.admit_positions(count, groups)?;
            let page = output.batches.len();
            let retained = if span.len() == count { crate::list_collection::retain_ordered_list_span(&batch, span.clone(), memory)? } else { None };
            let _positions = if retained.is_none() {
                Some(memory.reserve(count.checked_mul(size_of::<(usize, usize)>())
                    .ok_or_else(|| invalid(crate::errors::AGGREGATE_SIZE, "Ordered list positions overflow"))?)?)
            } else {
                None
            };
            let mut rows = if retained.is_none() { Vec::with_capacity(count) } else { Vec::new() };
            let mut offset = 0;
            for row in span {
                context.check_cancelled_at(row)?;
                if let Some(group) = group_at(row)? {
                    output.push_position(group, page, offset)?;
                    if retained.is_none() { rows.push((0, row)); }
                    offset += 1;
                }
            }
            let arguments = match retained {
                Some(arguments) => arguments,
                None => compact_group_key_columns(&batch, &rows, Some(&[0]), memory)?,
            };
            output.batches.push(arguments);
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
    match argument { rtdb_plan::Expr::Column { id,.. } => schema.position(*id).ok_or_else(||invalid(crate::errors::AGGREGATE_COLUMN,"Aggregate argument column is absent")),_ => Err(invalid(crate::errors::AGGREGATE_COLUMN,"Aggregate argument must be projected before aggregation")) }
}

#[cfg(test)]
mod page_tests;

#[cfg(test)]
pub(crate) mod fixtures;
