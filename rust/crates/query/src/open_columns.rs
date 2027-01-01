use std::sync::Arc;

#[cfg(test)]
use std::collections::BTreeMap;
use rtdb_plan::RelationNode;
use rtdb_storage_encoding::numeric::integer;
use rtdb_columnar::BoxBatchCursor;
use rtdb_plan::{
    AggregateExpr, ApplyKind, Expr, Field, JoinKind, NamedExpr, PhysicalOperator as Op, Relation, Schema, SetOperator, SortExpr, TableSource,
};
#[cfg(test)]
use rtdb_storage_encoding::logical::LogicalType;
use {rtdb_value::error::Result, rtdb_storage_encoding::value::Value};

use crate::operators::apply::{ApplyReuse, BatchApply, BatchApplyPlan, BatchFilteredUnnest, BatchFilteredUnnestPlan, BoundDependent};
use crate::operators::{BatchInput, BatchProject, BatchShape, OperatorTemplate, Predicates, ProjectionTemplate, Projections, StackedFilters};
use crate::operators::batch_join::{BatchJoin, ProbeInput, Residual};
use crate::operators::expressions::{BatchExpressions, BatchFilter, retain_batch_state};
use crate::operators::join_key::JoinLayout;
use crate::operators::sort::BatchSort;
use crate::operators::theta::ThetaTests;
use crate::operators::trace::OperatorObservation;
use crate::execution::Execution;
use crate::limit_bounds::{checked_row_count, sort_prefix_len};
use crate::operators::{EmittedRelation, join_filters::Pushdowns};
use crate::operators::batches::{BatchDistinct, BatchLimit, BatchSet, BatchUnion, BatchUnnest};
use crate::operators::literals::{ArrowLiteralCursor, LiteralBatchCursor, materialize_columns};
use crate::operators::window::{BatchWindow, InputOrder, RowNumberLimit, TopKWindow};
use crate::invalid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod operators_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod operators_w41_step;
use operators_step as step;

/// The batches of an operator. `None` where it does not open as Arrow.
type Opened = Result<Option<BoxBatchCursor>>;

#[allow(clippy::too_many_arguments)]
fn apply_plan(
    dependent: Arc<EmittedRelation>, schema: Arc<crate::operators::RuntimeSchema>, arguments: &[(usize, Expr)],
    kind: ApplyKind, document_field: Option<rtdb_plan::Field>, comparison: Option<(Expr, Schema)>,
    reuse: Option<ApplyReuse>, execution: Execution,
) -> BatchApplyPlan {
    let arguments = Arc::new(crate::execution::ApplyArguments::new(schema, arguments.to_vec()));
    BatchApplyPlan::new(Arc::clone(&dependent), kind, document_field, comparison, reuse,
        execution.expressions(), execution.operator_observation(), move |batch, row| {
            let arguments = Arc::clone(&arguments);
            let execution = execution.clone();
            let dependent = Arc::clone(&dependent);
            Box::pin(async move {
                let bound = arguments.bind(&execution, batch, row).await?;
                Ok(BoundDependent::new(bound.expressions(), move || Box::pin(async move {
                    build_columns(dependent, bound.child(1)).await?
                        .ok_or_else(|| crate::operators::apply::invalid_input("Dependent plan cannot open as Arrow"))
                })))
            })
        })
}

fn probe_input(
    runtime: Arc<EmittedRelation>, execution: Execution, pushdowns: Option<Arc<Pushdowns>>,
) -> Result<Option<ProbeInput>> {
    let Some(shape) = batch_shape(&runtime)? else { return Ok(None); };
    Ok(Some(ProbeInput::new(Arc::clone(&runtime), shape, pushdowns,
        move |pushdowns| open_batch_cursor(runtime, execution, pushdowns))))
}

/// The key filters of a join above that reach the input `child` of an operator, as `filter_carry` decides.
fn child_filters(
    runtime: &EmittedRelation, child: usize, filters: Option<&Arc<Pushdowns>>, execution: &Execution,
) -> Result<Option<Arc<Pushdowns>>> {
    let Some(filters) = filters else { return Ok(None); };
    let carry = rtdb_plan::pushdown::filter_carry(&runtime.physical().operator(), child, runtime.physical().schema());
    filters.carried(&carry, runtime.child(child)?.schema(), &execution.context.memory)
}

pub(crate) fn build_batch_input(
    runtime: Arc<EmittedRelation>, execution: Execution, pushdowns: Option<Arc<Pushdowns>>,
) -> futures::future::BoxFuture<'static, Result<Option<BatchInput>>> {
    build_batch_input_with_state(runtime, execution, pushdowns, false, false, None)
}

fn build_batch_input_with_state(
    runtime: Arc<EmittedRelation>, execution: Execution, pushdowns: Option<Arc<Pushdowns>>,
    reserve_state: bool, count_join_rows: bool, row_number_limit: Option<RowNumberLimit>,
) -> futures::future::BoxFuture<'static, Result<Option<BatchInput>>> {
    Box::pin(async move {
        let Some(shape) = batch_shape(&runtime)? else { return Ok(None); };
        Ok(open_batch_cursor_with_state(runtime, execution, pushdowns, reserve_state, count_join_rows, row_number_limit)
            .await?.map(|batches| BatchInput { batches, shape }))
    })
}

fn open_batch_cursor(
    runtime: Arc<EmittedRelation>, execution: Execution, pushdowns: Option<Arc<Pushdowns>>,
) -> futures::future::BoxFuture<'static, Opened> {
    open_batch_cursor_with_state(runtime, execution, pushdowns, false, false, None)
}

/// Starts the node of the analysis for an operator that reports for itself and has none.
fn start_node(execution: &mut Execution, physical: &rtdb_plan::PhysicalNode, reports: bool) -> Result<()> {
    let evidence = crate::context::operator_evidence_enabled(&execution.context);
    if operators_w41_step::starts_node(execution.analysis.is_some(), reports, evidence) {
        execution.analysis = Some(crate::analysis::AnalysisNode::single(physical, &execution.context)?);
    }
    Ok(())
}

/// Opens an operator, and reports its rows and its state where no other operator does.
async fn open_reported(
    runtime: Arc<EmittedRelation>, execution: Execution, pushdowns: Option<Arc<Pushdowns>>,
    reserve_state: bool, count_join_rows: bool, row_number_limit: Option<RowNumberLimit>,
) -> Opened {
    let physical = Arc::clone(runtime.physical());
    let already_in_operator = execution.context.operator_root.is_some();
    let mut execution = execution.in_operator();
    let context = Arc::clone(&execution.context);
    let reported_by_source = matches!(physical.operator(), Op::Scan { source: TableSource::System(_) | TableSource::External, .. });
    let reports = step::reports_itself(already_in_operator, reported_by_source);
    start_node(&mut execution, &physical, reports)?;
    let analysis = execution.analysis.clone();
    let reservation = step::reserves_state(reserve_state, matches!(physical.operator(), Op::Let { .. }))
        .then(|| state_reservation(&runtime, &execution)).transpose()?;
    let Some(mut input) = build_batches_at(runtime, execution, pushdowns, count_join_rows, row_number_limit).await? else { return Ok(None); };
    if let Some(reservation) = reservation { input = retain_batch_state(input, reservation); }
    if !reports { return Ok(Some(input)); }
    let input = crate::analysis::wrap_batches(input, analysis.clone(), &context);
    Ok(Some(crate::trace::wrap_batches(input, analysis, &physical, &context)))
}

fn open_batch_cursor_with_state(
    runtime: Arc<EmittedRelation>, execution: Execution, pushdowns: Option<Arc<Pushdowns>>,
    reserve_state: bool, count_join_rows: bool, row_number_limit: Option<RowNumberLimit>,
) -> futures::future::BoxFuture<'static, Opened> {
    let mut build = Box::pin(open_reported(runtime, execution, pushdowns, reserve_state, count_join_rows, row_number_limit));
    Box::pin(std::future::poll_fn(move |context| {
        stacker::maybe_grow(512 * 1024, 2 * 1024 * 1024, || build.as_mut().poll(context))
    }))
}

async fn build_batches_at(
    runtime: Arc<EmittedRelation>, execution: Execution, pushdowns: Option<Arc<Pushdowns>>,
    count_join_rows: bool, row_number_limit: Option<RowNumberLimit>,
) -> Opened {
    let physical = Arc::clone(runtime.physical());
    match physical.operator() {
        Op::ArrowLiteralPages { .. } => Ok(Some(Box::new(ArrowLiteralCursor::new(Arc::clone(&physical), execution.context)))),
        Op::LiteralPages { .. } => {
            Ok(Some(Box::new(LiteralBatchCursor::new(Arc::clone(&physical), runtime.schema().len(), execution.expressions()))))
        }
        Op::Scan { scan, source: TableSource::Stored, .. } => open_stored(scan, runtime, execution, pushdowns).await,
        Op::Filter { row_number_limit, .. } => open_filter(row_number_limit, runtime, execution, pushdowns).await,
        Op::Project { .. } | Op::Rename { .. } => open_projection(runtime, execution, pushdowns).await,
        Op::Extend { expressions } => open_extension(expressions, runtime, execution, pushdowns).await,
        Op::Limit { offset, fetch, .. } => open_limit(offset.as_ref(), fetch.as_ref(), runtime, execution).await,
        _ => build_complex_batches(runtime, execution, pushdowns, count_join_rows, row_number_limit).await,
    }
}

/// Opens the input `child` of an operator under the key filters that reach it.
async fn open_child(
    runtime: &EmittedRelation, child: usize, execution: &Execution, filters: Option<&Arc<Pushdowns>>,
) -> Opened {
    let filters = child_filters(runtime, child, filters, execution)?;
    open_batch_cursor(runtime.child(child)?, execution.child(child), filters).await
}

/// `open_child`, with the shape of the batches.
async fn build_child(
    runtime: &EmittedRelation, child: usize, execution: &Execution, filters: Option<&Arc<Pushdowns>>,
) -> Result<Option<BatchInput>> {
    let filters = child_filters(runtime, child, filters, execution)?;
    build_batch_input(runtime.child(child)?, execution.child(child), filters).await
}

async fn open_stored(
    scan: &rtdb_plan::Scan, runtime: Arc<EmittedRelation>, execution: Execution, pushdowns: Option<Arc<Pushdowns>>,
) -> Opened {
    let template = runtime.operators().template(|| operator_template(&runtime))?;
    let OperatorTemplate::Scan { filter } = template.as_ref() else { return Err(template_mismatch()); };
    let cursor = crate::scan::ScanCursor::open_boxed(scan.clone(), execution.clone(), pushdowns).await?;
    let batches: BoxBatchCursor = match filter {
        Some(predicates) => cursor.filtered(predicates, execution)?,
        None => Box::new(cursor),
    };
    Ok(Some(batches))
}

/// The input below a run of filters that one operator applies, and what the filters passed on the way hold and report.
struct BelowFilters {
    input: Arc<EmittedRelation>,
    execution: Execution,
    charge: Arc<rtdb_budget::memory::MemoryReservation>,
    /// What measures each filter, the topmost first. The operator itself measures that one.
    observations: Vec<Option<Arc<dyn OperatorObservation>>>,
}

impl BelowFilters {
    fn first(runtime: &EmittedRelation, execution: &Execution, filters: &StackedFilters) -> Result<Self> {
        let input = runtime.child(0)?;
        let charge = execution.context.memory.reserve(0)?;
        let execution = execution.child(0);
        let mut observations = Vec::new();
        if !filters.bounds.is_empty() && execution.analysis.is_some() {
            observations.reserve_exact(filters.predicates.compiled.len());
            observations.push(None);
        }
        Ok(Self { input, execution, charge, observations })
    }

    /// Passes the filter that `input` is, whose state takes `bound` bytes. It is measured as the filter it was fused from.
    fn pass(&mut self, bound: usize) -> Result<()> {
        crate::owned_charge(&mut self.charge)?.extend(bound)?;
        if !self.observations.is_empty() {
            self.observations.push(self.execution.analysis.clone().map(|node| node as Arc<dyn OperatorObservation>));
        }
        self.input = self.input.child(0)?;
        self.execution = self.execution.child(0);
        Ok(())
    }
}

async fn open_filter(
    limit: Option<&rtdb_plan::WindowRowNumberLimit>, runtime: Arc<EmittedRelation>, execution: Execution,
    pushdowns: Option<Arc<Pushdowns>>,
) -> Opened {
    let template = runtime.operators().template(|| operator_template(&runtime))?;
    let OperatorTemplate::Filter(stacked) = template.as_ref() else { return Err(template_mismatch()); };
    let pushdowns = child_filters(&runtime, 0, pushdowns.as_ref(), &execution)?;
    let limit = limit.and_then(|limit| RowNumberLimit::from_plan(limit, crate::sort::sort_options(&execution.context.options)));
    let mut below = BelowFilters::first(&runtime, &execution, stacked)?;
    stacked.bounds.iter().try_for_each(|bound| below.pass(*bound))?;
    let BelowFilters { input, execution: input_execution, charge, mut observations } = below;
    let Some(batches) = open_batch_cursor_with_state(input, input_execution, pushdowns, false, false, limit).await? else { return Ok(None); };
    let mut filter = BatchFilter::admitted(batches, &stacked.predicates, execution.expressions())
        .observing(execution.operator_observation());
    if !observations.is_empty() {
        observations.reverse();
        filter = filter.observing_stages(observations, Arc::clone(execution.context.catalog.monotonic()));
    }
    Ok(Some(retain_batch_state(Box::new(filter), charge)))
}

fn distance_key(expr: &Expr) -> bool {
    matches!(expr, Expr::Call { dispatch, .. }
        if matches!(dispatch.scalar_id(), rtdb_plan::ScalarId::StDistance | rtdb_plan::ScalarId::SpatialDistance))
}

/// Claim attachment has already substituted these projections into the sort key.
/// Stop at the same barriers so a bound cannot escape into a different sort.
fn projects_distance(mut relation: &Relation) -> bool {
    loop {
        match relation.node() {
            RelationNode::Project { input, .. } | RelationNode::Extend { input, .. }
            | RelationNode::Rename { input, .. } | RelationNode::Filter { input, .. } => relation = input,
            RelationNode::Scan(scan) => return matches!(scan.access.claim().map(|claim| &claim.shape),
                Some(rtdb_plan::ClaimShape::Ordered { order_key, .. }) if distance_key(order_key)),
            _ => return false,
        }
    }
}

async fn open_projection(runtime: Arc<EmittedRelation>, execution: Execution, pushdowns: Option<Arc<Pushdowns>>) -> Opened {
    let template = runtime.operators().template(|| operator_template(&runtime))?;
    let OperatorTemplate::Project(projection) = template.as_ref() else { return Err(template_mismatch()); };
    let Some(batches) = open_child(&runtime, 0, &execution, pushdowns.as_ref()).await? else { return Ok(None); };
    let batches: BoxBatchCursor = match projection {
        ProjectionTemplate::Positions(positions) => Box::new(BatchProject::shared(batches, Arc::clone(positions), Arc::clone(&execution.context.memory))
            .preserving_remaining(!positions.is_empty())),
        ProjectionTemplate::Expressions(projections) => Box::new(BatchExpressions::admitted(batches, projections, execution.expressions())
            .observing(execution.operator_observation())
            .preserving_remaining(projects_distance(runtime.relation()))),
    };
    Ok(Some(batches))
}

async fn open_extension(
    expressions: &[NamedExpr], runtime: Arc<EmittedRelation>, execution: Execution, pushdowns: Option<Arc<Pushdowns>>,
) -> Opened {
    let template = runtime.operators().template(|| operator_template(&runtime))?;
    let OperatorTemplate::Extend { expressions: projections } = template.as_ref() else { return Err(template_mismatch()); };
    let Some(batches) = open_child(&runtime, 0, &execution, pushdowns.as_ref()).await? else { return Ok(None); };
    let extended = BatchExpressions::admitted(batches, projections, execution.expressions())
        .observing(execution.operator_observation())
        .preserving_remaining(expressions.iter().all(NamedExpr::is_positional) || projects_distance(runtime.relation()));
    Ok(Some(Box::new(extended)))
}

async fn open_limit(offset: Option<&Expr>, fetch: Option<&Expr>, runtime: Arc<EmittedRelation>, mut execution: Execution) -> Opened {
    let offset = row_limit_boxed(offset, &execution).await?.unwrap_or(0);
    let remaining = row_limit_boxed(fetch, &execution).await?;
    if step::is_empty_limit(offset, remaining) {
        execution.context = execution.context.for_scan_admission();
    }
    let Some(input) = open_child(&runtime, 0, &execution, None).await? else { return Ok(None); };
    Ok(Some(Box::new(BatchLimit::new(input, offset, remaining, execution.context))))
}

#[cold]
fn build_complex_batches(
    runtime: Arc<EmittedRelation>, execution: Execution, pushdowns: Option<Arc<Pushdowns>>,
    count_join_rows: bool, row_number_limit: Option<RowNumberLimit>,
) -> futures::future::BoxFuture<'static, Opened> {
    Box::pin(build_complex_batches_inner(runtime, execution, pushdowns, count_join_rows, row_number_limit))
}

/// Opens an operator that makes its rows itself or reads them by a name.
#[cold]
async fn build_complex_batches_inner(
    runtime: Arc<EmittedRelation>, execution: Execution, pushdowns: Option<Arc<Pushdowns>>,
    count_join_rows: bool, row_number_limit: Option<RowNumberLimit>,
) -> Opened {
    let physical = Arc::clone(runtime.physical());
    match physical.operator() {
        Op::Values { rows } => open_values(rows, runtime.schema().len(), execution).await,
        Op::List { expr, page_rows, .. } => Ok(Some(Box::new(execution.open_list(expr.clone(), page_rows).await?))),
        Op::Scan { scan, source: TableSource::System(id), .. } => Ok(Some(open_system_relation(scan, id, &runtime, execution).await?)),
        Op::Scan { scan, source: TableSource::External, .. } => Ok(Some(open_external_table(scan, &runtime, execution).await?)),
        Op::ColumnTable { expr, .. } => open_column_table(expr, execution).await,
        Op::Let { binding, .. } => build_materialized_columns(&runtime, binding, execution).await,
        Op::Reference { binding } => open_reference(binding, execution).await,
        _ => open_over_one(runtime, execution, pushdowns, count_join_rows, row_number_limit).await,
    }
}

/// Opens an operator that reads one input, except one that puts it in order.
async fn open_over_one(
    runtime: Arc<EmittedRelation>, execution: Execution, pushdowns: Option<Arc<Pushdowns>>,
    count_join_rows: bool, row_number_limit: Option<RowNumberLimit>,
) -> Opened {
    let physical = Arc::clone(runtime.physical());
    match physical.operator() {
        Op::Unnest { expr, ordinality, outer, .. } => open_unnest(expr, ordinality.as_ref(), outer, runtime, execution, pushdowns).await,
        Op::Ordinality { scope, field, .. } => open_ordinality(field, scope, runtime, execution).await,
        Op::Effect { dispatch, args, .. } => open_effect(dispatch, args, runtime, execution).await,
        Op::Window { partition_by, order_by, expressions, input_order } => {
            open_window(Windows { partition_by, order_by, expressions }, input_order, runtime, execution, row_number_limit).await
        }
        Op::Distinct => open_distinct(runtime, execution, pushdowns).await,
        Op::Aggregate { groups, aggregates, .. } => open_aggregate(groups, aggregates, runtime, execution, pushdowns).await,
        _ => open_ordered_or_paired(runtime, execution, pushdowns, count_join_rows).await,
    }
}

/// Opens an operator that puts its input in order or reads two inputs.
async fn open_ordered_or_paired(
    runtime: Arc<EmittedRelation>, execution: Execution, pushdowns: Option<Arc<Pushdowns>>, count_join_rows: bool,
) -> Opened {
    let physical = Arc::clone(runtime.physical());
    match physical.operator() {
        Op::Sort { order_by } => open_sort(order_by, runtime, execution, pushdowns).await,
        Op::SortLimit { order_by, offset, fetch } => open_sort_limit(order_by, [offset.as_ref(), fetch.as_ref()], runtime, execution, pushdowns).await,
        Op::PatchGaps { iid, valid_from, valid_to, document, from, to } => {
            open_patch_gaps([iid, valid_from, valid_to, document], [from, to], runtime, execution).await
        }
        Op::Set { operator, all } => open_set(operator, all, runtime, execution, pushdowns).await,
        Op::Mark { arguments, condition, comparison, .. } => open_mark(arguments, condition, comparison, runtime, execution).await,
        Op::Apply { arguments, kind, .. } => open_apply(arguments, kind, runtime, execution).await,
        Op::Join { kind, condition, evidence } => {
            open_join(JoinPlan { kind, condition: condition.as_ref(), evidence }, runtime, execution, pushdowns, count_join_rows).await
        }
        Op::Values { .. } | Op::LiteralPages { .. } | Op::ArrowLiteralPages { .. } | Op::List { .. } | Op::ColumnTable { .. }
        | Op::Scan { .. } | Op::Let { .. } | Op::Reference { .. } | Op::Filter { .. } | Op::Project { .. } | Op::Rename { .. }
        | Op::Extend { .. } | Op::Limit { .. } | Op::Unnest { .. } | Op::Ordinality { .. } | Op::Effect { .. } | Op::Window { .. }
        | Op::Distinct | Op::Aggregate { .. } => Err(template_mismatch()),
    }
}

async fn open_values(rows: &[Vec<Expr>], width: usize, execution: Execution) -> Opened {
    let batch = if crate::operators::literals::supports_literal_rows(rows) {
        crate::operators::literals::materialize_literal_rows(rows, execution.context.as_ref())?
    } else {
        materialize_columns(rows, width, &execution.expressions()).await?
    };
    Ok(Some(crate::operators::single_batch(batch, execution.context)))
}

async fn open_column_table(expr: &Expr, execution: Execution) -> Opened {
    let expressions = execution.expressions();
    if let Expr::Parameter { index, .. } = expr
        && let Some(input) = crate::operators::column_table::open_arrow(&expressions, *index)?
    {
        return Ok(Some(input));
    }
    let input = Box::new(execution.open_list(expr.clone(), None).await?);
    Ok(Some(crate::operators::column_table::collect_list_pages(input, Arc::clone(&execution.context)).await?))
}

async fn open_reference(binding: &rtdb_plan::MaterializedBinding, execution: Execution) -> Opened {
    let scope = execution.bindings.as_ref().ok_or_else(|| invalid(crate::errors::MISSING_RELATION, "Reference has no lexical binding"))?;
    Ok(Some(scope.open_columns(binding, execution.context.scan_demand).await?))
}

async fn open_unnest(
    expr: &Expr, ordinality: Option<&Field>, outer: bool, runtime: Arc<EmittedRelation>, execution: Execution,
    pushdowns: Option<Arc<Pushdowns>>,
) -> Opened {
    let schema = runtime.child(0)?.schema().clone();
    let Some(input) = build_child(&runtime, 0, &execution, pushdowns.as_ref()).await? else { return Ok(None); };
    let ordinality = ordinality.map(|field| field.name.clone());
    Ok(Some(Box::new(BatchUnnest::new(input, expr.clone(), schema, ordinality, outer, execution.expressions()))))
}

async fn open_ordinality(
    field: &Field, scope: rtdb_plan::OrdinalityScope, runtime: Arc<EmittedRelation>, execution: Execution,
) -> Opened {
    let Some(input) = open_child(&runtime, 0, &execution, None).await? else { return Ok(None); };
    Ok(Some(Box::new(crate::operators::list::BatchOrdinality::new(input, field.name.clone(), scope, execution.context))))
}

async fn open_effect(
    dispatch: &rtdb_plan::EffectDispatch, args: &[Expr], runtime: Arc<EmittedRelation>, execution: Execution,
) -> Opened {
    let schema = runtime.child(0)?.schema().clone();
    let Some(input) = open_child(&runtime, 0, &execution, None).await? else { return Ok(None); };
    let effect = crate::operators::effect::BatchEffect::new(input, schema, dispatch.clone(), args.to_vec(), execution.expressions());
    Ok(Some(Box::new(effect)))
}

/// What a window operator computes, and over which rows.
#[derive(Clone, Copy)]
struct Windows<'a> {
    partition_by: &'a [rtdb_plan::ColumnId],
    order_by: &'a [SortExpr],
    expressions: &'a [rtdb_plan::WindowExpr],
}

async fn open_window(
    windows: Windows<'_>, input_order: Option<&rtdb_plan::WindowInputOrder>, runtime: Arc<EmittedRelation>, execution: Execution,
    limit: Option<RowNumberLimit>,
) -> Opened {
    let schema = runtime.child(0)?.schema().clone();
    if !BatchWindow::supports(&schema, windows.partition_by, &[], windows.expressions) { return Ok(None); }
    let Some(input) = build_child(&runtime, 0, &execution, None).await? else { return Ok(None); };
    if computes_order(&schema, windows.order_by) { return open_computed_window(windows, input, schema, execution).map(Some); }
    let input_order = input_order.and_then(|plan| InputOrder::from_plan(plan, &execution.context.memory));
    if input_order.is_none() && let Some(limit) = limit && let [rank] = windows.expressions {
        return open_top_k(windows.partition_by, rank, limit, input, &schema, runtime, execution).map(Some);
    }
    Ok(Some(Box::new(window_over(windows, input, schema, windows.order_by.to_vec(), execution, input_order)?)))
}

fn window_over(
    windows: Windows<'_>, input: BatchInput, schema: Schema, order: Vec<SortExpr>, execution: Execution, input_order: Option<InputOrder>,
) -> Result<BatchWindow> {
    let observation = execution.operator_observation();
    let observes = crate::context::operator_evidence_enabled(&execution.context);
    Ok(BatchWindow::with_input_order(input, schema, windows.partition_by, order, windows.expressions,
        crate::sort::SortRuntime::new(execution), observes, input_order)?.observing(observation))
}

/// A window over computed keys. Each key is a column of its own first, which the output leaves out.
fn open_computed_window(windows: Windows<'_>, input: BatchInput, schema: Schema, execution: Execution) -> Result<BoxBatchCursor> {
    let width = schema.len();
    let (input, schema, order) = project_sort_keys(input.batches, schema, windows.order_by, false, &execution)?;
    let positions = (0..width).chain(schema.len()..schema.len() + windows.expressions.len()).collect();
    let memory = Arc::clone(&execution.context.memory);
    let window = window_over(windows, input, schema, order, execution, None)?;
    Ok(Box::new(BatchProject::new(Box::new(window), positions, memory)))
}

/// A row number of which only the first rows of each partition are read. It opens its input again where they do not fit.
fn open_top_k(
    partition_by: &[rtdb_plan::ColumnId], rank: &rtdb_plan::WindowExpr, limit: RowNumberLimit, input: BatchInput, schema: &Schema,
    runtime: Arc<EmittedRelation>, execution: Execution,
) -> Result<BoxBatchCursor> {
    let window_execution = execution.clone();
    let reopen = Box::new(move || {
        Box::pin(async move {
            build_batch_input(runtime, window_execution, None).await?
                .map(|input| input.batches).ok_or_else(|| invalid(crate::errors::WINDOW_INPUT, "Could not replay window input"))
        }) as futures::future::BoxFuture<'static, _>
    });
    let observation = execution.operator_observation();
    let options = crate::sort::sort_options(&execution.context.options);
    let window = TopKWindow::new(input, schema, partition_by, rank, execution.context, options, limit, reopen)?.observing(observation);
    Ok(Box::new(window))
}

async fn open_distinct(runtime: Arc<EmittedRelation>, execution: Execution, pushdowns: Option<Arc<Pushdowns>>) -> Opened {
    let Some(input) = build_child(&runtime, 0, &execution, pushdowns.as_ref()).await? else { return Ok(None); };
    distinct_rows(input, &runtime, execution).map(Some)
}

fn distinct_rows(input: BatchInput, runtime: &EmittedRelation, execution: Execution) -> Result<BoxBatchCursor> {
    let spill = execution.context.spill_access();
    Ok(Box::new(BatchDistinct::new(input, runtime.output(), execution.context, spill)?))
}

/// Whether the inner join `child` may give the number of its rows alone, as every aggregate over it counts them.
fn needs_count_alone(child: &EmittedRelation, groups: &[NamedExpr], aggregates: &[AggregateExpr]) -> bool {
    let inner_join = matches!(child.physical().operator(), Op::Join { kind: JoinKind::Inner, .. });
    let all_count = aggregates.iter().all(|aggregate| step::counts_rows(
        aggregate.function == rtdb_plan::AggregateFunction::CountStar, aggregate.argument.is_some(), aggregate.filter.is_some(),
        aggregate.distinct, aggregate.order_by.len()));
    step::needs_count_alone(groups.len(), aggregates.len(), inner_join, all_count)
}

async fn open_aggregate(
    groups: &[NamedExpr], aggregates: &[AggregateExpr], runtime: Arc<EmittedRelation>, execution: Execution,
    pushdowns: Option<Arc<Pushdowns>>,
) -> Opened {
    let child = runtime.child(0)?;
    let schema = child.schema().clone();
    let count_join_rows = needs_count_alone(&child, groups, aggregates);
    let filters = child_filters(&runtime, 0, pushdowns.as_ref(), &execution)?;
    let Some(BatchInput { batches, shape }) = build_batch_input_with_state(
        child, execution.child(0), filters, false, count_join_rows, None,
    ).await? else { return Ok(None); };
    let (batches, schema, groups) = crate::operators::expressions::project_group_keys(batches, schema, groups, &execution.expressions())?;
    let aggregate = crate::operators::aggregate::AggregateCursor::from_batches(BatchInput { batches, shape }, schema,
        groups, aggregates.to_vec(), runtime, execution)?;
    Ok(Some(Box::new(aggregate)))
}

/// Whether a key of the order is not a column of `schema`, so that the keys are computed into columns first.
fn computes_order(schema: &Schema, order_by: &[SortExpr]) -> bool {
    step::computes_keys(order_by.len(), BatchSort::supports(schema, order_by))
}

async fn open_sort(
    order_by: &[SortExpr], runtime: Arc<EmittedRelation>, execution: Execution, pushdowns: Option<Arc<Pushdowns>>,
) -> Opened {
    let schema = runtime.child(0)?.schema().clone();
    let Some(input) = build_child(&runtime, 0, &execution, pushdowns.as_ref()).await? else { return Ok(None); };
    sort_prefix(input, schema, order_by, false, execution, 0, i64::MAX as u64).map(Some)
}

/// `bounds` are the offset and the row count.
async fn open_sort_limit(
    order_by: &[SortExpr], bounds: [Option<&Expr>; 2], runtime: Arc<EmittedRelation>, mut execution: Execution,
    pushdowns: Option<Arc<Pushdowns>>,
) -> Opened {
    // Bounds determine scan demand, but an input opening failure takes precedence.
    // Even an invalid bound requires admission, without reading any candidates.
    let [offset, fetch] = bounds;
    let limits: Result<_> = async {
        let offset = row_limit(offset, &execution).await?.unwrap_or(0);
        let count = row_limit(fetch, &execution).await?;
        Ok((offset, count))
    }.await;
    let admission_only = match &limits {
        Ok((offset, count)) => step::is_empty_limit(*offset, *count),
        Err(_) => true,
    };
    if admission_only {
        execution.context = execution.context.for_scan_admission();
    }
    let child = runtime.child(0)?;
    let preserve_distance = projects_distance(child.relation());
    let schema = child.schema().clone();
    let Some(input) = build_child(&runtime, 0, &execution, pushdowns.as_ref()).await? else { return Ok(None); };
    let (offset, count) = limits?;
    if admission_only {
        return Ok(Some(Box::new(BatchLimit::new(input.batches, offset, count, execution.context))));
    }
    sort_prefix(input, schema, order_by, preserve_distance, execution, offset, sort_prefix_len(offset, count)).map(Some)
}

/// The rows of `input` from `offset` to `prefix` in the order `order_by`, or as they come where it names no key.
fn sort_prefix(
    input: BatchInput, schema: Schema, order_by: &[SortExpr], preserve_distance: bool, execution: Execution, offset: u64, prefix: u64,
) -> Result<BoxBatchCursor> {
    if order_by.is_empty() {
        return Ok(Box::new(BatchLimit::new(input.batches, offset, Some(step::rows_after(prefix, offset)), execution.context)));
    }
    sort_batches(input, schema, order_by, preserve_distance, execution, [offset, prefix], std::convert::identity)
}

/// Sorts `input`. Each computed key is a column of its own first, which the output leaves out. `pages` sets how the sort cuts its pages.
fn sort_batches(
    input: BatchInput, schema: Schema, order_by: &[SortExpr], preserve_distance: bool, execution: Execution, [offset, prefix]: [u64; 2],
    pages: fn(BatchSort) -> BatchSort,
) -> Result<BoxBatchCursor> {
    let observation = execution.operator_observation();
    if !computes_order(&schema, order_by) {
        let sort = BatchSort::new(input, schema, order_by.to_vec(), crate::sort::SortRuntime::new(execution), offset, prefix)?;
        return Ok(Box::new(pages(sort.observing(observation))));
    }
    let positions = (0..schema.len()).collect();
    let memory = Arc::clone(&execution.context.memory);
    let (input, schema, order) = project_sort_keys(input.batches, schema, order_by, preserve_distance, &execution)?;
    let sort = BatchSort::new(input, schema, order, crate::sort::SortRuntime::new(execution), offset, prefix)?;
    Ok(Box::new(BatchProject::new(Box::new(pages(sort.observing(observation))), positions, memory)))
}

/// `columns` are the row's id, the bounds of its valid time and its document.
async fn open_patch_gaps(
    columns: [rtdb_plan::ColumnId; 4], period: [rtdb_plan::PatchEndpoint; 2], runtime: Arc<EmittedRelation>, execution: Execution,
) -> Opened {
    let sorted = runtime.child(0)?;
    let batches = match sorted.physical().operator() {
        Op::Sort { order_by } => open_patch_order(order_by, &sorted, execution.child(0).in_operator()).await?,
        _ => open_child(&runtime, 0, &execution, None).await?,
    };
    let Some(batches) = batches else { return Ok(None); };
    let [from, to] = period;
    let gaps = crate::operators::patch::BatchPatchGaps::new(batches, sorted.schema(), columns, from, to, execution.expressions())?;
    Ok(Some(Box::new(gaps)))
}

/// Opens the sort below a patch, which keeps the pages of its input. It reports as the operator `sorted`.
async fn open_patch_order(order_by: &[SortExpr], sorted: &EmittedRelation, execution: Execution) -> Opened {
    let schema = sorted.child(0)?.schema().clone();
    let Some(input) = build_child(sorted, 0, &execution, None).await? else { return Ok(None); };
    let batches = if order_by.is_empty() { input.batches } else {
        sort_batches(input, schema, order_by, false, execution.clone(), [0, i64::MAX as u64], BatchSort::preserving_pages)?
    };
    let analysis = execution.analysis.clone();
    let batches = crate::analysis::wrap_batches(batches, analysis.clone(), &execution.context);
    Ok(Some(crate::trace::wrap_batches(batches, analysis, sorted.physical(), &execution.context)))
}

async fn open_set(
    operator: SetOperator, all: bool, runtime: Arc<EmittedRelation>, execution: Execution, pushdowns: Option<Arc<Pushdowns>>,
) -> Opened {
    let Some(left) = build_child(&runtime, 0, &execution, pushdowns.as_ref()).await? else { return Ok(None); };
    let Some(right) = build_child(&runtime, 1, &execution, pushdowns.as_ref()).await? else { return Ok(None); };
    if operator != SetOperator::Union {
        let spill = execution.context.spill_access();
        return Ok(Some(Box::new(BatchSet::new(left, right, operator, all, runtime, execution.context, spill))));
    }
    let shape = left.shape.merge(right.shape);
    let union = BatchUnion::new(left.batches, right.batches);
    if step::keeps_duplicates(true, all) {
        return Ok(Some(Box::new(union.observing(execution.operator_observation().as_ref()))));
    }
    distinct_rows(BatchInput { batches: Box::new(union), shape }, &runtime, execution).map(Some)
}

async fn open_mark(
    arguments: &[(usize, Expr)], condition: &Option<Expr>, comparison: &Expr, runtime: Arc<EmittedRelation>, execution: Execution,
) -> Opened {
    if arguments.is_empty() { return open_shared_mark(condition, comparison, &runtime, execution); }
    let child = runtime.child(0)?;
    let schema = child.output();
    let dependent = runtime.child(1)?;
    let comparison = crate::operators::mark::marked_pair(condition, comparison);
    let comparison_schema = schema.schema().concat(dependent.schema())?;
    let Some(input) = open_batch_cursor(child, execution.child(0), None).await? else { return Ok(None); };
    let plan = apply_plan(dependent, schema, arguments, ApplyKind::Mark, None, Some((comparison, comparison_schema)), None, execution);
    Ok(Some(Box::new(BatchApply::new(input, plan))))
}

/// A mark whose dependent side is the same for every row, which is read once.
fn open_shared_mark(condition: &Option<Expr>, comparison: &Expr, runtime: &EmittedRelation, execution: Execution) -> Opened {
    let (build, probe) = (runtime.child(1)?, runtime.child(0)?);
    let Some(probe_side) = probe_input(Arc::clone(&probe), execution.child(0), None)? else { return Ok(None); };
    let Some(build_side) = probe_input(Arc::clone(&build), execution.child(1), None)? else { return Ok(None); };
    let keys = condition.is_none().then(|| crate::operators::mark::batch_membership_keys(probe.schema(), build.schema(), comparison)).flatten();
    let schema = probe.schema().concat(build.schema())?;
    match keys {
        Some(keys) => open_membership(keys, build.relation(), build_side, probe_side, execution),
        None => open_marked_pairs(marked_layout(condition, comparison, &build, &probe, &execution)?, schema,
            crate::operators::mark::marked_pair(condition, comparison), build_side, probe_side, execution),
    }.map(Some)
}

fn open_membership(
    keys: (usize, usize), dependent: &Relation, build: ProbeInput, probe: ProbeInput, execution: Execution,
) -> Result<BoxBatchCursor> {
    let bounded = crate::operators::mark::bounded_membership_input(dependent)
        && crate::join::rows_at_most(dependent, &execution)? <= execution.context.options.join_build_rows;
    let observes = crate::context::operator_evidence_enabled(&execution.context);
    let observation = execution.operator_observation();
    Ok(Box::new(crate::operators::mark::BatchMembership::new(
        build, probe, keys, !bounded, execution.context.clone(), observation, observes,
    )))
}

fn marked_layout(
    condition: &Option<Expr>, comparison: &Expr, build: &EmittedRelation, probe: &EmittedRelation, execution: &Execution,
) -> Result<Option<JoinLayout>> {
    keys_of_mark(build.relation(), probe.relation(), condition, comparison, build.schema(), probe.schema(), &execution.expressions())
}

fn open_marked_pairs(
    keys: Option<JoinLayout>, schema: Schema, comparison: Expr, build: ProbeInput, probe: ProbeInput, execution: Execution,
) -> Result<BoxBatchCursor> {
    let schema = match &keys {
        Some(keys) => keys.right.schema.concat(&keys.left.schema)?,
        None => schema,
    };
    let observes = crate::context::operator_evidence_enabled(&execution.context);
    let observation = execution.operator_observation();
    let expressions = execution.expressions();
    Ok(Box::new(crate::operators::mark::SharedBatchMark::new(
        build, probe, schema, comparison, keys, execution.context.clone(), expressions, observation, observes,
    )))
}

async fn open_apply(
    arguments: &[(usize, Expr)], kind: ApplyKind, runtime: Arc<EmittedRelation>, execution: Execution,
) -> Opened {
    if matches!(kind, ApplyKind::LeftUnnest) { return open_left_unnest(arguments, &runtime, execution).await; }
    let child = runtime.child(0)?;
    let schema = child.output();
    let dependent = runtime.child(1)?;
    let Some(input) = open_batch_cursor(child, execution.child(0), None).await? else { return Ok(None); };
    let document_field = matches!(kind, ApplyKind::Pull | ApplyKind::PullMany)
        .then(|| runtime.schema().fields().last().cloned()).flatten();
    let reuse = matches!(kind, ApplyKind::Inner | ApplyKind::Left | ApplyKind::Single | ApplyKind::Scalar | ApplyKind::Pull | ApplyKind::PullMany)
        .then(|| ApplyReuse::admit(dependent.relation(), schema.schema(), arguments)).flatten();
    let plan = apply_plan(dependent, schema, arguments, kind, document_field, None, reuse, execution);
    Ok(Some(Box::new(BatchApply::new(input, plan))))
}

async fn open_left_unnest(arguments: &[(usize, Expr)], runtime: &EmittedRelation, execution: Execution) -> Opened {
    let child = runtime.child(0)?;
    let dependent = runtime.child(1)?;
    let expansion = BatchFilteredUnnestPlan::new(&child, &dependent, arguments)?;
    let schema = child.output();
    let Some(input) = open_batch_cursor(child, execution.child(0), None).await? else { return Ok(None); };
    let plan = apply_plan(dependent, schema, arguments, ApplyKind::Left, None, None, None, execution);
    let cursor: BoxBatchCursor = match expansion {
        Some(expansion) => Box::new(BatchFilteredUnnest::new(input, expansion, plan)),
        None => Box::new(BatchApply::new(input, plan)),
    };
    Ok(Some(cursor))
}

/// What the plan says of a join.
#[derive(Clone, Copy)]
struct JoinPlan<'a> {
    kind: JoinKind,
    condition: Option<&'a Expr>,
    evidence: Option<rtdb_plan::JoinPlanEvidence>,
}

impl JoinPlan<'_> {
    /// Whether the join builds its right input. The plan decides it for an inner join, and else the row counts.
    fn swapped(&self, runtime: &EmittedRelation, execution: &Execution) -> Result<bool> {
        let planned = step::planned_swap(self.evidence.map(|evidence| evidence.build_left), self.kind == JoinKind::Inner);
        if let Some(swapped) = planned { return Ok(swapped); }
        let [left, right] = runtime.physical().children() else { return Err(template_mismatch()); };
        Ok(!crate::join::build_left(left.logical(), right.logical(), self.kind, execution)?)
    }

    /// The keys of the join where it builds the input `build` and probes with `probe`.
    fn layout(&self, runtime: &EmittedRelation, build: usize, probe: usize, execution: &Execution) -> Result<JoinLayout> {
        let (build, probe) = (runtime.child(build)?, runtime.child(probe)?);
        let mut layout = JoinLayout::new(build.relation(), probe.relation(), self.condition, &execution.context.memory)?;
        layout.resolve_types(build.schema(), probe.schema(), &execution.expressions())?;
        Ok(layout)
    }
}

async fn open_join(
    plan: JoinPlan<'_>, runtime: Arc<EmittedRelation>, execution: Execution, pushdowns: Option<Arc<Pushdowns>>, count_rows: bool,
) -> Opened {
    if plan.kind == JoinKind::Cross { return open_cross(&runtime, execution, pushdowns.as_ref()).await; }
    if both_shapes(&runtime)?.is_none() { return Ok(None); }
    let swapped = plan.swapped(&runtime, &execution)?;
    let (build_side, probe_side) = step::sides(swapped);
    let layout = plan.layout(&runtime, build_side, probe_side, &execution)?;
    let Some(order) = crate::operators::batch_join::key_order(&layout) else { return Ok(None); };
    let (theta, residual) = tests_beside_keys(&layout, &execution)?;
    let probe_filters = child_filters(&runtime, probe_side, pushdowns.as_ref(), &execution)?;
    let Some(build) = build_child(&runtime, build_side, &execution, pushdowns.as_ref()).await? else { return Ok(None); };
    let Some(probe) = probe_input(runtime.child(probe_side)?, execution.child(probe_side), probe_filters)? else { return Ok(None); };
    let original = swapped.then(|| plan.layout(&runtime, 0, 1, &execution)).transpose()?;
    let observation = execution.operator_observation();
    let join = BatchJoin::new(build, probe, layout, order, execution.expressions(), execution.context)
        .observing(observation).swapped(original.map(JoinLayout::into_reservation)).with_kind(plan.kind)
        .with_theta(theta).with_residual(residual);
    Ok(Some(Box::new(if count_rows { join.counting_rows() } else { join })))
}

/// How a join tests the part of its condition that is no key: column by column, or else as one expression.
fn tests_beside_keys(layout: &JoinLayout, execution: &Execution) -> Result<(ThetaTests, Option<Residual>)> {
    let memory = &execution.context.memory;
    let comparisons = layout.comparisons.get(layout.left.key_count()..).ok_or_else(template_mismatch)?;
    Ok(match ThetaTests::bind(&layout.left.schema, &layout.right.schema, comparisons, memory) {
        Some(theta) => (theta, None),
        None => (ThetaTests::default(), Some(Residual::new(layout, memory)?)),
    })
}

async fn open_cross(runtime: &EmittedRelation, execution: Execution, pushdowns: Option<&Arc<Pushdowns>>) -> Opened {
    let Some(left) = open_child(runtime, 0, &execution, pushdowns).await? else { return Ok(None); };
    let Some(right) = open_child(runtime, 1, &execution, pushdowns).await? else { return Ok(None); };
    Ok(Some(Box::new(crate::operators::cross::CrossBatchJoin::new(left, right, execution.context))))
}

/// Opens a plan as Arrow batches, including the charge for the root operator's state.
pub(crate) async fn build_columns(runtime: Arc<EmittedRelation>, execution: Execution) -> Opened {
    execution.context.check_cancelled()?;
    open_batch_cursor_with_state(runtime, execution, None, true, false, None).await
}

/// Only a scan or lexical reference needs the demand of a matching reader.
fn defer_materialized(bound: &EmittedRelation, body: &EmittedRelation, binding: &Arc<rtdb_plan::MaterializedBinding>) -> bool {
    let needs_demand = bound.relation().nodes().iter().any(|node| matches!(node.node(),
        RelationNode::Scan(_) | RelationNode::Reference { .. }));
    needs_demand && reads_binding(body.relation(), binding)
}

fn reads_binding(body: &Relation, binding: &Arc<rtdb_plan::MaterializedBinding>) -> bool {
    use step::Reference;
    let mut pending = vec![body];
    while let Some(node) = pending.pop() {
        match node.node() {
            RelationNode::Reference { binding: used } => {
                match step::reference_step(Arc::ptr_eq(used, binding), used.name == binding.name) {
                    Reference::Shared => return true,
                    Reference::CompareRelation if used.relation == binding.relation => return true,
                    Reference::OtherName | Reference::CompareRelation => {}
                }
            }
            // Only the inner definition still sees the outer binding.
            RelationNode::Let { binding: inner, .. } if inner.name == binding.name => {
                pending.push(inner.relation.as_ref());
            }
            _ => node.for_each_child(|child| pending.push(child.as_ref())),
        }
    }
    false
}

async fn build_materialized_columns(runtime: &Arc<EmittedRelation>, binding: &Arc<rtdb_plan::MaterializedBinding>,
    execution: Execution) -> Opened {
    let body = runtime.child(1)?;
    let bound = runtime.child(0)?;
    if batch_shape(&body)?.is_none() || batch_shape(&bound)?.is_none() {
        return Ok(None);
    }
    let reservation = state_reservation(runtime, &execution)?;
    let schema = bound.schema().clone();
    use crate::operators::materialized::{BindingInput, BindingScope, ScanDemand};
    let source = execution.child(0);
    let input = if defer_materialized(&bound, &body, binding) {
        BindingInput::Deferred(Box::new(move |demand| {
            let bound = Arc::clone(&bound);
            let mut source = source.clone();
            if demand == ScanDemand::AdmissionOnly {
                source.context = source.context.for_scan_admission();
            }
            Box::pin(async move {
                open_batch_cursor(bound, source, None).await?
                    .ok_or_else(|| invalid(crate::errors::MATERIALIZED_BINDING, "Materialized input cannot open as Arrow"))
            })
        }))
    } else {
        let Some(input) = open_batch_cursor(bound, source, None).await? else { return Ok(None); };
        BindingInput::Opened(input)
    };
    let context = &execution.context;
    let scope = BindingScope::columns(Arc::clone(binding), input, schema, execution.bindings.clone(), context.clone())?;
    let mut body_execution = execution.child(1);
    body_execution.bindings = Some(Arc::clone(&scope));
    let body = open_batch_cursor(body, body_execution, None).await?
        .ok_or_else(|| invalid(crate::errors::MATERIALIZED_BINDING, "Materialized body cannot open as Arrow"))?;
    let cursor = Box::new(crate::operators::materialized::ColumnLetCursor { body, _binding: scope });
    let cursor = retain_batch_state(cursor, reservation);
    Ok(Some(cursor))
}

fn state_reservation(runtime: &Arc<EmittedRelation>, execution: &Execution) -> Result<Arc<rtdb_budget::memory::MemoryReservation>> {
    let state_bound = runtime.operators().state_bound(|| {
        let bound = rtdb_plan::local_relation_allocation_bound(runtime.relation())?;
        let bound = with_schema(bound, runtime.schema())?;
        (0..runtime.physical().children().len()).try_fold(bound, |bound, index| with_schema(bound, runtime.child(index)?.schema()))
    })?;
    execution.context.memory.reserve(state_bound)
}

fn with_schema(bound: usize, schema: &Schema) -> Result<usize> {
    step::state_with(bound, rtdb_plan::schema_allocation_bound(schema)?)
        .ok_or_else(|| invalid(crate::errors::OPERATOR_SIZE, "Operator schema copies exceed addressable memory"))
}

/// Whether the subtree opens as batches, and if so whether they pass through a projection; the same for either batch output.
fn batch_shape(runtime: &Arc<EmittedRelation>) -> Result<Option<BatchShape>> {
    runtime.operators().shape(|| stacker::maybe_grow(512 * 1024, 2 * 1024 * 1024, || batch_shape_at(runtime)))
}

/// The keys by which a mark finds the candidates of a row. `None` where no equality of its condition is between the two sides.
fn keys_of_mark(dependent: &Relation, input: &Relation, condition: &Option<Expr>, comparison: &Expr, build: &Schema, probe: &Schema,
    expressions: &crate::operators::expression_execution::ExpressionExecution,
) -> Result<Option<JoinLayout>> {
    let Some(equalities) = crate::operators::mark::hashed_equalities(condition, comparison) else { return Ok(None) };
    let mut layout = JoinLayout::new(dependent, input, Some(&equalities), expressions.context.memory())?;
    if layout.left.key_count() == 0 { return Ok(None); }
    layout.resolve_types(build, probe, expressions)?;
    Ok(Some(layout))
}

fn template_mismatch() -> rtdb_value::error::Anomaly { invalid(crate::errors::OPERATOR_TEMPLATE, "Operator template disagrees with its plan") }

/// What `runtime`'s node alone decides about its operator.
fn operator_template(runtime: &EmittedRelation) -> Result<OperatorTemplate> {
    Ok(match runtime.physical().operator() {
        Op::Scan { scan, .. } => OperatorTemplate::Scan { filter: Predicates::conjunction(Arc::new(runtime.schema().clone()), &scan.predicates)? },
        Op::Filter { predicate, .. } => OperatorTemplate::Filter(stacked_filters(predicate, runtime.child(0)?)?),
        Op::Project { expressions, .. } | Op::Rename { expressions, .. } => {
            OperatorTemplate::Project(ProjectionTemplate::bind(runtime.child(0)?.schema(), expressions)?)
        }
        Op::Extend { expressions, .. } => {
            let child = runtime.child(0)?;
            let schema = child.schema();
            let projections = schema.fields().iter().map(Field::expression)
                .chain(expressions.iter().map(|named| named.expr.clone())).collect();
            OperatorTemplate::Extend { expressions: Projections::new(Arc::new(schema.clone()), projections)? }
        }
        _ => OperatorTemplate::Other,
    })
}

/// Bind the top predicate first to preserve error precedence. Bind the lower stages in evaluation order.
fn stacked_filters(predicate: &Expr, mut input: Arc<EmittedRelation>) -> Result<StackedFilters> {
    let schema = Arc::new(input.schema().clone());
    let top = rtdb_eval::Program::bind_builtin(predicate, &schema)?;
    let mut stages = Vec::new();
    let mut bounds = Vec::new();
    while let Op::Filter { predicate, .. } = input.physical().operator() {
        bounds.push(rtdb_plan::local_relation_allocation_bound(input.relation())?);
        stages.push(predicate.clone());
        input = input.child(0)?;
    }
    if stages.is_empty() {
        let predicates = Predicates { schema, stages: Arc::from([predicate.clone()]), compiled: Arc::from([top]) };
        return Ok(StackedFilters { predicates, bounds });
    }
    stages.reverse();
    let mut compiled = Vec::with_capacity(stages.len() + 1);
    for stage in &stages { compiled.push(rtdb_eval::Program::bind_builtin(stage, &schema)?); }
    stages.push(predicate.clone());
    compiled.push(top);
    let predicates = Predicates { schema, stages: stages.into(), compiled: compiled.into() };
    Ok(StackedFilters { predicates, bounds })
}

/// `input` with a column more for each key of `order_by` that is no column, and the order over those columns.
fn project_sort_keys(
    input: BoxBatchCursor, schema: Schema, order_by: &[SortExpr], preserve_distance: bool, execution: &Execution,
) -> Result<(BatchInput, Schema, Vec<SortExpr>)> {
    let mut columns = schema.fields().iter().map(Field::expression).collect::<Vec<_>>();
    let mut fields = schema.fields().to_vec();
    let mut order = Vec::with_capacity(order_by.len());
    let mut greatest = fields.iter().map(|field| field.id.0).fold(0, step::greater_id);
    for key in order_by {
        if matches!(key.expr, Expr::Column { .. }) {
            order.push(key.clone());
            continue;
        }
        let id = unused_id(greatest, &fields)?;
        greatest = step::greater_id(greatest, id);
        let field = Field { id: rtdb_plan::ColumnId(id), name: format!("sort_key_{id}"),
            qualifier: None, qualified_only: false, unnamed: true, data_type: key.expr.data_type() };
        order.push(SortExpr { expr: field.expression(), descending: key.descending, nulls_first: key.nulls_first });
        fields.push(field);
        columns.push(key.expr.clone());
    }
    let output = Schema::new(fields)?;
    let input = Box::new(BatchExpressions::new(input, schema, columns, execution.expressions())?
        .validating_input(true)
        .preserving_remaining(preserve_distance || order_by.first().is_some_and(|key| distance_key(&key.expr))));
    Ok((BatchInput::projected(input), output, order))
}

/// A column id that no field has: the one after the greatest, or the first free one where there is none after it.
fn unused_id(greatest: u32, fields: &[Field]) -> Result<u32> {
    step::id_after(greatest).or_else(|| (0..u32::MAX).find(|id| !fields.iter().any(|field| field.id.0 == *id)))
        .ok_or_else(|| invalid(crate::errors::SORT_KEY, "Sort key column ID exceeds its range"))
}

fn batch_shape_at(runtime: &Arc<EmittedRelation>) -> Result<Option<BatchShape>> {
    match runtime.physical().operator() {
        Op::Scan { .. } | Op::Reference { .. } | Op::Values { .. } | Op::LiteralPages { .. } | Op::ArrowLiteralPages { .. }
        | Op::List { .. } | Op::ColumnTable { .. } => Ok(Some(BatchShape::Native)),
        Op::Distinct | Op::Apply { .. } | Op::Limit { .. } | Op::Unnest { .. } | Op::Ordinality { .. } | Op::Effect { .. } => {
            batch_shape(&runtime.child(0)?)
        }
        Op::Project { .. } | Op::Rename { .. } | Op::Extend { .. } => Ok(batch_shape(&runtime.child(0)?)?.map(|_| BatchShape::Projected)),
        Op::Aggregate { .. } => Ok(batch_shape(&runtime.child(0)?)?.map(|_| BatchShape::Native)),
        Op::Filter { .. } => batch_shape(&below_filters(runtime.child(0)?)?),
        Op::Let { .. } => shape_beside(runtime, 0, 1),
        _ => shape_ordered_or_paired(runtime),
    }
}

/// The shape of an operator that orders its input or reads two.
fn shape_ordered_or_paired(runtime: &Arc<EmittedRelation>) -> Result<Option<BatchShape>> {
    match runtime.physical().operator() {
        Op::Mark { arguments, .. } => shape_of_mark(arguments, runtime),
        Op::Set { operator: SetOperator::Intersect | SetOperator::Except, .. } => Ok(both_shapes(runtime)?.map(|(left, _)| left)),
        Op::Set { operator: SetOperator::Union, .. } | Op::Join { .. } => Ok(both_shapes(runtime)?.map(|(left, right)| left.merge(right))),
        Op::PatchGaps { .. } => batch_shape(&below_sort(runtime.child(0)?)?),
        Op::Window { partition_by, order_by, expressions, .. } => shape_of_window(Windows { partition_by, order_by, expressions }, runtime),
        Op::Sort { order_by } | Op::SortLimit { order_by, .. } => shape_in_order(order_by, runtime),
        Op::Values { .. } | Op::LiteralPages { .. } | Op::ArrowLiteralPages { .. } | Op::List { .. } | Op::ColumnTable { .. }
        | Op::Scan { .. } | Op::Let { .. } | Op::Reference { .. } | Op::Filter { .. } | Op::Project { .. } | Op::Rename { .. }
        | Op::Extend { .. } | Op::Limit { .. } | Op::Unnest { .. } | Op::Ordinality { .. } | Op::Effect { .. }
        | Op::Distinct | Op::Aggregate { .. } | Op::Apply { .. } => Err(template_mismatch()),
    }
}

/// The input below every filter directly under another.
fn below_filters(mut input: Arc<EmittedRelation>) -> Result<Arc<EmittedRelation>> {
    while matches!(input.physical().operator(), Op::Filter { .. }) { input = input.child(0)?; }
    Ok(input)
}

/// The input of the sort that `input` is, or else `input` itself.
fn below_sort(input: Arc<EmittedRelation>) -> Result<Arc<EmittedRelation>> {
    if matches!(input.physical().operator(), Op::Sort { .. }) { input.child(0) } else { Ok(input) }
}

/// The shape of the input `given`, where the input `needed` opens as batches too.
fn shape_beside(runtime: &EmittedRelation, needed: usize, given: usize) -> Result<Option<BatchShape>> {
    if batch_shape(&runtime.child(needed)?)?.is_none() { return Ok(None); }
    batch_shape(&runtime.child(given)?)
}

/// A mark without arguments also reads its dependent side as batches.
fn shape_of_mark(arguments: &[(usize, Expr)], runtime: &EmittedRelation) -> Result<Option<BatchShape>> {
    if arguments.is_empty() { shape_beside(runtime, 1, 0) } else { batch_shape(&runtime.child(0)?) }
}

fn both_shapes(runtime: &EmittedRelation) -> Result<Option<(BatchShape, BatchShape)>> {
    Ok(batch_shape(&runtime.child(0)?)?.zip(batch_shape(&runtime.child(1)?)?))
}

fn shape_of_window(windows: Windows<'_>, runtime: &EmittedRelation) -> Result<Option<BatchShape>> {
    let supported = BatchWindow::supports(runtime.child(0)?.schema(), windows.partition_by, &[], windows.expressions);
    if supported { shape_in_order(windows.order_by, runtime) } else { Ok(None) }
}

/// The shape of an input put in order. Computed keys go through a projection.
fn shape_in_order(order_by: &[SortExpr], runtime: &EmittedRelation) -> Result<Option<BatchShape>> {
    let child = runtime.child(0)?;
    let computed = computes_order(child.schema(), order_by);
    Ok(batch_shape(&child)?.map(|shape| if computed { BatchShape::Projected } else { shape }))
}

async fn open_system_relation(scan: &rtdb_plan::Scan, id: rtdb_plan::SystemRelationId, runtime: &Arc<EmittedRelation>, execution: Execution) -> Result<BoxBatchCursor> {
    let execution = execution.in_operator();
    execution.context.check_cancelled()?;
    let reservation = state_reservation(runtime, &execution)?;
    let input = crate::catalog_relation::open_system_scan(scan, id, &execution.context).await?;
    tested_source(input, scan, runtime, &execution, reservation)
}

async fn open_external_table(scan: &rtdb_plan::Scan, runtime: &Arc<EmittedRelation>, execution: Execution) -> Result<BoxBatchCursor> {
    let execution = execution.in_operator();
    execution.context.check_cancelled()?;
    let reservation = state_reservation(runtime, &execution)?;
    let input = crate::external::open_external_scan(scan, runtime.schema(), execution.clone()).await?;
    tested_source(input, scan, runtime, &execution, reservation)
}

/// The rows of `input` that pass the predicates of `scan`, which its source did not test, reported as one operator.
fn tested_source(
    input: BoxBatchCursor, scan: &rtdb_plan::Scan, runtime: &Arc<EmittedRelation>, execution: &Execution,
    reservation: Arc<rtdb_budget::memory::MemoryReservation>,
) -> Result<BoxBatchCursor> {
    let batches: BoxBatchCursor = match rtdb_plan::tested_in_order(scan.predicates.iter().cloned()) {
        Some(predicate) => Box::new(BatchFilter::new(input, runtime.schema().clone(), predicate, execution.expressions())?),
        None => input,
    };
    let batches = retain_batch_state(batches, reservation);
    let (analysis, context) = (execution.analysis.clone(), &execution.context);
    Ok(crate::trace::wrap_batches(crate::analysis::wrap_batches(batches, analysis.clone(), context), analysis, runtime.physical(), context))
}

#[cold]
fn row_limit_boxed<'a>(
    expr: Option<&'a Expr>,
    execution: &'a Execution,
) -> futures::future::BoxFuture<'a, Result<Option<u64>>> {
    Box::pin(row_limit(expr, execution))
}

async fn row_limit(expr: Option<&Expr>, execution: &Execution) -> Result<Option<u64>> {
    let Some(expr) = expr else { return Ok(None); };
    let scope = execution.scope()?;
    let value = execution.evaluate(&scope, expr, &Schema::default(), &[]).await?;
    if let Some(count) = integer(&value).and_then(checked_row_count) { return Ok(Some(count)); }
    let description = match value {
        Value::Null | Value::Undefined => "null".to_owned(),
        Value::Utf8(value) => value,
        Value::Bool(value) => value.to_string(),
        other => integer(&other).map(|value|value.to_string())
            .or_else(||rtdb_storage_encoding::numeric::number(&other).map(|value|value.to_string()))
            .unwrap_or_else(||format!("{:?}",other.logical_type())),
    };
    Err(rtdb_value::error::Anomaly::from_code(rtdb_lang::errors::EXPECTED_NUMBER, format!("Expected: number, got: {description}")))
}

#[cfg(test)]
#[path = "page_contract_tests.rs"]
mod page_contract_tests;

#[cfg(test)]
#[path = "project_page_tests.rs"]
mod project_page_tests;

#[cfg(test)]
#[path = "mark_page_tests.rs"]
mod mark_page_tests;

#[cfg(test)]
#[path = "join_page_tests.rs"]
mod join_page_tests;

#[cfg(test)]
mod template_tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_plan::{ColumnId, Field, UnaryOp};
    use rtdb_storage_encoding::logical::ScalarType;

    fn catalog() -> crate::CatalogSnapshot {
        let storage = Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        let database = crate::DatabaseSnapshot::without_partitions(storage, crate::open_source);
        crate::CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap()
    }

    /// `$1` as `a`, extended with `a IS NULL` as `b`, under two stacked filters and a reordering projection.
    fn plan() -> Arc<Relation> {
        let field = |id: u32, name: &str, data_type: LogicalType| Field { id: ColumnId(id), name: name.into(), qualifier: None, qualified_only: false,
            unnamed: false, data_type };
        let a = field(0, "a", LogicalType::Scalar(ScalarType::I64));
        let b = field(1, "b", LogicalType::Scalar(ScalarType::Bool));
        let values = Arc::new(Relation::new(Schema::new(vec![a.clone()]).unwrap(),
            RelationNode::Values { rows: vec![vec![Expr::Parameter { index: 0, data_type: a.data_type.clone() }]] }).unwrap());
        let extended = Arc::new(values.extend(vec![NamedExpr { field: b.clone(), expr: Expr::unary(UnaryOp::IsNull, a.expression()) }]).unwrap());
        let inner = Arc::new(extended.filter(Expr::unary(UnaryOp::IsNotNull, a.expression())).unwrap());
        let outer = Arc::new(inner.filter(Expr::unary(UnaryOp::Not, b.expression())).unwrap());
        Arc::new(outer.project(vec![NamedExpr { field: b.clone(), expr: b.expression() }, NamedExpr { field: a.clone(), expr: a.expression() }]).unwrap())
    }

    fn nodes(root: &Arc<EmittedRelation>) -> Vec<Arc<EmittedRelation>> {
        let mut nodes = vec![Arc::clone(root)];
        let mut next = 0;
        while let Some(node) = nodes.get(next).cloned() {
            nodes.extend((0..2).map_while(|index| node.child(index).ok()));
            next += 1;
        }
        nodes
    }

    #[test]
    fn a_shadowing_let_reads_the_outer_binding_only_in_its_definition() {
        use rtdb_plan::MaterializedBinding;
        let source = plan();
        let node = |node| Arc::new(Relation::new(source.schema().clone(), node).unwrap());
        let binding = |name: &str, relation| Arc::new(MaterializedBinding { name: name.into(), relation });
        let reference = |binding| node(RelationNode::Reference { binding });
        let outer = binding("c", source.clone());
        let nested = |binding, body| node(RelationNode::Let { binding, body });
        let identical = binding("c", source.clone());
        let inner = reference(identical.clone());
        assert!(reads_binding(&inner, &outer));
        assert!(!reads_binding(&nested(identical, inner), &outer));
        let dependent = binding("c", reference(outer.clone()));
        assert!(reads_binding(&nested(dependent.clone(), reference(dependent)), &outer));
        assert!(reads_binding(&nested(binding("other", source.clone()), reference(outer.clone())), &outer));
    }

    #[test]
    fn filter_templates_keep_lower_stages_first_and_charge_only_passed_operators() {
        use rtdb_eval::{LoweredNode, ProgramNode};
        let memory = MemoryBudget::new(1 << 24);
        let root = EmittedRelation::derive(plan(), &[LogicalType::Scalar(ScalarType::I64)], &memory).unwrap();
        let outer = root.child(0).unwrap();
        let inner = outer.child(0).unwrap();
        let OperatorTemplate::Filter(single) = operator_template(&inner).unwrap() else { panic!() };
        assert!(single.bounds.is_empty());
        assert_eq!(single.predicates.compiled.len(), 1);
        let OperatorTemplate::Filter(stacked) = operator_template(&outer).unwrap() else { panic!() };
        assert_eq!(stacked.bounds, [rtdb_plan::local_relation_allocation_bound(inner.relation()).unwrap()]);
        assert_eq!(stacked.predicates.stages.first(), single.predicates.stages.first());
        let ops = stacked.predicates.compiled.iter().map(|program| {
            let ProgramNode::Lowered(LoweredNode::Unary { op, .. }) = program.root() else { panic!() };
            *op
        }).collect::<Vec<_>>();
        assert_eq!(ops, [UnaryOp::IsNotNull, UnaryOp::Not]);
        let missing = Expr::column(ColumnId(99), LogicalType::Scalar(ScalarType::Bool));
        let error = rtdb_eval::Program::bind_builtin(&missing, inner.schema()).unwrap_err();
        assert_eq!(stacked_filters(&missing, inner).unwrap_err(), error);
    }

    #[test]
    fn a_compiled_plan_decides_operator_templates_consistently() {
        let relation = plan();
        let query = MemoryBudget::new(1 << 24);
        let compiled = crate::operators::CompiledQuery::new();
        let integers = [LogicalType::Scalar(ScalarType::I64)];
        let mode = rtdb_plan::EmissionMode::Execution;
        let emitted = nodes(&compiled.emit(&rtdb_plan::PhysicalNode::lower(Arc::clone(&relation)), &integers, &query, mode).unwrap());
        let fresh = nodes(&EmittedRelation::emit(rtdb_plan::PhysicalNode::lower(Arc::clone(&relation)), &integers, &query, mode).unwrap());
        assert_eq!(emitted.len(), fresh.len());
        assert!(fresh.iter().any(|node| matches!(operator_template(node).unwrap(),
            OperatorTemplate::Filter(ref stacked) if stacked.bounds.len() == 1)));
        assert!(fresh.iter().any(|node| matches!(operator_template(node).unwrap(),
            OperatorTemplate::Project(ProjectionTemplate::Positions(positions)) if positions.as_ref() == [1, 0])));
        assert!(fresh.iter().any(|node| matches!(operator_template(node).unwrap(), OperatorTemplate::Extend { .. })));
        for (node, fresh) in emitted.iter().zip(&fresh) {
            let template = node.operators().template(|| operator_template(node)).unwrap();
            assert_eq!(*template, operator_template(fresh).unwrap());
            let again = node.operators().template(|| panic!("a node template is built once")).unwrap();
            assert!(Arc::ptr_eq(&template, &again));
            assert_eq!(batch_shape(node).unwrap(), batch_shape_at(fresh).unwrap());
        }
        drop((emitted, fresh, compiled));
        assert_eq!(query.used_bytes(), 0);
    }
}
