use std::sync::Arc;

#[cfg(test)]
use std::collections::BTreeMap;
#[cfg(test)]
use rtdb_plan::{Relation, RelationNode};
use rtdb_value::numeric::integer;
use rtdb_plan::{ApplyKind, Expr, NamedExpr, PhysicalOperator as Op, Schema, SetOperator, TableSource};
#[cfg(test)]
use rtdb_value::logical::LogicalType;
use rtdb_value::{error::Result, value::Value};

use rtdb_query_operators::apply::{ApplyReuse, BatchApply, BatchApplyPlan, BatchFilteredUnnest, BatchFilteredUnnestPlan, BoundDependent};
use rtdb_query_operators::{BatchInput, BatchShape, OperatorTemplate, Predicates, Projections, StackedFilters};
use crate::execution::Execution;
use crate::limit_bounds::{checked_row_count, sort_prefix_len};
use rtdb_query_operators::{EmittedRelation, join_filters::Pushdowns};
use rtdb_query_operators::batches::{BatchDistinct, BatchLimit, BatchSet, BatchUnion, BatchUnnest};
use rtdb_query_operators::literals::{ArrowLiteralCursor, LiteralBatchCursor, materialize_columns};
use rtdb_query_operators::window::{BatchWindow, InputOrder, RowNumberLimit, TopKWindow};
use crate::invalid;

#[allow(clippy::too_many_arguments)]
fn apply_plan(
    dependent: Arc<EmittedRelation>, schema: Arc<rtdb_query_operators::RuntimeSchema>, arguments: &[(usize, Expr)],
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
                        .ok_or_else(|| invalid(rtdb_query_operators::errors::APPLY_INPUT, "Dependent plan cannot open as Arrow"))
                })))
            })
        })
}

fn probe_input(
    runtime: Arc<EmittedRelation>, execution: Execution, pushdowns: Option<Arc<Pushdowns>>,
) -> Result<Option<rtdb_query_operators::batch_join::ProbeInput>> {
    let Some(shape) = batch_shape(&runtime)? else { return Ok(None); };
    Ok(Some(rtdb_query_operators::batch_join::ProbeInput::new(Arc::clone(&runtime), shape, pushdowns,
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
) -> futures::future::BoxFuture<'static, Result<Option<rtdb_columnar::BoxBatchCursor>>> {
    open_batch_cursor_with_state(runtime, execution, pushdowns, false, false, None)
}

fn open_batch_cursor_with_state(
    runtime: Arc<EmittedRelation>, execution: Execution, pushdowns: Option<Arc<Pushdowns>>,
    reserve_state: bool, count_join_rows: bool, row_number_limit: Option<RowNumberLimit>,
) -> futures::future::BoxFuture<'static, Result<Option<rtdb_columnar::BoxBatchCursor>>> {
    let mut build = Box::pin(async move {
        let physical = Arc::clone(runtime.physical());
        let already_in_operator = execution.context.operator_root.is_some();
        let mut execution = execution.in_operator();
        let context = Arc::clone(&execution.context);
        let metadata_scan = matches!(physical.operator(), Op::Scan { source: TableSource::System(_), .. });
        let analysis = match execution.analysis.clone() {
            Some(node) => Some(node),
            None if !already_in_operator && !metadata_scan && crate::context::operator_evidence_enabled(&context) => {
                let node = crate::analysis::AnalysisNode::single(&physical, &context)?;
                execution.analysis = Some(Arc::clone(&node));
                Some(node)
            }
            None => None,
        };
        let reservation = if reserve_state && !matches!(physical.operator(), Op::Let { .. }) {
            Some(state_reservation(&runtime, &execution)?)
        } else { None };
        let Some(mut input) = build_batches_at(runtime, execution, pushdowns, count_join_rows, row_number_limit).await? else { return Ok(None); };
        if let Some(reservation) = reservation { input = rtdb_query_operators::expressions::retain_batch_state(input, reservation); }
        let input = if !already_in_operator && !metadata_scan {
            let input = crate::analysis::wrap_batches(input, analysis.clone(), &context);
            crate::trace::wrap_batches(input, analysis, &physical, &context)
        } else { input };
        Ok(Some(input))
    });
    Box::pin(std::future::poll_fn(move |context| {
        stacker::maybe_grow(512 * 1024, 2 * 1024 * 1024, || build.as_mut().poll(context))
    }))
}

async fn build_batches_at(
    runtime: Arc<EmittedRelation>, execution: Execution, pushdowns: Option<Arc<Pushdowns>>,
    count_join_rows: bool, row_number_limit: Option<RowNumberLimit>,
) -> Result<Option<rtdb_columnar::BoxBatchCursor>> {
    use rtdb_columnar::BoxBatchCursor;

    let physical = Arc::clone(runtime.physical());
    match physical.operator() {
        Op::ArrowLiteralPages { .. } => {
            Ok(Some(Box::new(ArrowLiteralCursor::new(Arc::clone(&physical), execution.context))))
        }
        Op::LiteralPages { .. } => {
            Ok(Some(Box::new(LiteralBatchCursor::new(Arc::clone(&physical), runtime.schema().len(), execution.expressions()))))
        }
        Op::Scan { scan, source: TableSource::Stored, .. } => {
            let template = runtime.operators().template(|| operator_template(&runtime))?;
            let OperatorTemplate::Scan { filter } = template.as_ref() else { return Err(template_mismatch()); };
            let cursor = open_stored_scan_boxed(scan.clone(), execution.clone(), pushdowns).await?;
            let batches: BoxBatchCursor = match filter {
                Some(predicates) => cursor.filtered(predicates, execution)?,
                None => Box::new(cursor),
            };
            Ok(Some(batches))
        }
        Op::Filter { predicate, row_number_limit } => {
            let template = runtime.operators().template(|| operator_template(&runtime))?;
            let OperatorTemplate::Filter { single, stacked } = template.as_ref() else { return Err(template_mismatch()); };
            let pushdowns = child_filters(&runtime, 0, pushdowns.as_ref(), &execution)?;
            let mut input = runtime.child(0)?;
            let mut input_execution = execution.child(0);
            let row_number_limit = row_number_limit
                .and_then(|limit| RowNumberLimit::from_plan(limit, crate::sort::sort_options(&execution.context.options)));
            let mut state = execution.context.memory.reserve(0)?;
            // Each stage below the first is measured as the filter it was fused from.
            let mut stage_analysis = vec![None];
            let derived;
            let predicates = match stacked {
                Some(stacked) => {
                    for bound in stacked.bounds.iter() {
                        crate::owned_charge(&mut state)?.extend(*bound)?;
                        stage_analysis.push(input_execution.analysis.clone().map(|node| node as Arc<dyn rtdb_query_operators::trace::OperatorObservation>));
                        input = input.child(0)?;
                        input_execution = input_execution.child(0);
                    }
                    &stacked.predicates
                }
                None => {
                    let mut stages = vec![predicate.clone()];
                    while let Op::Filter { predicate, .. } = input.physical().operator() {
                        let bound = rtdb_plan::local_relation_allocation_bound(input.relation())?;
                        crate::owned_charge(&mut state)?.extend(bound)?;
                        stages.push(predicate.clone());
                        stage_analysis.push(input_execution.analysis.clone().map(|node| node as Arc<dyn rtdb_query_operators::trace::OperatorObservation>));
                        input = input.child(0)?;
                        input_execution = input_execution.child(0);
                    }
                    stages.reverse();
                    derived = Predicates::new(Arc::clone(&single.schema), stages.into())?;
                    &derived
                }
            };
            stage_analysis.reverse();
            let Some(batches) = open_batch_cursor_with_state(
                input, input_execution, pushdowns, false, false, row_number_limit,
            ).await? else { return Ok(None); };
            let context = Arc::clone(&execution.context);
            let filter = Box::new(rtdb_query_operators::expressions::BatchFilter::admitted(batches, predicates, execution.expressions())
                .observing(execution.operator_observation())
                .observing_stages(stage_analysis, Arc::clone(context.catalog.monotonic())));
            let filter = rtdb_query_operators::expressions::retain_batch_state(filter, state);
            Ok(Some(filter))
        }
        Op::Project { .. } | Op::Rename { .. } => {
            let template = runtime.operators().template(|| operator_template(&runtime))?;
            let OperatorTemplate::Project { positions, expressions: projections } = template.as_ref() else { return Err(template_mismatch()); };
            let child = runtime.child(0)?;
            let pushdowns = child_filters(&runtime, 0, pushdowns.as_ref(), &execution)?;
            let Some(batches) = open_batch_cursor(child,execution.child(0),pushdowns).await? else { return Ok(None) };
            let batches: rtdb_columnar::BoxBatchCursor = match positions {
                Some(positions) => Box::new(rtdb_query_operators::BatchProject::shared(batches,Arc::clone(positions),Arc::clone(&execution.context.memory))
                    .preserving_remaining(!positions.is_empty())),
                None => Box::new(rtdb_query_operators::expressions::BatchExpressions::admitted(batches,projections,execution.expressions())
                    .observing(execution.operator_observation())),
            };
            Ok(Some(batches))
        }
        Op::Extend { expressions } => {
            let positional = expressions.iter().all(NamedExpr::is_positional);
            let pushdowns = child_filters(&runtime, 0, pushdowns.as_ref(), &execution)?;
            let template = runtime.operators().template(|| operator_template(&runtime))?;
            let OperatorTemplate::Extend { expressions: projections } = template.as_ref() else { return Err(template_mismatch()); };
            let child = runtime.child(0)?;
            let Some(batches) = open_batch_cursor(child, execution.child(0), pushdowns).await? else { return Ok(None); };
            let expressions = rtdb_query_operators::expressions::BatchExpressions::admitted(batches, projections, execution.expressions())
                .observing(execution.operator_observation())
                .preserving_remaining(positional);
            Ok(Some(Box::new(expressions)))
        }
        Op::Limit { offset, fetch, .. } => {
            let Some(input) = open_batch_cursor(runtime.child(0)?, execution.child(0), None).await? else { return Ok(None); };
            let offset = row_limit_boxed(offset.as_ref(), &execution).await?.unwrap_or(0);
            let remaining = row_limit_boxed(fetch.as_ref(), &execution).await?;
            let limit = BatchLimit::new(input, offset, remaining, execution.context);
            Ok(Some(Box::new(limit)))
        }
        _ => build_complex_batches(runtime, execution, pushdowns, count_join_rows, row_number_limit).await,
    }
}

#[cold]
fn build_complex_batches(
    runtime: Arc<EmittedRelation>, execution: Execution, pushdowns: Option<Arc<Pushdowns>>,
    count_join_rows: bool, row_number_limit: Option<RowNumberLimit>,
) -> futures::future::BoxFuture<'static, Result<Option<rtdb_columnar::BoxBatchCursor>>> {
    Box::pin(build_complex_batches_inner(runtime, execution, pushdowns, count_join_rows, row_number_limit))
}

#[cold]
async fn build_complex_batches_inner(
    runtime: Arc<EmittedRelation>, execution: Execution, pushdowns: Option<Arc<Pushdowns>>,
    count_join_rows: bool, row_number_limit: Option<RowNumberLimit>,
) -> Result<Option<rtdb_columnar::BoxBatchCursor>> {
    use {rtdb_columnar::BoxBatchCursor, rtdb_query_operators::single_batch, rtdb_query_operators::sort::BatchSort};

    let physical = Arc::clone(runtime.physical());
    match physical.operator() {
        Op::Values { rows } => {
            let batch = if rtdb_query_operators::literals::supports_literal_rows(rows) {
                rtdb_query_operators::literals::materialize_literal_rows(rows, execution.context.as_ref())?
            } else {
                materialize_columns(rows, runtime.schema().len(), &execution.expressions()).await?
            };
            Ok(Some(single_batch(batch, execution.context)))
        }
        Op::List { expr, page_rows, .. } => {
            let cursor = execution.open_list(expr.clone(), page_rows).await?;
            Ok(Some(Box::new(cursor)))
        }
        Op::Scan { scan, source: TableSource::System(id), .. } => {
            let batches = open_system_relation(scan, id, &runtime, execution).await?;
            Ok(Some(batches))
        }
        Op::ColumnTable { expr, .. } => {
            let expressions = execution.expressions();
            let cursor = if let Expr::Parameter { index, .. } = expr
                && let Some(input) = rtdb_query_operators::column_table::open_arrow(&expressions, *index)?
            {
                input
            } else {
                let input = Box::new(execution.open_list(expr.clone(), None).await?);
                rtdb_query_operators::column_table::collect_list_pages(input, Arc::clone(&execution.context)).await?
            };
            Ok(Some(cursor))
        }
        Op::Set { operator, all, .. } => {
            let left = runtime.child(0)?;
            let right = runtime.child(1)?;
            let left_filters = child_filters(&runtime, 0, pushdowns.as_ref(), &execution)?;
            let right_filters = child_filters(&runtime, 1, pushdowns.as_ref(), &execution)?;
            let Some(left) = build_batch_input(left, execution.child(0), left_filters).await? else { return Ok(None); };
            let Some(right) = build_batch_input(right, execution.child(1), right_filters).await? else { return Ok(None); };
            if operator == SetOperator::Union {
                let shape = left.shape.merge(right.shape);
                let union = BatchUnion::new(left.batches, right.batches);
                let input: BoxBatchCursor = if all {
                    Box::new(union.observing(execution.operator_observation().as_ref()))
                } else {
                    Box::new(union)
                };
                if all { return Ok(Some(input)); }
                let spill = execution.context.spill_access();
                let input = BatchDistinct::new(BatchInput { batches: input, shape }, runtime.output(), execution.context, spill)?;
                return Ok(Some(Box::new(input)));
            }
            let spill = execution.context.spill_access();
            let input = BatchSet::new(left, right, operator,
                all, runtime, execution.context, spill);
            Ok(Some(Box::new(input)))
        }
        Op::Unnest { expr, ordinality, outer, .. } => {
            let child = runtime.child(0)?;
            let schema = child.schema().clone();
            let filters = child_filters(&runtime, 0, pushdowns.as_ref(), &execution)?;
            let Some(input) = build_batch_input(child, execution.child(0), filters).await? else { return Ok(None); };
            let unnest = BatchUnnest::new(input, expr.clone(), schema,
                ordinality.as_ref().map(|field| field.name.clone()), outer, execution.expressions());
            Ok(Some(Box::new(unnest)))
        }
        Op::Ordinality { scope, field, .. } => {
            let child = runtime.child(0)?;
            let Some(input) = open_batch_cursor(child, execution.child(0), None).await? else { return Ok(None); };
            let ordinal = rtdb_query_operators::list::BatchOrdinality::new(input, field.name.clone(), scope, execution.context);
            Ok(Some(Box::new(ordinal)))
        }
        Op::Effect { dispatch, args, .. } => {
            let child = runtime.child(0)?;
            let schema = child.schema().clone();
            let Some(input) = open_batch_cursor(child, execution.child(0), None).await? else { return Ok(None); };
            let effect = rtdb_query_operators::effect::BatchEffect::new(input, schema, dispatch.clone(), args.clone(), execution.expressions());
            Ok(Some(Box::new(effect)))
        }
        Op::Window { partition_by, order_by, expressions, input_order } => {
            let child = runtime.child(0)?;
            let schema = child.schema().clone();
            let computed = !order_by.is_empty() && !BatchSort::supports(&schema, order_by);
            if !BatchWindow::supports(&schema, partition_by, &[], expressions) { return Ok(None); }
            let Some(input) = build_batch_input(Arc::clone(&child), execution.child(0), None).await? else { return Ok(None); };
            if computed {
                let width = schema.len();
                let Some((input, schema, order)) = project_sort_keys(input.batches, schema, order_by, &execution)? else { return Ok(None); };
                let positions = (0..width).chain(schema.len()..schema.len() + expressions.len()).collect();
                let memory = Arc::clone(&execution.context.memory);
                let observation = execution.operator_observation();
                let observes = crate::context::operator_evidence_enabled(&execution.context);
                let window = BatchWindow::new(input, schema, partition_by, order, expressions, crate::sort::SortRuntime::new(execution), observes)?.observing(observation);
                let window = rtdb_query_operators::BatchProject::new(Box::new(window), positions, memory);
                return Ok(Some(Box::new(window)));
            }
            let input_order = input_order.and_then(|plan| InputOrder::from_plan(plan, &execution.context.memory));
            if input_order.is_none() && let Some(limit) = row_number_limit && let [rank] = expressions.as_slice() {
                let window_execution = execution.clone();
                let reopen = Box::new(move || {
                    Box::pin(async move {
                        build_batch_input(runtime, window_execution, None).await?
                            .map(|input| input.batches).ok_or_else(|| invalid(crate::errors::WINDOW_INPUT, "Could not replay window input"))
                    }) as futures::future::BoxFuture<'static, _>
                });
                let observation = execution.operator_observation();
                let options = crate::sort::sort_options(&execution.context.options);
                let window = TopKWindow::new(input, &schema, partition_by, rank, execution.context, options, limit, reopen)?.observing(observation);
                return Ok(Some(Box::new(window)));
            }
            let observation = execution.operator_observation();
            let observes = crate::context::operator_evidence_enabled(&execution.context);
            let window = BatchWindow::with_input_order(
                input, schema, partition_by, order_by.clone(), expressions, crate::sort::SortRuntime::new(execution), observes, input_order,
            )?.observing(observation);
            Ok(Some(Box::new(window)))
        }
        Op::Distinct => {
            let filters = child_filters(&runtime, 0, pushdowns.as_ref(), &execution)?;
            let Some(input) = build_batch_input(runtime.child(0)?, execution.child(0), filters).await? else { return Ok(None); };
            let spill = execution.context.spill_access();
            let input = BatchDistinct::new(input, runtime.output(), execution.context, spill)?;
            Ok(Some(Box::new(input)))
        }
        Op::Aggregate { groups, aggregates, .. } => {
            let child = runtime.child(0)?;
            let schema = child.schema().clone();
            let count_join_rows = groups.is_empty() && !aggregates.is_empty()
                && matches!(child.physical().operator(), Op::Join { kind: rtdb_plan::JoinKind::Inner, .. })
                && aggregates.iter().all(|aggregate| aggregate.function == rtdb_plan::AggregateFunction::CountStar
                    && aggregate.argument.is_none() && aggregate.filter.is_none() && !aggregate.distinct && aggregate.order_by.is_empty());
            let filters = child_filters(&runtime, 0, pushdowns.as_ref(), &execution)?;
            let Some(input) = build_batch_input_with_state(
                child, execution.child(0), filters, false, count_join_rows, None,
            ).await? else { return Ok(None); };
            let BatchInput { batches, shape } = input;
            let (batches, schema, groups) = rtdb_query_operators::expressions::project_group_keys(batches, schema, groups, &execution.expressions())?;
            let aggregate = rtdb_query_operators::aggregate::AggregateCursor::from_batches(BatchInput { batches, shape }, schema,
                groups, aggregates.clone(), runtime, execution)?;
            Ok(Some(Box::new(aggregate)))
        }
        Op::Let { binding, .. } => {
            build_materialized_columns(&runtime, binding, execution).await
        }
        Op::Reference { binding } => {
            let scope = execution.bindings.as_ref().ok_or_else(|| invalid(crate::errors::MISSING_RELATION, "Reference has no lexical binding"))?;
            Ok(Some(scope.open_columns(binding).await?))
        }
        Op::Sort { order_by, .. } | Op::SortLimit { order_by, .. } => {
            let child = runtime.child(0)?;
            let schema = child.schema().clone();
            let computed = !order_by.is_empty() && !BatchSort::supports(&schema, order_by);
            let filters = child_filters(&runtime, 0, pushdowns.as_ref(), &execution)?;
            let Some(batches) = build_batch_input(child, execution.child(0), filters).await? else { return Ok(None); };
            let (offset, limit) = match physical.operator() {
                Op::SortLimit { offset, fetch, .. } => {
                    let offset = row_limit(offset.as_ref(), &execution).await?.unwrap_or(0);
                    let count = row_limit(fetch.as_ref(), &execution).await?;
                    if count == Some(0) && offset == 0 {
                        let empty = BatchLimit::new(batches.batches, offset, Some(0), execution.context);
                        return Ok(Some(Box::new(empty)));
                    }
                    (offset, sort_prefix_len(offset, count))
                }
                _ => (0, i64::MAX as u64),
            };
            if order_by.is_empty() {
                let limit = BatchLimit::new(batches.batches, offset, Some(limit - offset), execution.context);
                return Ok(Some(Box::new(limit)));
            }
            if computed {
                let positions = (0..schema.len()).collect();
                let memory = Arc::clone(&execution.context.memory);
                let Some((input, schema, order)) = project_sort_keys(batches.batches, schema, order_by, &execution)? else { return Ok(None); };
                let observation = execution.operator_observation();
                let sort = Box::new(BatchSort::new(input, schema, order, crate::sort::SortRuntime::new(execution), offset, limit)?.observing(observation));
                let output = Box::new(rtdb_query_operators::BatchProject::new(sort, positions, memory));
                return Ok(Some(output));
            }
            let observation = execution.operator_observation();
            let sort = BatchSort::new(batches, schema, order_by.clone(), crate::sort::SortRuntime::new(execution), offset, limit)?.observing(observation);
            Ok(Some(Box::new(sort)))
        }
        Op::Mark { arguments, condition, comparison, .. }
            if arguments.is_empty() => {
            let build = runtime.child(1)?;
            let probe = runtime.child(0)?;
            if batch_shape(&probe)?.is_none() || batch_shape(&build)?.is_none() { return Ok(None); }
            let keys = condition.is_none().then(|| rtdb_query_operators::mark::batch_membership_keys(probe.schema(), build.schema(), comparison)).flatten();
            let schema = probe.schema().concat(build.schema())?;
            let (dependent, input) = (Arc::clone(build.relation()), Arc::clone(probe.relation()));
            let Some(build) = probe_input(build, execution.child(1), None)? else { return Ok(None); };
            let Some(probe) = probe_input(probe, execution.child(0), None)? else { return Ok(None); };
            let observes = crate::context::operator_evidence_enabled(&execution.context);
            let observation = execution.operator_observation();
            let mark: BoxBatchCursor = if let Some(keys) = keys {
                let bounded = rtdb_query_operators::mark::bounded_membership_input(&dependent)
                    && crate::join::rows_at_most(&dependent, &execution)? <= execution.context.options.join_build_rows;
                Box::new(rtdb_query_operators::mark::BatchMembership::new(
                    build, probe, keys, !bounded, execution.context.clone(), observation, observes,
                ))
            } else {
                let expressions = execution.expressions();
                let keys = keys_of_mark(&dependent, &input, condition, comparison, build.schema(), probe.schema(), &expressions)?;
                let schema = match &keys {
                    Some(keys) => keys.right.schema.concat(&keys.left.schema)?,
                    None => schema,
                };
                let comparison = rtdb_query_operators::mark::marked_pair(condition, comparison);
                Box::new(rtdb_query_operators::mark::SharedBatchMark::new(
                    build, probe, schema, comparison, keys, execution.context.clone(), expressions, observation, observes,
                ))
            };
            Ok(Some(mark))
        }
        Op::Mark { arguments, condition, comparison, .. } => {
            let child = runtime.child(0)?;
            let schema = child.output();
            let dependent = runtime.child(1)?;
            let comparison = rtdb_query_operators::mark::marked_pair(condition, comparison);
            let comparison_schema = schema.schema().concat(dependent.schema())?;
            let Some(input) = open_batch_cursor(child, execution.child(0), None).await? else { return Ok(None); };
            let plan = apply_plan(dependent, schema, arguments, ApplyKind::Mark, None, Some((comparison, comparison_schema)), None, execution);
            let apply = BatchApply::new(input, plan);
            Ok(Some(Box::new(apply)))
        }
        Op::Apply { arguments, kind: ApplyKind::LeftUnnest, .. } => {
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
        Op::Apply { arguments, kind, .. } => {
            let child = runtime.child(0)?;
            let schema = child.output();
            let dependent = runtime.child(1)?;
            let Some(input) = open_batch_cursor(child, execution.child(0), None).await? else { return Ok(None); };
            let document_field = matches!(kind, ApplyKind::Pull | ApplyKind::PullMany)
                .then(|| runtime.schema().fields().last().cloned()).flatten();
            let reuse = if matches!(kind, ApplyKind::Inner | ApplyKind::Left | ApplyKind::Single | ApplyKind::Scalar
                | ApplyKind::Pull | ApplyKind::PullMany)
            {
                ApplyReuse::admit(dependent.relation(), schema.schema(), arguments)
            } else {
                None
            };
            let plan = apply_plan(dependent, schema, arguments, kind, document_field, None, reuse, execution);
            let apply = BatchApply::new(input, plan);
            Ok(Some(Box::new(apply)))
        }
        Op::PatchGaps { iid, valid_from, valid_to, document, from, to } => {
            let sorted = runtime.child(0)?;
            let Op::Sort { order_by } = sorted.physical().operator() else {
                let Some(batches) = open_batch_cursor(Arc::clone(&sorted), execution.child(0), None).await? else { return Ok(None); };
                let gaps = rtdb_query_operators::patch::BatchPatchGaps::new(batches, sorted.schema(),
                    [iid, valid_from, valid_to, document], from, to, execution.expressions())?;
                return Ok(Some(Box::new(gaps)));
            };
            let child = sorted.child(0)?;
            let schema = child.schema().clone();
            let sort_execution = execution.child(0).in_operator();
            let Some(batches) = build_batch_input(child, sort_execution.child(0), None).await? else { return Ok(None); };
            let sort_observation = sort_execution.operator_observation();
            let batches: BoxBatchCursor = if order_by.is_empty() {
                batches.batches
            } else if BatchSort::supports(&schema, order_by) {
                Box::new(BatchSort::new(batches, schema, order_by.clone(), crate::sort::SortRuntime::new(sort_execution.clone()), 0, i64::MAX as u64)?.observing(sort_observation).preserving_pages())
            } else {
                let positions = (0..schema.len()).collect();
                let memory = Arc::clone(&sort_execution.context.memory);
                let Some((input, schema, order)) = project_sort_keys(batches.batches, schema, order_by, &sort_execution)? else { return Ok(None); };
                let sort = BatchSort::new(input, schema, order, crate::sort::SortRuntime::new(sort_execution.clone()), 0, i64::MAX as u64)?.observing(sort_observation).preserving_pages();
                Box::new(rtdb_query_operators::BatchProject::new(Box::new(sort), positions, memory))
            };
            let sort_analysis = sort_execution.analysis.clone();
            let batches = crate::analysis::wrap_batches(batches, sort_analysis.clone(), &sort_execution.context);
            let batches = crate::trace::wrap_batches(batches, sort_analysis, sorted.physical(), &sort_execution.context);
            let gaps = rtdb_query_operators::patch::BatchPatchGaps::new(batches, sorted.schema(),
                [iid, valid_from, valid_to, document], from, to, execution.expressions())?;
            Ok(Some(Box::new(gaps)))
        }
        Op::Join { kind: rtdb_plan::JoinKind::Cross, .. } => {
            let left_filters = child_filters(&runtime, 0, pushdowns.as_ref(), &execution)?;
            let right_filters = child_filters(&runtime, 1, pushdowns.as_ref(), &execution)?;
            let Some(left) = open_batch_cursor(runtime.child(0)?, execution.child(0), left_filters).await? else { return Ok(None); };
            let Some(right) = open_batch_cursor(runtime.child(1)?, execution.child(1), right_filters).await? else { return Ok(None); };
            let join = rtdb_query_operators::cross::CrossBatchJoin::new(left, right, execution.context);
            Ok(Some(Box::new(join)))
        }
        Op::Join { kind, condition, evidence } => {
            let [left, right] = physical.children() else { return Err(template_mismatch()); };
            let (left, right) = (left.logical(), right.logical());
            let (Some(_), Some(_)) = (batch_shape(&runtime.child(0)?)?, batch_shape(&runtime.child(1)?)?) else { return Ok(None); };
            let swapped = match evidence {
                Some(evidence) if kind == rtdb_plan::JoinKind::Inner => !evidence.build_left,
                _ => !crate::join::build_left(left, right, kind, &execution)?,
            };
            let (build_side,probe_side,build_relation,probe_relation) = if swapped { (1,0,right,left) } else { (0,1,left,right) };
            let mut layout = rtdb_query_operators::join_key::JoinLayout::new(build_relation,probe_relation,condition.as_ref(),&execution.context.memory)?;
            layout.resolve_types(runtime.child(build_side)?.schema(),runtime.child(probe_side)?.schema(),&execution.expressions())?;
            let Some(order) = rtdb_query_operators::batch_join::key_order(&layout) else { return Ok(None) };
            let comparisons = layout.comparisons.get(layout.left.key_count()..).ok_or_else(template_mismatch)?;
            let (theta, residual) = match rtdb_query_operators::theta::ThetaTests::bind(
                &layout.left.schema, &layout.right.schema, comparisons, &execution.context.memory,
            ) {
                Some(theta) => (theta, None),
                None => (Default::default(), Some(rtdb_query_operators::batch_join::Residual::new(&layout, &execution.context.memory)?)),
            };
            let build_filters = child_filters(&runtime, build_side, pushdowns.as_ref(), &execution)?;
            let probe_filters = child_filters(&runtime, probe_side, pushdowns.as_ref(), &execution)?;
            let Some(build) = build_batch_input(runtime.child(build_side)?,execution.child(build_side),build_filters).await? else { return Ok(None) };
            let Some(probe) = probe_input(runtime.child(probe_side)?, execution.child(probe_side), probe_filters)? else { return Ok(None); };
            let original_layout_charge = if swapped {
                let mut layout = rtdb_query_operators::join_key::JoinLayout::new(left,right,condition.as_ref(),&execution.context.memory)?;
                layout.resolve_types(runtime.child(0)?.schema(),runtime.child(1)?.schema(),&execution.expressions())?;
                Some(layout.into_reservation())
            } else { None };
            let observation = execution.operator_observation();
            let join = rtdb_query_operators::batch_join::BatchJoin::new(build, probe, layout, order, execution.expressions(), execution.context)
                .observing(observation)
                .swapped(original_layout_charge).with_kind(kind)
                .with_theta(theta).with_residual(residual);
            let join = if count_join_rows { join.counting_rows() } else { join };
            Ok(Some(Box::new(join) as rtdb_columnar::BoxBatchCursor))
        }
        Op::ArrowLiteralPages { .. }
        | Op::LiteralPages { .. }
        | Op::Scan { source: TableSource::Stored, .. }
        | Op::Filter { .. }
        | Op::Project { .. }
        | Op::Rename { .. }
        | Op::Extend { .. }
        | Op::Limit { .. } => Err(template_mismatch()),
    }
}

/// Opens a plan as Arrow batches, including the charge for the root operator's state.
pub(crate) async fn build_columns(runtime: Arc<EmittedRelation>, execution: Execution) -> Result<Option<rtdb_columnar::BoxBatchCursor>> {
    execution.context.check_cancelled()?;
    open_batch_cursor_with_state(runtime, execution, None, true, false, None).await
}

async fn build_materialized_columns(runtime: &Arc<EmittedRelation>, binding: &Arc<rtdb_plan::MaterializedBinding>,
    execution: Execution) -> Result<Option<rtdb_columnar::BoxBatchCursor>> {
    let body = runtime.child(1)?;
    let bound = runtime.child(0)?;
    if batch_shape(&body)?.is_none() || batch_shape(&bound)?.is_none() {
        return Ok(None);
    }
    let reservation = state_reservation(runtime, &execution)?;
    let schema = bound.schema().clone();
    let Some(input) = open_batch_cursor(bound, execution.child(0), None).await? else { return Ok(None); };
    let context = &execution.context;
    let scope = rtdb_query_operators::materialized::BindingScope::columns(Arc::clone(binding), input, schema, execution.bindings.clone(), context.clone())?;
    let mut body_execution = execution.child(1);
    body_execution.bindings = Some(Arc::clone(&scope));
    let body = open_batch_cursor(body, body_execution, None).await?
        .ok_or_else(|| invalid(crate::errors::MATERIALIZED_BINDING, "Materialized body cannot open as Arrow"))?;
    let cursor = Box::new(rtdb_query_operators::materialized::ColumnLetCursor { body, _binding: scope });
    let cursor = rtdb_query_operators::expressions::retain_batch_state(cursor, reservation);
    Ok(Some(cursor))
}

fn state_reservation(runtime: &Arc<EmittedRelation>, execution: &Execution) -> Result<Arc<rtdb_budget::memory::MemoryReservation>> {
    let state_bound = runtime.operators().state_bound(|| {
        let relation = runtime.relation();
        let mut state_bound = rtdb_plan::local_relation_allocation_bound(relation)?;
        state_bound = state_bound.checked_add(rtdb_plan::schema_allocation_bound(runtime.schema())?).ok_or_else(||invalid(crate::errors::OPERATOR_SIZE,"Operator schema copies exceed addressable memory"))?;
        for (index, _) in runtime.physical().children().iter().enumerate() { state_bound = state_bound.checked_add(rtdb_plan::schema_allocation_bound(runtime.child(index)?.schema())?).ok_or_else(|| invalid(crate::errors::OPERATOR_SIZE, "Operator schema copies exceed addressable memory"))?; }
        Ok(state_bound)
    })?;
    execution.context.memory.reserve(state_bound)
}

/// Whether the subtree opens as batches, and if so whether they pass through a projection; the same for either batch output.
fn batch_shape(runtime: &Arc<EmittedRelation>) -> Result<Option<BatchShape>> {
    runtime.operators().shape(|| stacker::maybe_grow(512 * 1024, 2 * 1024 * 1024, || batch_shape_at(runtime)))
}

/// The keys by which a mark finds the candidates of a row. `None` where no equality of its condition is between the two sides.
fn keys_of_mark(dependent: &Relation, input: &Relation, condition: &Option<Expr>, comparison: &Expr, build: &Schema, probe: &Schema,
    expressions: &rtdb_query_operators::expression_execution::ExpressionExecution,
) -> Result<Option<rtdb_query_operators::join_key::JoinLayout>> {
    let Some(equalities) = rtdb_query_operators::mark::hashed_equalities(condition, comparison) else { return Ok(None) };
    let mut layout = rtdb_query_operators::join_key::JoinLayout::new(dependent, input, Some(&equalities), expressions.context.memory())?;
    if layout.left.key_count() == 0 { return Ok(None); }
    layout.resolve_types(build, probe, expressions)?;
    Ok(Some(layout))
}

fn template_mismatch() -> rtdb_value::error::Anomaly { invalid(crate::errors::OPERATOR_TEMPLATE, "Operator template disagrees with its plan") }

/// What `runtime`'s node alone decides about its operator.
fn operator_template(runtime: &EmittedRelation) -> Result<OperatorTemplate> {
    Ok(match runtime.physical().operator() {
        Op::Scan { scan, .. } => OperatorTemplate::Scan { filter: Predicates::conjunction(Arc::new(runtime.schema().clone()), &scan.predicates)? },
        Op::Filter { predicate, .. } => {
            let input = runtime.child(0)?;
            let schema = Arc::new(input.schema().clone());
            let single = Predicates::new(Arc::clone(&schema), vec![predicate.clone()].into())?;
            OperatorTemplate::Filter { single, stacked: stacked_filters(predicate, input, schema)? }
        }
        Op::Project { expressions, .. } | Op::Rename { expressions, .. } => {
            let child = runtime.child(0)?;
            let positions = expressions.iter().map(|named| child.schema().position(named.expr.direct_column_id()?))
                .collect::<Option<Arc<[usize]>>>();
            let projections = Projections::new(Arc::new(child.schema().clone()), expressions.iter().map(|named| named.expr.clone()).collect())?;
            OperatorTemplate::Project { positions, expressions: projections }
        }
        Op::Extend { expressions, .. } => {
            let child = runtime.child(0)?;
            let schema = child.schema();
            let projections = schema.fields().iter().map(rtdb_plan::Field::expression)
                .chain(expressions.iter().map(|named| named.expr.clone())).collect();
            OperatorTemplate::Extend { expressions: Projections::new(Arc::new(schema.clone()), projections)? }
        }
        _ => OperatorTemplate::Other,
    })
}

/// The filters directly beneath `predicate`'s, applied with it by one operator; none where a bound cannot be decided, which
/// leaves the execution to decide it and report its error where it arises. A stage that does not bind is an error.
fn stacked_filters(predicate: &Expr, mut input: Arc<EmittedRelation>, schema: Arc<Schema>) -> Result<Option<StackedFilters>> {
    let mut stages = vec![predicate.clone()];
    let mut bounds = Vec::new();
    while let Op::Filter { predicate, .. } = input.physical().operator() {
        let Ok(bound) = rtdb_plan::local_relation_allocation_bound(input.relation()) else { return Ok(None) };
        bounds.push(bound);
        stages.push(predicate.clone());
        let Ok(child) = input.child(0) else { return Ok(None) };
        input = child;
    }
    stages.reverse();
    Ok(Some(StackedFilters { predicates: Predicates::new(schema, stages.into())?, bounds: bounds.into() }))
}

fn project_sort_keys(
    input: rtdb_columnar::BoxBatchCursor, schema: Schema, order_by: &[rtdb_plan::SortExpr], execution: &Execution,
) -> Result<Option<(BatchInput, Schema, Vec<rtdb_plan::SortExpr>)>> {
    let mut columns = schema.fields().iter().map(rtdb_plan::Field::expression).collect::<Vec<_>>();
    let mut fields = schema.fields().to_vec();
    let mut order = Vec::with_capacity(order_by.len());
    let mut max_id = fields.iter().map(|field| field.id.0).max().unwrap_or(0);
    for key in order_by {
        if matches!(key.expr, Expr::Column { .. }) {
            order.push(key.clone());
            continue;
        }
        let ty = key.expr.data_type();
        let id = max_id.checked_add(1).or_else(|| (0..u32::MAX).find(|id| !fields.iter().any(|field| field.id.0 == *id)))
            .ok_or_else(|| invalid(crate::errors::SORT_KEY, "Sort key column ID exceeds its range"))?;
        max_id = max_id.max(id);
        let field = rtdb_plan::Field { id: rtdb_plan::ColumnId(id), name: format!("sort_key_{id}"),
            qualifier: None, qualified_only: false, unnamed: true, data_type: ty };
        order.push(rtdb_plan::SortExpr { expr: field.expression(), descending: key.descending, nulls_first: key.nulls_first });
        fields.push(field);
        columns.push(key.expr.clone());
    }
    let output = Schema::new(fields)?;
    let input = Box::new(rtdb_query_operators::expressions::BatchExpressions::new(input, schema, columns, execution.expressions())?.validating_input(true));
    Ok(Some((BatchInput::projected(input), output, order)))
}

fn batch_shape_at(runtime: &Arc<EmittedRelation>) -> Result<Option<BatchShape>> {
    Ok(match runtime.physical().operator() {
        Op::Scan { .. } => Some(BatchShape::Native),
        Op::Let { .. } => {
            if batch_shape(&runtime.child(0)?)?.is_none() { return Ok(None); }
            batch_shape(&runtime.child(1)?)?
        }
        Op::Reference { .. } => Some(BatchShape::Native),
        Op::Values { .. } | Op::LiteralPages { .. } | Op::ArrowLiteralPages { .. } | Op::List { .. } => Some(BatchShape::Native),
        Op::ColumnTable { .. } => Some(BatchShape::Native),
        Op::Filter { .. } => {
            let mut child = runtime.child(0)?;
            while matches!(child.physical().operator(), Op::Filter { .. }) {
                child = child.child(0)?;
            }
            batch_shape(&child)?
        }
        Op::Project { .. } | Op::Rename { .. } => {
            let child = runtime.child(0)?;
            batch_shape(&child)?.map(|_| BatchShape::Projected)
        }
        Op::Extend { .. } => {
            let child = runtime.child(0)?;
            batch_shape(&child)?.map(|_| BatchShape::Projected)
        }
        Op::Set { operator, .. } => {
            batch_shape(&runtime.child(0)?)?.zip(batch_shape(&runtime.child(1)?)?)
                .map(|(left, right)| if operator == SetOperator::Union { left.merge(right) } else { left })
        }
        Op::Distinct => batch_shape(&runtime.child(0)?)?,
        Op::Aggregate { .. } => batch_shape(&runtime.child(0)?)?.map(|_| BatchShape::Native),
        Op::Mark { arguments, .. } if !arguments.is_empty() =>
            batch_shape(&runtime.child(0)?)?,
        Op::Mark { .. } => {
            if batch_shape(&runtime.child(1)?)?.is_none() { return Ok(None); }
            batch_shape(&runtime.child(0)?)?
        }
        Op::Apply { .. } =>
            batch_shape(&runtime.child(0)?)?,
        Op::PatchGaps { .. } => {
            let input = runtime.child(0)?;
            if matches!(input.physical().operator(), Op::Sort { .. }) { batch_shape(&input.child(0)?)? }
            else { batch_shape(&input)? }
        }
        Op::Join { kind: rtdb_plan::JoinKind::Cross, .. } => {
            batch_shape(&runtime.child(0)?)?.zip(batch_shape(&runtime.child(1)?)?).map(|(left, right)| left.merge(right))
        }
        Op::Join { .. } => {
            batch_shape(&runtime.child(0)?)?.zip(batch_shape(&runtime.child(1)?)?).map(|(left, right)| left.merge(right))
        }
        Op::Limit { .. } => batch_shape(&runtime.child(0)?)?,
        Op::Unnest { .. } => batch_shape(&runtime.child(0)?)?,
        Op::Ordinality { .. } => batch_shape(&runtime.child(0)?)?,
        Op::Effect { .. } => batch_shape(&runtime.child(0)?)?,
        Op::Window { partition_by, order_by, expressions, .. } => {
            let child = runtime.child(0)?;
            if !BatchWindow::supports(child.schema(), partition_by, &[], expressions) { return Ok(None); }
            let computed = !order_by.is_empty() && !rtdb_query_operators::sort::BatchSort::supports(child.schema(), order_by);
            batch_shape(&child)?.map(|shape| if computed { BatchShape::Projected } else { shape })
        }
        Op::Sort { order_by, .. } | Op::SortLimit { order_by, .. } => {
            let child = runtime.child(0)?;
            let computed = !order_by.is_empty() && !rtdb_query_operators::sort::BatchSort::supports(child.schema(), order_by);
            batch_shape(&child)?.map(|shape| if computed { BatchShape::Projected } else { shape })
        }
    })
}

async fn open_system_relation(scan: &rtdb_plan::Scan, id: rtdb_plan::SystemRelationId, runtime: &Arc<EmittedRelation>, execution: Execution) -> Result<rtdb_columnar::BoxBatchCursor> {
    let execution = execution.in_operator();
    execution.context.check_cancelled()?;
    let reservation = state_reservation(runtime, &execution)?;
    let analysis = execution.analysis.clone();
    let context = Arc::clone(&execution.context);
    let input = crate::catalog_relation::open_system_scan(scan, id, &context).await?;
    let batches: rtdb_columnar::BoxBatchCursor = match rtdb_plan::tested_in_order(scan.predicates.iter().cloned()) {
        Some(predicate) => Box::new(rtdb_query_operators::expressions::BatchFilter::new(input, runtime.schema().clone(), predicate, execution.expressions())?),
        None => input,
    };
    let batches = rtdb_query_operators::expressions::retain_batch_state(batches, reservation);
    Ok(crate::trace::wrap_batches(crate::analysis::wrap_batches(batches, analysis.clone(), &context), analysis, runtime.physical(), &context))
}

fn open_stored_scan_boxed(
    scan: rtdb_plan::Scan,
    execution: Execution,
    pushdowns: Option<Arc<Pushdowns>>,
) -> futures::future::BoxFuture<'static, Result<crate::scan::ScanCursor>> {
    Box::pin(crate::scan::ScanCursor::open(scan, execution, pushdowns))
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
            .or_else(||rtdb_value::numeric::number(&other).map(|value|value.to_string()))
            .unwrap_or_else(||format!("{:?}",other.logical_type())),
    };
    Err(rtdb_value::error::Anomaly::from_code(rtdb_query_operators::errors::EXPECTED_NUMBER, format!("Expected: number, got: {description}")))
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
    use rtdb_value::logical::ScalarType;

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
    fn a_compiled_plan_decides_operator_templates_consistently() {
        let relation = plan();
        let query = MemoryBudget::new(1 << 24);
        let compiled = rtdb_query_operators::CompiledQuery::new();
        let integers = [LogicalType::Scalar(ScalarType::I64)];
        let mode = rtdb_plan::EmissionMode::Execution;
        let emitted = nodes(&compiled.emit(&rtdb_plan::PhysicalNode::lower(Arc::clone(&relation)), &integers, &query, mode).unwrap());
        let fresh = nodes(&EmittedRelation::emit(rtdb_plan::PhysicalNode::lower(Arc::clone(&relation)), &integers, &query, mode).unwrap());
        assert_eq!(emitted.len(), fresh.len());
        assert!(fresh.iter().any(|node| matches!(operator_template(node).unwrap(),
            OperatorTemplate::Filter { stacked: Some(ref stacked), .. } if stacked.bounds.len() == 1)));
        assert!(fresh.iter().any(|node| matches!(operator_template(node).unwrap(), OperatorTemplate::Project { positions: Some(_), .. })));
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
