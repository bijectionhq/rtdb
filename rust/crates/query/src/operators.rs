use std::collections::BTreeMap;
use std::sync::{Arc, atomic::{AtomicU64, Ordering}};

use async_trait::async_trait;
use rtdb_expr::{is_true};
use rtdb_value::numeric::integer;
use rtdb_plan::{ApplyKind, Expr, NamedExpr, PhysicalOperator as Op, Relation, RelationNode, Schema, SetOperator, TableSource};
use rtdb_value::{logical::LogicalType, error::Result, value::Value};

use rtdb_query_operators::unnest::FilteredUnnestCounts;
use rtdb_query_operators::{OperatorTemplate, Predicates, Projections, StackedFilters};
use crate::context::Execution;
use crate::limit_bounds::{checked_row_count, sort_prefix_len};
use rtdb_query_operators::{EmittedRelation, join_filters::Pushdowns};
use rtdb_query_operators::batches::{BatchDistinct, BatchLimit, BatchSet, BatchUnion, BatchUnnest};
use rtdb_query_operators::literals::{ArrowLiteralCursor, LiteralBatchCursor, materialize_columns};
use rtdb_query_operators::window::{BatchWindow, InputOrder, RowNumberLimit, TopKWindow};
use crate::invalid;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum BatchOutput { Arrow, ArrowPages }

impl BatchOutput {
    fn semantic_pages(self) -> bool { self == Self::ArrowPages }
}

fn probe_input(runtime: Arc<EmittedRelation>, execution: Execution, pushdowns: Option<Arc<Pushdowns>>,
    output: BatchOutput,
) -> rtdb_query_operators::batch_join::ProbeInput {
    rtdb_query_operators::batch_join::ProbeInput::new(Arc::clone(&runtime), pushdowns,
        move |pushdowns| build_batch_input(runtime, execution, pushdowns, output))
}

pub(crate) fn build_batch_input(
    runtime: Arc<EmittedRelation>, execution: Execution, pushdowns: Option<Arc<Pushdowns>>, output: BatchOutput,
) -> futures::future::BoxFuture<'static, Result<Option<(rtdb_query_columnar::BoxBatchCursor, bool)>>> {
    build_batch_input_with_state(runtime, execution, pushdowns, output, false, false, None)
}

fn build_batch_input_with_state(
    runtime: Arc<EmittedRelation>, execution: Execution, pushdowns: Option<Arc<Pushdowns>>, output: BatchOutput,
    reserve_state: bool, count_join_rows: bool, row_number_limit: Option<RowNumberLimit>,
) -> futures::future::BoxFuture<'static, Result<Option<(rtdb_query_columnar::BoxBatchCursor, bool)>>> {
    let mut build = Box::pin(async move {
        let physical = Arc::clone(runtime.physical());
        if matches!(physical.operator(), Op::SortLimit { fetch: Some(_), .. })
            && !execution.context.indexes.is_empty()
            && let Some(input) = build_ordered_columns(Arc::clone(&runtime), execution.clone(), (0..runtime.schema().len()).collect()).await?
        {
            return Ok(Some((input, false)));
        }
        let already_in_operator = execution.context.operator_root.is_some();
        let mut execution = execution.in_operator();
        let context = Arc::clone(&execution.context);
        let metadata_scan = matches!(physical.operator(), Op::Scan { source: TableSource::System(_) | TableSource::Inspection(_), .. });
        let analysis = match execution.analysis.clone() {
            Some(node) => Some(node),
            None if !already_in_operator && !metadata_scan && crate::trace::operator_evidence_enabled(&context) => {
                let node = crate::analysis::AnalysisNode::single(&physical, &context)?;
                execution.analysis = Some(Arc::clone(&node));
                Some(node)
            }
            None => None,
        };
        let reservation = if reserve_state && !matches!(physical.operator(), Op::Let { .. }) {
            Some(state_reservation(&runtime, &execution)?)
        } else { None };
        let Some((mut input, projected)) = build_batches_at(runtime, execution, pushdowns, output, count_join_rows, row_number_limit).await? else { return Ok(None); };
        if let Some(reservation) = reservation { input = rtdb_query_operators::expressions::retain_batch_state(input, reservation); }
        let input = if !already_in_operator && !metadata_scan {
            let input = crate::analysis::wrap_batches(input, analysis.clone(), &context);
            crate::trace::wrap_batches(input, analysis, &physical, &context)
        } else { input };
        Ok(Some((input, projected)))
    });
    Box::pin(std::future::poll_fn(move |context| {
        stacker::maybe_grow(512 * 1024, 2 * 1024 * 1024, || build.as_mut().poll(context))
    }))
}

async fn build_batches_at(
    runtime: Arc<EmittedRelation>, execution: Execution, pushdowns: Option<Arc<Pushdowns>>, output: BatchOutput,
    count_join_rows: bool, row_number_limit: Option<RowNumberLimit>,
) -> Result<Option<(rtdb_query_columnar::BoxBatchCursor, bool)>> {
    use {rtdb_query_columnar::{BoxBatchCursor, single_batch}, rtdb_query_operators::sort::BatchSort};

    let physical = Arc::clone(runtime.physical());
    match physical.operator() {
        Op::Values { rows } => {
            let batch = if rtdb_query_operators::literals::supports_literal_rows(rows) {
                rtdb_query_operators::literals::materialize_literal_rows(rows, execution.context.as_ref())?
            } else {
                materialize_columns(rows, runtime.schema().len(), &execution.expressions()).await?
            };
            Ok(Some((single_batch(batch, execution.context), false)))
        }
        Op::List { expr, page_rows, .. } => {
            let cursor = execution.open_list(expr.clone(), page_rows).await?;
            Ok(Some((Box::new(cursor), false)))
        }
        Op::ArrowLiteralPages { .. } => {
            Ok(Some((Box::new(ArrowLiteralCursor::new(Arc::clone(&physical), execution.context)), false)))
        }
        Op::LiteralPages { .. } => {
            Ok(Some((Box::new(LiteralBatchCursor::new(Arc::clone(&physical), runtime.schema().len(), execution.expressions())), false)))
        }
        Op::Scan { scan, source: TableSource::Stored | TableSource::Transactions, .. } => {
            let template = runtime.operators().template(|| operator_template(&runtime))?;
            let OperatorTemplate::Scan { filter } = template.as_ref() else { return Err(template_mismatch()); };
            let labels = execution.context.label_filter(&scan.table.name).map(|(column, filter)| (column.to_owned(), Arc::clone(filter)));
            let batches: BoxBatchCursor = if let Some((column, labels)) = labels {
                let scoped = crate::label_scope::open(scan, &column, labels, execution.clone(), pushdowns).await?;
                match filter {
                    Some(predicates) => Box::new(rtdb_query_operators::expressions::BatchFilter::admitted(scoped, predicates, execution.expressions())),
                    None => scoped,
                }
            } else {
                let cursor = crate::scan::ScanCursor::open(scan.clone(), execution.clone(), pushdowns).await?;
                match filter {
                    Some(predicates) => cursor.filtered(predicates, execution)?,
                    None => Box::new(cursor),
                }
            };
            Ok(Some((batches,false)))
        }
        Op::Scan { scan, source: source @ (TableSource::System(_) | TableSource::Inspection(_)), .. } => {
            let batches = open_catalog_scan(scan, source, &runtime, execution).await?;
            Ok(Some((batches, false)))
        }
        Op::ColumnTable { expr, .. } => {
            Ok(Some((crate::column_table::open_columns(&execution, expr.clone()).await?, false)))
        }
        Op::Filter { predicate,.. } => {
            let template = runtime.operators().template(|| operator_template(&runtime))?;
            let OperatorTemplate::Filter { single, stacked } = template.as_ref() else { return Err(template_mismatch()); };
            let mut input = runtime.child(0)?;
            let mut input_execution = execution.child(0);
            let row_number_limit = if output.semantic_pages() { None } else {
                RowNumberLimit::bind(input.as_ref(), predicate, crate::sort::sort_options(&execution.context.options))?
            };
            let mut state = execution.context.memory.reserve(0)?;
            // Each stage below the first is measured as the filter it was fused from.
            let mut stage_analysis = vec![None];
            let derived;
            let predicates = match stacked {
                Some(stacked) => {
                    for bound in stacked.bounds.iter() {
                        let lease = Arc::get_mut(&mut state).expect("Stacked filters own their reservation");
                        lease.grow_to(lease.bytes().checked_add(*bound).ok_or_else(|| invalid("operator-size", "Filter stages exceed addressable memory"))?)?;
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
                        let lease = Arc::get_mut(&mut state).expect("Stacked filters own their reservation");
                        lease.grow_to(lease.bytes().checked_add(bound).ok_or_else(|| invalid("operator-size", "Filter stages exceed addressable memory"))?)?;
                        stages.push(predicate.clone());
                        stage_analysis.push(input_execution.analysis.clone().map(|node| node as Arc<dyn rtdb_query_operators::trace::OperatorObservation>));
                        input = input.child(0)?;
                        input_execution = input_execution.child(0);
                    }
                    stages.reverse();
                    derived = Predicates::new(Arc::clone(&single.schema), stages.into());
                    &derived
                }
            };
            stage_analysis.reverse();
            let Some((batches, projected)) = build_batch_input_with_state(
                input, input_execution, pushdowns, output, false, false, row_number_limit,
            ).await? else { return Ok(None); };
            let context = Arc::clone(&execution.context);
            let filter = Box::new(rtdb_query_operators::expressions::BatchFilter::admitted(batches, predicates, execution.expressions())
                .observing(execution.operator_observation())
                .observing_stages(stage_analysis, context.catalog.host_clock()));
            let filter = rtdb_query_operators::expressions::retain_batch_state(filter, state);
            let filter = if output.semantic_pages() { rtdb_query_columnar::coalesce_pages(filter, context) } else { filter };
            Ok(Some((filter, projected)))
        }
        Op::Project { expressions,.. } | Op::Rename { expressions,.. } => {
            let template = runtime.operators().template(|| operator_template(&runtime))?;
            let OperatorTemplate::Project { positions, expressions: projections } = template.as_ref() else { return Err(template_mismatch()); };
            let child = runtime.child(0)?;
            let pushdowns = pushdowns.map(|filters|filters.project(expressions,&execution.context.memory)).transpose()?;
            let Some((batches,_)) = build_batch_input(child,execution.child(0),pushdowns,output).await? else { return Ok(None) };
            let batches: rtdb_query_columnar::BoxBatchCursor = match positions {
                Some(positions) => Box::new(rtdb_query_columnar::BatchProject::shared(batches,Arc::clone(positions),Arc::clone(&execution.context.memory))),
                None => Box::new(rtdb_query_operators::expressions::BatchExpressions::admitted(batches,projections,execution.expressions())
                    .observing(execution.operator_observation())
                    .validating_input(projections.scalar_fallback)),
            };
            Ok(Some((batches,true)))
        }
        Op::Extend { .. } => {
            let template = runtime.operators().template(|| operator_template(&runtime))?;
            let OperatorTemplate::Extend { expressions: projections } = template.as_ref() else { return Err(template_mismatch()); };
            let child = runtime.child(0)?;
            let Some((batches, _)) = build_batch_input(child, execution.child(0), pushdowns, output).await? else { return Ok(None); };
            let expressions = rtdb_query_operators::expressions::BatchExpressions::admitted(batches, projections, execution.expressions())
                .observing(execution.operator_observation())
                .validating_input(projections.scalar_fallback);
            Ok(Some((Box::new(expressions), true)))
        }
        Op::Set { operator, all, .. } => {
            let left = runtime.child(0)?;
            let right = runtime.child(1)?;
            let Some((left, left_projected)) = build_batch_input(left, execution.child(0), pushdowns.clone(), output).await? else { return Ok(None); };
            let Some((right, right_projected)) = build_batch_input(right, execution.child(1), pushdowns, output).await? else { return Ok(None); };
            if operator == SetOperator::Union {
                let projected = left_projected || right_projected;
                let union = BatchUnion::new(left, right);
                let input: BoxBatchCursor = if all {
                    Box::new(union.observing(execution.operator_observation().as_ref()))
                } else {
                    Box::new(union)
                };
                if all { return Ok(Some((input, projected))); }
                let input = BatchDistinct::new(input, runtime.output(), execution.context, projected)?;
                return Ok(Some((Box::new(input), projected)));
            }
            let input = BatchSet::new((left, left_projected), (right, right_projected), operator,
                all, runtime, execution.context)?;
            Ok(Some((Box::new(input), left_projected)))
        }
        Op::Limit { offset, fetch, .. } => {
            let Some((input, projected)) = build_batch_input(runtime.child(0)?, execution.child(0), None, output).await? else { return Ok(None); };
            let offset = row_limit(offset.as_ref(), &execution).await?.unwrap_or(0);
            let remaining = row_limit(fetch.as_ref(), &execution).await?;
            let limit = BatchLimit::new(input, offset, remaining, execution.context);
            Ok(Some((Box::new(limit), projected)))
        }
        Op::Unnest { expr, ordinality, outer, .. } => {
            let child = runtime.child(0)?;
            let schema = child.schema().clone();
            let Some((input, projected)) = build_batch_input(child, execution.child(0), pushdowns, output).await? else { return Ok(None); };
            let unnest = BatchUnnest::new(input, expr.clone(), schema, projected,
                ordinality.as_ref().map(|field| field.name.clone()), outer, execution.expressions());
            Ok(Some((Box::new(unnest), projected)))
        }
        Op::Ordinality { scope, field, .. } => {
            let child = runtime.child(0)?;
            let input_mode = if scope == rtdb_plan::OrdinalityScope::Page { BatchOutput::ArrowPages } else { output };
            let Some((input, projected)) = build_batch_input(child, execution.child(0), None, input_mode).await? else { return Ok(None); };
            let ordinal = crate::list::BatchOrdinality::new(input, field.name.clone(), scope, execution.context);
            Ok(Some((Box::new(ordinal), projected)))
        }
        Op::Effect { dispatch, args, .. } => {
            let child = runtime.child(0)?;
            let schema = child.schema().clone();
            let Some((input, projected)) = build_batch_input(child, execution.child(0), None, output).await? else { return Ok(None); };
            let effect = crate::effect::BatchEffect::new(input, schema, dispatch.clone(), args.clone(), execution);
            Ok(Some((Box::new(effect), projected)))
        }
        Op::Window { partition_by, order_by, expressions, .. } => {
            let child = runtime.child(0)?;
            let schema = child.schema().clone();
            let computed = !order_by.is_empty() && !BatchSort::supports(&schema, order_by);
            if !BatchWindow::supports(&schema, partition_by, &[], expressions) { return Ok(None); }
            let Some((input, projected)) = build_batch_input(Arc::clone(&child), execution.child(0), None, output).await? else { return Ok(None); };
            if computed {
                let width = schema.len();
                let Some((input, schema, order)) = project_sort_keys(input, schema, order_by, &execution)? else { return Ok(None); };
                let positions = (0..width).chain(schema.len()..schema.len() + expressions.len()).collect();
                let memory = Arc::clone(&execution.context.memory);
                let observation = execution.operator_observation();
                let observes = crate::trace::operator_evidence_enabled(&execution.context);
                let window = BatchWindow::new(input, schema, partition_by, order, expressions, true, crate::sort::SortRuntime::new(execution), observes)?.observing(observation);
                let window = rtdb_query_columnar::BatchProject::new(Box::new(window), positions, memory);
                return Ok(Some((Box::new(window), true)));
            }
            let input_order = if output.semantic_pages() { None } else {
                InputOrder::bind(&child, partition_by, order_by, &execution.context.memory)
            };
            if input_order.is_none() && let Some(limit) = row_number_limit {
                let window_execution = execution.clone();
                let reopen = Box::new(move || {
                    Box::pin(async move {
                        build_batch_input(runtime, window_execution, None, output).await?
                            .map(|(input, _)| input).ok_or_else(|| invalid("window-input", "Could not replay window input"))
                    }) as futures::future::BoxFuture<'static, _>
                });
                let observation = execution.operator_observation();
                let options = crate::sort::sort_options(&execution.context.options);
                let window = TopKWindow::new(input, &schema, partition_by, &expressions[0], projected, execution.context, options, limit, reopen)?.observing(observation);
                return Ok(Some((Box::new(window), projected)));
            }
            let observation = execution.operator_observation();
            let observes = crate::trace::operator_evidence_enabled(&execution.context);
            let window = BatchWindow::with_input_order(
                input, schema, partition_by, order_by.clone(), expressions, projected, crate::sort::SortRuntime::new(execution), observes, input_order,
            )?.observing(observation);
            Ok(Some((Box::new(window), projected)))
        }
        Op::Distinct => {
            let Some((input, projected)) = build_batch_input(runtime.child(0)?, execution.child(0), pushdowns, output).await? else { return Ok(None); };
            let input = BatchDistinct::new(input, runtime.output(), execution.context, projected)?;
            Ok(Some((Box::new(input), projected)))
        }
        Op::Aggregate { groups, aggregates, .. } => {
            let child = runtime.child(0)?;
            let schema = child.schema().clone();
            let count_join_rows = groups.is_empty() && !aggregates.is_empty()
                && matches!(child.physical().operator(), Op::Join { kind: rtdb_plan::JoinKind::Inner, .. })
                && aggregates.iter().all(|aggregate| aggregate.function == rtdb_plan::AggregateFunction::CountStar
                    && aggregate.argument.is_none() && aggregate.filter.is_none() && !aggregate.distinct && aggregate.order_by.is_empty());
            let Some((input, projected)) = build_batch_input_with_state(
                child, execution.child(0), pushdowns, output, false, count_join_rows, None,
            ).await? else { return Ok(None); };
            let (input, schema, groups) = rtdb_query_operators::expressions::project_group_keys(input, schema, groups, &execution.expressions())?;
            let aggregate = rtdb_query_operators::aggregate::AggregateCursor::from_batches(input, projected, schema,
                groups, aggregates.clone(), runtime, execution)?;
            Ok(Some((Box::new(aggregate), false)))
        }
        Op::Let { binding, .. } => {
            build_materialized_columns(&runtime, binding, execution, output).await
        }
        Op::Reference { binding } => {
            let scope = execution.bindings.as_ref().ok_or_else(|| invalid("missing-relation", "Reference has no lexical binding"))?;
            Ok(Some((scope.open_columns(binding).await?, false)))
        }
        Op::Sort { order_by, .. } | Op::SortLimit { order_by, .. } => {
            let child = runtime.child(0)?;
            let schema = child.schema().clone();
            let computed = !order_by.is_empty() && !BatchSort::supports(&schema, order_by);
            let pushdowns = match physical.operator() {
                Op::SortLimit { offset, fetch, .. } if offset.is_some() || fetch.is_some() => None,
                _ => pushdowns,
            };
            let Some((batches, projected)) = build_batch_input(child, execution.child(0), pushdowns, output).await? else { return Ok(None); };
            let (offset, limit) = match physical.operator() {
                Op::SortLimit { offset, fetch, .. } => {
                    let offset = row_limit(offset.as_ref(), &execution).await?.unwrap_or(0);
                    let count = row_limit(fetch.as_ref(), &execution).await?.unwrap_or(i64::MAX as u64);
                    if count == 0 && offset == 0 {
                        let empty = BatchLimit::new(batches, offset, Some(0), execution.context);
                        return Ok(Some((Box::new(empty), projected || computed)));
                    }
                    (offset, offset.saturating_add(count).min(i64::MAX as u64))
                }
                _ => (0, i64::MAX as u64),
            };
            if order_by.is_empty() {
                let limit = BatchLimit::new(batches, offset, Some(limit - offset), execution.context);
                return Ok(Some((Box::new(limit), projected)));
            }
            if computed {
                let positions = (0..schema.len()).collect();
                let memory = Arc::clone(&execution.context.memory);
                let Some((input, schema, order)) = project_sort_keys(batches, schema, order_by, &execution)? else { return Ok(None); };
                let observation = execution.operator_observation();
                let sort = BatchSort::new(input, schema, order, crate::sort::SortRuntime::new(execution), true, offset, limit)?.observing(observation);
                let sort = Box::new(if output.semantic_pages() { sort.preserving_pages() } else { sort });
                let output = Box::new(rtdb_query_columnar::BatchProject::new(sort, positions, memory));
                return Ok(Some((output, true)));
            }
            let observation = execution.operator_observation();
            let sort = BatchSort::new(batches, schema, order_by.clone(), crate::sort::SortRuntime::new(execution), projected, offset, limit)?.observing(observation);
            let sort = if output.semantic_pages() { sort.preserving_pages() } else { sort };
            Ok(Some((Box::new(sort), projected)))
        }
        Op::Mark { arguments, condition, comparison, .. }
            if arguments.is_empty() => {
            let build = runtime.child(1)?;
            let probe = runtime.child(0)?;
            let Some(probe_projected) = batch_shape(&probe)? else { return Ok(None); };
            if batch_shape(&build)?.is_none() { return Ok(None); }
            let keys = condition.is_none().then(|| crate::mark::batch_membership_keys(probe.schema(), build.schema(), comparison)).flatten();
            let schema = probe.schema().concat(build.schema())?;
            let dependent = Arc::clone(build.relation());
            let build = probe_input(build, execution.child(1), None, output);
            let probe = probe_input(probe, execution.child(0), None, output);
            let mark: BoxBatchCursor = if let Some(keys) = keys {
                let bounded = crate::mark::bounded_membership_input(&dependent)
                    && crate::join::rows_at_most(&dependent, &execution)? <= execution.context.options.join_build_rows;
                Box::new(crate::mark::BatchMembership::new(build, probe, keys, !bounded, execution))
            } else {
                let comparison = match condition {
                    Some(condition) => Expr::Case { branches: vec![(condition.clone(), comparison.clone())],
                        otherwise: Box::new(Expr::Literal(Value::Bool(false))) },
                    None => comparison.clone(),
                };
                Box::new(crate::mark::SharedBatchMark::new(build, probe, schema, comparison, execution))
            };
            Ok(Some((mark, probe_projected)))
        }
        Op::Mark { arguments, condition, comparison, .. } => {
            let child = runtime.child(0)?;
            let schema = child.output();
            let dependent = runtime.child(1)?;
            let comparison = match condition {
                Some(condition) => Expr::Case { branches: vec![(condition.clone(), comparison.clone())],
                    otherwise: Box::new(Expr::Literal(Value::Bool(false))) },
                None => comparison.clone(),
            };
            let comparison_schema = schema.schema().concat(dependent.schema())?;
            let Some((input, projected)) = build_batch_input(child, execution.child(0), None, output).await? else { return Ok(None); };
            let arguments = crate::context::ApplyArguments::new(schema, arguments.clone());
            let plan = BatchApplyPlan { dependent, arguments, kind: ApplyKind::Mark,
                document_field: None, comparison: Some((comparison, comparison_schema)), reuse: None,
                inner_executions: apply_open_counter(&execution.context), execution };
            let apply = BatchApply { input, plan };
            Ok(Some((Box::new(apply), projected)))
        }
        Op::Apply { arguments, kind: ApplyKind::LeftUnnest, .. } => {
            let child = runtime.child(0)?;
            let dependent = runtime.child(1)?;
            let expansion = BatchFilteredUnnestPlan::new(&child, &dependent, arguments)?;
            let schema = child.output();
            let Some((input, projected)) = build_batch_input(child, execution.child(0), None, output).await? else { return Ok(None); };
            let arguments = crate::context::ApplyArguments::new(schema, arguments.clone());
            let plan = BatchApplyPlan { dependent, arguments, kind: ApplyKind::Left,
                document_field: None, comparison: None, reuse: None,
                inner_executions: apply_open_counter(&execution.context), execution };
            let cursor: BoxBatchCursor = match expansion {
                Some(expansion) => Box::new(BatchFilteredUnnest {
                    input,
                    expansion,
                    counts: plan.inner_executions.as_ref().map(|_| FilteredUnnestCounts::default()),
                    fallback: plan,
                }),
                None => Box::new(BatchApply { input, plan }),
            };
            Ok(Some((cursor, projected)))
        }
        Op::Apply { arguments, kind, .. } => {
            let child = runtime.child(0)?;
            let schema = child.output();
            let dependent = runtime.child(1)?;
            let Some((input, projected)) = build_batch_input(child, execution.child(0), None, output).await? else { return Ok(None); };
            let document_field = matches!(kind, ApplyKind::Pull | ApplyKind::PullMany)
                .then(|| runtime.schema().fields().last().cloned()).flatten();
            let reuse = if matches!(kind, ApplyKind::Inner | ApplyKind::Left | ApplyKind::Single | ApplyKind::Scalar
                | ApplyKind::Pull | ApplyKind::PullMany)
            {
                ApplyReuse::admit(dependent.relation(), schema.schema(), arguments)
            } else {
                None
            };
            let arguments = crate::context::ApplyArguments::new(schema, arguments.clone());
            let plan = BatchApplyPlan { dependent, arguments, kind, document_field, comparison: None, reuse,
                inner_executions: apply_open_counter(&execution.context), execution };
            let apply = BatchApply { input, plan };
            Ok(Some((Box::new(apply), projected)))
        }
        Op::PatchGaps { iid, valid_from, valid_to, document, from, to } => {
            let sorted = runtime.child(0)?;
            let Op::Sort { order_by } = sorted.physical().operator() else {
                let Some((batches, projected)) = build_batch_input(Arc::clone(&sorted), execution.child(0), None, BatchOutput::ArrowPages).await? else { return Ok(None); };
                let gaps = crate::patch::BatchPatchGaps::new(batches, sorted.schema(),
                    [iid, valid_from, valid_to, document], from, to, execution)?;
                return Ok(Some((Box::new(gaps), projected)));
            };
            let child = sorted.child(0)?;
            let schema = child.schema().clone();
            let sort_execution = execution.child(0).in_operator();
            let Some((batches, projected)) = build_batch_input(child, sort_execution.child(0), None, output).await? else { return Ok(None); };
            let sort_observation = sort_execution.operator_observation();
            let batches: BoxBatchCursor = if order_by.is_empty() {
                batches
            } else if BatchSort::supports(&schema, order_by) {
                Box::new(BatchSort::new(batches, schema, order_by.clone(), crate::sort::SortRuntime::new(sort_execution.clone()), projected, 0, i64::MAX as u64)?.observing(sort_observation).preserving_pages())
            } else {
                let positions = (0..schema.len()).collect();
                let memory = Arc::clone(&sort_execution.context.memory);
                let Some((input, schema, order)) = project_sort_keys(batches, schema, order_by, &sort_execution)? else { return Ok(None); };
                let sort = BatchSort::new(input, schema, order, crate::sort::SortRuntime::new(sort_execution.clone()), true, 0, i64::MAX as u64)?.observing(sort_observation).preserving_pages();
                Box::new(rtdb_query_columnar::BatchProject::new(Box::new(sort), positions, memory))
            };
            let sort_analysis = sort_execution.analysis.clone();
            let batches = crate::analysis::wrap_batches(batches, sort_analysis.clone(), &sort_execution.context);
            let batches = crate::trace::wrap_batches(batches, sort_analysis, sorted.physical(), &sort_execution.context);
            let gaps = crate::patch::BatchPatchGaps::new(batches, sorted.schema(),
                [iid, valid_from, valid_to, document], from, to, execution)?;
            Ok(Some((Box::new(gaps), projected)))
        }
        Op::Join { kind: rtdb_plan::JoinKind::Cross, .. } => {
            let Some((left, left_projected)) = build_batch_input(runtime.child(0)?, execution.child(0), pushdowns.clone(), output).await? else { return Ok(None); };
            let Some((right, right_projected)) = build_batch_input(runtime.child(1)?, execution.child(1), pushdowns, output).await? else { return Ok(None); };
            let join = rtdb_query_operators::cross::CrossBatchJoin::new(left, right, execution.context);
            Ok(Some((Box::new(join), left_projected || right_projected)))
        }
        Op::Join { kind, condition } => {
            let [left, right] = physical.children() else { unreachable!("a join has two inputs") };
            let (left, right) = (left.logical(), right.logical());
            let (Some(build_projected),Some(probe_projected)) = (batch_shape(&runtime.child(0)?)?,batch_shape(&runtime.child(1)?)?) else { return Ok(None) };
            let swapped = match physical.logical().join_evidence() {
                Some(evidence) if kind == rtdb_plan::JoinKind::Inner => !evidence.build_left,
                _ => !crate::join::build_left(left, right, kind, &execution)?,
            };
            let (build_side,probe_side,build_relation,probe_relation) = if swapped { (1,0,right,left) } else { (0,1,left,right) };
            let mut layout = rtdb_query_operators::join_key::JoinLayout::new(build_relation,probe_relation,condition.as_ref(),&execution.context.memory)?;
            layout.resolve_types(runtime.child(build_side)?.schema(),runtime.child(probe_side)?.schema(),&execution.expressions())?;
            let Some(order) = rtdb_query_operators::batch_join::key_order(&layout) else { return Ok(None) };
            let (theta, residual) = match rtdb_query_operators::theta::ThetaTests::bind(
                &layout.left.schema, &layout.right.schema, &layout.comparisons[layout.left.key_count()..], &execution.context.memory,
            ) {
                Some(theta) => (theta, None),
                None => (Default::default(), Some(rtdb_query_operators::batch_join::Residual::new(&layout, &execution.context.memory)?)),
            };
            let Some((build,projected)) = build_batch_input(runtime.child(build_side)?,execution.child(build_side),pushdowns.clone(),output).await? else { return Ok(None) };
            let probe = probe_input(runtime.child(probe_side)?, execution.child(probe_side), pushdowns, output);
            let original_layout_charge = if swapped {
                let mut layout = rtdb_query_operators::join_key::JoinLayout::new(left,right,condition.as_ref(),&execution.context.memory)?;
                layout.resolve_types(runtime.child(0)?.schema(),runtime.child(1)?.schema(),&execution.expressions())?;
                Some(layout.into_reservation())
            } else { None };
            let probe_projected = if swapped { build_projected } else { probe_projected };
            let observation = execution.operator_observation();
            let join = rtdb_query_operators::batch_join::BatchJoin::new(build, probe, layout, order, [projected, probe_projected], execution.expressions(), execution.context)
                .observing(observation)
                .swapped(original_layout_charge).with_kind(kind)
                .with_theta(theta).with_residual(residual);
            let join = if count_join_rows { join.counting_rows() } else { join };
            Ok(Some((Box::new(join) as rtdb_query_columnar::BoxBatchCursor, projected || probe_projected)))
        }
    }
}

/// Opens a plan as Arrow batches, including the charge for the root operator's state.
pub(crate) async fn build_columns(runtime: Arc<EmittedRelation>, execution: Execution) -> Result<Option<rtdb_query_columnar::BoxBatchCursor>> {
    build_column_output(runtime, execution, BatchOutput::Arrow).await
}

pub(crate) async fn build_column_pages(runtime: Arc<EmittedRelation>, execution: Execution) -> Result<Option<rtdb_query_columnar::BoxBatchCursor>> {
    build_column_output(runtime, execution, BatchOutput::ArrowPages).await
}

async fn build_column_output(runtime: Arc<EmittedRelation>, execution: Execution, output: BatchOutput) -> Result<Option<rtdb_query_columnar::BoxBatchCursor>> {
    execution.context.check_cancelled()?;
    if batch_shape(&runtime)?.is_none() { return Ok(None); }
    Ok(build_batch_input_with_state(runtime, execution, None, output, true, false, None).await?.map(|(cursor, _)| cursor))
}

async fn build_materialized_columns(runtime: &Arc<EmittedRelation>, binding: &Arc<rtdb_plan::MaterializedBinding>,
    execution: Execution, output: BatchOutput) -> Result<Option<(rtdb_query_columnar::BoxBatchCursor, bool)>> {
    let body = runtime.child(1)?;
    let bound = runtime.child(0)?;
    if batch_shape(&body)?.is_none() || batch_shape(&bound)?.is_none() {
        return Ok(None);
    }
    let reservation = state_reservation(runtime, &execution)?;
    let schema = bound.schema().clone();
    let Some((input, _)) = build_batch_input(bound, execution.child(0), None, output).await? else { return Ok(None); };
    let context = &execution.context;
    let scope = crate::materialized::BindingScope::columns(Arc::clone(binding), input, schema, execution.bindings.clone(), Arc::clone(context))?;
    let mut body_execution = execution.child(1);
    body_execution.bindings = Some(Arc::clone(&scope));
    let (body, projected) = build_batch_input(body, body_execution, None, output).await?
        .ok_or_else(|| invalid("materialized-binding", "Materialized body cannot open as Arrow"))?;
    let cursor = Box::new(crate::materialized::ColumnLetCursor { body, _binding: scope });
    let cursor = rtdb_query_operators::expressions::retain_batch_state(cursor, reservation);
    Ok(Some((cursor, projected)))
}

fn passthrough(expressions: &[NamedExpr], schema: &Schema, positions: &[usize]) -> Option<Vec<usize>> {
    positions.iter().map(|&position| match &expressions.get(position)?.expr {
        Expr::Column { id, .. } => schema.position(*id),
        _ => None,
    }).collect()
}

/// Opens an ordered result as batches when the outer projections only select columns.
pub(crate) fn build_ordered_columns(
    runtime: Arc<EmittedRelation>,
    execution: Execution,
    projection: Vec<usize>,
) -> futures::future::BoxFuture<'static, Result<Option<rtdb_query_columnar::BoxBatchCursor>>> {
    let mut build = Box::pin(async move {
        let already_in_operator = execution.context.operator_root.is_some();
        let execution = execution.in_operator();
        let input = match runtime.physical().operator() {
            Op::SortLimit { order_by, offset, fetch: Some(fetch), .. } if !order_by.is_empty() => {
                let Some((offset, remaining)) = ordered_window(offset.as_ref(), fetch, &execution) else {
                    return Ok(None);
                };
                let limit = sort_prefix_len(offset, Some(remaining));
                let (Ok(limit), Ok(offset)) = (usize::try_from(limit), usize::try_from(offset)) else { return Ok(None); };
                let Some(input) = ordered_input(runtime.child(0)?, execution.child(0), limit, offset, projection).await? else {
                    return Ok(None);
                };
                input
            }
            Op::Project { expressions, .. } | Op::Rename { expressions, .. } => {
                let child = runtime.child(0)?;
                let Some(positions) = passthrough(expressions, child.schema(), &projection) else { return Ok(None); };
                let Some(input) = build_ordered_columns(child, execution.child(0), positions).await? else { return Ok(None); };
                input
            }
            _ => return Ok(None),
        };
        let input = if already_in_operator { input } else { observe_ordered(input, &runtime, &execution)? };
        Ok(Some(input))
    });
    Box::pin(std::future::poll_fn(move |context| {
        stacker::maybe_grow(512 * 1024, 2 * 1024 * 1024, || build.as_mut().poll(context))
    }))
}

fn state_reservation(runtime: &Arc<EmittedRelation>, execution: &Execution) -> Result<Arc<rtdb_budget::memory::MemoryReservation>> {
    let state_bound = runtime.operators().state_bound(|| {
        let relation = runtime.relation();
        let mut state_bound = rtdb_plan::local_relation_allocation_bound(relation)?;
        state_bound = state_bound.checked_add(rtdb_plan::schema_allocation_bound(runtime.schema())?).ok_or_else(||invalid("operator-size","Operator schema copies exceed addressable memory"))?;
        for (index, _) in runtime.physical().children().iter().enumerate() { state_bound = state_bound.checked_add(rtdb_plan::schema_allocation_bound(runtime.child(index)?.schema())?).ok_or_else(|| invalid("operator-size", "Operator schema copies exceed addressable memory"))?; }
        Ok(state_bound)
    })?;
    execution.context.memory.reserve(state_bound)
}

/// Whether the subtree opens as batches, and if so whether they pass through a projection; the same for either batch output.
fn batch_shape(runtime: &Arc<EmittedRelation>) -> Result<Option<bool>> {
    runtime.operators().shape(|| stacker::maybe_grow(512 * 1024, 2 * 1024 * 1024, || batch_shape_at(runtime)))
}

fn template_mismatch() -> rtdb_value::error::Anomaly { invalid("operator-template", "Operator template disagrees with its plan") }

/// What `runtime`'s node alone decides about its operator.
fn operator_template(runtime: &EmittedRelation) -> Result<OperatorTemplate> {
    let shaped = |expressions: &[NamedExpr]| expressions.iter().all(|named| rtdb_query_functions::projection::shaped(&named.expr));
    Ok(match runtime.physical().operator() {
        Op::Scan { scan, .. } => OperatorTemplate::Scan { filter: Predicates::conjunction(Arc::new(runtime.schema().clone()), &scan.predicates) },
        Op::Filter { predicate, .. } => {
            let input = runtime.child(0)?;
            let schema = Arc::new(input.schema().clone());
            let single = Predicates::new(Arc::clone(&schema), vec![predicate.clone()].into());
            OperatorTemplate::Filter { single, stacked: stacked_filters(predicate, input, schema) }
        }
        Op::Project { expressions, .. } | Op::Rename { expressions, .. } => {
            let child = runtime.child(0)?;
            let positions = expressions.iter().map(|named| match &named.expr { Expr::Column { id, .. } => child.schema().position(*id), _ => None })
                .collect::<Option<Arc<[usize]>>>();
            let projections = Projections::new(Arc::new(child.schema().clone()), expressions.iter().map(|named| named.expr.clone()).collect(), !shaped(expressions));
            OperatorTemplate::Project { positions, expressions: projections }
        }
        Op::Extend { expressions, .. } => {
            let child = runtime.child(0)?;
            let schema = child.schema();
            let projections = schema.fields().iter().map(rtdb_plan::Field::expression)
                .chain(expressions.iter().map(|named| named.expr.clone())).collect();
            OperatorTemplate::Extend { expressions: Projections::new(Arc::new(schema.clone()), projections, !shaped(expressions)) }
        }
        _ => OperatorTemplate::Other,
    })
}

/// The filters directly beneath `predicate`'s, applied with it by one operator; none where a bound cannot be decided, which
/// leaves the execution to decide it and report its error where it arises.
fn stacked_filters(predicate: &Expr, mut input: Arc<EmittedRelation>, schema: Arc<Schema>) -> Option<StackedFilters> {
    let mut stages = vec![predicate.clone()];
    let mut bounds = Vec::new();
    while let Op::Filter { predicate, .. } = input.physical().operator() {
        bounds.push(rtdb_plan::local_relation_allocation_bound(input.relation()).ok()?);
        stages.push(predicate.clone());
        input = input.child(0).ok()?;
    }
    stages.reverse();
    Some(StackedFilters { predicates: Predicates::new(schema, stages.into()), bounds: bounds.into() })
}

fn project_sort_keys(
    input: rtdb_query_columnar::BoxBatchCursor, schema: Schema, order_by: &[rtdb_plan::SortExpr], execution: &Execution,
) -> Result<Option<(rtdb_query_columnar::BoxBatchCursor, Schema, Vec<rtdb_plan::SortExpr>)>> {
    let scope = execution.scope()?;
    let mut columns = schema.fields().iter().map(rtdb_plan::Field::expression).collect::<Vec<_>>();
    let mut fields = schema.fields().to_vec();
    let mut order = Vec::with_capacity(order_by.len());
    let mut max_id = fields.iter().map(|field| field.id.0).max().unwrap_or(0);
    for key in order_by {
        if matches!(key.expr, Expr::Column { .. }) {
            order.push(key.clone());
            continue;
        }
        let ty = execution.expression_type(&scope, &key.expr, &schema)?;
        let id = max_id.checked_add(1).or_else(|| (0..u32::MAX).find(|id| !fields.iter().any(|field| field.id.0 == *id)))
            .ok_or_else(|| invalid("sort-key", "Sort key column ID exceeds its range"))?;
        max_id = max_id.max(id);
        let field = rtdb_plan::Field { id: rtdb_plan::ColumnId(id), name: format!("sort_key_{id}"),
            qualifier: None, qualified_only: false, unnamed: true, data_type: ty };
        order.push(rtdb_plan::SortExpr { expr: field.expression(), descending: key.descending, nulls_first: key.nulls_first });
        fields.push(field);
        columns.push(key.expr.clone());
    }
    let output = Schema::new(fields)?;
    let input = Box::new(rtdb_query_operators::expressions::BatchExpressions::new(input, schema, columns, execution.expressions()).validating_input(true));
    Ok(Some((input, output, order)))
}

fn batch_shape_at(runtime: &Arc<EmittedRelation>) -> Result<Option<bool>> {
    Ok(match runtime.physical().operator() {
        Op::Scan { .. } => Some(false),
        Op::Let { .. } => {
            if batch_shape(&runtime.child(0)?)?.is_none() { return Ok(None); }
            batch_shape(&runtime.child(1)?)?
        }
        Op::Reference { .. } => Some(false),
        Op::Values { .. } | Op::LiteralPages { .. } | Op::ArrowLiteralPages { .. } | Op::List { .. } => Some(false),
        Op::ColumnTable { .. } => Some(false),
        Op::Filter { .. } => {
            let mut child = runtime.child(0)?;
            while matches!(child.physical().operator(), Op::Filter { .. }) {
                child = child.child(0)?;
            }
            batch_shape(&child)?
        }
        Op::Project { .. } | Op::Rename { .. } => {
            let child = runtime.child(0)?;
            batch_shape(&child)?.map(|_| true)
        }
        Op::Extend { .. } => {
            let child = runtime.child(0)?;
            batch_shape(&child)?.map(|_| true)
        }
        Op::Set { operator, .. } => {
            batch_shape(&runtime.child(0)?)?.zip(batch_shape(&runtime.child(1)?)?)
                .map(|(left, right)| left || (operator == SetOperator::Union && right))
        }
        Op::Distinct => batch_shape(&runtime.child(0)?)?,
        Op::Aggregate { .. } => batch_shape(&runtime.child(0)?)?.map(|_| false),
        Op::Mark { arguments, .. } if !arguments.is_empty() =>
            batch_shape(&runtime.child(0)?)?,
        Op::Mark { .. } => {
            if batch_shape(&runtime.child(1)?)?.is_none() { return Ok(None); }
            batch_shape(&runtime.child(0)?)?
        }
        Op::Apply { .. } =>
            batch_shape(&runtime.child(0)?)?,
        Op::PatchGaps { .. } => batch_shape(&runtime.child(0)?)?,
        Op::Join { kind: rtdb_plan::JoinKind::Cross, .. } => {
            batch_shape(&runtime.child(0)?)?.zip(batch_shape(&runtime.child(1)?)?).map(|(left, right)| left || right)
        }
        Op::Join { .. } => {
            batch_shape(&runtime.child(0)?)?.zip(batch_shape(&runtime.child(1)?)?).map(|(left, right)| left || right)
        }
        Op::Limit { .. } => batch_shape(&runtime.child(0)?)?,
        Op::Unnest { .. } => batch_shape(&runtime.child(0)?)?,
        Op::Ordinality { .. } => batch_shape(&runtime.child(0)?)?,
        Op::Effect { .. } => batch_shape(&runtime.child(0)?)?,
        Op::Window { partition_by, order_by, expressions, .. } => {
            let child = runtime.child(0)?;
            if !BatchWindow::supports(child.schema(), partition_by, &[], expressions) { return Ok(None); }
            let computed = !order_by.is_empty() && !rtdb_query_operators::sort::BatchSort::supports(child.schema(), order_by);
            batch_shape(&child)?.map(|projected| projected || computed)
        }
        Op::Sort { order_by, .. } | Op::SortLimit { order_by, .. } => {
            let child = runtime.child(0)?;
            let computed = !order_by.is_empty() && !rtdb_query_operators::sort::BatchSort::supports(child.schema(), order_by);
            batch_shape(&child)?.map(|projected| projected || computed)
        }
    })
}

async fn open_catalog_scan(scan: &rtdb_plan::Scan, source: TableSource, runtime: &Arc<EmittedRelation>, execution: Execution) -> Result<rtdb_query_columnar::BoxBatchCursor> {
    let execution = execution.in_operator();
    execution.context.check_cancelled()?;
    let reservation = state_reservation(runtime, &execution)?;
    let analysis = execution.analysis.clone();
    let context = Arc::clone(&execution.context);
    let input: rtdb_query_columnar::BoxBatchCursor = match source {
        TableSource::Inspection(table) => {
            let mut constraints = crate::inspection::Constraints::default();
            for predicate in &scan.predicates { constraints.add(predicate); }
            Box::new(crate::inspection::InspectionCursor::new(scan.clone(), table, execution.clone(), &constraints).await?)
        }
        TableSource::System(_) => Box::new(crate::system::SystemCursor::new(scan.clone(), execution.clone())),
        TableSource::Stored | TableSource::Transactions => unreachable!("stored scans have their own cursor"),
    };
    let batches: rtdb_query_columnar::BoxBatchCursor = match scan.predicates.iter().cloned().reduce(|left, right| Expr::binary(rtdb_plan::BinaryOp::And, left, right)) {
        Some(predicate) => Box::new(rtdb_query_operators::expressions::BatchFilter::new(input, runtime.schema().clone(), predicate, execution.expressions())),
        None => input,
    };
    let batches = rtdb_query_operators::expressions::retain_batch_state(batches, reservation);
    Ok(crate::trace::wrap_batches(crate::analysis::wrap_batches(batches, analysis.clone(), &context), analysis, runtime.physical(), &context))
}

/// A valid literal or bound parameter can size a seek before the normal input opens.
fn ordered_window(offset: Option<&Expr>, fetch: &Expr, execution: &Execution) -> Option<(u64, u64)> {
    let bound = |expr: &Expr| {
        let value = match expr {
            Expr::Literal(value) => integer(value),
            Expr::Parameter { index, .. } => {
                let parameters = execution.parameters.evaluator();
                parameters.known(*index).and_then(integer)
                    .or_else(|| parameters.arrow_cell(*index)?.signed_integer().map(i128::from))
            }
            _ => None,
        };
        value.and_then(checked_row_count)
    };
    Some((match offset { Some(expr) => bound(expr)?, None => 0 }, bound(fetch)?))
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
    Err(rtdb_value::error::Anomaly::incorrect("xtdb/expected-number", format!("Expected: number, got: {description}")))
}

fn observe_ordered(input: rtdb_query_columnar::BoxBatchCursor, runtime: &Arc<EmittedRelation>, execution: &Execution) -> Result<rtdb_query_columnar::BoxBatchCursor> {
    let reservation = state_reservation(runtime, execution)?;
    let context = &execution.context;
    let input = rtdb_query_operators::expressions::retain_batch_state(input, reservation);
    let input = crate::analysis::wrap_batches(input, execution.analysis.clone(), &context);
    Ok(crate::trace::wrap_batches(input, execution.analysis.clone(), runtime.physical(), context))
}

fn ordered_input(
    runtime: Arc<EmittedRelation>,
    execution: Execution,
    limit: usize,
    offset: usize,
    projection: Vec<usize>,
) -> futures::future::BoxFuture<'static, Result<Option<rtdb_query_columnar::BoxBatchCursor>>> {
    let mut build = Box::pin(async move {
        let execution = execution.in_operator();
        let input = match runtime.physical().operator() {
            Op::Scan { scan, source: TableSource::Stored | TableSource::Transactions, path: rtdb_plan::ScanPath::Ordered } => {
                let Some(input) = crate::scan::ordered_input(scan, &execution, limit, offset, &projection).await? else { return Ok(None); };
                input
            }
            Op::Project { expressions, .. } | Op::Rename { expressions, .. } => {
                let child = runtime.child(0)?;
                let Some(positions) = passthrough(expressions, child.schema(), &projection) else { return Ok(None); };
                let Some(input) = ordered_input(child, execution.child(0), limit, offset, positions).await? else { return Ok(None); };
                input
            }
            Op::Filter { .. } | Op::Distinct => {
                let Some(input) = ordered_input(runtime.child(0)?, execution.child(0), limit, offset, projection).await? else { return Ok(None); };
                input
            }
            _ => return Ok(None),
        };
        observe_ordered(input, &runtime, &execution).map(Some)
    });
    Box::pin(std::future::poll_fn(move |context| {
        stacker::maybe_grow(512 * 1024, 2 * 1024 * 1024, || build.as_mut().poll(context))
    }))
}

struct BatchFilteredUnnestPlan {
    list: usize,
    scalar_arguments: Vec<usize>,
    schema: Schema,
    predicate: Expr,
    ordinality: Option<String>,
}

impl BatchFilteredUnnestPlan {
    fn new(input: &EmittedRelation, dependent: &EmittedRelation, arguments: &[(usize, Expr)]) -> Result<Option<Self>> {
        let Some((list, _, ordinality, predicate)) = rtdb_plan::filtered_left_unnest_source(
            input.relation(), dependent.relation(), arguments,
        ) else { return Ok(None); };
        let mut scalar_arguments = Vec::new();
        for (_, expr) in arguments {
            let Expr::Column { id, data_type } = expr else { return Ok(None); };
            let Some(position) = input.schema().position(*id) else { return Ok(None); };
            let actual = &input.schema().fields()[position].data_type;
            if data_type.join(actual) != *data_type { return Ok(None); }
            if *id != list.id { scalar_arguments.push(position); }
        }
        for (declared, actual) in dependent.relation().schema().fields().iter().zip(dependent.schema().fields()) {
            let expected = declared.data_type.clone().maybe();
            if expected.join(&actual.data_type) != expected { return Ok(None); }
        }
        let Some(position) = input.schema().position(list.id) else { return Ok(None); };
        let schema = input.schema().concat(dependent.schema())?;
        let ordinality = ordinality.map(|field| field.name.clone());
        Ok(Some(Self { list: position, scalar_arguments, schema, predicate, ordinality }))
    }
}

struct BatchFilteredUnnest {
    input: rtdb_query_columnar::BoxBatchCursor,
    expansion: BatchFilteredUnnestPlan,
    fallback: BatchApplyPlan,
    counts: Option<FilteredUnnestCounts>,
}

impl Drop for BatchFilteredUnnest {
    fn drop(&mut self) {
        self.fallback.report_opens();
        if let Some(counts) = &self.counts {
            let observation = self.fallback.execution.operator_observation();
            observation.add_counter(rtdb_query_operators::trace::OperatorCounter::LeftUnnestCandidates, counts.candidates);
            observation.add_counter(rtdb_query_operators::trace::OperatorCounter::LeftUnnestSurvivors, counts.survivors);
        }
    }
}

#[async_trait]
impl rtdb_query_columnar::BatchCursor for BatchFilteredUnnest {
    async fn next_batch(&mut self) -> Result<Option<rtdb_query_columnar::ColumnBatch>> {
        let execution = &self.fallback.execution;
        let context = &execution.context;
        let plan = &self.expansion;
        loop {
            context.check_cancelled()?;
            let Some(batch) = rtdb_query_columnar::poll_nested_batch(self.input.as_mut()).await? else { return Ok(None); };
            batch.validate_readable(context)?;
            if batch.len == 0 { continue; }
            if plan.scalar_arguments.iter().all(|&pos| rtdb_query_operators::unnest::compatible_unnest_argument(&batch, pos, &plan.schema.fields()[pos].data_type))
                && let Some((output, counts)) = rtdb_query_operators::expressions::expand_filtered_list(&batch, plan.list, &plan.schema, &plan.predicate, plan.ordinality.as_deref(), &execution.expressions()).await?
            {
                if let Some(total) = &mut self.counts {
                    total.candidates = total.candidates.saturating_add(counts.candidates);
                    total.survivors = total.survivors.saturating_add(counts.survivors);
                }
                return Ok(Some(output));
            }
            if let Some(output) = self.fallback.joined(&Arc::new(batch)).await? {
                return Ok(Some(output));
            }
        }
    }
}

struct BatchApply {
    input: rtdb_query_columnar::BoxBatchCursor,
    plan: BatchApplyPlan,
}

#[derive(Clone, Copy)]
enum ApplyReuse { Uncorrelated, I64Column(usize) }

impl ApplyReuse {
    fn admit(mut dependent: &Relation, outer: &Schema, arguments: &[(usize, Expr)]) -> Option<Self> {
        use rtdb_plan::{BinaryOp, TemporalFilter};
        let i64_type = LogicalType::Scalar(rtdb_value::logical::ScalarType::I64);
        let is_i64 = |ty: &LogicalType| *ty == i64_type || *ty == i64_type.clone().maybe();
        let (reuse, mut parameter) = match arguments {
            [] => (Self::Uncorrelated, None),
            [(index, Expr::Column { id, data_type })] if is_i64(data_type)
                && outer.get(*id).is_some_and(|field| field.data_type == *data_type) =>
                (Self::I64Column(outer.position(*id)?), Some(*index)),
            _ => return None,
        };
        let is_key = |predicate: &Expr, schema: &Schema, parameter: usize| {
            let Expr::Binary { op: BinaryOp::Eq, left, right } = predicate else { return false };
            [(left.as_ref(), right.as_ref()), (right.as_ref(), left.as_ref())].into_iter().any(|(key, capture)| {
                matches!(key, Expr::Column { id, data_type } if is_i64(data_type)
                    && schema.get(*id).is_some_and(|field| field.data_type == *data_type))
                    && matches!(capture, Expr::Parameter { index, data_type } if *index == parameter && is_i64(data_type))
            })
        };
        loop {
            match dependent.node() {
                RelationNode::Scan(scan) if scan.table.source().is_stored() && scan.access.is_plain()
                    && matches!(scan.valid_time, TemporalFilter::Default | TemporalFilter::All)
                    && matches!(scan.system_time, TemporalFilter::Default | TemporalFilter::All) =>
                    return match (parameter, scan.predicates.as_slice()) {
                        (None, []) => Some(reuse),
                        (Some(index), [predicate]) if is_key(predicate, dependent.schema(), index) => Some(reuse),
                        _ => None,
                    },
                RelationNode::Reference { .. } if parameter.is_none() => return Some(reuse),
                RelationNode::Filter { input, predicate } if parameter.is_some_and(|index| is_key(predicate, input.schema(), index)) => {
                    parameter = None;
                    dependent = input;
                }
                RelationNode::Project { input, expressions } | RelationNode::Rename { input, expressions, .. }
                    if expressions.iter().all(|named| matches!(named.expr, Expr::Column { .. })) => dependent = input,
                RelationNode::Sort { input, order_by } | RelationNode::SortLimit { input, order_by, offset: None, fetch: None }
                    if order_by.iter().all(|key| matches!(key.expr, Expr::Column { .. })) => dependent = input,
                _ => return None,
            }
        }
    }

    fn key(self, batch: &rtdb_query_columnar::ColumnBatch, row: usize) -> Option<Option<i64>> {
        use arrow_array::{Array, Int64Array};
        use rtdb_query_columnar::Column;
        let Self::I64Column(position) = self else { return Some(None) };
        let column = batch.columns.get(position)?;
        if let Column::Values(values) = column {
            return match values.get(row)? {
                Value::I64(value) => Some(Some(*value)),
                Value::Null => Some(None),
                _ => None,
            };
        }
        let Some((array, field, logical, offset)) = column.arrow_cell(row)? else { return Some(None) };
        if array.data_type() == &arrow_schema::DataType::Null { return Some(None); }
        let i64_type = LogicalType::Scalar(rtdb_value::logical::ScalarType::I64);
        if !logical.map_or_else(|| field.metadata().is_empty(), |ty| *ty == i64_type || *ty == i64_type.clone().maybe()) {
            return None;
        }
        let integers = array.as_any().downcast_ref::<Int64Array>()?;
        Some((!integers.is_null(offset)).then(|| integers.value(offset)))
    }
}

struct CompletedApplies {
    reuse: ApplyReuse,
    spans: std::collections::VecDeque<(Option<i64>, std::ops::Range<usize>)>,
    _reservation: Arc<rtdb_budget::memory::MemoryReservation>,
}

impl CompletedApplies {
    const KEYS: usize = 16;

    fn new(reuse: ApplyReuse, memory: &Arc<rtdb_budget::memory::MemoryBudget>) -> Option<Self> {
        let reservation = memory.reserve(1024).ok()?;
        Some(Self { reuse, spans: std::collections::VecDeque::with_capacity(Self::KEYS), _reservation: reservation })
    }

    fn lookup(&mut self, key: Option<i64>) -> Option<std::ops::Range<usize>> {
        let index = self.spans.iter().position(|(previous, _)| *previous == key)?;
        let entry = self.spans.remove(index).expect("The completed key is cached");
        let spans = entry.1.clone();
        self.spans.push_back(entry);
        Some(spans)
    }

    fn remember(&mut self, key: Option<i64>, spans: std::ops::Range<usize>) {
        if self.spans.len() == Self::KEYS { self.spans.pop_front(); }
        self.spans.push_back((key, spans));
    }
}

fn apply_open_counter(context: &crate::QueryContext) -> Option<AtomicU64> {
    crate::trace::operator_evidence_enabled(context).then(|| AtomicU64::new(0))
}

struct BatchApplyPlan {
    dependent: Arc<EmittedRelation>,
    arguments: crate::context::ApplyArguments,
    kind: ApplyKind,
    document_field: Option<rtdb_plan::Field>,
    comparison: Option<(Expr, Schema)>,
    reuse: Option<ApplyReuse>,
    inner_executions: Option<AtomicU64>,
    execution: Execution,
}

impl BatchApplyPlan {
    fn report_opens(&self) {
        if let Some(opens) = &self.inner_executions {
            self.execution.operator_observation().add_counter(
                rtdb_query_operators::trace::OperatorCounter::InnerExecutions,
                opens.load(Ordering::Relaxed),
            );
        }
    }

    async fn bind(&self, batch: &Arc<rtdb_query_columnar::ColumnBatch>, row: usize) -> Result<Execution> {
        self.arguments.bind(&self.execution, Arc::clone(batch), row).await
    }

    async fn dependent_batches(&self, batch: &Arc<rtdb_query_columnar::ColumnBatch>, row: usize) -> Result<rtdb_query_columnar::BoxBatchCursor> {
        self.open_dependent(self.bind(batch, row).await?).await
    }

    async fn open_dependent(&self, execution: Execution) -> Result<rtdb_query_columnar::BoxBatchCursor> {
        if let Some(opens) = &self.inner_executions {
            let current = opens.load(Ordering::Relaxed);
            opens.store(current.saturating_add(1), Ordering::Relaxed);
        }
        let execution = execution.child(1);
        let runtime = Arc::clone(&self.dependent);
        let input = if matches!(self.kind, ApplyKind::Inner | ApplyKind::Left | ApplyKind::PullMany) {
            build_columns(runtime, execution).await?
        } else {
            build_column_pages(runtime, execution).await?
        };
        input.ok_or_else(|| invalid("apply-input", "Dependent plan cannot open as Arrow"))
    }

    fn completed(&self, rows: usize) -> Option<CompletedApplies> {
        self.reuse.filter(|_| rows > 1)
            .and_then(|reuse| CompletedApplies::new(reuse, &self.execution.context.memory))
    }

    async fn documents(&self, batch: Arc<rtdb_query_columnar::ColumnBatch>, output: &rtdb_plan::Field) -> Result<rtdb_query_columnar::ColumnBatch> {
        use rtdb_query_columnar::{ApplyPages, poll_nested_batch};

        let context = &self.execution.context;
        let memory = &context.memory;
        let many = self.kind == ApplyKind::PullMany;
        let fields = self.dependent.schema().fields();
        let width = fields.len().checked_mul(256).ok_or_else(|| invalid("row-size", "Apply document fields overflow"))?;
        let _fields = memory.reserve(width)?;
        let order: BTreeMap<_, _> = fields.iter().enumerate().map(|(index, field)| (field.name.as_str(), index)).collect();
        let positions = order.values().copied().collect::<Vec<_>>();
        let schema = Schema::new(positions.iter().map(|&position| fields[position].clone()).collect())?;
        let mut pages = ApplyPages::new(memory)?;
        let mut list = if many {
            let bytes = batch.len.checked_mul(32).and_then(|bytes| bytes.checked_add(4096))
                .ok_or_else(|| invalid("row-size", "Apply list offsets overflow"))?;
            let reservation = memory.reserve(bytes)?;
            let mut offsets = Vec::with_capacity(batch.len + 1);
            offsets.push(0i32);
            Some((offsets, Vec::with_capacity(batch.len), reservation))
        } else {
            None
        };
        let mut completed = self.completed(batch.len);
        for row in 0..batch.len {
            context.check_cancelled_at(row)?;
            let bound = self.bind(&batch, row).await?;
            let mut cached = completed.as_mut().and_then(|cache| Some((cache.reuse.key(&batch, row)?, cache)));
            let before = pages.len();
            if let Some(spans) = cached.as_mut().and_then(|(key, cache)| cache.lookup(*key)) {
                drop(bound);
                pages.repeat(row, spans, context)?;
            } else {
                let mut input = self.open_dependent(bound).await?;
                let first = pages.span_count();
                while let Some(page) = poll_nested_batch(input.as_mut()).await? {
                    if page.len == 0 { continue; }
                    page.validate_readable(context)?;
                    if !many && (pages.len() != before || page.len > 1) { return Err(rtdb_query_operators::cardinality_violation()); }
                    pages.end_after(page.len)?;
                    let doc = rtdb_query_columnar::apply::document_batch(&page, &positions, &schema, memory)?;
                    pages.push(row, Some(doc))?;
                }
                if let Some((key, cache)) = cached {
                    cache.remember(key, first..pages.span_count());
                }
            }
            let found = before < pages.len();
            if let Some((offsets, valid, _)) = &mut list {
                offsets.push(pages.len() as i32);
                valid.push(found);
            } else if !found {
                pages.push(row, None)?;
            }
        }
        drop(completed);
        context.check_cancelled()?;
        let mut batch = Arc::try_unwrap(batch).map_err(|_| invalid("apply-input", "Apply document input remains borrowed"))?;
        if let Some((offsets, valid, reservation)) = list {
            pages.append_lists(&mut batch, offsets, valid, output, reservation, memory)?;
        } else {
            let (column, charge) = pages.dependent_column(0, memory)?;
            batch.append_column(column, charge, memory)?;
        }
        Ok(batch)
    }

    async fn joined(&self, batch: &Arc<rtdb_query_columnar::ColumnBatch>) -> Result<Option<rtdb_query_columnar::ColumnBatch>> {
        use rtdb_query_columnar::{ApplyPages, poll_nested_batch};
        let context = &self.execution.context;
        let mut pages = ApplyPages::new(&context.memory)?;
        let single = matches!(self.kind, ApplyKind::Single | ApplyKind::Scalar);
        let mut completed = self.completed(batch.len);
        for source_row in 0..batch.len {
            context.check_cancelled_at(source_row)?;
            let bound = self.bind(batch, source_row).await?;
            let mut cached = completed.as_mut().and_then(|cache| Some((cache.reuse.key(batch, source_row)?, cache)));
            if let Some(spans) = cached.as_mut().and_then(|(key, cache)| cache.lookup(*key)) {
                drop(bound);
                pages.repeat(source_row, spans, context)?;
                continue;
            }
            let mut cursor = self.open_dependent(bound).await?;
            let before = pages.len();
            let first = pages.span_count();
            while let Some(output) = poll_nested_batch(cursor.as_mut()).await? {
                if output.len == 0 { continue; }
                output.validate_readable(context)?;
                if single && (output.len > 1 || pages.len() != before) { return Err(rtdb_query_operators::cardinality_violation()); }
                pages.push(source_row, Some(output))?;
            }
            if pages.len() == before && (self.kind == ApplyKind::Left || single) { pages.push(source_row, None)?; }
            if let Some((key, cache)) = cached {
                cache.remember(key, first..pages.span_count());
            }
        }
        drop(completed);
        if pages.len() == 0 { return Ok(None); }
        pages.joined(batch, self.dependent.schema().len(), context).map(Some)
    }
}

impl Drop for BatchApply {
    fn drop(&mut self) {
        self.plan.report_opens();
    }
}

#[async_trait]
impl rtdb_query_columnar::BatchCursor for BatchApply {
    async fn next_batch(&mut self) -> Result<Option<rtdb_query_columnar::ColumnBatch>> {
        use rtdb_query_columnar::Column;
        let plan = &self.plan;
        let context = &plan.execution.context;
        let memory = &context.memory;
        loop {
            context.check_cancelled()?;
            let Some(batch) = rtdb_query_columnar::poll_nested_batch(self.input.as_mut()).await? else { return Ok(None); };
            batch.validate_readable(context)?;
            let batch = Arc::new(batch);
            if let Some(field) = &plan.document_field { return plan.documents(batch, field).await.map(Some); }
            if matches!(plan.kind, ApplyKind::Inner | ApplyKind::Left | ApplyKind::Single | ApplyKind::Scalar) {
                if let Some(output) = plan.joined(&batch).await? { return Ok(Some(output)); }
                continue;
            }
            let bytes = batch.len.checked_mul(128).and_then(|bytes| bytes.checked_add(256))
                .ok_or_else(|| invalid("row-size", "Apply output allocation overflow"))?;
            let reservation = memory.reserve(bytes)?;
            let mut selected = Vec::with_capacity(batch.len);
            let mut marks = Vec::with_capacity(batch.len);
            for position in 0..batch.len {
                context.check_cancelled_at(position)?;
                if let Some((comparison, schema)) = &plan.comparison {
                    let execution = plan.bind(&batch, position).await?;
                    let dependent = plan.open_dependent(execution.clone()).await?;
                    let mark = crate::mark::correlated_batch_mark(&batch, position, dependent, comparison, schema, &execution).await?;
                    marks.push(mark);
                    continue;
                }
                let mut cursor = plan.dependent_batches(&batch, position).await?;
                let mut first = None;
                while let Some(page) = rtdb_query_columnar::poll_nested_batch(cursor.as_mut()).await? {
                    if page.len > 0 { page.validate_readable(context)?; first = Some(page); break; }
                }
                match plan.kind {
                    ApplyKind::Semi | ApplyKind::Anti => selected.push(first.is_some() == (plan.kind == ApplyKind::Semi)),
                    ApplyKind::Exists => marks.push(Some(first.is_some())),
                    ApplyKind::Mark => marks.push(apply_batch_mark(&mut cursor, first, &plan.execution).await?),
                    _ => unreachable!("The apply mode was checked"),
                }
            }
            let mut batch = Arc::try_unwrap(batch).map_err(|_| invalid("apply-input", "Apply input remains borrowed"))?;
            if matches!(plan.kind, ApplyKind::Semi | ApplyKind::Anti) {
                if !selected.iter().any(|keep| *keep) { continue; }
                return batch.select(&selected, memory).map(Some);
            }
            let array = Arc::new(arrow_array::BooleanArray::from(marks));
            let ty = LogicalType::Scalar(rtdb_value::logical::ScalarType::Bool);
            let ty = if plan.kind == ApplyKind::Mark { ty.maybe() } else { ty };
            let field = Arc::new(rtdb_columnar::to_field("mark", &ty)?);
            batch.append_column(Column::Arrow { array, field, logical: Some(ty) }, reservation, memory)?;
            return Ok(Some(batch));
        }
    }
}

async fn apply_batch_mark(cursor: &mut rtdb_query_columnar::BoxBatchCursor, mut next: Option<rtdb_query_columnar::ColumnBatch>, execution: &Execution) -> Result<Option<bool>> {
    use rtdb_query_columnar::ScalarKey;
    let context = &execution.context;
    let mut mark = Some(false);
    while let Some(page) = next {
        page.validate_readable(context)?;
        for row in 0..page.len {
            context.check_cancelled_at(row)?;
            let column = page.columns.first().ok_or_else(|| invalid("mark-type", "Mark comparison must return Boolean or null"))?;
            match column.arrow_cell(row).and_then(ScalarKey::read) {
                Some(ScalarKey::Bool(true)) => return Ok(Some(true)),
                Some(ScalarKey::Bool(false)) => continue,
                Some(ScalarKey::Null) => mark = None,
                _ => {
                    let _cell = context.memory.reserve(column.bound(row)?)?;
                    match column.value(row)? {
                        Value::Bool(true) => return Ok(Some(true)),
                        Value::Bool(false) => (),
                        Value::Null | Value::Undefined => mark = None,
                        _ => return Err(invalid("mark-type", "Mark comparison must return Boolean or null")),
                    }
                }
            }
        }
        next = rtdb_query_columnar::poll_nested_batch(cursor.as_mut()).await?;
    }
    Ok(mark)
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
        let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::new(rtdb_testkit::memory_store::MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let database = crate::DatabaseSnapshot::without_partitions(storage, crate::open_source);
        crate::CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)]), false).unwrap()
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
    fn a_kept_compiled_plan_keeps_what_a_fresh_build_decides() {
        let relation = plan();
        let (keeper, query) = (MemoryBudget::new(1 << 24), MemoryBudget::new(1 << 24));
        let compiled = rtdb_query_operators::CompiledQuery::kept_by(Some(Arc::clone(&keeper)));
        let integers = [LogicalType::Scalar(ScalarType::I64)];
        let mode = rtdb_plan::EmissionMode::Execution;
        let kept = nodes(&compiled.emit(&rtdb_plan::PhysicalNode::lower(Arc::clone(&relation)), &integers, &query, mode).unwrap());
        let fresh = nodes(&EmittedRelation::emit(rtdb_plan::PhysicalNode::lower(Arc::clone(&relation)), &integers, &query, mode).unwrap());
        assert_eq!(kept.len(), fresh.len());
        assert!(fresh.iter().any(|node| matches!(operator_template(node).unwrap(),
            OperatorTemplate::Filter { stacked: Some(ref stacked), .. } if stacked.bounds.len() == 1)));
        assert!(fresh.iter().any(|node| matches!(operator_template(node).unwrap(), OperatorTemplate::Project { positions: Some(_), .. })));
        assert!(fresh.iter().any(|node| matches!(operator_template(node).unwrap(), OperatorTemplate::Extend { .. })));
        let before = keeper.used_bytes();
        for (kept, fresh) in kept.iter().zip(&fresh) {
            let template = kept.operators().template(|| operator_template(kept)).unwrap();
            assert_eq!(*template, operator_template(fresh).unwrap());
            let again = kept.operators().template(|| panic!("a kept template is built once")).unwrap();
            assert!(Arc::ptr_eq(&template, &again));
            assert_eq!(batch_shape(kept).unwrap(), batch_shape_at(fresh).unwrap());
            assert_eq!(batch_shape(kept).unwrap(), batch_shape_at(fresh).unwrap());
        }
        assert!(keeper.used_bytes() > before);
        drop(fresh);
        assert_eq!(query.used_bytes(), 0);
        drop((kept, compiled));
        assert_eq!(keeper.used_bytes(), 0);
    }
}
