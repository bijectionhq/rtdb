#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod open_step;

use std::{collections::{BTreeSet, VecDeque}, sync::Arc};

use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt};
use rtdb_fold_persisted::{read::Partition, snapshot::Snapshot};
use rtdb_unit_store::cache::BufferPool;
use rtdb_plan::{ClaimShape, Expr, ScalarId, Scan, ScanPath, Schema, UnaryOp};
use rtdb_columnar::{BatchCursor, ColumnBatch};
use rtdb_query_operators::{Predicates, expressions::BatchFilter, join_filters::Pushdowns};
use rtdb_plan::CandidateIids;
use rtdb_query_scan::{BoundMerge, JoinFilterBuild, JoinFilterObservation, OrderedHeadSource, PartitionRead, PartitionScan, ScanFragment, ScanObservation, ScanPart, ScanParts, basis::bounds_at};
use rtdb_value::{error::Result, id::Iid, order::{Direction, OrderBound, OrderKey}, time::TemporalBounds};

use rtdb_plan::index_read::{IndexAnswer, IndexPopulation, OrderedStep, OrderedSteps, PartitionReadContext};
use rtdb_query_scan::side_index::PartitionCapture;

use crate::{
    point_read::{
        PointOutcome, PointRead,
        access_path::AccessPathSelection,
        gather::PointGatherer,
    }, execution::Execution, invalid, scan_admission::ScanAdmission};

use super::{PushdownFilters, ScanCursor, bind_partition, persisted_bytes};

const ORDERED_HEAD_WINDOW: usize = 64;

fn intersect_confined(
    share: Option<(Iid, Iid)>,
    slice: Option<(Iid, Iid)>,
) -> Option<Option<(Iid, Iid)>> {
    let bounds = |(lo, hi): (Iid, Iid)| (u128::from_be_bytes(lo.0), u128::from_be_bytes(hi.0));
    let confined = open_step::confine(share.map(bounds), slice.map(bounds))?;
    Some(confined.map(|(lo, hi)| (Iid(lo.to_be_bytes()), Iid(hi.to_be_bytes()))))
}

fn partition_read(
    scan: Scan, execution: &Execution, snapshot: &Snapshot, storage: &Arc<BufferPool>, bounds: TemporalBounds,
    pushdowns: Option<Arc<Pushdowns>>, canonical_entity_iids: bool,
) -> Result<PartitionRead<Execution>> {
    let mut read = bind_partition(snapshot.clone(), Arc::clone(storage), scan, execution.clone(), bounds)?;
    read.pushdowns = pushdowns.map(PushdownFilters);
    read.canonical_entity_iids = canonical_entity_iids;
    Ok(read)
}

impl ScanCursor {
    pub(crate) async fn open(scan: Scan, execution: Execution, pushdowns: Option<Arc<Pushdowns>>) -> Result<Self> {
        let context = Arc::clone(&execution.context);
        let scan_permit = ScanAdmission::admit_scan(&context)?;
        let database = context.catalog.database(&scan.table.name.database)?;
        let database_partitions = database.partitions();
        let storage = &database.storage;
        let scan = ScanAdmission::normalize(
            scan, &context.catalog, database_partitions.first().map(Partition::snapshot), execution.parameters.as_parameters(),
        )?;
        let visibility = execution.context.visibility();
        let governed = |snapshot: &Snapshot| snapshot.label_column(&scan.table.name.table).is_some();
        // A decision read refuses a table its scope restricts before any row is read, in every partition alike.
        for snapshot in database.snapshots() { visibility.admit_table(governed(snapshot))?; }
        let restricted = database.snapshots().any(|snapshot| visibility.restricts_table(governed(snapshot)));
        // A read across shards keeps each partition's scan to the rows its shard owns.
        let may_expire = !scan.includes_expired && database.snapshots().any(|snapshot| snapshot.may_expire(&scan.table.name.table));
        let accelerate = scan.nullness.is_empty() && !database.is_shared() && !restricted;
        let accelerate = accelerate && context.scan_iid_range.is_none();
        let bytes = scan.table.name.database.len().checked_add(scan.table.name.table.schema.len()).and_then(|bytes| bytes.checked_add(scan.table.name.table.table.len())).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(|| invalid(crate::errors::SCAN_SIZE, "Scan labels exceed allocation range"))?;
        let reservation = execution.context.memory.reserve(bytes)?;
        let canonical_entity_iids = scan.access.points().is_none()
            && pushdowns.as_ref().is_some_and(|filters| filters.needs_entity_iid_proof(&scan.columns))
            && database.snapshots().all(|snapshot| snapshot.has_canonical_entity_iids(&scan.table.name.table));
        let observation = execution.scan_observation();
        let join_filter = pushdowns.as_ref()
            .and_then(|filters| filters.iid_evidence(&scan.columns, canonical_entity_iids,
                scan.access.points().is_some()))
            .and_then(|evidence| observation.record_join_filter_build(JoinFilterBuild {
                distinct_keys: evidence.build_distinct,
                complete: evidence.complete,
                admitted: evidence.admitted,
            }));
        if let (Some(analysis), Some(pushdowns)) = (&execution.analysis, &pushdowns) {
            analysis.set_pushdowns(pushdowns, &scan.columns, canonical_entity_iids, &execution.context.memory)?;
        }
        let name = scan.table.name.database.clone();
        let fragmenter = accelerate.then(|| execution.context.catalog.fragmenter.clone()).flatten();
        let _gatherer_charge = execution.context.memory.reserve(database_partitions.len().saturating_mul(size_of::<PointGatherer<'_>>()))?;
        let gatherers: Vec<_> = database.snapshots().map(|partition| PointGatherer {
            scan: &scan, execution: &execution, pushdowns: pushdowns.clone(), partition, storage, observation: Arc::clone(&observation),
        }).collect();
        let admission_only = context.scan_demand == crate::context::ScanDemand::AdmissionOnly;
        let active_claim = scan.access.claim()
            .filter(|_| !admission_only)
            .filter(|_| scan.nullness.is_empty() && !restricted)
            .and_then(|claim| {
                execution
                    .context
                    .side_indexes()
                    .reader(&claim.kind)
                    .map(|reader| (claim, reader))
            });
        let bound_parameters = active_claim
            .as_ref()
            .map(|_| plan_bound_parameters(&execution.parameters))
            .transpose()?;
        let mut parts = VecDeque::with_capacity(database_partitions.len().max(1));
        let mut ordered_heads: Vec<Box<dyn OrderedHeadSource>> = Vec::new();
        let mut exact_scans: VecDeque<PartitionScan<Execution>> = VecDeque::new();
        for (partition, gatherer) in database_partitions.iter().zip(&gatherers) {
            let snapshot = gatherer.partition;
            if visibility.filters_table(governed(snapshot)) { continue; }
            partition.read().check_opened(&scan.table.name.table)?;
            // The rows of the table this partition serves (SHARD-v1 §4): every row but in a read across shards.
            let Some(confined) = partition.share().of_table(snapshot.placement(&scan.table.name.table)) else { continue };
            let Some(confined) = intersect_confined(confined, context.scan_iid_range) else { continue };
            let system_limit = database.system_limit(snapshot.system_time_cap());
            let bounds = bounds_at(&scan, snapshot, system_limit, &execution).await?;
            rtdb_query_scan::check_dropped_types(snapshot, &scan, bounds)?;
            // Both index capture and point resolution can read data during open.
            if admission_only { continue; }
            if let (Some((claim, reader)), Some(parameters)) = (active_claim, bound_parameters.as_ref()) {
                let declaration = partition.declaration(&scan.table.name.table, &claim.declaration_name)
                    .filter(|decl| decl.kind == claim.kind && decl.generation == claim.declaration_generation)
                    .ok_or_else(|| rtdb_fold_persisted::index::section_missing(&scan.table.name.table))?;
                let generation = partition.definition(&scan.table.name.table).map_or(0, |definition| definition.generation);
                // A nomination whose row has expired witnesses no rank, exactly as one a predicate discards.
                let population = if may_expire || pushdowns.is_some() || !scan.predicates.is_empty() || scan.access.points().is_some() {
                    IndexPopulation::Residual(confined)
                } else {
                    IndexPopulation::Unfiltered(confined)
                };
                let answer = if rtdb_query_scan::index_holds_shown_rows(snapshot, &scan, bounds, generation) {
                    let capture = PartitionCapture { partition, storage, memory: &execution.context.memory };
                    let read_context = PartitionReadContext {
                        population,
                        partition: &capture,
                        bounds,
                        parameters,
                        memory: &execution.context.memory,
                        cancelled: {
                            let token = execution.context.cancellation.clone();
                            Arc::new(move || token.is_cancelled())
                        },
                        text_scorer: ordered_text_scorer(claim, &execution)?,
                    };
                    reader.read(claim, &declaration, &read_context).await?
                } else {
                    IndexAnswer::Primary
                };
                let (stream, sparse) = match answer {
                    IndexAnswer::Primary => {
                        if let Some(analysis) = &execution.analysis {
                            analysis.record_scan_path(AccessPathSelection::primary_path(&scan))?;
                        }
                        let mut read = partition_read(scan.clone(), &execution, snapshot, storage, bounds,
                            pushdowns.clone(), canonical_entity_iids)?;
                        read.confined = confined;
                        exact_scans.push_back(PartitionScan::projected(read, Arc::clone(&observation), None, join_filter.clone()));
                        continue;
                    }
                    IndexAnswer::Ordered(stream) if matches!(claim.shape, ClaimShape::Ordered { .. }) =>
                        (stream.map_ok(OrderedStep::Entry).boxed(), None),
                    IndexAnswer::OrderedWithFrontiers { stream, null_suffix }
                        if matches!(claim.shape, ClaimShape::Ordered { descending: false, nulls_first: false, .. }) =>
                            (stream, null_suffix),
                    IndexAnswer::Candidates(candidates) => {
                        if let Some(analysis) = &execution.analysis {
                            analysis.record_scan_path(ScanPath::Claimed)?;
                        }
                        if candidates.is_empty() {
                            continue;
                        }
                        let mut read = partition_read(
                            scan.clone(),
                            &execution,
                            snapshot,
                            storage,
                            bounds,
                            pushdowns.clone(),
                            canonical_entity_iids,
                        )?;
                        read.confined = confined;
                        let part = PartitionScan::projected(read, Arc::clone(&observation), Some(candidates), join_filter.clone());
                        if matches!(claim.shape, ClaimShape::Ordered { .. }) {
                            exact_scans.push_back(part);
                        } else {
                            parts.push_back(ScanPart::Local(part));
                        }
                        continue;
                    }
                    IndexAnswer::Ordered(_) | IndexAnswer::OrderedWithFrontiers { .. } => {
                        return Err(invalid(crate::errors::KIND_MISMATCH, "Index bounds do not match the scan order"));
                    }
                };
                if let Some(analysis) = &execution.analysis {
                    analysis.record_scan_path(ScanPath::Claimed)?;
                }
                let present = if let Some(column) = sparse {
                    // One IID can have both NULL and present occurrences in a temporal scan.
                    // Split after resolution, leaving the original predicates above both heads.
                    let field = scan.columns.iter().find(|field| field.id == column)
                        .ok_or_else(|| invalid(crate::errors::KIND_MISMATCH, "Missing sparse order column"))?;
                    let schema = Arc::new(Schema::new(scan.columns.clone())?);
                    let mut read = partition_read(scan.clone(), &execution, snapshot, storage, bounds,
                        pushdowns.clone(), canonical_entity_iids)?;
                    read.confined = confined;
                    let primary = PartitionScan::projected(read, Arc::clone(&observation), None, join_filter.clone());
                    let nulls = BatchFilter::new(Box::new(primary), (*schema).clone(),
                        Expr::unary(UnaryOp::IsNull, field.expression()), execution.expressions())?;
                    ordered_heads.push(Box::new(NullSuffix(Some(nulls))));
                    Some(Predicates::new(schema, vec![Expr::unary(UnaryOp::IsNotNull, field.expression())].into())?)
                } else { None };
                ordered_heads.push(Box::new(OrderedPartitionHead {
                    stream,
                    present,
                    buffered: None,
                    stream_exhausted: false,
                    pending: None,
                    snapshot: snapshot.clone(),
                    storage: Arc::clone(storage),
                    scan: scan.clone(),
                    execution: execution.clone(),
                    bounds,
                    confined,
                    observation: Arc::clone(&observation),
                    join_filter: join_filter.clone(),
                    pushdowns: pushdowns.clone(),
                    canonical_entity_iids,
                }));
                continue;
            }
            let (path, opened) = if accelerate {
                let selector = AccessPathSelection { gatherer, database };
                open_point_path(&selector, bounds).await?
            } else {
                let path = AccessPathSelection::primary_path(&scan);
                (path, OpenedPartition::Primary)
            };
            if let Some(analysis) = &execution.analysis { analysis.record_scan_path(path)?; }
            match opened {
                OpenedPartition::Empty => continue,
                OpenedPartition::Rows(batch) => {
                    parts.push_back(ScanPart::Resolved(Some(batch)));
                    continue;
                }
                OpenedPartition::Primary => {},
            };
            let split_allowed = scan.access.points().is_none() && context.text_bindings.is_none();
            let mut read = partition_read(scan.clone(), &execution, snapshot, storage, bounds,
                pushdowns.clone(), canonical_entity_iids)?;
            read.confined = confined;
            // A scan narrowed to named IIDs reads a few pages wherever they are; only a whole scan of a single-partition database is split.
            // A peer knows neither an open transaction's writes nor its time.
            let split = match (&fragmenter, snapshot.tx_basis()) {
                (Some(fragmenter), Some(basis)) if split_allowed && database_partitions.len() == 1
                    && !snapshot.has_overlays() && snapshot.transaction_time().is_none() =>
                    fragmenter.depth(&name, &scan.table.name.table, persisted_bytes(snapshot)).map(|depth| (depth, basis)),
                _ => None,
            };
            match split {
                Some((depth, basis)) => for prefix in depth.prefixes() {
                    let fallback = PartitionScan::projected(
                        PartitionRead { confined: Some(prefix.range()?), ..read.clone() },
                        Arc::clone(&observation), None, join_filter.clone(),
                    );
                    let origin = execution.context.catalog.fragment_origin.clone();
                    let request = Arc::new(ScanFragment::of(&scan, prefix, basis, origin, bounds, &execution.context.timezone));
                    parts.push_back(ScanPart::fragment(request, fallback));
                },
                None => parts.push_back(ScanPart::Local(PartitionScan::projected(read, Arc::clone(&observation), None, join_filter.clone()))),
            }
        }
        if !ordered_heads.is_empty()
            && let Some(ClaimShape::Ordered { descending, nulls_first, .. }) = scan.access.claim().map(|claim| &claim.shape)
        {
            let merge = BoundMerge::new(
                ordered_heads,
                exact_scans,
                Direction::new(*descending, *nulls_first),
                Arc::clone(&execution.context.memory),
            )?;
            return Ok(Self { parts: ScanParts::ordered(merge), _reservation: reservation, _scan_permit: scan_permit });
        }
        for exact in exact_scans {
            parts.push_back(ScanPart::Local(exact));
        }
        let parts = ScanParts::new(parts, fragmenter, observation, Arc::clone(&execution.context.memory));
        Ok(Self { parts, _reservation: reservation, _scan_permit: scan_permit })
    }
}

fn ordered_text_scorer<'a>(
    claim: &rtdb_plan::AccessClaim, execution: &'a Execution,
) -> Result<Option<&'a Arc<rtdb_text::score::Scorer>>> {
    let ClaimShape::Ordered { order_key: Expr::Call { dispatch, args, .. }, .. } = &claim.shape else { return Ok(None); };
    if dispatch.scalar_id() != ScalarId::SearchScore { return Ok(None); }
    text_scorer(args, execution)
}

fn text_scorer<'a>(
    args: &[Expr], execution: &'a Execution,
) -> Result<Option<&'a Arc<rtdb_text::score::Scorer>>> {
    let [Expr::Column { id, .. }, probe, ..] = args else {
        return Err(invalid(rtdb_lang::errors::REQUIRES_INDEX, "An ordered text claim requires a stored column"));
    };
    let probe = match probe {
        Expr::Literal(value) => Some(value),
        Expr::Parameter { index, .. } => execution.parameters.as_parameters().get(*index)?,
        _ => None,
    };
    if matches!(probe, Some(rtdb_value::value::Value::Null | rtdb_value::value::Value::Undefined)) {
        return Ok(None);
    }
    let analyzer = rtdb_plan::call_analyzer(ScalarId::SearchScore, args)?;
    let scorer = match probe {
        Some(rtdb_value::value::Value::Utf8(probe)) => execution.context.text_bindings.as_ref()
            .and_then(|binding| binding.scorer(*id, probe, analyzer)),
        _ => None,
    };
    scorer.map(Some).ok_or_else(|| invalid(rtdb_lang::errors::REQUIRES_INDEX, "An ordered text claim requires an admitted scorer"))
}

fn plan_bound_parameters(
    params: &rtdb_eval::parameters::BoundParameters,
) -> Result<rtdb_plan::BoundParameters> {
    let mut values = Vec::with_capacity(params.width());
    for idx in 0..params.width() {
        let value = params
            .get(idx)?
            .cloned()
            .unwrap_or(rtdb_value::value::Value::Null);
        values.push(value);
    }
    rtdb_plan::BoundParameters::bind(&[], values)
}

/// A sparse order's primary scan is never polled if a finite cutoff wins.
struct NullSuffix(Option<BatchFilter>);

#[async_trait]
impl OrderedHeadSource for NullSuffix {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        let Some(filter) = self.0.as_mut() else { return Ok(None); };
        let batch = filter.next_batch().await?;
        if batch.is_none() { self.0 = None; }
        Ok(batch)
    }

    fn remaining(&self) -> Option<OrderBound> {
        self.0.as_ref().map(|_| OrderBound::new(OrderKey::Null, None, Direction::ASC_NULLS_LAST))
    }

    fn is_exhausted(&self) -> bool { self.0.is_none() }
}

struct OrderedPartitionHead {
    stream: OrderedSteps,
    present: Option<Predicates>,
    buffered: Option<OrderedStep>,
    stream_exhausted: bool,
    pending: Option<(OrderBound, std::vec::IntoIter<ColumnBatch>)>,
    snapshot: Snapshot,
    storage: Arc<BufferPool>,
    scan: Scan,
    execution: Execution,
    bounds: TemporalBounds,
    confined: Option<(Iid, Iid)>,
    observation: Arc<dyn ScanObservation>,
    join_filter: Option<Arc<dyn JoinFilterObservation>>,
    pushdowns: Option<Arc<Pushdowns>>,
    canonical_entity_iids: bool,
}

// Publish the window only after all of its reads succeed.
async fn resolve_window(part: &mut impl BatchCursor) -> Result<std::vec::IntoIter<ColumnBatch>> {
    let mut resolved = Vec::new();
    while let Some(batch) = part.next_batch().await? {
        resolved.push(batch);
    }
    Ok(resolved.into_iter())
}

impl OrderedPartitionHead {
    async fn window_batches(&mut self, window: BTreeSet<Iid>) -> Result<std::vec::IntoIter<ColumnBatch>> {
        let candidates = CandidateIids::from_set(window, &self.execution.context.memory)?;
        let mut read = partition_read(
            self.scan.clone(),
            &self.execution,
            &self.snapshot,
            &self.storage,
            self.bounds,
            self.pushdowns.clone(),
            self.canonical_entity_iids,
        )?;
        read.confined = self.confined;
        let mut part = PartitionScan::projected(
            read, Arc::clone(&self.observation), Some(candidates), self.join_filter.clone(),
        );
        if let Some(present) = &self.present {
            let mut filtered = BatchFilter::admitted(Box::new(part), present, self.execution.expressions());
            return resolve_window(&mut filtered).await;
        }
        resolve_window(&mut part).await
    }

    async fn prefetch_step(&mut self) -> Result<()> {
        if open_step::prefetch(self.stream_exhausted, self.buffered.is_some()) {
            match self.stream.next().await.transpose()? {
                Some(next) => self.buffered = Some(next),
                None => self.stream_exhausted = true,
            }
        }
        Ok(())
    }

    async fn read_window(&mut self) -> Result<Option<(OrderBound, BTreeSet<Iid>)>> {
        let mut window = BTreeSet::new();
        let mut window_bound: Option<OrderBound> = None;
        while open_step::window_has_room(window.len(), ORDERED_HEAD_WINDOW) {
            let next = match self.buffered.take() {
                Some(entry) => Some(entry),
                None => self.stream.next().await.transpose()?,
            };
            match next {
                None => {
                    self.stream_exhausted = true;
                    break;
                }
                Some(OrderedStep::Entry(entry)) => {
                    window_bound.get_or_insert(entry.bound);
                    window.insert(entry.iid);
                }
                Some(OrderedStep::Frontier(bound)) if !window.is_empty() => {
                    self.buffered = Some(OrderedStep::Frontier(bound));
                    break;
                }
                Some(OrderedStep::Frontier(_)) => continue,
            };
        }
        self.prefetch_step().await?;
        Ok(window_bound.map(|bound| (bound, window)))
    }
}

#[async_trait]
impl OrderedHeadSource for OrderedPartitionHead {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        if let Some((_, batches)) = &mut self.pending {
            let batch = batches.next();
            if !open_step::keep_pending(batches.len()) { self.pending = None; }
            return Ok(batch);
        }
        while !self.stream_exhausted {
            let Some((bound, window)) = self.read_window().await? else { break; };
            let mut batches = self.window_batches(window).await?;
            if let Some(first) = batches.next() {
                if open_step::keep_pending(batches.len()) { self.pending = Some((bound, batches)); }
                return Ok(Some(first));
            }
        }
        Ok(None)
    }

    fn remaining(&self) -> Option<OrderBound> {
        match &self.pending {
            Some((bound, _)) => Some(bound.clone()),
            None => self.buffered.as_ref().map(|step| match step {
                OrderedStep::Entry(entry) => entry.bound.clone(),
                OrderedStep::Frontier(bound) => bound.clone(),
            }),
        }
    }

    fn is_exhausted(&self) -> bool {
        open_step::exhausted(self.stream_exhausted, self.pending.is_some())
    }
}

enum OpenedPartition {
    Empty,
    Rows(ColumnBatch),
    Primary,
}

async fn open_point_path(
    selector: &AccessPathSelection<'_>, bounds: TemporalBounds,
) -> Result<(ScanPath, OpenedPartition)> {
    let gatherer = selector.gatherer;
    let scan = gatherer.scan;
    if let Some(keys) = selector.points(bounds) {
        let read = PointRead { gatherer, database: selector.database };
        match read.read(bounds, keys).await? {
            PointOutcome::Declined => {}
            PointOutcome::Empty => return Ok((ScanPath::Points, OpenedPartition::Empty)),
            PointOutcome::Batch(batch) => return Ok((ScanPath::Points, OpenedPartition::Rows(batch))),
        }
    }
    let path = AccessPathSelection::primary_path(scan);
    Ok((path, OpenedPartition::Primary))
}

#[cfg(test)]
mod ordered_window_tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;

    struct Pages(std::vec::IntoIter<Result<ColumnBatch>>);

    #[async_trait]
    impl BatchCursor for Pages {
        async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> { self.0.next().transpose() }
    }

    #[tokio::test]
    async fn a_late_window_failure_discards_every_earlier_batch() {
        let memory = MemoryBudget::new(1 << 16);
        let page = |rows| ColumnBatch::settled(vec![], rows, memory.reserve(256).unwrap());
        let failure = invalid(crate::errors::SCAN_SIZE, "Window allocation failed");
        let mut partial = Pages(vec![page(2), Err(failure)].into_iter());
        assert!(matches!(resolve_window(&mut partial).await, Err(error) if error.code == crate::errors::SCAN_SIZE));
        let mut complete = Pages(vec![page(2), page(1)].into_iter());
        let batches = resolve_window(&mut complete).await.unwrap();
        assert_eq!(batches.map(|batch| batch.len).collect::<Vec<_>>(), [2, 1]);
    }
}
