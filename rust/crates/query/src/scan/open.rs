use std::{collections::{BTreeSet, VecDeque}, sync::Arc};

use async_trait::async_trait;
use futures::StreamExt;
use rtdb_fold_persisted::{read::Partition, snapshot::Snapshot};
use rtdb_unit_store::cache::BufferPool;
use rtdb_plan::{ClaimShape, Expr, ScalarId, Scan, ScanPath};
use rtdb_columnar::ColumnBatch;
use rtdb_query_operators::join_filters::Pushdowns;
use rtdb_query_scan::{BoundMerge, CandidateIids, JoinFilterBuild, JoinFilterObservation, OrderedHeadSource, PartitionRead, PartitionScan, ScanFragment, ScanObservation, ScanPart, ScanParts, basis::bounds_at};
use rtdb_value::{error::Result, id::Iid, order::{Direction, OrderBound}, time::TemporalBounds};

use rtdb_query_scan::side_index::{IndexAnswer, OrderedEntry, OrderedStream, PartitionReadContext};

use crate::{
    point_read::{
        PointOutcome, PointRead,
        access_path::{AccessPathSelection, PrimaryAccess},
        gather::PointGatherer,
    }, execution::Execution, invalid, scan_admission::ScanAdmission};

use super::{PushdownFilters, ScanCursor, bind_partition, persisted_bytes};

const ORDERED_HEAD_WINDOW: usize = 64;

#[derive(Clone)]
struct ScanProjection;

impl ScanProjection {
    fn plain(&self) -> PrimaryAccess {
        PrimaryAccess { candidate_iids: None }
    }

    fn primary_candidates(&self, candidate_iids: Option<CandidateIids>) -> PrimaryAccess {
        PrimaryAccess { candidate_iids }
    }

    fn open(
        &self, read: PartitionRead<Execution>, access: PrimaryAccess,
        observation: Arc<dyn ScanObservation>, join_filter: Option<Arc<dyn JoinFilterObservation>>,
    ) -> PartitionScan<Execution> {
        PartitionScan::new(read, observation).projected(access.candidate_iids, join_filter)
    }
}

fn intersect_confined(
    share: Option<(Iid, Iid)>,
    slice: Option<(Iid, Iid)>,
) -> Option<Option<(Iid, Iid)>> {
    match (share, slice) {
        (None, None) => Some(None),
        (Some(range), None) | (None, Some(range)) => Some(Some(range)),
        (Some((a_lo, a_hi)), Some((b_lo, b_hi))) => {
            let lo = a_lo.max(b_lo);
            let hi = a_hi.min(b_hi);
            (lo <= hi).then_some(Some((lo, hi)))
        }
    }
}

fn partition_read(
    mut scan: Scan, execution: &Execution, snapshot: &Snapshot, storage: &Arc<BufferPool>, bounds: TemporalBounds,
    access: &PrimaryAccess, pushdowns: Option<Arc<Pushdowns>>, canonical_entity_iids: bool,
) -> Result<PartitionRead<Execution>> {
    if access.candidate_iids.is_some() { scan.access.clear_points(); }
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
        for snapshot in database.snapshots() { visibility.clear_table(governed(snapshot))?; }
        let restricted = database.snapshots().any(|snapshot| visibility.restricts_table(governed(snapshot)));
        // A read across shards keeps each partition's scan to the rows its shard owns.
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
        let projection = ScanProjection;
        let fragmenter = accelerate.then(|| execution.context.catalog.fragmenter.clone()).flatten();
        let _gatherer_charge = execution.context.memory.reserve(database_partitions.len().saturating_mul(size_of::<PointGatherer<'_>>()))?;
        let gatherers: Vec<_> = database.snapshots().map(|partition| PointGatherer {
            scan: &scan, execution: &execution, pushdowns: pushdowns.clone(), partition, storage, observation: Arc::clone(&observation),
        }).collect();
        let active_claim = scan.access.claim()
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
            // The rows of the table this partition serves (SHARD-v1 §4): every row but in a read across shards.
            let Some(confined) = partition.share().of_table(snapshot.placement(&scan.table.name.table)) else { continue };
            let Some(confined) = intersect_confined(confined, context.scan_iid_range) else { continue };
            let system_limit = database.partition_system_limit(partition, &scan.table.name.table);
            let bounds = bounds_at(&scan, system_limit, &execution).await?;
            if let (Some((claim, reader)), Some(parameters)) = (active_claim, bound_parameters.as_ref()) {
                // SHARD-v2 ix-cut: a placed table's SQL sections are read from every owner under the pin the read was
                // admitted with, and an owner with no evidence, or whose pin expired, refuses.
                partition.require_pinned(&scan.table.name.table)?;
                // The declaration in force at the cut, from the pinned owner at the cut's time, never the head's.
                let declaration = partition.declaration(&scan.table.name.table, &claim.declaration_name)
                    .filter(|decl| decl.kind == claim.kind && decl.generation == claim.declaration_generation)
                    .ok_or_else(|| rtdb_fold_persisted::index::section_missing(&scan.table.name.table))?;
                let read_context = PartitionReadContext {
                    partition,
                    storage,
                    bounds,
                    parameters,
                    memory: &execution.context.memory,
                    cancellation: &execution.context.cancellation,
                    text_scorer: ordered_text_scorer(claim, &execution)?,
                };
                match reader.read(claim, &declaration, &read_context).await? {
                    IndexAnswer::Ordered(stream) if matches!(claim.shape, ClaimShape::Ordered { .. }) => {
                        if let Some(analysis) = &execution.analysis {
                            analysis.record_scan_path(ScanPath::Claimed)?;
                        }
                        ordered_heads.push(Box::new(OrderedPartitionHead {
                            stream,
                            buffered: None,
                            stream_exhausted: false,
                            current_bound: None,
                            pending_batches: VecDeque::new(),
                            snapshot: snapshot.clone(),
                            storage: Arc::clone(storage),
                            scan: scan.clone(),
                            execution: execution.clone(),
                            bounds,
                            confined,
                            projection: projection.clone(),
                            observation: Arc::clone(&observation),
                            join_filter: join_filter.clone(),
                            pushdowns: pushdowns.clone(),
                            canonical_entity_iids,
                        }));
                        continue;
                    }
                    IndexAnswer::Candidates(candidates) => {
                        if let Some(analysis) = &execution.analysis {
                            analysis.record_scan_path(ScanPath::Claimed)?;
                        }
                        if candidates.is_empty() {
                            continue;
                        }
                        let primary = projection.primary_candidates(Some(candidates));
                        let mut read = partition_read(
                            scan.clone(),
                            &execution,
                            snapshot,
                            storage,
                            bounds,
                            &primary,
                            pushdowns.clone(),
                            canonical_entity_iids,
                        )?;
                        read.confined = confined;
                        let part = projection.open(read, primary, Arc::clone(&observation), join_filter.clone());
                        if matches!(claim.shape, ClaimShape::Ordered { .. }) {
                            exact_scans.push_back(part);
                        } else {
                            parts.push_back(ScanPart::Local(part));
                        }
                        continue;
                    }
                    IndexAnswer::Ordered(_) => {
                        return Err(invalid(crate::errors::KIND_MISMATCH, "A narrow claim returned ordered bounds"));
                    }
                }
            }
            let (path, opened) = if accelerate {
                let selector = AccessPathSelection { gatherer, database };
                open_point_path(&selector, &projection, bounds).await?
            } else {
                let path = AccessPathSelection::primary_path(&scan);
                (path, OpenedPartition::Primary(projection.plain()))
            };
            if let Some(analysis) = &execution.analysis { analysis.record_scan_path(path)?; }
            let primary = match opened {
                OpenedPartition::Empty => continue,
                OpenedPartition::Rows(batch) => {
                    parts.push_back(ScanPart::Resolved(Some(batch)));
                    continue;
                }
                OpenedPartition::Primary(primary) => primary,
            };
            let split_allowed = primary.candidate_iids.is_none() && scan.access.points().is_none() && context.text_bindings.is_none();
            let mut read = partition_read(scan.clone(), &execution, snapshot, storage, bounds, &primary,
                pushdowns.clone(), canonical_entity_iids)?;
            read.confined = confined;
            // A scan narrowed to named IIDs reads a few pages wherever they are; only a whole scan of a single-partition database is split.
            let split = match (&fragmenter, snapshot.tx_basis()) {
                (Some(fragmenter), Some(basis)) if split_allowed && database_partitions.len() == 1 && !snapshot.has_overlays() =>
                    fragmenter.depth(&name, &scan.table.name.table, persisted_bytes(snapshot)).map(|depth| (depth, basis)),
                _ => None,
            };
            match split {
                Some((depth, basis)) => for prefix in depth.prefixes() {
                    let fallback = projection.open(PartitionRead { confined: Some(prefix.range()), ..read.clone() }, projection.plain(), Arc::clone(&observation), join_filter.clone());
                    let origin = execution.context.catalog.fragment_origin.clone();
                    let request = Arc::new(ScanFragment::of(&scan, prefix, basis, origin, bounds, &execution.context.timezone));
                    parts.push_back(ScanPart::fragment(request, fallback));
                },
                None => parts.push_back(ScanPart::Local(projection.open(read, primary, Arc::clone(&observation), join_filter.clone()))),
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
    let [Expr::Column { id, .. }, probe, ..] = args.as_slice() else {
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

struct OrderedPartitionHead {
    stream: OrderedStream,
    buffered: Option<OrderedEntry>,
    stream_exhausted: bool,
    current_bound: Option<OrderBound>,
    pending_batches: VecDeque<ColumnBatch>,
    snapshot: Snapshot,
    storage: Arc<BufferPool>,
    scan: Scan,
    execution: Execution,
    bounds: TemporalBounds,
    confined: Option<(Iid, Iid)>,
    projection: ScanProjection,
    observation: Arc<dyn ScanObservation>,
    join_filter: Option<Arc<dyn JoinFilterObservation>>,
    pushdowns: Option<Arc<Pushdowns>>,
    canonical_entity_iids: bool,
}

#[async_trait]
impl OrderedHeadSource for OrderedPartitionHead {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        if let Some(batch) = self.pending_batches.pop_front() {
            if self.pending_batches.is_empty() {
                self.current_bound = self.buffered.as_ref().map(|entry| entry.bound.clone());
            }
            return Ok(Some(batch));
        }
        while !self.stream_exhausted {
            let mut window = BTreeSet::new();
            let mut window_bound: Option<OrderBound> = None;
            while window.len() < ORDERED_HEAD_WINDOW {
                let next = match self.buffered.take() {
                    Some(entry) => Some(entry),
                    None => self.stream.next().await.transpose()?,
                };
                let Some(entry) = next else {
                    self.stream_exhausted = true;
                    break;
                };
                if window_bound.is_none() {
                    window_bound = Some(entry.bound.clone());
                }
                window.insert(entry.iid);
            }
            if !self.stream_exhausted && self.buffered.is_none() {
                match self.stream.next().await.transpose()? {
                    Some(next) => self.buffered = Some(next),
                    None => self.stream_exhausted = true,
                }
            }
            if window.is_empty() {
                self.current_bound = self.buffered.as_ref().map(|entry| entry.bound.clone());
                continue;
            }
            let candidates = CandidateIids::from_set(window, &self.execution.context.memory)?;
            let primary = self.projection.primary_candidates(Some(candidates));
            let mut read = partition_read(
                self.scan.clone(),
                &self.execution,
                &self.snapshot,
                &self.storage,
                self.bounds,
                &primary,
                self.pushdowns.clone(),
                self.canonical_entity_iids,
            )?;
            read.confined = self.confined;
            let mut part = self.projection.open(
                read,
                primary,
                Arc::clone(&self.observation),
                self.join_filter.clone(),
            );
            while let Some(batch) = part.next_batch().await? {
                self.pending_batches.push_back(batch);
            }
            if let Some(batch) = self.pending_batches.pop_front() {
                self.current_bound = if self.pending_batches.is_empty() {
                    self.buffered.as_ref().map(|entry| entry.bound.clone())
                } else {
                    window_bound
                };
                return Ok(Some(batch));
            }
            self.current_bound = self.buffered.as_ref().map(|entry| entry.bound.clone());
        }
        self.current_bound = None;
        Ok(None)
    }

    fn remaining(&self) -> Option<OrderBound> {
        (!self.is_exhausted()).then(|| self.current_bound.clone()).flatten()
    }

    fn is_exhausted(&self) -> bool {
        self.stream_exhausted && self.pending_batches.is_empty()
    }
}

enum OpenedPartition {
    Empty,
    Rows(ColumnBatch),
    Primary(PrimaryAccess),
}

async fn open_point_path(
    selector: &AccessPathSelection<'_>, projection: &ScanProjection, bounds: TemporalBounds,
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
    Ok((path, OpenedPartition::Primary(projection.plain())))
}
