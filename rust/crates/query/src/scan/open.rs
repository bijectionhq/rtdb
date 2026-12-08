use std::{collections::{BTreeSet, VecDeque}, sync::Arc};

use async_trait::async_trait;
use futures::StreamExt;
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_unit_store::cache::BufferPool;
use rtdb_plan::{ClaimShape, Scan, ScanPath};
use rtdb_columnar::{BatchCursor, ColumnBatch};
use rtdb_query_operators::join_filters::Pushdowns;
use rtdb_query_scan::{BoundMerge, CandidateIids, ConstantEvaluator, JoinFilterBuild, JoinFilterObservation, OrderedHeadSource, PartitionRead, PartitionScan, PreparedSearchQuery, ScanFragment, ScanMatch, ScanObservation, ScanPart, ScanParts, basis::bounds};
use {rtdb_value::{error::Result, id::Iid, order::{Direction, OrderBound}, time::TemporalBounds}, rtdb_budget::memory::MemoryReservation};

use crate::{Decline, DeclinePolicy, IndexAnswer, OrderedEntry, OrderedStream, PartitionReadContext, PartitionRoute, ReadOutcome,
    accelerate::{ExecutionConstants, SearchQueries,
    access_path::{AccessPathSelection, PartitionAccess, PrimaryAccess},
    point_read::{PointOutcome, PointRead}, verifier::ScanVerifier}, context::Execution, invalid};

use super::{PushdownFilters, ScanCursor, admission::{IidAdmission, ScanAdmission}, bind_partition, persisted_bytes};

const ORDERED_HEAD_WINDOW: usize = 64;

#[derive(Clone)]
struct ScanProjection {
    queries: Vec<Option<Arc<PreparedSearchQuery>>>,
    slots: Vec<Option<usize>>,
}

impl ScanProjection {
    async fn prepare(scan: &Scan, constants: &ExecutionConstants<'_>) -> Result<Self> {
        let mut queries = Vec::with_capacity(scan.access.matches().len());
        for evaluated in scan.access.matches() {
            queries.push(constants.search_query(&evaluated.query, evaluated.analyzer).await?);
        }
        let slots = scan.columns.iter().map(|field| scan.access.matches().iter().position(|evaluated| evaluated.id == field.id)).collect();
        Ok(Self { queries, slots })
    }

    fn primary(&self, iids: IidAdmission<'_>) -> PrimaryAccess {
        self.primary_candidates(iids.candidates().cloned())
    }

    fn primary_candidates(&self, candidate_iids: Option<CandidateIids>) -> PrimaryAccess {
        let matches = self.queries.iter().map(|query| ScanMatch {
            query: query.as_deref().map(PreparedSearchQuery::parsed), files: None,
        }).collect();
        PrimaryAccess { candidate_iids, matches }
    }

    fn open(
        &self, read: PartitionRead<Execution>, access: PrimaryAccess,
        observation: Arc<dyn ScanObservation>, join_filter: Option<Arc<dyn JoinFilterObservation>>,
    ) -> PartitionScan<Execution> {
        PartitionScan::new(read, observation).projected(
            access.matches, access.candidate_iids, self.slots.clone(), join_filter)
    }
}

pub(crate) struct PrimaryPartition {
    scan: PartitionScan<Execution>,
    _reservation: Arc<MemoryReservation>,
}

#[async_trait::async_trait]
impl BatchCursor for PrimaryPartition {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> { self.scan.next_batch().await }
}

pub(crate) async fn open_primary_partition(
    admission: ScanAdmission<'_>, execution: &Execution, snapshot: &Snapshot, storage: &Arc<BufferPool>,
    constants: &ExecutionConstants<'_>, pushdowns: Option<Arc<Pushdowns>>,
) -> Result<PrimaryPartition> {
    let ScanAdmission { scan, iids } = admission;
    let canonical = scan.access.points().is_none() && iids.candidates().is_none()
        && pushdowns.as_ref().is_some_and(|filters| filters.needs_entity_iid_proof(&scan.columns))
        && snapshot.has_canonical_entity_iids(&scan.table.name.table);
    let reservation = execution.context.memory.reserve(4096)?;
    let projection = ScanProjection::prepare(&scan, constants).await?;
    let bounds = bounds(&scan, snapshot, execution).await?;
    let primary = projection.primary(iids);
    let read = partition_read(scan, execution, snapshot, storage, bounds, &primary, pushdowns, canonical)?;
    let scan = projection.open(read, primary, execution.scan_observation(), None);
    Ok(PrimaryPartition { scan, _reservation: reservation })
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
        let database = context.catalog.database(&scan.table.name.database)?;
        let database_partitions = database.partitions();
        let storage = &database.storage;
        let candidates = context.catalog.ranked_candidates(&scan.table.name);
        let ScanAdmission { scan, iids } = ScanAdmission::normalize(
            scan, &context.catalog, database_partitions, execution.parameters.as_parameters(), candidates,
        )?;
        // A read across shards keeps each partition's scan to the rows its shard owns, which no index narrowing knows;
        // without acceleration no fragmenter splits it either.
        let accelerate = scan.nullness.is_empty() && !database.is_shared();
        let bytes = scan.table.name.database.len().checked_add(scan.table.name.table.schema.len()).and_then(|bytes| bytes.checked_add(scan.table.name.table.table.len())).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(|| invalid("scan-size", "Scan labels exceed allocation range"))?;
        let reservation = execution.context.memory.reserve(bytes)?;
        let canonical_entity_iids = scan.access.points().is_none() && iids.candidates().is_none()
            && pushdowns.as_ref().is_some_and(|filters| filters.needs_entity_iid_proof(&scan.columns))
            && database_partitions.iter().all(|snapshot| snapshot.has_canonical_entity_iids(&scan.table.name.table));
        let observation = execution.scan_observation();
        let join_filter = pushdowns.as_ref()
            .and_then(|filters| filters.iid_evidence(&scan.columns, canonical_entity_iids,
                scan.access.points().is_some() || iids.candidates().is_some()))
            .and_then(|evidence| observation.record_join_filter_build(JoinFilterBuild {
                distinct_keys: evidence.build_distinct,
                complete: evidence.complete,
                admitted: evidence.admitted,
            }));
        if let (Some(analysis), Some(pushdowns)) = (&execution.analysis, &pushdowns) {
            analysis.set_pushdowns(pushdowns, &scan.columns, canonical_entity_iids, &execution.context.memory)?;
        }
        let name = scan.table.name.database.clone();
        let search_queries = SearchQueries::default();
        let constants = ExecutionConstants { execution: &execution, search_queries: &search_queries };
        let projection = ScanProjection::prepare(&scan, &constants).await?;
        let governed_scoped = execution.context.reader_scope().is_scoped()
            && database_partitions.iter().any(|snapshot| snapshot.label_column(&scan.table.name.table).is_some());
        let fragmenter = if governed_scoped || !accelerate { None } else { execution.context.catalog.fragmenter.clone() };
        let _verifier_charge = execution.context.memory.reserve(database_partitions.len().saturating_mul(size_of::<ScanVerifier<'_>>()))?;
        let verifiers: Vec<_> = database_partitions.iter().map(|partition| ScanVerifier {
            scan: &scan, execution: &execution, constants: &constants, pushdowns: pushdowns.clone(), partition, storage, canonical_entity_iids, observation: Arc::clone(&observation),
        }).collect();
        let active_claim = accelerate
            .then(|| scan.access.claim())
            .flatten()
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
        let decline_policy = DeclinePolicy::default();
        let mut parts = VecDeque::new();
        let mut ordered_heads: Vec<Box<dyn OrderedHeadSource>> = Vec::new();
        let mut exact_scans: VecDeque<PartitionScan<Execution>> = VecDeque::new();
        for (partition, verifier) in verifiers.iter().enumerate() {
            let snapshot = verifier.partition;
            // The rows of the table this partition serves (SHARD-v1 §4): every row but in a read across shards.
            let Some(confined) = database.share(partition).of_table(snapshot.placement(&scan.table.name.table)) else { continue };
            let bounds = bounds(&scan, snapshot, &execution).await?;
            if let (Some((claim, reader)), Some(parameters)) = (active_claim, bound_parameters.as_ref()) {
                let declaration = snapshot
                    .table_catalog()
                    .index_declaration(&scan.table.name.table, &claim.declaration_name)
                    .filter(|decl| decl.kind == claim.kind && decl.generation == claim.declaration_generation);
                let outcome = match declaration {
                    Some(declaration) => {
                        let read_context = PartitionReadContext {
                            database: &scan.table.name.database,
                            snapshot,
                            share: database.share(partition),
                            storage,
                            bounds,
                            parameters,
                            memory: &execution.context.memory,
                            cancellation: &execution.context.cancellation,
                        };
                        reader.read(claim, declaration, &read_context).await
                    }
                    None => Ok(ReadOutcome::Decline(Decline::NotCovered)),
                };
                match decline_policy.decide(&scan.table.name.database, &claim.kind, &scan.table.name.table, outcome)? {
                    PartitionRoute::Indexed(IndexAnswer::Ordered(stream))
                        if matches!(claim.shape, ClaimShape::Ordered { .. }) =>
                    {
                        if let Some(analysis) = &execution.analysis {
                            analysis.record_scan_path(ScanPath::Claimed)?;
                        }
                        ordered_heads.push(Box::new(OrderedPartitionHead {
                            stream,
                            buffered: None,
                            stream_exhausted: false,
                            current_bound: None,
                            pending_batches: VecDeque::new(),
                            admitted_iids: iids.candidates().cloned(),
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
                    PartitionRoute::Indexed(IndexAnswer::Candidates(candidates)) => {
                        if let Some(analysis) = &execution.analysis {
                            analysis.record_scan_path(ScanPath::Claimed)?;
                        }
                        let candidates = intersect_candidates(candidates, iids.candidates(), &execution.context.memory)?;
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
                    PartitionRoute::Exact(_) if matches!(claim.shape, ClaimShape::Ordered { .. }) => {
                        if let Some(analysis) = &execution.analysis {
                            analysis.record_scan_path(AccessPathSelection::primary_path(&scan, iids.candidates()))?;
                        }
                        let primary = projection.primary(iids);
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
                        exact_scans.push_back(projection.open(
                            read,
                            primary,
                            Arc::clone(&observation),
                            join_filter.clone(),
                        ));
                        continue;
                    }
                    PartitionRoute::Exact(_) | PartitionRoute::Indexed(IndexAnswer::Ordered(_)) => {}
                }
            }
            let (path, opened) = if accelerate {
                let selector = AccessPathSelection { verifier, database };
                open_index_path(&selector, &projection, bounds, iids).await?
            } else {
                let path = AccessPathSelection::primary_path(&scan, iids.candidates());
                (path, OpenedPartition::Primary(projection.primary(iids)))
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
            let split_allowed = primary.candidate_iids.is_none() && scan.access.points().is_none()
                && scan.access.matches().is_empty();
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
                    let fallback = projection.open(PartitionRead { confined: Some(prefix.range()), ..read.clone() }, projection.primary(iids), Arc::clone(&observation), join_filter.clone());
                    let origin = execution.context.catalog.fragment_origin.clone();
                    let request = Arc::new(ScanFragment::of(&scan, prefix, basis, origin, bounds, &execution.context.timezone));
                    parts.push_back(ScanPart::fragment(request, fallback));
                },
                None => parts.push_back(ScanPart::Local(projection.open(read, primary, Arc::clone(&observation), join_filter.clone()))),
            }
        }
        let restoring_indexes = if accelerate && !execution.context.host.indexes.is_empty() {
            database_partitions.iter().filter(|partition| partition.trie_catalog().fork_capped())
                .map(|partition| partition.trie_catalog().restoring_indexes().remaining() as u64).sum()
        } else { 0 };
        if restoring_indexes != 0 {
            observation.record_restoring_indexes(restoring_indexes);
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
            return Ok(Self { parts: ScanParts::ordered(merge), _reservation: reservation });
        }
        for exact in exact_scans {
            parts.push_back(ScanPart::Local(exact));
        }
        let parts = ScanParts::new(parts, fragmenter, observation, Arc::clone(&execution.context.memory));
        Ok(Self { parts, _reservation: reservation })
    }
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

fn intersect_candidates(
    indexed: CandidateIids,
    admitted: Option<&CandidateIids>,
    memory: &Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<CandidateIids> {
    match admitted {
        None => Ok(indexed),
        Some(admitted) => indexed.retain(|iid| admitted.contains(iid), memory),
    }
}

struct OrderedPartitionHead {
    stream: OrderedStream,
    buffered: Option<OrderedEntry>,
    stream_exhausted: bool,
    current_bound: Option<OrderBound>,
    pending_batches: VecDeque<ColumnBatch>,
    admitted_iids: Option<CandidateIids>,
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
                if self
                    .admitted_iids
                    .as_ref()
                    .is_none_or(|allowed| allowed.contains(entry.iid))
                {
                    window.insert(entry.iid);
                }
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

async fn open_index_path(
    selector: &AccessPathSelection<'_>, projection: &ScanProjection, bounds: TemporalBounds,
    iids: IidAdmission<'_>,
) -> Result<(ScanPath, OpenedPartition)> {
    let verifier = selector.verifier;
    let scan = verifier.scan;
    if let Some(keys) = selector.points(bounds) {
        let read = PointRead { verifier, database: selector.database };
        match read.read(bounds, keys).await? {
            PointOutcome::Declined => {}
            PointOutcome::Empty => return Ok((ScanPath::Points, OpenedPartition::Empty)),
            PointOutcome::Batch(batch) => return Ok((ScanPath::Points, OpenedPartition::Rows(batch))),
        }
    }
    let (path, candidates) = match selector.narrow(bounds, iids).await? {
        PartitionAccess::Full => (AccessPathSelection::primary_path(scan, None), None),
        PartitionAccess::Points(iids) => (ScanPath::Points, Some(iids)),
    };
    let primary = selector.project(bounds, candidates, &projection.queries).await?;
    Ok((path, OpenedPartition::Primary(primary)))
}
