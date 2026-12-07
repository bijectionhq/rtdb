use std::{collections::VecDeque, sync::Arc};

use arrow_schema::DataType;
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_unit_store::cache::BufferPool;
use rtdb_plan::{Scan, ScanPath};
use rtdb_query_columnar::{BatchCursor, ColumnBatch, gather::{GatherCustody, gather_rows}};
use rtdb_query_operators::join_filters::Pushdowns;
use rtdb_query_scan::{CandidateIids, CandidateScores, ConstantEvaluator, JoinFilterBuild, JoinFilterObservation, PartitionRead, PartitionScan, PreparedSearchQuery, RankProjection, ScanFragment, ScanMatch, ScanObservation, ScanPart, ScanParts, basis::bounds};
use {rtdb_value::{error::{AnomalyKind, Result}, time::TemporalBounds}, rtdb_budget::memory::{MemoryBudget, MemoryReservation}};

use crate::{accelerate::{ExecutionConstants, SearchQueries,
    access_path::{AccessPathSelection, MatchAnswerSource, PartitionAccess, PrimaryAccess, RankedPartition},
    point_read::{PointOutcome, PointRead}, verifier::ScanVerifier}, context::Execution, invalid};

use super::{PushdownFilters, ScanCursor, admission::{IidAdmission, ScanAdmission, ScanKind}, bind_partition, persisted_bytes};

struct ScanProjection {
    queries: Vec<Option<Arc<PreparedSearchQuery>>>,
    ranking: Option<RankProjection>,
    slots: Vec<Option<usize>>,
}

impl ScanProjection {
    async fn prepare(scan: &Scan, constants: &ExecutionConstants<'_>) -> Result<Self> {
        let mut queries = Vec::with_capacity(scan.access.matches().len());
        for evaluated in scan.access.matches() {
            queries.push(constants.search_query(&evaluated.query, evaluated.analyzer).await?);
        }
        let slots = scan.columns.iter().map(|field| scan.access.matches().iter().position(|evaluated| evaluated.id == field.id)).collect();
        let ranking = if let Some(top) = scan.access.ranked()
            && let Some(output) = top.score
            && let Some(source) = scan.columns.iter().find(|field| field.id == top.column)
        {
            let scorer = constants.search_query(&top.query, top.analyzer).await?.map(|query| Arc::clone(query.scorer()));
            Some(RankProjection { output, source: source.name.clone(), scorer, verified: None })
        } else { None };
        Ok(Self { queries, ranking, slots })
    }

    fn primary(&self, iids: IidAdmission<'_>) -> PrimaryAccess {
        let matches = self.queries.iter().map(|query| ScanMatch {
            query: query.as_deref().map(PreparedSearchQuery::parsed), files: None,
        }).collect();
        PrimaryAccess { candidate_iids: iids.candidates().cloned(), ranking: self.ranking.clone(), matches }
    }

    fn open(
        &self, read: PartitionRead<Execution>, access: PrimaryAccess,
        observation: Arc<dyn ScanObservation>, join_filter: Option<Arc<dyn JoinFilterObservation>>,
    ) -> PartitionScan<Execution> {
        PartitionScan::new(read, observation).projected(
            access.matches, access.ranking, access.candidate_iids, self.slots.clone(), join_filter)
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
    let ScanAdmission { scan, kind, iids } = admission;
    let pushdowns = match kind {
        ScanKind::Table => pushdowns,
        ScanKind::RetainedMetadata => None,
    };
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
        let ScanAdmission { scan, kind, iids } = {
            let params = execution.expr_parameters();
            ScanAdmission::normalize(
                scan, &context.catalog, database_partitions, params.as_parameters(), candidates,
            )?
        };
        let pushdowns = match kind {
            ScanKind::Table => pushdowns,
            ScanKind::RetainedMetadata => None,
        };
        // A read across shards keeps each partition's scan to the rows its shard owns, which no index narrowing knows;
        // without acceleration no fragmenter splits it either.
        let accelerate = matches!(kind, ScanKind::Table) && scan.nullness.is_empty() && !database.is_shared();
        let rank_source = accelerate && scan.access.ranked().is_some();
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
        let exact_admission = execution.context.catalog.read_admission(&scan.table.name.database)?.is_some();
        let fragmenter = if exact_admission || !accelerate { None } else { execution.context.catalog.fragmenter.clone() };
        let _verifier_charge = execution.context.memory.reserve(database_partitions.len().saturating_mul(size_of::<ScanVerifier<'_>>()))?;
        let ranked_projection_memory = rank_source.then(|| {
            let memory = &execution.context.memory;
            memory.scope_with_limit((memory.limit_bytes() / 32).min(4 * 1024 * 1024))
        });
        let verifiers: Vec<_> = database_partitions.iter().map(|partition| ScanVerifier {
            scan: &scan, execution: &execution, constants: &constants, pushdowns: pushdowns.clone(), partition, storage, canonical_entity_iids, observation: Arc::clone(&observation),
            ranked_projection_memory: ranked_projection_memory.as_ref(),
        }).collect();
        let mut winners = if rank_source {
            AccessPathSelection::ranked(&verifiers, database).await?
        } else { None };
        let mut parts = VecDeque::new();
        for (partition, verifier) in verifiers.iter().enumerate() {
            let snapshot = verifier.partition;
            // The rows of the table this partition serves (SHARD-v1 §4): every row but in a read across shards.
            let Some(confined) = database.share(partition).of_table(snapshot.placement(&scan.table.name.table)) else { continue };
            let winners = winners.as_mut().map(|winners| winners.take_partition(partition));
            let bounds = bounds(&scan, snapshot, &execution).await?;
            let (path, opened) = if accelerate {
                let selector = AccessPathSelection { verifier, database };
                open_index_path(&selector, &projection, bounds, winners, iids).await?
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
                && scan.access.matches().is_empty() && primary.ranking.is_none();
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
        let restoring_indexes = if accelerate && !execution.context.indexes.is_empty() {
            database_partitions.iter().filter(|partition| partition.trie_catalog().fork_capped())
                .map(|partition| partition.trie_catalog().restoring_indexes().remaining() as u64).sum()
        } else { 0 };
        if restoring_indexes != 0 {
            observation.record_restoring_indexes(restoring_indexes);
        }
        let parts = ScanParts::new(parts, fragmenter, observation, Arc::clone(&execution.context.memory));
        Ok(Self { parts, _reservation: reservation })
    }
}

enum OpenedPartition {
    Empty,
    Rows(ColumnBatch),
    Primary(PrimaryAccess),
}

async fn open_index_path(
    selector: &AccessPathSelection<'_>, projection: &ScanProjection, bounds: TemporalBounds,
    winners: Option<Vec<crate::VerifiedRankRow>>, iids: IidAdmission<'_>,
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
    let match_answers = if winners.is_some() { MatchAnswerSource::RankedStream } else { MatchAnswerSource::Index };
    let mut ranking = projection.ranking.clone();
    let (path, candidates) = match selector.narrow(bounds, winners, iids, ranking.as_ref()).await? {
        PartitionAccess::Full => (AccessPathSelection::primary_path(scan, None), None),
        PartitionAccess::Points(iids) => (ScanPath::Points, Some(iids)),
        PartitionAccess::RankedText(RankedPartition::Empty) => return Ok((ScanPath::RankedText, OpenedPartition::Empty)),
        PartitionAccess::RankedText(RankedPartition::Winners { candidate_iids, mut scores }) => {
            if bounds.valid_time.is_point() && bounds.system_time.is_point() {
                let score = ranking.as_ref().map(|rank| rank.output);
                let memory = &verifier.execution.context.memory;
                match retained_ranked_batch(scan, score, &candidate_iids, &scores, memory) {
                    Ok(Some(batch)) => return Ok((ScanPath::RankedText, OpenedPartition::Rows(batch))),
                    Ok(None) => {}
                    Err(error) if error.is(AnomalyKind::ResourceExhausted) => scores.release_rows(),
                    Err(error) => return Err(error),
                }
            }
            if let Some(ranking) = &mut ranking { ranking.verified = Some(scores); }
            (ScanPath::RankedText, Some(candidate_iids))
        }
    };
    let primary = selector.project(bounds, candidates, ranking, &projection.queries, match_answers).await?;
    Ok((path, OpenedPartition::Primary(primary)))
}

fn retained_ranked_batch(scan: &Scan, score: Option<rtdb_plan::ColumnId>, iids: &CandidateIids,
    scores: &CandidateScores, memory: &Arc<MemoryBudget>) -> Result<Option<ColumnBatch>> {
    if iids.is_empty() { return Ok(None); }
    let position = match score {
        Some(score) => {
            let Some(position) = scan.columns.iter().position(|field| field.id == score) else { return Ok(None); };
            Some(position)
        }
        None => None,
    };
    let Some(rows) = iids.iter().map(|iid| scores.row(iid).zip(scores.score(iid))).collect::<Option<Vec<_>>>() else { return Ok(None); };
    let slots = (0..rows.len()).zip(rows.iter().map(|(row, _)| row.row)).collect::<Vec<_>>();
    let sources: Vec<_> = rows.iter().map(|(row, _)| Arc::clone(&row.batch)).collect();
    let columns: Vec<_> = (0..scan.columns.len() - usize::from(position.is_some())).collect();
    let mut output = gather_rows(&sources, &slots, &columns, GatherCustody::Compact, memory)?;
    let Some(position) = position else { return Ok(Some(output)); };
    let reservation = memory.reserve(256 + rows.len() * 8)?;
    output.append_column(rtdb_query_columnar::Column::Arrow {
        array: Arc::new(arrow_array::Float64Array::from_iter_values(rows.into_iter().map(|(_, score)| score))),
        field: Arc::new(arrow_schema::Field::new("search_score", DataType::Float64, true)),
        logical: Some(rtdb_value::logical::LogicalType::Scalar(rtdb_value::logical::ScalarType::F64).maybe()),
    }, reservation, memory)?;
    output.columns[position..].rotate_right(1);
    Ok(Some(output))
}
