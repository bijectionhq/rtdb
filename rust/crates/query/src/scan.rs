use rtdb_query_columnar::gather::{GatherCustody, gather_rows};
use rtdb_observe::storage_trace::{self, QueryStage, StorageTrace};
use crate::point_trace::{self, PointSample};

use rtdb_query_scan::{PartitionFilter, PartitionNarrowing, PartitionRead, PartitionScan, PartitionWork,
    IidProbe, PageSource, RankProjection, ScanMatch, projects_archive_history, projects_retained_metadata, live_match};

pub(crate) mod erase_gate;
mod admission;
mod visibility;

use admission::ScanAdmission;

use rtdb_query_scan::basis::{ScanBasis, SystemBasis, bounds};
use rtdb_query_scan::{CandidateIids, ConstantEvaluator, IidScope, OrderedBatches, OrderedCandidates, OrderedScan, PreparedSearchQuery};
use rtdb_query_scan::{PointPages, PointRead, PointRowRead, ScanPage, id_selection, Head, IdentityParameters, PageRange, ScanTaskPlan};
pub(super) use self::visibility::AsOfResolver;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
#[cfg(test)]
use std::io::Cursor;
use std::ops::ControlFlow;
use std::sync::Arc;

use arrow_array::{Array,
    builder::{FixedSizeBinaryBuilder, Float64Builder},
    cast::AsArray};
use arrow_buffer::Buffer;
use bytes::Bytes;
use arrow_schema::{DataType, Field as ArrowField};
use async_trait::async_trait;
use futures::{StreamExt, stream::FuturesOrdered};
#[cfg(test)]
use futures::future::BoxFuture;
use rtdb_columnar::OwnedBatch;
use rtdb_types::{MemoryBudget, MemoryReservation};
use rtdb_columnar::arrow_flow;
use rtdb_format::{data::{PutText}, metadata::MetadataNode};
use rtdb_types::object_keys::{TableSlug, TrieKey};
#[cfg(test)]
use rtdb_format::{ipc::PageDecoder, metadata::MetadataFile, page_directory::PageDirectory};
use rtdb_fold::inventory::{CatalogTrie, TrieState};
use rtdb_fold::snapshot::Snapshot;
use rtdb_fold::live::{IndexBatch, RowSource};
use rtdb_format::metadata::iid_path::{path_range};
use rtdb_fold::persisted::point_cancelled;
use rtdb_query_scan::file_iid_range;
#[cfg(test)]
use rtdb_fold::persisted::{PageReader, arrow_footer_length, read_point_directory};
#[cfg(test)]
use rtdb_query_scan::visit_buffered_pages;
use rtdb_plan::{BinaryOp, Catalog, Expr, Scan, Schema, TemporalFilter, UnaryOp};
#[cfg(test)]
use rtdb_types::store::ObjectKey;
use rtdb_keys::storage::cache::{BufferPool};
use rtdb_fold::temporal::{HistoryResolver, ResolvedRow};
use rtdb_query_scan::{gather, gather_with_funded_columns, resolved_match_column};
use rtdb_format::trie::{PageSummary};
use rtdb_types::{ARCHIVE_TX_FROM, ARCHIVE_TX_TO,
    Anomaly, AnomalyKind, EntityId, EventHeader, EventOp, Iid, Interval, Result, TemporalBounds, TimeUnit, Timestamp, Value};

use {rtdb_query_columnar::{BatchCursor, BoxBatchCursor, Column, ColumnBatch}, rtdb_query_operators::expressions::{BatchFilter, admitted_predicate_selection}};
use rtdb_query_scan::{ScanFragment, ScanPart, ScanParts};
use rtdb_query_operators::{Admission, Predicates};
use crate::{DatabaseSnapshot, IndexAsk, MatchAsk, Narrowing, OrderedAsk, QueryContext, RankedNarrowing, RowNarrowing, accelerate::{ExecutionConstants, IndexSet, SearchQueries}, context::Execution, invalid};
use rtdb_plan::{OwnedPage, PageBuilder};

pub(crate) async fn primary_point_events(
    request: &crate::ScanRequest<'_>, slug: &TableSlug, trie: &CatalogTrie, keys: Option<IidScope<'_>>, max_rows: usize,
    read_ahead: bool, reuse: Option<&PointPages>,
    mut visit: impl FnMut(crate::LocatedHistoryEvent<()>, Option<&[u8]>) -> Result<bool> + Send,
) -> Result<Option<usize>> {
    let source = request.read.source_for(request.storage);
    source.point_events(PointRead {
        slug, trie, keys, max_rows, read_ahead, reuse, memory: request.memory,
        check_cancelled: &|| if request.cancellation.is_cancelled() { Err(point_cancelled()) } else { Ok(()) },
    }, &mut |event, key| visit(crate::LocatedHistoryEvent {
        header: event.header, origin: event.origin, witness: None,
        location: crate::SearchRowLocation::Persisted { trie: trie.key.clone(), page: event.page, row: event.row },
    }, key)).await
}

pub(crate) struct ScanFilter {
    schema: Schema,
    predicate: Expr,
    admission: Admission,
    compiled: rtdb_query_functions::Predicate,
    _reservation: Arc<MemoryReservation>,
}

impl ScanFilter {
    fn new(input: &Schema, predicate: &Expr, legacy_range: bool, memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        let mut range = legacy_range && matches!(predicate, Expr::Binary { .. } | Expr::Between { .. });
        let mut total = true;
        predicate.visit(&mut |expr| {
            let range_operator = matches!(expr, Expr::Between { symmetric: false, .. }
                | Expr::Binary { op: BinaryOp::And | BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq, .. });
            range &= range_operator || match expr {
                Expr::Column { .. } | Expr::Literal(_) => true,
                Expr::Parameter { data_type, .. } => *data_type != rtdb_types::LogicalType::Nothing,
                _ => false,
            };
            total &= range_operator || match expr {
                Expr::Column { data_type, .. } | Expr::Parameter { data_type, .. } => Self::total_scalar(data_type),
                Expr::Literal(Value::Null | Value::Bool(_) | Value::Utf8(_) | Value::I8(_) | Value::I16(_)
                    | Value::I32(_) | Value::I64(_) | Value::F16(_) | Value::F32(_) | Value::F64(_)) => true,
                Expr::Literal(Value::Timestamp { unit: TimeUnit::Microsecond, timezone, .. }) => timezone.as_deref() == Some("UTC"),
                Expr::Binary { op: BinaryOp::Eq | BinaryOp::NotEq | BinaryOp::Or, .. }
                | Expr::Unary { op: UnaryOp::Not | UnaryOp::IsNull | UnaryOp::IsNotNull, .. } => true,
                _ => false,
            };
        });
        if !range && !total { return Ok(None); }
        let referenced = predicate.referenced_columns();
        if referenced.is_empty() || referenced.len() >= input.len() { return Ok(None); }
        let schema = Schema::new(input.fields().iter()
            .filter(|field| referenced.contains(&field.id)).cloned().collect())?;
        if schema.len() != referenced.len() { return Ok(None); }
        if !range && schema.fields().iter().any(|field| !Self::total_scalar(&field.data_type)) { return Ok(None); }
        let Some(compiled) = rtdb_query_functions::Predicate::bind(predicate, &schema) else { return Ok(None); };
        let expression = rtdb_plan::expression_allocation_bound(predicate)?;
        let bytes = rtdb_plan::schema_allocation_bound(&schema)?.checked_add(compiled.retained_bytes()?)
            .and_then(|bytes| bytes.checked_add(expression))
            .and_then(|bytes| bytes.checked_add(size_of::<Self>()))
            .ok_or_else(|| invalid("scan-filter-size", "Scan predicate exceeds addressable memory"))?;
        let reservation = match memory.reserve(bytes) {
            Err(error) if !range && error.is(AnomalyKind::ResourceExhausted) => return Ok(None),
            result => result?,
        };
        Ok(Some(Self { schema, predicate: predicate.clone(), admission: Admission::of(predicate), compiled, _reservation: reservation }))
    }

    fn total_scalar(data_type: &rtdb_types::LogicalType) -> bool {
        use rtdb_types::{LogicalType, ScalarType};
        match data_type {
            LogicalType::Null => true,
            LogicalType::Maybe(inner) => Self::total_scalar(inner),
            LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone }) => timezone.as_deref() == Some("UTC"),
            LogicalType::Scalar(scalar) => matches!(scalar, ScalarType::Bool | ScalarType::Utf8
                | ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64
                | ScalarType::F16 | ScalarType::F32 | ScalarType::F64),
            _ => false,
        }
    }
}

use rtdb_plan::ScanCounts;

/// The IIDs the scan's `_id` predicate selects, under the key of the database the catalog captured for it.
struct ScanParameters<'a>(rtdb_expr::Parameters<'a>);

impl IdentityParameters for ScanParameters<'_> {
    fn known(&self, index: usize) -> Option<&Value> { self.0.known(index) }
    fn arrow_cell(&self, index: usize) -> Option<rtdb_columnar::ArrowCell<'_>> { self.0.arrow_cell(index) }
}

pub(crate) fn catalog_id_selection(scan: &Scan, context: &QueryContext, parameters: rtdb_expr::Parameters<'_>) -> Option<std::collections::BTreeSet<Iid>> {
    let table_iids = context.catalog.database(&scan.table.name.database).ok()?.iids(&scan.table.name.table).ok()?;
    id_selection(scan, &ScanParameters(parameters), &table_iids)
}

pub(crate) fn claim_regions(scan: &Scan, context: &QueryContext, parameters: rtdb_expr::Parameters<'_>) -> Vec<rtdb_types::rtdb_v1::ClaimRegion> {
    use rtdb_types::rtdb_v1::{ClaimRegion, MAX_REGIONS_PER_TABLE};

    let table = &scan.table.name.table;
    let inferred = scan.access.points().is_none().then(|| catalog_id_selection(scan, context, parameters)).flatten();
    if let Some(iids) = scan.access.points().or(inferred.as_ref()) {
        if iids.is_empty() || iids.len() > MAX_REGIONS_PER_TABLE {
            return vec![ClaimRegion::Table(table.clone())];
        }
        return iids.iter().map(|&iid| ClaimRegion::Row { table: table.clone(), iid }).collect();
    }
    vec![ClaimRegion::Table(table.clone())]
}

/// The bytes of persisted tries the snapshot's database holds across its tables.
fn persisted_bytes(snapshot: &Snapshot) -> u64 {
    let catalog = snapshot.trie_catalog();
    catalog.tables().flat_map(|table| catalog.iter_tries(table)).filter(|trie| trie.state == TrieState::Live)
        .map(|trie| u64::try_from(trie.data_file_size).unwrap_or(0)).fold(0, u64::saturating_add)
}

/// `fragmenter` is held until the first pull dispatches the fragments.
pub(crate) struct ScanCursor {
    parts: ScanParts<Execution>,
    database: String,
    source: String,
    /// The files the scanned partitions read under a fork's cap, whose accelerators stand aside until they are rewritten.
    restoring_indexes: u64,
    join_iid_evidence: Option<rtdb_query_operators::join_filters::JoinIidEvidence>,
    _reservation: Arc<MemoryReservation>,
}
enum ScanOpening {
    Routed,
    Local,
}

impl ScanCursor {
    pub async fn open(scan: Scan, execution: Execution, pushdowns: Option<Arc<rtdb_query_operators::join_filters::Pushdowns>>) -> Result<Self> {
        let context = Arc::clone(&execution.context);
        let database = context.catalog.database(&scan.table.name.database)?;
        let restricted_iids = context.catalog.ranked_candidates(&scan.table.name);
        Self::over_with_queries(scan, execution, pushdowns, database.partitions(), &database.storage,
            ScanOpening::Routed, &SearchQueries::default(), restricted_iids).await
    }

    async fn over_with_queries(scan: Scan, execution: Execution, pushdowns: Option<Arc<rtdb_query_operators::join_filters::Pushdowns>>, database_partitions: &[Snapshot], storage: &Arc<BufferPool>, opening: ScanOpening, search_queries: &SearchQueries, restricted_iids: Option<&CandidateIids>) -> Result<Self> {
        let ScanAdmission { scan, archive_history, virtual_metadata, fixed_iids } = ScanAdmission::normalize(
            scan, &execution.context.catalog, database_partitions, execution.parameters.evaluator(), restricted_iids.is_some(),
        )?;
        let pushdowns = if virtual_metadata || archive_history { None } else { pushdowns };
        let accelerate = matches!(opening, ScanOpening::Routed) && !virtual_metadata && !archive_history && scan.nullness.is_empty();
        let rank_source = accelerate && scan.access.ranked().is_some();
        let bytes = scan.table.name.database.len().checked_add(scan.table.name.table.schema.len()).and_then(|bytes| bytes.checked_add(scan.table.name.table.table.len())).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(|| invalid("scan-size", "Scan labels exceed allocation range"))?;
        let reservation = execution.context.memory.reserve(bytes)?;
        let canonical_entity_iids = scan.access.points().is_none() && restricted_iids.is_none()
            && pushdowns.as_ref().is_some_and(|filters| filters.needs_entity_iid_proof(&scan.columns))
            && database_partitions.iter().all(|snapshot| snapshot.has_canonical_entity_iids(&scan.table.name.table));
        let observe = crate::trace::operator_evidence_enabled(&execution.context);
        let join_iid_evidence = if observe {
            pushdowns.as_ref().and_then(|filters| filters.iid_evidence(&scan.columns, canonical_entity_iids,
                scan.access.points().is_some() || restricted_iids.is_some()))
        } else { None };
        let observe_join_iids = join_iid_evidence.as_ref().is_some_and(|evidence| evidence.admitted != 0);
        if let (Some(analysis), Some(pushdowns)) = (&execution.analysis, &pushdowns) {
            analysis.set_pushdowns(pushdowns, &scan.columns, canonical_entity_iids, &execution.context.memory)?;
        }
        let name = scan.table.name.database.clone();
        let read_context = Arc::clone(&execution.context);
        let database = read_context.catalog.database(&name)?;
        let source = format!("{}.{}", scan.table.name.table.schema, scan.table.name.table.table);
        let constants = ExecutionConstants { execution: &execution, search_queries };
        let mut queries = Vec::with_capacity(scan.access.matches().len());
        for evaluated in scan.access.matches() {
            queries.push(constants.search_query(&evaluated.query, evaluated.analyzer).await?);
        }
        let slots: Vec<Option<usize>> = scan.columns.iter().map(|field| scan.access.matches().iter().position(|evaluated| evaluated.id == field.id)).collect();
        let ranking = if let Some(top) = scan.access.ranked()
            && let Some(output) = top.score
            && let Some(source) = scan.columns.iter().find(|field| field.id == top.column)
        {
            let scorer = constants.search_query(&top.query, top.analyzer).await?.map(|query| Arc::clone(query.scorer()));
            Some(RankProjection { output, source: source.name.clone(), scorer, verified: None, live: None })
        } else { None };
        let exact_admission = execution.context.catalog.read_admission(&scan.table.name.database)?.is_some();
        let fragmenter = if exact_admission || virtual_metadata || archive_history || !scan.nullness.is_empty() { None } else { execution.context.catalog.fragmenter.clone() };
        use futures::TryStreamExt;
        let _verifier_charge = execution.context.memory.reserve(database_partitions.len().saturating_mul(size_of::<ScanVerifier<'_>>()))?;
        let ranked_projection_memory = rank_source.then(|| {
            let memory = &execution.context.memory;
            memory.scope_with_limit((memory.limit_bytes() / 32).min(4 * 1024 * 1024))
        });
        let verifiers: Vec<_> = database_partitions.iter().map(|partition| ScanVerifier {
            scan: &scan, execution: &execution, constants: &constants, pushdowns: pushdowns.clone(), partition, storage, canonical_entity_iids, counts: Default::default(),
            ranked_projection_memory: ranked_projection_memory.as_ref(),
        }).collect();
        let query_winners = Box::pin(async {
            let Some(top) = scan.access.ranked() else { return Ok(None); };
            if !rank_source || execution.context.indexes.is_empty() { return Ok(None); }
            let Some(snapshot) = database_partitions.first() else { return Ok(None); };
            let context = &execution.context;
            let request = crate::ScanRequest { database: &name, scan: &scan, candidate_iids: None, snapshot, storage,
                bounds: bounds(&scan, snapshot, &execution).await?, memory: &context.memory, current_time: context.current_time,
                cancellation: &context.cancellation, constants: &constants, read: database, verifier: &verifiers[0] };
            let Some(limit) = request.ranked_prefix_len(top).await.and_then(std::num::NonZeroUsize::new) else { return Ok(None); };
            let ranking = rtdb_query_scan::QueryRanking::new(limit, database_partitions.len(), &context.memory)?;
            let mut workers = FuturesOrdered::new();
            for (partition, verifier) in verifiers.iter().enumerate() {
                workers.push_back(Box::pin(rtdb_query_scan::run_rank_partition(&ranking, partition, async move {
                    let snapshot = verifier.partition;
                    let bounds = bounds(request.scan, snapshot, verifier.execution).await?;
                    if !bounds.valid_time.is_point() || !bounds.system_time.is_point() { return Ok(None); }
                    let request = crate::ScanRequest { snapshot, bounds, verifier, ..request };
                    match context.indexes_for(request.database, request.snapshot)?.narrow(request, &IndexAsk::RankedText).await? {
                        Some(Narrowing::Ranked(RankedNarrowing::Source(source))) => Ok(Some(source)),
                        _ => Ok(None),
                    }
                }, &context.cancellation)));
            }
            while let Some(source) = workers.try_next().await? {
                if source.is_none() { return Ok(None); }
            }
            drop(workers);
            Ok::<_, Anomaly>(ranking.winners())
        }).await;
        // The search accelerators are RTDB's indexes over the scan XTDB runs; one the budget cannot afford leaves the query to that scan.
        let mut winners = match query_winners {
            Err(error) if error.is(rtdb_types::AnomalyKind::ResourceExhausted) => None,
            result => result?,
        };
        let mut parts = VecDeque::new();
        let mut verified_counts = ScanCounts::default();
        for (partition, verifier) in verifiers.iter().enumerate() {
            let snapshot = verifier.partition;
            let winners = winners.as_mut().map(|winners| winners.take_partition(partition));
            let ranked_here = winners.is_some();
            let (scan, execution, pushdowns, ranking, name, queries, slots, fragmenter, constants) =
                (&scan, &execution, &pushdowns, &ranking, &name, &queries, &slots, &fragmenter, &constants);
            let (partition, counts) = async move {
                let mut parts = VecDeque::new();
                let bounds = bounds(scan, snapshot, execution).await?;
                let indexes = execution.context.indexes_for(name, snapshot)?;
                let mut ranking = ranking.clone();
                let mut candidate_iids = restricted_iids.filter(|_| scan.access.points().is_none()).cloned();
                let mut verified = None;
                if let Some(winners) = winners {
                    let request = crate::ScanRequest { database: name, scan, candidate_iids: None, snapshot, storage, bounds, memory: &execution.context.memory,
                        current_time: execution.context.current_time, cancellation: &execution.context.cancellation,
                        constants, verifier, read: database };
                    match request.ranked_selection(winners).await {
                        Ok(Some((iids, scores))) => {
                            candidate_iids = Some(iids);
                            if let Some(ranking) = &mut ranking { ranking.verified = Some(scores); }
                            else { verified = Some(scores); }
                        }
                        Ok(None) => {}
                        // An unaffordable ranked selection leaves the query to the plain scan, as above.
                        Err(error) if error.is(rtdb_types::AnomalyKind::ResourceExhausted) => {}
                        Err(error) => return Err(error),
                    }
                }
                if accelerate && scan.access.is_plain() && pushdowns.is_none()
                    && bounds.valid_time.is_point() && bounds.system_time.is_point()
                    && let Some(iids) = scan.access.points().filter(|iids| (1..=128).contains(&iids.len())) {
                    if let Some(batch) = verifier.point_batch(scan, bounds, database, iids).await? {
                        if let Some(batch) = batch { parts.push_back(ScanPart::Resolved(Some(batch))); }
                        return Ok((parts, *verifier.counts.lock()));
                    }
                }
                let asks = [
                    Some(IndexAsk::Match(MatchAsk::Candidates)),
                    Some(IndexAsk::Ordered(OrderedAsk::Candidates)),
                    scan.predicates.iter().find_map(|predicate| nearest_ask(scan, predicate)),
                    scan.predicates.iter().find_map(|predicate| spatial_ask(scan, predicate)),
                ];
                for index in indexes.indexes.iter().filter(|_| accelerate && !fixed_iids && !ranked_here) {
                    let Some(ask) = asks.iter().flatten().find(|ask| indexes.supports(index.as_ref(), ask)) else { continue; };
                    let request = crate::ScanRequest { database: name, scan,
                        candidate_iids: candidate_iids.as_ref(), snapshot, storage, bounds, memory: &execution.context.memory,
                        current_time: execution.context.current_time, cancellation: &execution.context.cancellation, constants,
                        verifier, read: database };
                    let selection = {
                        let mut selection = index.narrow(request, ask);
                        std::future::poll_fn(|context| {
                            stacker::maybe_grow(512 * 1024, 2 * 1024 * 1024, || selection.as_mut().poll(context))
                        }).await?
                    };
                    if let Some((mut candidates, scores)) = match selection {
                        Some(Narrowing::Candidates(iids)) => Some((iids, None)),
                        Some(Narrowing::Ranked(RankedNarrowing::Winners { iids, scores })) => Some((iids, Some(scores))),
                        _ => None,
                    } {
                        if pushdowns.is_some() || scan.access.points().is_some() || candidate_iids.is_some() {
                            candidates = match candidates.retain(|iid| {
                                pushdowns.as_ref().is_none_or(|filters| filters.iid_matches(&scan.columns, iid, canonical_entity_iids))
                                    && candidate_iids.as_ref().map_or_else(
                                        || scan.access.points().is_none_or(|existing| existing.contains(&iid)),
                                        |existing: &CandidateIids| existing.contains(iid))
                            }, &execution.context.memory) {
                                // An unaffordable candidate set leaves the query to the plain scan, as above.
                                Err(error) if error.is(rtdb_types::AnomalyKind::ResourceExhausted) => continue,
                                result => result?,
                            };
                        }
                        if let Some(ranking) = &mut ranking
                            && scores.is_some()
                        {
                            ranking.verified = scores;
                        }
                        candidate_iids = Some(candidates);
                    }
                }
                let verified_counts = *verifier.counts.lock();
                if ranked_here && candidate_iids.as_ref().is_some_and(CandidateIids::is_empty) {
                    return Ok((parts, verified_counts));
                }
                if bounds.valid_time.is_point() && bounds.system_time.is_point()
                    && let Some(iids) = candidate_iids.as_ref()
                    && let Some(scores) = ranking.as_ref().and_then(|rank| rank.verified.as_ref()).or(verified.as_ref()) {
                    let score = ranking.as_ref().map(|rank| rank.output);
                    match retained_ranked_batch(scan, score, iids, scores, &execution.context.memory) {
                        Ok(Some(batch)) => {
                            parts.push_back(ScanPart::Resolved(Some(batch)));
                            return Ok::<_, Anomaly>((parts, verified_counts));
                        }
                        Ok(None) => {}
                        // Unaffordable ranked rows leave the query to the plain scan, as above.
                        Err(error) if error.is(rtdb_types::AnomalyKind::ResourceExhausted) => {
                            if let Some(rank) = &mut ranking && let Some(scores) = &mut rank.verified { scores.release_rows(); }
                            drop(verified.take());
                        }
                        Err(error) => return Err(error),
                    }
                }
                let mut matches = Vec::with_capacity(scan.access.matches().len());
                let request = crate::ScanRequest { database: name, scan, candidate_iids: candidate_iids.as_ref(), snapshot, storage, bounds,
                    memory: &execution.context.memory, current_time: execution.context.current_time,
                    cancellation: &execution.context.cancellation, constants, verifier, read: database };
                let ranked_analyzer = ranking.as_ref().and_then(|ranking| ranking.scorer.as_ref()).map(|scorer| scorer.query().analyzer());
                if accelerate && let Some(ranking) = &mut ranking && let Some(analyzer) = ranked_analyzer {
                    ranking.live = live_terms(indexes, request, &ranking.source, analyzer).await?;
                }
                for (evaluated, query) in scan.access.matches().iter().zip(queries) {
                    let mut answers = None;
                    let mut live = None;
                    if accelerate && let Some(query) = query {
                        live = ranking.as_ref().filter(|ranking| ranking.source == evaluated.column && ranked_analyzer == Some(evaluated.analyzer))
                            .and_then(|ranking| ranking.live.clone());
                        if live.is_none() { live = live_terms(indexes, request, &evaluated.column, evaluated.analyzer).await?; }
                        if !ranked_here {
                            let ask = IndexAsk::Match(MatchAsk::Answers { column: &evaluated.column, query });
                            if let Some(Narrowing::Rows(RowNarrowing::Match(found))) = indexes.narrow(request, &ask).await? {
                                answers = Some(found);
                            }
                        }
                    }
                    matches.push(ScanMatch { query: query.as_deref().map(PreparedSearchQuery::parsed), files: answers, live });
                }
                let mut local_scan = scan.clone();
                if candidate_iids.is_some() { local_scan.access.clear_points(); }
                let read = PartitionRead { snapshot: snapshot.clone(), storage: Arc::clone(storage), scan: local_scan, execution: execution.clone(), bounds,
                    pushdowns: pushdowns.clone().map(PushdownFilters), canonical_entity_iids, confined: None };
                let partition = |confined, matches| PartitionScan::new(PartitionRead { confined, ..read.clone() }).projected(
                    matches, ranking.clone(), candidate_iids.clone(), slots.clone(), observe, observe_join_iids);
                // A scan narrowed to named IIDs reads a few pages wherever they are; only a whole scan of a single-partition database is split.
                let split = match (fragmenter, snapshot.tx_basis()) {
                    (Some(fragmenter), Some(basis)) if candidate_iids.is_none() && scan.access.points().is_none() && scan.access.matches().is_empty() && ranking.is_none() && database_partitions.len() == 1 && !snapshot.has_overlays() =>
                        fragmenter.depth(name, &scan.table.name.table, persisted_bytes(snapshot)).map(|depth| (depth, basis)),
                    _ => None,
                };
                match split {
                    Some((depth, basis)) => for prefix in depth.prefixes() {
                        let fallback = partition(Some(prefix.range()), Vec::new());
                        let origin = execution.context.catalog.fragment_origin.clone();
                        let request = Arc::new(ScanFragment::of(scan, prefix, basis, origin, bounds, &execution.context.timezone));
                        parts.push_back(ScanPart::fragment(request, fallback));
                    },
                    None => parts.push_back(ScanPart::Local(partition(None, matches))),
                }
                Ok::<_, Anomaly>((parts, verified_counts))
            }.await?;
            parts.extend(partition);
            verified_counts.add(counts);
        }
        let restoring_indexes = if accelerate && !execution.context.indexes.is_empty() {
            database_partitions.iter().filter(|partition| partition.trie_catalog().fork_capped())
                .map(|partition| partition.trie_catalog().restoring_indexes().remaining() as u64).sum()
        } else { 0 };
        let parts = ScanParts::new(parts, fragmenter, verified_counts, Arc::clone(&execution.context.memory));
        Ok(Self { parts, database: name, source, restoring_indexes, join_iid_evidence, _reservation: reservation })
    }
}

/// `scan` of one partition's `snapshot` alone, its temporal filters evaluated here.
pub(crate) async fn open_partition(snapshot: Snapshot, storage: Arc<BufferPool>, scan: Scan, execution: Execution) -> Result<PartitionScan<Execution>> {
    let bounds = bounds(&scan, &snapshot, &execution).await?;
    Ok(PartitionScan::new(PartitionRead { snapshot, storage, scan, execution, bounds, pushdowns: None, canonical_entity_iids: false, confined: None }))
}

/// The scan another node asked this one for: its fragment's rows within the bounds that node evaluated.
pub(crate) fn open_fragment(snapshot: Snapshot, storage: Arc<BufferPool>, fragment: &ScanFragment, execution: Execution) -> Result<BoxBatchCursor> {
    let mut scan = PartitionScan::new(PartitionRead { snapshot, storage, scan: fragment.scan.clone(), execution: execution.clone(), bounds: fragment.bounds,
        pushdowns: None, canonical_entity_iids: false, confined: Some(fragment.prefix.range()) });
    let schema = Arc::new(Schema::new(fragment.scan.columns.clone())?);
    let Some(predicates) = Predicates::conjunction(Arc::clone(&schema), &fragment.scan.predicates) else {
        return Ok(Box::new(scan));
    };
    if scan.can_filter_before_gather()
        && let [predicate] = predicates.stages.as_ref()
        && let Some(filter) = ScanFilter::new(&schema, predicate, false, &execution.context.memory)?
    {
        scan.set_filter(Arc::new(filter));
        return Ok(Box::new(scan));
    }
    Ok(Box::new(BatchFilter::admitted(Box::new(scan), &predicates, execution.expressions())))
}

impl ScanCursor {
    pub(crate) fn filtered(mut self, predicates: &Predicates, execution: Execution) -> Result<BoxBatchCursor> {
        if let ([predicate], [compiled]) = (predicates.stages.as_ref(), predicates.compiled.as_ref())
            && self.parts.try_filter(|memory| ScanFilter::new(&predicates.schema, predicate, compiled.is_some(), memory))?
        {
            return Ok(Box::new(self));
        }
        Ok(Box::new(BatchFilter::admitted(Box::new(self), predicates, execution.expressions())))
    }

    pub(crate) async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        self.parts.next_batch().await
    }
}

#[cfg(test)]
impl ScanCursor {
    async fn next_page(&mut self) -> Result<Option<OwnedPage>> {
        self.next_batch().await?.map(|batch| batch.rows(self.parts.memory())).transpose()
    }

    fn front_partition(&self) -> Option<&PartitionScan<Execution>> {
        self.parts.front().and_then(ScanPart::partition)
    }

    fn front_partition_mut(&mut self) -> Option<&mut PartitionScan<Execution>> {
        self.parts.front_mut().and_then(ScanPart::partition_mut)
    }
}

fn nearest_ask<'a>(scan: &'a Scan, predicate: &'a Expr) -> Option<IndexAsk<'a>> {
    match predicate {
        Expr::Binary { op: BinaryOp::And, left, right } =>
            nearest_ask(scan, left).or_else(|| nearest_ask(scan, right)),
        Expr::Call { name, args, .. } if name.eq_ignore_ascii_case("approximate_nearest") => {
            let [Expr::Column { id, .. }, probe, limit] = args.as_slice() else { return None; };
            let column = &scan.columns.iter().find(|field| field.id == *id)?.name;
            Some(IndexAsk::Nearest { column, probe, limit })
        }
        _ => None,
    }
}

fn spatial_ask<'a>(scan: &'a Scan, predicate: &'a Expr) -> Option<IndexAsk<'a>> {
    use rtdb_types::SpatialGeometryEncoding;

    match predicate {
        Expr::Binary { op: BinaryOp::And, left, right } =>
            spatial_ask(scan, left).or_else(|| spatial_ask(scan, right)),
        Expr::Call { name, args, .. } if name.eq_ignore_ascii_case("spatial_match") => {
            let [Expr::Column { id, .. }, region, Expr::Literal(Value::Utf8(encoding)), Expr::Literal(Value::Utf8(operation))] =
                args.as_slice() else { return None; };
            if !matches!(operation.as_str(), "intersects" | "equals" | "covers" | "covered_by" | "contains" | "within" | "touches" | "crosses" | "overlaps") {
                return None;
            }
            let encoding = SpatialGeometryEncoding::parse(encoding).ok()?;
            let predicate = rtdb_expr::spatial::Predicate::parse(operation, None, false).ok()?;
            let column = &scan.columns.iter().find(|field| field.id == *id)?.name;
            Some(IndexAsk::Spatial { column, encoding, predicate, region })
        }
        _ => None,
    }
}

async fn live_terms(indexes: IndexSet<'_>, request: crate::ScanRequest<'_>, column: &str,
    analyzer: rtdb_text::Analyzer) -> Result<Option<Arc<dyn rtdb_query_scan::LiveSearchTerms>>> {
    let ask = IndexAsk::Match(MatchAsk::LiveTerms { column, analyzer });
    Ok(match indexes.narrow(request, &ask).await? {
        Some(Narrowing::Rows(RowNarrowing::LiveTerms(terms))) => Some(terms),
        _ => None,
    })
}

fn retained_ranked_batch(scan: &Scan, score: Option<rtdb_plan::ColumnId>, iids: &CandidateIids,
    scores: &rtdb_query_scan::CandidateScores, memory: &Arc<MemoryBudget>) -> Result<Option<rtdb_query_columnar::ColumnBatch>> {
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
        logical: Some(rtdb_types::LogicalType::Scalar(rtdb_types::ScalarType::F64).maybe()),
    }, reservation, memory)?;
    output.columns[position..].rotate_right(1);
    Ok(Some(output))
}

async fn ordered(scan: &Scan, execution: &Execution, window: std::ops::Range<usize>, projection: &[usize]) -> Result<Option<OrderedScan>> {
    if scan.access.ordered().is_none() || projects_retained_metadata(scan) {
        return Ok(None);
    }
    let context = &execution.context;
    let database = context.catalog.database(&scan.table.name.database)?;
    let [snapshot] = database.partitions() else { return Ok(None); };
    let storage = &database.storage;
    let search_queries = SearchQueries::default();
    let constants = &ExecutionConstants { execution, search_queries: &search_queries };
    let bounds = bounds(scan, snapshot, execution).await?;
    let verifier = ScanVerifier { scan, execution, constants, pushdowns: None, partition: snapshot, storage, canonical_entity_iids: false,
        counts: Default::default(), ranked_projection_memory: None };
    let request = crate::ScanRequest {
        database: &scan.table.name.database, scan, snapshot, storage, bounds, memory: &context.memory,
        current_time: context.current_time, cancellation: &context.cancellation,
        candidate_iids: None, constants,
        verifier: &verifier, read: database,
    };
    let ask = IndexAsk::Ordered(OrderedAsk::Window { rows: window, projection });
    Ok(match context.indexes_for(request.database, request.snapshot)?.narrow(request, &ask).await? {
        Some(Narrowing::Ordered(output)) => Some(output),
        _ => None,
    })
}

pub(crate) async fn ordered_input(scan: &Scan, execution: &Execution, limit: usize, offset: usize, positions: &[usize]) -> Result<Option<rtdb_query_columnar::BoxBatchCursor>> {
    if !execution.context.catalog.permits_table(&scan.table.name) {
        return Err(Anomaly::incorrect("rtdb.owned/scan-scope", "The relation is outside the admitted scan scope"));
    }
    if projects_archive_history(scan) || execution.context.label_filter(&scan.table.name).is_some()
        || execution.context.cell_opener(&scan.table.name).is_some() { return Ok(None); }
    let Some(output) = ordered(scan, execution, offset..limit, positions).await? else { return Ok(None); };
    Ok(Some(match output {
        OrderedScan::Covered(batches) => {
            Box::new(CoveredBatches { batches, context: Arc::clone(&execution.context) })
        }
        OrderedScan::Payload { candidates, verify } => {
            let mut payload = scan.clone();
            let predicate = verify.then(|| {
                scan.predicates.iter().chain(scan.access.ordered().iter().flat_map(|top| &top.residuals))
                    .cloned().reduce(|left, right| Expr::binary(rtdb_plan::BinaryOp::And, left, right))
            }).flatten();
            let mut needed = predicate.as_ref().map_or_else(BTreeSet::new, Expr::referenced_columns);
            let output = positions.iter().map(|&position| scan.columns.get(position)
                .map(|field| field.id).ok_or_else(|| invalid("ordered-column", "Ordered projection is outside the scan schema")))
                .collect::<Result<Vec<_>>>()?;
            needed.extend(output.iter().copied());
            payload.columns.retain(|field| needed.contains(&field.id));
            let iid_at = include_iid(&mut payload)?;
            let schema = Schema::new(payload.columns.clone())?;
            let projection = output.into_iter().map(|id| schema.position(id)
                .ok_or_else(|| invalid("ordered-column", "Ordered output column is missing")))
                .collect::<Result<Vec<_>>>()?;
            let memory = execution.context.memory.reserve(4096 + payload.columns.len().saturating_mul(512))?;
            payload.access.unranked();
            payload.predicates.clear();
            Box::new(OrderedPayload {
                scan: payload, schema, execution: execution.clone(), candidates: Some(candidates), predicate, verify,
                projection, iid_at, skip: offset, remaining: limit.saturating_sub(offset), _memory: memory,
                source: None, found: Default::default(), join_memory: None,
            })
        }
    }))
}

struct CoveredBatches {
    batches: Box<dyn OrderedBatches>,
    context: Arc<crate::QueryContext>,
}

#[async_trait]
impl rtdb_query_columnar::BatchCursor for CoveredBatches {
    async fn next_batch(&mut self) -> Result<Option<rtdb_query_columnar::ColumnBatch>> {
        self.context.check_cancelled()?;
        self.batches.next_batch().await?.map(rtdb_query_columnar::ColumnBatch::from_owned).transpose()
    }

    fn trace_attributes(&self, span: &mut dyn rtdb_observe::TraceSpan) {
        span.attribute("scan_ordered_seek", rtdb_observe::TraceValue::Boolean(true));
        span.attribute("scan_ordered_covered", rtdb_observe::TraceValue::Boolean(true));
        self.batches.trace_attributes(span);
    }
}

fn include_iid(scan: &mut Scan) -> Result<usize> {
    if let Some(position) = scan.columns.iter().position(|field| field.name == "_iid") {
        return Ok(position);
    }
    let position = scan.columns.len();
    let id = scan.columns.iter().map(|field| field.id.0).max().unwrap_or(0)
        .checked_add(1).ok_or_else(|| invalid("scan-column", "Column identifier space is exhausted"))?;
    scan.columns.push(rtdb_plan::Field { id: rtdb_plan::ColumnId(id), name: "_iid".into(), qualifier: None,
        qualified_only: false, unnamed: true, data_type: rtdb_types::LogicalType::Scalar(rtdb_types::ScalarType::FixedSizeBinary(16)) });
    Ok(position)
}

struct OrderedPayload {
    scan: Scan,
    source: Option<Box<PartitionScan<Execution>>>,
    found: std::collections::HashMap<Iid, Option<(usize, usize)>>,
    join_memory: Option<Arc<MemoryReservation>>,
    execution: Execution,
    schema: Schema,
    candidates: Option<Box<dyn OrderedCandidates>>,
    predicate: Option<Expr>,
    verify: bool,
    projection: Vec<usize>,
    iid_at: usize,
    skip: usize,
    remaining: usize,
    _memory: Arc<MemoryReservation>,
}

#[async_trait]
impl rtdb_query_columnar::BatchCursor for OrderedPayload {
    async fn next_batch(&mut self) -> Result<Option<rtdb_query_columnar::ColumnBatch>> {
        use {rtdb_query_columnar::{Column, ColumnBatch}, rtdb_query_operators::expressions::predicate_selection};

        let memory = &self.execution.context.memory;
        while self.remaining != 0 {
            self.execution.context.check_cancelled()?;
            let Some(candidates) = self.candidates.as_mut() else { return Ok(None) };
            let Some(ids) = candidates.next_iids(self.remaining.saturating_add(self.skip)).await? else {
                self.candidates = None;
                self.source = None;
                self.found = Default::default();
                self.join_memory = None;
                return Ok(None);
            };
            let bytes = ids.len().saturating_mul(256);
            match self.join_memory.as_mut() {
                Some(charge) if charge.bytes() < bytes =>
                    Arc::get_mut(charge).expect("the payload cursor owns its join reservation").grow_to(bytes)?,
                None => self.join_memory = Some(memory.reserve(bytes)?),
                _ => {}
            }
            let database = self.execution.context.catalog.database(&self.scan.table.name.database)?;
            let [snapshot] = database.partitions() else {
                unreachable!("ordered acceleration requires one partition");
            };
            let point_scan = {
                let mut scan = self.scan.clone();
                let mut keys = BTreeSet::new();
                for iid in ids.iter() { keys.insert(iid); }
                scan.access.restrict(keys);
                scan
            };
            let mut point = None;
            if let Some(keys) = point_scan.access.points().filter(|keys| keys.len() <= 128)
            {
                let scan = &point_scan;
                let bounds = match &self.source {
                    Some(source) => source.bounds(),
                    None => bounds(scan, snapshot, &self.execution).await?,
                };
                if bounds.valid_time.is_point() && bounds.system_time.is_point() {
                    let search_queries = SearchQueries::default();
                    let constants = &ExecutionConstants { execution: &self.execution, search_queries: &search_queries };
                    let verifier = ScanVerifier { scan, execution: &self.execution, constants, pushdowns: None,
                        partition: snapshot, storage: &database.storage, canonical_entity_iids: false,
                        counts: Default::default(), ranked_projection_memory: None };
                    point = verifier.point_batch(scan, bounds, database, keys).await?;
                }
            }
            let mut batches = Vec::new();
            self.found.clear();
            let source = if point.is_none() {
                if self.source.is_none() {
                    let read_bounds = bounds(&self.scan, snapshot, &self.execution).await?;
                    self.source = Some(Box::new(PartitionScan::new(PartitionRead { snapshot: snapshot.clone(), storage: Arc::clone(&database.storage),
                        scan: self.scan.clone(), execution: self.execution.clone(), bounds: read_bounds, pushdowns: None, canonical_entity_iids: false, confined: None })));
                }
                let source = self.source.as_mut().unwrap();
                let rtdb_plan::ScanAccess::Points { iids: keys, .. } = point_scan.access else { unreachable!("Ordered candidates are a point scope"); };
                let membership = CandidateIids::from_set(keys, memory)?;
                source.reset_candidates(membership);
                Some(source)
            } else {
                drop(point_scan);
                None
            };
            let mut source = source;
            loop {
                let batch = match source.as_mut() {
                    Some(source) => source.next_batch().await?,
                    None => point.take().flatten(),
                };
                let Some(batch) = batch else { break; };
                let Column::Arrow { array, .. } = &batch.columns[self.iid_at] else {
                    return Err(invalid("ordered-row-iid", "Ordered scan returned no IID array"));
                };
                let iids = rtdb_columnar::IidView::new(array.as_ref())?;
                let selection = match &self.predicate {
                    Some(predicate) => Some(predicate_selection(&batch, predicate, &self.schema, &self.execution.expressions()).await?),
                    None => None,
                };
                for row in 0..batch.len {
                    let iid = iids.get(row)?;
                    let selected = selection.as_ref().is_none_or(|selection| selection.contains(row));
                    let position = selected.then_some((batches.len(), row));
                    if self.found.insert(iid, position).is_some() {
                        return Err(invalid("ordered-row-duplicate", "Ordered point scan returned more than one row for an IID"));
                    }
                }
                batches.push(batch);
            }
            if let Some(source) = source { source.clear_candidates(); }
            let mut order = Vec::with_capacity(ids.len().min(self.remaining));
            for iid in ids.iter() {
                match self.found.remove(&iid) {
                    None if !self.verify => return Err(invalid("ordered-row-missing", "A row in the ordered index is absent at the read basis")),
                    None | Some(None) => continue,
                    Some(Some(_)) if self.skip != 0 => self.skip -= 1,
                    Some(Some(position)) => {
                        order.push(position);
                        if order.len() == self.remaining { break; }
                    }
                }
            }
            drop(ids);
            if !order.is_empty() {
                self.remaining -= order.len();
                let batch = gather_rows(&batches, &order, &self.projection, GatherCustody::Compact, memory);
                if self.remaining == 0 {
                    drop(order);
                    drop(batches);
                    self.candidates = None;
                    self.source = None;
                    self.found = Default::default();
                    self.join_memory = None;
                }
                return batch.map(Some);
            }
        }
        Ok(None)
    }

    fn trace_attributes(&self, span: &mut dyn rtdb_observe::TraceSpan) {
        span.attribute("scan_ordered_seek", rtdb_observe::TraceValue::Boolean(true));
        span.attribute("scan_ordered_payload_batches", rtdb_observe::TraceValue::Boolean(true));
    }
}

/// Runs the scan itself over one partition, restricted to a batch of IIDs, its predicates applied as the scan's filter applies them; narrowing is skipped because the IIDs are fixed.
struct ScanVerifier<'a> {
    scan: &'a Scan,
    execution: &'a Execution,
    constants: &'a ExecutionConstants<'a>,
    pushdowns: Option<Arc<rtdb_query_operators::join_filters::Pushdowns>>,
    partition: &'a Snapshot,
    storage: &'a Arc<BufferPool>,
    canonical_entity_iids: bool,
    counts: parking_lot::Mutex<ScanCounts>,
    ranked_projection_memory: Option<&'a Arc<MemoryBudget>>,
}

struct RankedGather<'a> {
    columns: &'a [rtdb_plan::ColumnId],
    batches: &'a [rtdb_query_columnar::ColumnBatch],
    rows: &'a [(usize, usize)],
}

impl RankedGather<'_> {
    fn position(&self, id: rtdb_plan::ColumnId) -> Option<usize> {
        self.columns.iter().position(|column| *column == id)
    }
}

fn compact_ranked_projection(batch: &ColumnBatch, row: usize, positions: &[usize], memory: &Arc<MemoryBudget>) -> Result<Option<ColumnBatch>> {
    const MAX_ROW_BYTES: usize = 64 * 1024;
    let base = positions.len().saturating_mul(std::mem::size_of::<Column>()).saturating_add(256);
    if base > MAX_ROW_BYTES { return Ok(None); }
    let mut reservation = memory.reserve(base)?;
    let lease = Arc::get_mut(&mut reservation).expect("A ranked projection owns its reservation");
    let mut columns = Vec::with_capacity(positions.len());
    for &position in positions {
        let Some(Some((array, field, logical, offset))) = batch.columns[position].arrow_cell(row) else { return Ok(None); };
        if !rtdb_query_columnar::flat(array.data_type()) { return Ok(None); }
        let retained = lease.bytes();
        let schema = field.size().saturating_add(logical.map_or(Ok(0), rtdb_types::LogicalType::retained_bytes)?);
        let bound = rtdb_columnar::estimate_copy_cell_bytes(field, array, offset)?.saturating_mul(4)
            .saturating_add(schema.saturating_mul(8)).saturating_add(4096);
        if retained.saturating_add(bound) > MAX_ROW_BYTES { return Ok(None); }
        lease.grow_to(retained + bound)?;
        // A contiguous slice could keep the IPC allocation for the entire primary page alive.
        let array = rtdb_columnar::copy_selected_cells(&[array], &[(0, offset)])?;
        let bytes = retained.saturating_add(schema).saturating_add(array.get_array_memory_size());
        lease.shrink_to(bytes)?;
        columns.push(Column::Arrow { array, field: Arc::new(field.clone()), logical: logical.cloned() });
    }
    Ok(Some(ColumnBatch::sharing(columns, 1, reservation)))
}

fn ranked_key(column: &rtdb_query_columnar::Column, row: usize, score: f64) -> Result<Option<rtdb_query_scan::rank_cutoff::RankKey>> {
    use rtdb_query_scan::rank_cutoff::RankKey;
    use rtdb_columnar::EntityIdRef;

    fn key(id: EntityIdRef<'_>, score: f64) -> Option<RankKey> {
        match id {
            EntityIdRef::Integer(id) => Some(RankKey::integer(score, Some(id))),
            EntityIdRef::Uuid(id) => Some(RankKey::uuid(score, id)),
            _ => None,
        }
    }
    match column.arrow_cell(row) {
        Some(Some((array, field, logical, offset))) => {
            match rtdb_columnar::read_execution_entity_id_as(logical, field, array, offset) {
                Ok(id) => Ok(id.and_then(|id| key(id, score))),
                Err(error) if error.is(AnomalyKind::InvalidEntityId) => Ok(None),
                Err(error) => Err(error),
            }
        }
        Some(None) => Ok(None),
        None => Ok(column.value(row)?.entity_id().ok().as_ref().and_then(|id| key(id.into(), score))),
    }
}


impl ScanVerifier<'_> {
    async fn point_batch(&self, scan: &Scan, bounds: TemporalBounds, read: &DatabaseSnapshot,
        iids: &BTreeSet<Iid>) -> Result<Option<Option<rtdb_query_columnar::ColumnBatch>>> {
        let context = &self.execution.context;
        let trace = storage_trace::trace();
        let point_observer = trace.filter(|trace| {
            iids.len() == 1 && trace.point_selects_application(context.tracing.application_name.as_ref().map(|(name, _)| name.as_ref()))
        });
        let sample = point_observer.map(PointSample::start);
        let point = self.resolve_point_batch(scan, bounds, read, iids, point_observer);
        let result = if let Some(trace) = trace.filter(|trace| trace.authority_enabled()) {
            let started_ns = trace.point_now_ns();
            let (result, execution_wait_ns) = point_trace::observe_scheduling(self.storage.host_clock(), point).await;
            trace.point_execution(started_ns, trace.point_now_ns(), execution_wait_ns);
            result
        } else {
            point.await
        };
        if let Some(sample) = sample { sample.finish(QueryStage::Point); }
        result
    }

    async fn resolve_point_batch(&self, scan: &Scan, bounds: TemporalBounds, read: &DatabaseSnapshot,
        iids: &BTreeSet<Iid>, trace: Option<&'static dyn StorageTrace>) -> Result<Option<Option<rtdb_query_columnar::ColumnBatch>>> {
        let execution = self.execution;
        let request = crate::ScanRequest { database: &scan.table.name.database, scan, candidate_iids: None, snapshot: self.partition, storage: self.storage,
            bounds, memory: &execution.context.memory, current_time: execution.context.current_time,
            cancellation: &execution.context.cancellation, constants: self.constants,
            verifier: self, read };
        let pages = (iids.len() == 1 && !self.storage.shares_reads())
            .then(|| PointPages::new(scan));
        let mut resolved = crate::entity_history::table_point_rows_with_pages(&request, iids, pages.as_ref()).await?;
        if resolved.is_none() {
            if let Some(pages) = &pages { pages.clear(); }
            let indexes = execution.context.indexes_for(request.database, request.snapshot)?;
            if let Some(Narrowing::Rows(RowNarrowing::Points(rows))) = indexes.narrow(request, &IndexAsk::Points(iids)).await? {
                resolved = Some(rows);
            }
        }
        let Some(mut rows) = resolved else { return Ok(None); };
        if rows.iter().any(|row| self.maybe_revoked(row)) { return Ok(None); }
        // Every version older than a visible erased one is erased too, so a visible version at or below its iid's `t_e`
        // leaves the entity absent at this cut, whichever path resolved it.
        rows.retain(|row| !self.erased(row));
        if rows.is_empty() { return Ok(Some(None)); }
        let gather = trace.map(PointSample::start);
        let mut batch = match self.gather_search_rows(scan, &rows, None, pages.as_ref()).await {
            Err(error) if error.is(AnomalyKind::ResourceExhausted) && pages.is_some() => {
                pages.as_ref().expect("point reuse is active").clear();
                self.gather_search_rows(scan, &rows, None, None).await?
            }
            result => result?,
        };
        if let Some(gather) = gather { gather.finish(QueryStage::Gather); }
        if let Some(predicate) = scan.predicates.iter().cloned().reduce(|a, b| Expr::binary(rtdb_plan::BinaryOp::And, a, b)) {
            let schema = Schema::new(scan.columns.clone())?;
            let selection = rtdb_query_operators::expressions::predicate_selection(&batch, &predicate, &schema, &execution.expressions()).await?;
            batch = batch.select_predicate(&selection, &execution.context.memory)?;
        }
        Ok(Some((batch.len != 0).then_some(batch)))
    }
}

#[async_trait]
impl crate::CandidateVerifier for ScanVerifier<'_> {
    fn temporal_basis(&self, exclusive_cap: Timestamp) -> Result<Option<rtdb_fold::temporal::basis::Basis>> {
        self.execution.context.catalog.read_admission(&self.scan.table.name.database)?
            .map(|read| read.for_window(exclusive_cap)).transpose()
    }

    async fn score_visible(&self, mut iids: BTreeSet<Iid>, column: rtdb_plan::ColumnId, ascending_id: Option<rtdb_plan::ColumnId>, scorer: &rtdb_text::Scorer) -> Result<rtdb_query_scan::CandidateScores> {
        iids.retain(|&iid| self.within_pushdowns(iid));
        self.score_iids(iids, column, ascending_id, scorer).await
    }

    async fn verify_ranked(&self, iids: &BTreeSet<Iid>, rows: Option<Vec<crate::ResolvedSearchRow>>, column: rtdb_plan::ColumnId,
        ascending_id: Option<rtdb_plan::ColumnId>, scorer: &rtdb_text::Scorer) -> Result<Option<Vec<crate::VerifiedRankRow>>> {
        // Rows an index resolved against tries this snapshot no longer reads are re-read from the primary index;
        // any error reading rows this snapshot does hold is a fault, and propagates.
        if let Some(rows) = rows.filter(|rows| self.resolved_rows_resident(rows)) {
            return self.verify_ranked_rows(rows, column, ascending_id, scorer).await;
        }
        let rows = self.primary_ranked_rows(iids).await?;
        self.verify_ranked_rows(rows, column, ascending_id, scorer).await
    }

    async fn retain_visible(&self, iids: &CandidateIids) -> Result<Option<CandidateIids>> {
        let memory = &self.execution.context.memory;
        let iids = iids.clone().retain(|iid| self.within_pushdowns(iid), memory)?;
        if iids.is_empty() { return Ok(Some(iids)); }
        let mut scan = self.scan.clone();
        let required: BTreeSet<_> = scan.predicates.iter().flat_map(Expr::referenced_columns).collect();
        scan.columns.retain(|field| required.contains(&field.id));
        if let Some(matches) = scan.access.matches_mut() { matches.retain(|evaluated| required.contains(&evaluated.id)); }
        scan.access.unranked();
        let iid_at = include_iid(&mut scan)?;
        let schema = Schema::new(scan.columns.clone())?;
        let predicate = scan.predicates.iter().cloned().reduce(|left, right| Expr::binary(rtdb_plan::BinaryOp::And, left, right));
        scan.access.clear_points();
        let mut cursor = Box::pin(ScanCursor::over_with_queries(scan, self.execution.clone(), self.pushdowns.clone(),
            std::slice::from_ref(self.partition), self.storage, ScanOpening::Local, self.constants.search_queries, Some(&iids))).await?;
        let _visibility = memory.reserve(256usize.saturating_add(iids.len()))?;
        let mut visible = vec![false; iids.len()];
        while let Some(batch) = cursor.next_batch().await? {
            let rtdb_query_columnar::Column::Arrow { array, .. } = &batch.columns[iid_at] else {
                return Err(invalid("verifier-iid", "Verified scan returned no IID array"));
            };
            let resolved = rtdb_columnar::IidView::new(array.as_ref())?;
            let selection = match &predicate {
                Some(predicate) => Some(rtdb_query_operators::expressions::predicate_selection(&batch, predicate, &schema, &self.execution.expressions()).await?),
                None => None,
            };
            for row in 0..batch.len {
                if selection.as_ref().is_some_and(|selection| !selection.contains(row)) { continue; }
                let position = iids.position(resolved.get(row)?).ok_or_else(|| invalid("verifier-iid", "Verified scan returned an IID outside its candidate selection"))?;
                visible[position] = true;
            }
        }
        if let Some(counts) = cursor.scan_counts() { self.counts.lock().add(counts); }
        drop(cursor);
        Ok(Some(iids.select_visible(&visible, memory)?))
    }

    async fn gather_ranked(&self, rows: Vec<crate::VerifiedRankRow>) -> Result<BTreeMap<Iid, rtdb_query_scan::SnapshotRow>> {
        if rows.is_empty() { return Ok(BTreeMap::new()); }
        let mut scan = self.scan.clone();
        if let Some(score) = scan.access.ranked().and_then(|top| top.score) {
            scan.columns.retain(|field| field.id != score);
        }
        let Some(columns) = rows.iter().find_map(|row| row.projection.as_ref().map(|projection| Arc::clone(&projection.columns))) else {
            let rows = rows.into_iter().map(|winner| winner.row).collect::<Vec<_>>();
            return self.gather_ranked_group(&scan, &rows, None).await;
        };
        let _scratch = self.execution.context.memory.reserve(4096usize.saturating_add(rows.len().saturating_mul(256)))?;
        let reusable = |row: &crate::VerifiedRankRow| {
            row.projection.as_ref().is_some_and(|projection| projection.columns == columns)
        };
        let has_late_fields = scan.columns.iter().any(|field| !columns.contains(&field.id));
        // Gather one projection per primary page, including pages shared by retained and uncopied winners.
        let mut full_pages = BTreeMap::<_, BTreeSet<_>>::new();
        for row in rows.iter().filter(|row| has_late_fields && !reusable(row)) {
            if let Some((trie, page)) = row.row.location.persisted_page() {
                full_pages.entry(trie.clone()).or_default().insert(page);
            }
        }
        let mut full = Vec::new();
        let mut reused = Vec::new();
        let mut batches = Vec::new();
        for winner in rows {
            let uses_full_page = winner.row.location.persisted_page()
                .is_some_and(|(trie, page)| full_pages.get(trie).is_some_and(|pages| pages.contains(&page)));
            if reusable(&winner) && !uses_full_page {
                batches.push(winner.projection.expect("A reusable winner has a projection").batch);
                reused.push(winner.row);
            } else {
                full.push(winner.row);
            }
        }
        let mut output = self.gather_ranked_group(&scan, &full, None).await?;
        let picks = (0..reused.len()).map(|index| (index, 0)).collect::<Vec<_>>();
        let projection = RankedGather { columns: &columns, batches: &batches, rows: &picks };
        output.extend(self.gather_ranked_group(&scan, &reused, Some(&projection)).await?);
        Ok(output)
    }

}

impl ScanVerifier<'_> {
    /// Whether an erase of the database's lineage hides `row`: a resolved version at or below its iid's `t_e` leaves
    /// the entity absent at this cut, since every version older than it is erased too.
    fn erased(&self, row: &crate::ResolvedSearchRow) -> bool {
        self.partition.lineage_erasures().table(&self.scan.table.name.table)
            .is_some_and(|masks| masks.erases(row.version.iid, row.version.system_from, row.version.ordinal()))
    }

    /// Whether a revoked custody group may have placed `row`'s version. A revocation hides that version alone, so the
    /// entity's older version may be the visible one, which only the full scan resolves.
    fn maybe_revoked(&self, row: &crate::ResolvedSearchRow) -> bool {
        self.partition.lineage_erasures().table(&self.scan.table.name.table)
            .is_some_and(|masks| masks.revokes_at(row.version.iid, row.version.system_from))
    }

    async fn gather_ranked_group(&self, scan: &Scan, rows: &[crate::ResolvedSearchRow], reuse: Option<&RankedGather<'_>>)
        -> Result<BTreeMap<Iid, rtdb_query_scan::SnapshotRow>> {
        if rows.is_empty() { return Ok(BTreeMap::new()); }
        let batch = Arc::new(self.gather_search_rows(scan, rows, reuse, None).await?);
        Ok(rows.iter().enumerate().map(|(row, resolved)| {
            (resolved.version.iid, rtdb_query_scan::SnapshotRow { batch: Arc::clone(&batch), row })
        }).collect())
    }

    async fn primary_ranked_rows(&self, iids: &BTreeSet<Iid>) -> Result<Vec<crate::ResolvedSearchRow>> {
        use crate::{ResolvedSearchRow, SearchRowLocation};

        let bounds = bounds(self.scan, self.partition, self.execution).await?;
        let mut scan = self.scan.clone();
        scan.access.restrict(iids.iter().copied().filter(|&iid| self.within_pushdowns(iid)).collect());
        scan.access.unranked();
        let mut scan = PartitionScan::new(PartitionRead { snapshot: self.partition.clone(), storage: Arc::clone(self.storage), scan, execution: self.execution.clone(),
            bounds, pushdowns: self.pushdowns.clone().map(PushdownFilters), canonical_entity_iids: self.canonical_entity_iids, confined: None });
        let mut resolved = Vec::new();
        while let Some(task) = scan.next_resolved_task(None).await? {
            for (group, rows) in task.groups.iter().enumerate() {
                let source = &scan.pages()[task.selected[group]].source;
                for row in rows {
                    let (batch, index) = row.source;
                    let batch = &task.batches[batch as usize];
                    let header = batch.header(index as usize)?;
                    let origin = batch.view().origin(index as usize)?;
                    let location = match source {
                        PageSource::File { trie, page, .. } => SearchRowLocation::Persisted {
                            trie: (**trie).clone(), page: u32::try_from(*page).map_err(|error| invalid("search-row", error))?, row: index,
                        },
                        PageSource::Live { .. } => SearchRowLocation::Live(RowSource { batch: Arc::clone(batch), row: index as usize }),
                    };
                    resolved.push(ResolvedSearchRow { version: header.version(), origin, location,
                        visibility: TemporalBounds { valid_time: row.valid_time, system_time: row.system_time } });
                }
            }
        }
        self.counts.lock().add(scan.counts);
        Ok(resolved)
    }

    fn verification_scan(&self, column: rtdb_plan::ColumnId, ascending_id: Option<rtdb_plan::ColumnId>) -> Scan {
        let mut scan = self.scan.clone();
        let mut required = BTreeSet::from([column]);
        required.extend(ascending_id);
        for predicate in &scan.predicates { required.extend(predicate.referenced_columns()); }
        scan.columns.retain(|field| required.contains(&field.id));
        if let Some(matches) = scan.access.matches_mut() { matches.retain(|evaluated| required.contains(&evaluated.id)); }
        scan.access.unranked();
        scan
    }

    async fn verify_ranked_rows(&self, mut rows: Vec<crate::ResolvedSearchRow>, column: rtdb_plan::ColumnId,
        ascending_id: Option<rtdb_plan::ColumnId>, scorer: &rtdb_text::Scorer) -> Result<Option<Vec<crate::VerifiedRankRow>>> {
        use rtdb_query_scan::rank_cutoff::RankKey;

        if rows.iter().any(|row| self.maybe_revoked(row)) { return Ok(None); }
        rows.retain(|row| self.within_pushdowns(row.version.iid) && !self.erased(row));
        if rows.is_empty() { return Ok(Some(Vec::new())); }
        let mut unique = BTreeSet::new();
        if rows.iter().any(|row| !unique.insert(row.version.iid)) { return Ok(None); }
        let memory = &self.execution.context.memory;
        let scan = self.verification_scan(column, ascending_id);
        let position = scan.columns.iter().position(|field| field.id == column)
            .ok_or_else(|| invalid("verifier-column", "Verified column is not projected by the scan"))?;
        let id = ascending_id.and_then(|id| scan.columns.iter().position(|field| field.id == id));
        let batch = self.gather_search_rows(&scan, &rows, None, None).await?;
        let reuse = self.ranked_projection_memory.filter(|_| rows.iter().any(|row| row.location.persisted_page().is_some())).and_then(|memory| {
            let score = self.scan.access.ranked().and_then(|top| top.score);
            let (positions, columns): (Vec<_>, Vec<_>) = scan.columns.iter().enumerate()
                .filter(|(_, field)| Some(field.id) != score).map(|(position, field)| (position, field.id)).unzip();
            (!positions.is_empty()).then(|| (memory, positions, Arc::<[_]>::from(columns)))
        });
        let predicate = scan.predicates.iter().cloned().reduce(|left, right| Expr::binary(rtdb_plan::BinaryOp::And, left, right));
        let selection = match predicate {
            Some(predicate) => Some(rtdb_query_operators::expressions::predicate_selection(&batch, &predicate, &Schema::new(scan.columns)?, &self.execution.expressions()).await?),
            None => None,
        };
        let mut verified = Vec::new();
        let mut types = rtdb_query_functions::search::TextTypes::default();
        for (position_in_batch, row) in rows.into_iter().enumerate() {
            self.execution.context.check_cancelled_at(position_in_batch)?;
            if selection.as_ref().is_some_and(|selection| !selection.contains(position_in_batch)) { continue; }
            let PutText::Utf8(text) = types.text(&batch.columns[position], position_in_batch)? else { continue; };
            let token_bytes = text.len().saturating_mul(32);
            let scratch = memory.reserve(256usize.saturating_add(token_bytes))?;
            let score = scorer.bm25_text(text);
            drop(scratch);
            let key = match id {
                Some(id) => {
                    let Some(key) = ranked_key(&batch.columns[id], position_in_batch, score)? else { return Ok(None); };
                    key
                }
                None => RankKey::integer(score, None),
            };
            if !score.is_finite() || score < 0.0 { return Ok(None); }
            let projection = reuse.as_ref().and_then(|(memory, positions, columns)| {
                row.location.persisted_page()?;
                let batch = compact_ranked_projection(&batch, position_in_batch, positions, memory).ok()??;
                Some(crate::ranking::VerifiedRankProjection { columns: Arc::clone(columns), batch })
            });
            verified.push(crate::VerifiedRankRow { key, row, projection });
        }
        Ok(Some(verified))
    }

    fn within_pushdowns(&self, iid: Iid) -> bool {
        self.pushdowns.as_ref().is_none_or(|pushdowns| pushdowns.iid_matches(&self.scan.columns, iid, self.canonical_entity_iids))
    }

    /// Whether this snapshot can read every resolved row where its location names it: a live row is held by its batch,
    /// and a persisted row needs the scanned table's entry and a live trie of that table.
    /// A search index may resolve rows against tries a later compaction replaced, which this decides before any read.
    fn resolved_rows_resident(&self, rows: &[crate::ResolvedSearchRow]) -> bool {
        let table = &self.scan.table.name.table;
        let mut tries = rows.iter().filter_map(|row| row.location.persisted_page().map(|(trie, _)| trie)).peekable();
        if tries.peek().is_none() { return true; }
        let catalog = self.partition.trie_catalog();
        self.partition.table_entry(table).is_some()
            && tries.all(|trie| catalog.trie(table, trie).is_some_and(|entry| entry.state == TrieState::Live))
    }

    async fn score_iids(&self, iids: BTreeSet<Iid>, column: rtdb_plan::ColumnId, ascending_id: Option<rtdb_plan::ColumnId>,
        scorer: &rtdb_text::Scorer) -> Result<rtdb_query_scan::CandidateScores> {
        let memory = &self.execution.context.memory;
        let mut reservation = memory.reserve(256)?;
        let mut selected = FixedSizeBinaryBuilder::with_capacity(0, 16);
        let mut scores = Float64Builder::with_capacity(0);
        if iids.is_empty() { return Ok(rtdb_query_scan::CandidateScores::new(selected.finish(), scores.finish(), reservation)); }
        let mut scan = self.verification_scan(column, ascending_id);
        let iid_at = include_iid(&mut scan)?;
        let position = scan.columns.iter().position(|field| field.id == column)
            .ok_or_else(|| invalid("verifier-column", "Verified column is not projected by the scan"))?;
        let id_position = ascending_id.and_then(|id| scan.columns.iter().position(|field| field.id == id));
        let mut ranked_ids = id_position.map(|_| arrow_array::builder::Int64Builder::new());
        let schema = Schema::new(scan.columns.clone())?;
        let predicate = scan.predicates.iter().cloned().reduce(|left, right| Expr::binary(rtdb_plan::BinaryOp::And, left, right));
        scan.access.restrict(iids);
        let mut cursor = Box::pin(ScanCursor::over_with_queries(scan, self.execution.clone(), self.pushdowns.clone(),
            std::slice::from_ref(self.partition), self.storage, ScanOpening::Local, self.constants.search_queries, None)).await?;
        let mut selected_rows = 0usize;
        while let Some(batch) = cursor.next_batch().await? {
            let rtdb_query_columnar::Column::Arrow { array, .. } = &batch.columns[iid_at] else {
                return Err(invalid("verifier-iid", "Verified scan returned no IID array"));
            };
            let iids = rtdb_columnar::IidView::new(array.as_ref())?;
            let selection = match &predicate {
                Some(predicate) => Some(rtdb_query_operators::expressions::predicate_selection(&batch, predicate, &schema, &self.execution.expressions()).await?),
                None => None,
            };
            let mut types = rtdb_query_functions::search::TextTypes::default();
            for row in 0..batch.len {
                if selection.as_ref().is_some_and(|selection| !selection.contains(row)) { continue; }
                let PutText::Utf8(text) = types.text(&batch.columns[position], row)? else { continue; };
                let _scratch = memory.reserve(256usize.saturating_add(text.len().saturating_mul(32)))?;
                let score = scorer.bm25_text(text);
                selected_rows += 1;
                let lease = Arc::get_mut(&mut reservation).expect("Verification owns its output reservation");
                lease.grow_to(256usize.saturating_add(selected_rows.saturating_mul(48)))?;
                let iid = iids.get(row)?;
                selected.append_value(iid.0).map_err(|error| invalid("verifier-iid", error))?;
                scores.append_value(score);
                if let Some((position, ids)) = id_position.zip(ranked_ids.as_mut()) {
                    ids.append_option(ranked_key(&batch.columns[position], row, score)?.and_then(rtdb_query_scan::rank_cutoff::RankKey::integer_id));
                }
            }
        }
        if let Some(counts) = cursor.scan_counts() { self.counts.lock().add(counts); }
        Ok(rtdb_query_scan::CandidateScores::new(selected.finish(), scores.finish(), reservation)
            .with_ids(ranked_ids.map(|mut ids| ids.finish())))
    }

    async fn gather_search_rows(&self, scan: &Scan, rows: &[crate::ResolvedSearchRow], reuse: Option<&RankedGather<'_>>,
        point_pages: Option<&PointPages>)
        -> Result<rtdb_query_columnar::ColumnBatch> {
        use crate::SearchRowLocation;
        use futures::TryStreamExt;

        let table = &scan.table.name.table;
        let memory = &self.execution.context.memory;
        let _scratch = memory.reserve(4096usize.saturating_add(rows.len().saturating_mul(768)))?;
        let reused_position = |id| reuse.and_then(|reuse| reuse.position(id));
        if let Some(reuse) = reuse
            && let Some(positions) = scan.columns.iter().map(|field| reuse.position(field.id)).collect::<Option<Vec<_>>>() {
            self.execution.context.check_cancelled()?;
            return gather_rows(reuse.batches, reuse.rows, &positions, GatherCustody::Compact, memory);
        }
        let mut inputs = BTreeMap::<_, BTreeSet<u32>>::new();
        for row in rows {
            if let SearchRowLocation::Persisted { trie, page, .. } = &row.location {
                inputs.entry(trie.clone()).or_default().insert(*page);
            }
        }
        if let Some(point_pages) = point_pages { point_pages.keep_selected(&inputs); }
        let put_columns: Vec<_> = scan.columns.iter().filter(|field| reused_position(field.id).is_none()).map(|field| field.name.clone())
            .chain(scan.access.matches().iter().filter(|matched| reused_position(matched.id).is_none()).map(|matched| matched.column.clone())).collect();
        let put_columns = put_columns.as_slice();
        let entry = self.partition.table_entry(table);
        let files = futures::stream::iter(inputs).map(|(trie, mut pages)| async move {
            self.execution.context.check_cancelled()?;
            let mut loaded = Vec::with_capacity(pages.len());
            if let Some(point_pages) = point_pages {
                let mut missing = BTreeSet::new();
                for page in pages {
                    match point_pages.take(&trie, page)? {
                        Some(batch) => loaded.push(((trie.clone(), page), batch)),
                        None => { missing.insert(page); }
                    }
                }
                pages = missing;
                if pages.is_empty() { return Ok(loaded); }
            }
            let entry = entry.ok_or_else(|| invalid("search-row", "Resolved search row has no table entry"))?;
            let record = self.partition.trie_catalog().trie(table, &trie).filter(|entry| entry.state == TrieState::Live)
                .ok_or_else(|| invalid("search-row", "Resolved search row has no live source in this snapshot"))?;
            let source = self.execution.context.catalog.database(&scan.table.name.database)?.source_for(self.storage);
            source.point_rows(PointRowRead {
                slug: &entry.slug, trie: record, pages: &pages, put_columns, memory,
                check_cancelled: &|| self.execution.context.check_cancelled(),
            }, &mut loaded).await?;
            Ok::<_, Anomaly>(loaded)
        }).buffered(8).try_collect::<Vec<_>>().await?;
        let mut sources = Vec::new();
        let mut located = BTreeMap::new();
        for (key, batch) in files.into_iter().flatten() {
            located.insert(key, sources.len() as u32);
            sources.push(batch);
        }
        let pages_used = located.len();
        let mut resolved = Vec::with_capacity(rows.len());
        for row in rows {
            let (batch, position) = match &row.location {
                SearchRowLocation::Persisted { trie, page, row } => (located[&(trie.clone(), *page)], *row),
                SearchRowLocation::Live(source) => {
                    let batch = sources.len() as u32;
                    sources.push(Arc::clone(&source.batch));
                    (batch, u32::try_from(source.row).map_err(|error| invalid("search-row", error))?)
                }
            };
            let source = &sources[batch as usize];
            let header = source.header(position as usize)?;
            if header.version() != row.version || header.op != EventOp::Put
                || (row.origin.is_some() && source.view().origin(position as usize)? != row.origin) {
                return Err(invalid("search-row", "Resolved search location names a different version"));
            }
            resolved.push(ResolvedRow { source: (batch, position), valid_time: row.visibility.valid_time, system_time: row.visibility.system_time });
        }
        let mut matches = BTreeMap::new();
        let database = &scan.table.name.database;
        let request = crate::ScanRequest { database, scan, candidate_iids: None, snapshot: self.partition, storage: self.storage, bounds: bounds(scan, self.partition, self.execution).await?, memory,
            current_time: self.execution.context.current_time, cancellation: &self.execution.context.cancellation,
            constants: self.constants, verifier: self, read: self.execution.context.catalog.database(database)? };
        for evaluated in scan.access.matches() {
            if reused_position(evaluated.id).is_some() { continue; }
            let query = self.constants.search_query(&evaluated.query, evaluated.analyzer).await?;
            let live = if query.is_none() { None } else {
                live_terms(self.execution.context.indexes_for(database, self.partition)?, request, &evaluated.column, evaluated.analyzer).await?
            };
            matches.insert(evaluated.id, (&evaluated.column, query, live));
        }
        let result = gather_with_funded_columns(&resolved, &sources, &scan.columns, memory, |position| {
            let id = scan.columns[position].id;
            if let Some(reuse) = reuse && let Some(position) = reuse.position(id) {
                let (column, charge) = rtdb_query_columnar::gather_column_rows(|index| &reuse.batches[index], reuse.rows, position, memory)?;
                return Ok(Some((column, Some(charge))));
            }
            matches.get(&id).map(|(name, query, live)| {
                resolved_match_column(name, query.as_deref().map(PreparedSearchQuery::query), &resolved, &sources, memory, |_, row, query| {
                    live_match(live.as_deref(), row, &sources, query)
                }).map(|column| (column, None))
            }).transpose()
        })?;
        let mut counts = self.counts.lock();
        counts.pages_used = counts.pages_used.saturating_add(pages_used as u64);
        counts.rows_read = counts.rows_read.saturating_add(resolved.len() as u64);
        Ok(result)
    }
}

#[async_trait]
impl BatchCursor for ScanCursor {
    async fn next_batch(&mut self) -> Result<Option<rtdb_query_columnar::ColumnBatch>> { ScanCursor::next_batch(self).await }

    fn trace_attributes(&self, span: &mut dyn rtdb_observe::TraceSpan) {
        use rtdb_query_operators::trace::OperatorCounter;
        let (counts, evidence) = self.parts.counters();
        span.attribute("scan_db", rtdb_observe::TraceValue::Text(&self.database));
        span.attribute("scan_source", rtdb_observe::TraceValue::Text(&self.source));
        if self.restoring_indexes != 0 {
            span.attribute("scan_restoring_indexes", rtdb_observe::TraceValue::Unsigned(self.restoring_indexes));
        }
        if let Some(evidence) = evidence {
            OperatorCounter::ScanDecodedBytes.record(span, evidence.decoded_bytes);
            OperatorCounter::ScanGatheredBytes.record(span, evidence.gathered_bytes);
            OperatorCounter::ScanSelectedRows.record(span, evidence.selected_rows);
        }
        for (name, value) in [("scan_files_pruned", counts.files_pruned), ("scan_files_used", counts.files_used), ("scan_pages_pruned", counts.pages_pruned), ("scan_pages_used", counts.pages_used), ("scan_rows_read", counts.rows_read)] { span.attribute(name, rtdb_observe::TraceValue::Unsigned(value)); }
        if let Some(evidence) = &self.join_iid_evidence {
            OperatorCounter::JoinFilterBuildDistinctKeys.record(span, evidence.build_distinct);
            OperatorCounter::JoinFilterBuildDistinctKeysComplete.record(span, u64::from(evidence.complete));
            OperatorCounter::JoinFilterAdmittedIids.record(span, evidence.admitted);
            if evidence.admitted != 0 {
                OperatorCounter::JoinFilterCheckedHeaders.record(span, counts.join_iid_headers_checked);
                OperatorCounter::JoinFilterRejectedHeaders.record(span, counts.join_iid_headers_rejected);
            }
        }
    }
    fn scan_counts(&self) -> Option<ScanCounts> {
        Some(self.parts.counters().0)
    }
}


#[derive(Clone)]
pub(crate) struct PushdownFilters(Arc<rtdb_query_operators::join_filters::Pushdowns>);
struct SortedProbe<'a>(rtdb_query_operators::join_filters::SortedIidProbe<'a>);

impl IidProbe for SortedProbe<'_> {
    fn matches(&mut self, iid: Iid) -> bool { self.0.matches(iid) }
}

impl PartitionNarrowing for PushdownFilters {
    fn path_matches(&self, schema: &[rtdb_plan::Field], lower: Iid, upper: Iid, canonical: bool) -> bool {
        self.0.path_matches(schema, lower, upper, canonical)
    }

    fn page_matches(&self, schema: &[rtdb_plan::Field], columns: &rtdb_format::metadata::LeafStatistics<'_>, seed: rtdb_types::StatsSeed, memory: &Arc<MemoryBudget>) -> Result<bool> {
        self.0.page_matches(schema, columns, seed, memory)
    }

    fn sorted_iid_probe(&self, schema: &[rtdb_plan::Field], canonical: bool, lower: Iid) -> Option<impl IidProbe> {
        self.0.sorted_iid_probe(schema, canonical, lower).map(SortedProbe)
    }
}

impl PartitionFilter for ScanFilter {
    fn schema(&self) -> &Schema { &self.schema }
}

#[async_trait]
impl ScanBasis for Execution {
    fn current_time(&self) -> rtdb_types::Instant { self.context.current_time }

    fn system_basis(&self, database: &str, snapshot: &Snapshot) -> Result<SystemBasis> {
        Ok(match self.context.catalog.read_admission(database)? {
            Some(read) => SystemBasis::Admitted { limit: read.system_limit(snapshot.system_time_cap()) },
            None => SystemBasis::Legacy,
        })
    }

    async fn selector(&self, filter: &TemporalFilter) -> Result<rtdb_fold::temporal::basis::Selector> {
        use rtdb_fold::temporal::basis::Selector;

        let scope = self.scope()?;
        async fn value(
            expression: &rtdb_plan::Expr,
            fallback: rtdb_types::Instant,
            execution: &Execution,
            scope: &rtdb_expr::EvaluationScope,
        ) -> Result<Timestamp> {
            let value = execution
                .evaluate(scope, expression, &Schema::default(), &[])
                .await?;
            if matches!(value, Value::Null | Value::Undefined) {
                fallback.as_micros()
            } else {
                rtdb_expr::timestamp_micros(&value, &execution.context.timezone)
            }
        }
        Ok(match filter {
            TemporalFilter::Default => Selector::Default,
            TemporalFilter::All => Selector::All,
            TemporalFilter::At(at) => {
                Selector::At(value(at, self.context.current_time, self, &scope).await?)
            }
            TemporalFilter::FromTo { from, to } => Selector::FromTo {
                from: value(from, Timestamp::MIN.into(), self, &scope).await?,
                to: value(to, Timestamp::MAX.into(), self, &scope).await?,
            },
            TemporalFilter::Between { from, to } => Selector::Between {
                from: value(from, Timestamp::MIN.into(), self, &scope).await?,
                to: value(to, Timestamp::MAX.into(), self, &scope).await?,
            },
        })
    }
}

#[async_trait]
impl PartitionWork for Execution {
    type Narrowing = PushdownFilters;
    type Filter = ScanFilter;

    fn source_for(&self, database: &str, storage: &Arc<BufferPool>) -> Result<Arc<dyn rtdb_query_scan::ScanSource>> {
        Ok(self.context.catalog.database(database)?.source_for(storage))
    }

    fn bypass_temporal_pruning(&self) -> bool { self.context.options.bypass_temporal_pruning }
    fn observes_operators(&self) -> bool { crate::trace::operator_evidence_enabled(&self.context) }
    fn admits_range_event_positions(&self, table: &rtdb_plan::QualifiedTable) -> bool {
        self.context.catalog.admits_range_event_positions(table)
    }
    fn admits_archive_history(&self, table: &rtdb_plan::QualifiedTable) -> bool {
        self.context.catalog.admits_archive_history(table)
    }

    fn admitted_basis(&self, database: &str, upper: Timestamp) -> Result<Option<rtdb_fold::temporal::basis::Basis>> {
        self.context.catalog.read_admission(database)?.map(|read| read.for_window(upper)).transpose()
    }

    async fn evaluate_constant(&self, expression: &Expr) -> Result<Value> {
        self.evaluate(&self.scope()?, expression, &Schema::default(), &[]).await
    }

    async fn select_filter(&self, filter: &ScanFilter, input: &ColumnBatch) -> Result<rtdb_query_columnar::PredicateSelection> {
        admitted_predicate_selection(input, &filter.predicate, &filter.schema, &self.expressions(),
            Some(&filter.compiled), Some(&filter.admission)).await
    }

    async fn open_retained_metadata_scan(&self, snapshot: &Snapshot, storage: &Arc<BufferPool>,
        qualified: rtdb_plan::QualifiedTable, iids: Option<BTreeSet<Iid>>, names: &[&str], valid_time: TemporalFilter,
    ) -> Result<Option<BoxBatchCursor>> {
        let Some(table) = self.context.catalog.table(&qualified)? else { return Ok(None); };
        let columns = names.iter().enumerate().map(|(index, name)| rtdb_plan::Field {
            id: rtdb_plan::ColumnId(index as u32), name: (*name).to_owned(),
            qualifier: None, qualified_only: false, unnamed: false, data_type: table.scan_column_type(name),
        }).collect();
        let scan = Scan {
            table, columns, valid_time, system_time: TemporalFilter::Default, clamp_valid_time: false,
            access: rtdb_plan::ScanAccess::from_points(iids), predicates: Vec::new(), nullness: Default::default(),
        };
        Box::pin(ScanCursor::over_with_queries(scan, self.clone(), None, std::slice::from_ref(snapshot), storage,
            ScanOpening::Local, &SearchQueries::default(), None))
            .await.map(|cursor| Some(Box::new(cursor) as BoxBatchCursor))
    }
}

#[cfg(test)]
mod tests {
    use rtdb_query_scan::{MetadataVisit, Page};
    mod basis;
    mod erased_under_view;
    mod recency;

    use rtdb_store::ObjectStore as _;

    async fn visit_trie_iids(
        context: &QueryContext, storage: Arc<BufferPool>, slug: &TableSlug, trie: &CatalogTrie,
        limit: usize, visit: impl FnMut(Iid) -> Result<()>,
    ) -> Result<Option<usize>> {
        crate::visit_trie_iids(&storage, slug, trie, limit, &context.memory, || context.check_cancelled(), visit).await
    }

    async fn trie_row_count_up_to(
        context: &QueryContext, storage: Arc<BufferPool>, slug: &TableSlug, trie: &CatalogTrie, limit: usize,
    ) -> Result<Option<usize>> {
        crate::trie_row_count_up_to(&storage, slug, trie, limit, &context.memory, || context.check_cancelled()).await
    }

    #[test]
    fn a_point_read_selects_files_by_the_iid_prefixes_their_summaries_record() {
        use rtdb_format::IidPrefixRange;
        use rtdb_format::trie::select_point_pages;
        use rtdb_types::kernel::Pos;

        let iid = |prefix: [u8; 4], rest: u8| {
            let mut bytes = [rest; 16];
            bytes[..4].copy_from_slice(&prefix);
            Iid(bytes)
        };
        let file = |seq: u64, part: Vec<u8>, iids: Option<IidPrefixRange>| {
            let key = if part.is_empty() { TrieKey::l0(Pos(seq)).unwrap() } else { TrieKey::new(1, None, part, Pos(seq)).unwrap() };
            CatalogTrie { iids, ..CatalogTrie::notification(key, 1, None).unwrap() }
        };
        let files = [
            file(1, Vec::new(), Some(IidPrefixRange::covering(iid([0, 0, 0, 1], 0), iid([0, 0, 0, 9], 0)))),
            file(2, Vec::new(), Some(IidPrefixRange::covering(iid([0x80, 0, 0, 0], 7), iid([0x90, 0, 0, 0], 7)))),
            file(3, Vec::new(), None),
            file(4, vec![0], Some(IidPrefixRange::covering(iid([0, 0, 0, 0], 0), iid([0x3f, 0xff, 0xff, 0xff], 0)))),
            file(5, vec![2], None),
        ];
        let pages: Vec<PageSummary> = files.iter().enumerate().map(|(index, trie)| PageSummary {
            page_index: index as u32, temporal: None, recency: None, iid_range: Some(file_iid_range(trie).unwrap()), iid_filter: None,
        }).collect();
        let selected = |probe: Iid| select_point_pages(&pages, probe).into_iter().map(|page| page.page_index).collect::<Vec<_>>();
        assert_eq!(selected(iid([0, 0, 0, 9], 0x42)), [0, 2, 3],
            "a file whose last prefix is the probe's is read whatever the rest of the iid, as is one recording no prefixes");
        assert_eq!(selected(iid([0, 0, 0, 10], 0)), [2, 3]);
        assert_eq!(selected(iid([0x85, 0, 0, 0], 0)), [1, 2, 4], "the partition of a file recording no prefixes still prunes it");
    }

    struct SemanticPages {
        batches: rtdb_query_columnar::BoxBatchCursor,
        memory: Arc<MemoryBudget>,
    }

    impl SemanticPages {
        async fn next_page(&mut self) -> Result<Option<OwnedPage>> {
            self.batches.next_batch().await?.map(|batch| batch.rows(&self.memory)).transpose()
        }
    }

    async fn semantic_pages(runtime: Arc<rtdb_query_operators::EmittedRelation>, execution: Execution) -> Result<SemanticPages> {
        let memory = Arc::clone(&execution.context.memory);
        let batches = crate::operators::build_column_pages(runtime, execution).await?.expect("Expected Arrow semantic pages");
        Ok(SemanticPages { batches, memory })
    }

    use rtdb_types::StructFields;
    use super::*;
    use rtdb_keys::storage::ReservedReads;
    use std::ops::Range;

    fn test_iid(table: &TableRef, id: &EntityId) -> Iid { rtdb_testkit::keys::lineage_keys().table(table).of(id) }
    use rtdb_query_functions::parameters::BoundParameters;
    use crate::{CatalogSnapshot, DatabaseSnapshot, QueryContext, QueryOptions};
use rtdb_query_operators::expression_execution::OuterRows;
    use rtdb_format::{data::{StoredEvent, StoredOperation, build_event_batch}, ipc::write_file, metadata::MetadataBuilder};
    use rtdb_types::object_keys::TrieKey;
    use rtdb_fold::PartitionState;
    use rtdb_fold::live::TransactionBuffer;
    use rtdb_fold::live::LiveIndex;
    use rtdb_plan::{Catalog, ColumnId, Field, QualifiedTable};
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_store::{ObjectRead, StoredObject};
    use rtdb_types::store::Result as StorageResult;
    use rtdb_keys::storage::ObjectStore;
    use rtdb_format::trie::TrieConfig;
    use rtdb_types::{EntityId, LogicalType, ScalarType, TableRef, TimeUnit, TransactionKey, TxId, kernel::Pos};
    use tokio_util::sync::CancellationToken;


    #[tokio::test]
    async fn fts_arrow_scan_keeps_shared_queries_and_candidate_vectors_between_accelerators() {
        use crate::{IndexAccess, IndexSupport, ScanRequest};


        struct Select(Iid);
        #[async_trait]
        impl IndexAccess for Select {
            fn serves(&self, ask: &IndexAsk<'_>) -> IndexSupport {
                if matches!(ask, IndexAsk::Match(MatchAsk::Candidates)) { IndexSupport::Snapshot } else { IndexSupport::Unsupported }
            }
            async fn narrow<'a>(&'a self, request: ScanRequest<'a>, _: &IndexAsk<'_>) -> Result<Option<Narrowing<'a>>> {
                Ok(Some(Narrowing::Candidates(CandidateIids::from_sorted(&[self.0], request.memory)?)))
            }
        }

        #[async_trait]
        impl IndexAccess for Verify {
            fn serves(&self, ask: &IndexAsk<'_>) -> IndexSupport {
                match ask {
                    IndexAsk::Match(MatchAsk::Candidates | MatchAsk::Answers { .. }) => IndexSupport::Snapshot,
                    _ => IndexSupport::Unsupported,
                }
            }

            async fn narrow<'a>(&'a self, request: ScanRequest<'a>, ask: &IndexAsk<'_>) -> Result<Option<Narrowing<'a>>> {
                let first = request.constants.search_query(&self.1, rtdb_text::Analyzer::Simple).await?.unwrap();
                assert!(request.iid_scope().unwrap().contains(&self.0));
                if let IndexAsk::Match(MatchAsk::Answers { query, .. }) = ask {
                    assert!(std::ptr::eq(*query, first.as_ref()));
                    return Ok(None);
                }
                let scope = request.candidate_iids.expect("the previous index selected Arrow candidates");
                assert!(request.scan.access.points().is_none());
                assert_eq!(scope.iter().collect::<Vec<_>>(), [self.0]);
                let second = request.constants.search_query(&self.1, rtdb_text::Analyzer::Simple).await?.unwrap();
                assert!(Arc::ptr_eq(&first, &second));
                assert!(Arc::ptr_eq(first.scorer(), second.scorer()));
                Ok(Some(Narrowing::Candidates(CandidateIids::from_sorted(&[self.0], request.memory)?)))
            }
        }

        let (state, table, events) = live_table();
        let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let (mut scan, mut execution, _) = descriptor_scan(state.value().snapshot(), table, storage);
        let expression = Expr::Literal(Value::Utf8("v".into()));
        scan.access.matches_mut().unwrap().push(rtdb_plan::ScanMatch { id: ColumnId(99), column: "v".into(), query: expression.clone(), analyzer: rtdb_text::Analyzer::Simple });
        let matched = events[1].iid;
        let accelerators: Arc<[Arc<dyn IndexAccess>]> = Arc::from([Arc::new(Select(matched)) as Arc<dyn IndexAccess>, Arc::new(Verify(matched, expression))]);
        execution.context = execution.context.clone().with_indexes(accelerators);
        let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();
        let page = cursor.next_batch().await.unwrap().unwrap();
        assert_eq!(page.len, 1);
        assert_eq!(page.columns[0].value(0).unwrap(), Value::I64(2));
        assert!(cursor.next_batch().await.unwrap().is_none());
    }

    #[test]
    fn nearest_requests_come_from_positive_conjuncts() {
        let (state, table, _) = live_table();
        let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let (scan, _, _) = descriptor_scan(state.value().snapshot(), table, storage);
        let probe = Expr::Literal(Value::list(vec![Value::F64(1.0)]));
        let limit = Expr::Literal(Value::I64(4));
        let call = Expr::Call { name: "APPROXIMATE_NEAREST".into(), args: vec![scan.columns[0].expression(), probe.clone(), limit.clone()],
            return_type: rtdb_types::LogicalType::Scalar(rtdb_types::ScalarType::Bool) };
        let positive = Expr::binary(BinaryOp::And, Expr::Literal(Value::Bool(true)), call.clone());
        let Some(IndexAsk::Nearest { column, probe: bound_probe, limit: bound_limit }) = nearest_ask(&scan, &positive) else {
            panic!("Expected an index request for the positive nearest predicate");
        };
        assert_eq!((column, bound_probe, bound_limit), (scan.columns[0].name.as_str(), &probe, &limit));
        assert!(nearest_ask(&scan, &Expr::unary(UnaryOp::Not, call)).is_none());
    }

    #[test]
    fn spatial_requests_require_a_positive_topology_predicate() {
        let (state, table, _) = live_table();
        let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let (scan, _, _) = descriptor_scan(state.value().snapshot(), table, storage);
        let region = Expr::Parameter { index: 0, data_type: rtdb_types::LogicalType::Scalar(rtdb_types::ScalarType::Binary) };
        let matching = |operation: &str| Expr::Call {
            name: "spatial_match".into(),
            args: vec![scan.columns[0].expression(), region.clone(), Expr::Literal(Value::Utf8("tagged-wkb-v1".into())),
                Expr::Literal(Value::Utf8(operation.into()))],
            return_type: rtdb_types::LogicalType::Scalar(rtdb_types::ScalarType::Bool),
        };
        let intersects = matching("intersects");

        assert!(matches!(spatial_ask(&scan, &intersects),
            Some(IndexAsk::Spatial { encoding: rtdb_types::SpatialGeometryEncoding::TaggedWkb, region: found, .. }) if found == &region));
        assert!(spatial_ask(&scan, &matching("disjoint")).is_none());
        assert!(spatial_ask(&scan, &Expr::unary(UnaryOp::Not, intersects)).is_none());
    }

    #[test]
    fn scan_admission_rejects_two_fixed_iid_scopes() {
        let (state, table, events) = live_table();
        let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let snapshot = state.value().snapshot();
        let (mut scan, execution, _) = descriptor_scan(snapshot.clone(), table, storage);
        scan.access.restrict([events[0].iid].into());
        let admit = |scan, restricted| ScanAdmission::normalize(
            scan, &execution.context.catalog, std::slice::from_ref(&snapshot), execution.parameters.evaluator(), restricted,
        );

        assert!(admit(scan.clone(), false).unwrap().fixed_iids);
        assert!(admit(scan, true).is_err());
    }

    #[tokio::test]
    async fn arrow_visibility_uses_the_candidate_cut_and_sql_predicate() {
        use crate::CandidateVerifier;


        let (state, table, events) = live_table();
        let snapshot = state.value().snapshot();
        let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let (mut scan, execution, memory) = descriptor_scan(snapshot.clone(), table, Arc::clone(&storage));
        scan.predicates.push(Expr::binary(rtdb_plan::BinaryOp::Gt, scan.columns[0].expression(), Expr::Literal(Value::I64(1))));
        let search_queries = SearchQueries::default();
        let constants = ExecutionConstants { execution: &execution, search_queries: &search_queries };
        let verifier = ScanVerifier { scan: &scan, execution: &execution, constants: &constants, pushdowns: None,
            partition: &snapshot, storage: &storage, canonical_entity_iids: false, counts: Default::default(), ranked_projection_memory: None };
        let unavailable = Iid([0xc0; 16]);
        let candidates = CandidateIids::from_sorted(&[events[0].iid, events[1].iid, unavailable], &memory).unwrap();
        let visible = verifier.retain_visible(&candidates).await.unwrap().unwrap();
        assert_eq!(visible.iter().collect::<Vec<_>>(), [events[1].iid]);
        assert_eq!(candidates.iter().collect::<Vec<_>>(), [events[0].iid, events[1].iid, unavailable]);
    }

    #[test]
    fn ranked_keys_follow_execution_types_and_selected_offsets() {
        use rtdb_query_columnar::{Column, SelectedColumn};
        use rtdb_query_scan::rank_cutoff::RankKey;

        let uuid = [42; 16];
        let values = [Value::U8(u8::MAX), Value::Null, Value::I16(-20), Value::Utf8("other".into()), Value::Binary(vec![0; 16]), Value::Uuid(uuid)];
        let logical = LogicalType::join_all(&values.iter().map(Value::logical_type).collect::<Vec<_>>());
        let field = Arc::new(rtdb_columnar::to_field("_id", &logical).unwrap());
        let array = rtdb_columnar::copy_array(&logical, &values).unwrap();
        let columns = Column::Selected(SelectedColumn::new(
            vec![Some((array, field, Some(logical), None)), None],
            Arc::new(vec![(0, 2), (0, 0), (0, 1), (0, 3), (0, 4), (1, 0), (0, 5)]),
        ));
        let actual = (0..6).map(|row| ranked_key(&columns, row, 1.0).unwrap().and_then(RankKey::integer_id)).collect::<Vec<_>>();
        assert_eq!(actual, [Some(-20), Some(-1), None, None, None, None]);
        let key = ranked_key(&columns, 6, 1.0).unwrap().unwrap();
        assert_eq!(key.integer_id(), None);
        assert_eq!(key.compare(RankKey::uuid(1.0, uuid)), std::cmp::Ordering::Equal);
        assert!(key.beats(RankKey::uuid(1.0, [43; 16])));
        for row in 2..6 {
            assert!(ranked_key(&columns, row, 1.0).unwrap().is_none());
        }

        let uri = LogicalType::Scalar(ScalarType::Uri);
        let unreadable = Column::Arrow {
            array: Arc::new(arrow_array::StringArray::from(vec!["not a URI"])),
            field: Arc::new(rtdb_columnar::to_field("_id", &uri).unwrap()),
            logical: Some(uri),
        };
        assert_eq!(ranked_key(&unreadable, 0, 1.0).unwrap_err(), unreadable.value(0).unwrap_err());
    }

    fn fixture_l0(live: &rtdb_fold::live::LiveIndex) -> TrieKey {
        let committed = live.latest_completed_tx().expect("the fixture has a committed cut");
        TrieKey::l0(rtdb_types::kernel::Pos(u64::try_from(committed.tx_id.0).unwrap())).unwrap()
    }

    fn live_table() -> (PartitionState, TableRef, Vec<StoredEvent>) {
        live_table_with_values((1..=3).map(Value::I64))
    }

    fn absorbed_fixture_snapshot(state: &PartitionState) -> Snapshot {
        let frozen = state.freeze().unwrap();
        let seed = state.snapshot().stats_seed();
        let metadata = frozen.tables().map(|(table, live)| {
            (table.clone(), live.block_metadata(seed).unwrap().0)
        }).collect();
        state.absorb(frozen.hi()).unwrap();
        let value = state.value();
        let catalog = value.table_catalog().fold(&metadata).unwrap();
        Snapshot::new(Arc::clone(value.trie_catalog()), Arc::new(catalog), Arc::clone(value.live()), value.snapshot().lineage_keys().clone())
    }

    fn live_table_with_values(values: impl IntoIterator<Item = Value>) -> (PartitionState, TableRef, Vec<StoredEvent>) {
        let state = PartitionState::empty(TrieConfig::new(1, 1).unwrap(), rtdb_testkit::keys::lineage_keys()).unwrap();
        let table = TableRef::new("public", "docs");
        let key = TransactionKey { tx_id: TxId(0), system_time: Timestamp(100) };
        let memory = MemoryBudget::new(1 << 20);
        let mut write = TransactionBuffer::new(state.value().snapshot(), key, memory).unwrap();
        let events = [0x00, 0x40, 0x80].into_iter().zip(values).enumerate().map(|(index, (prefix, value))| {
            StoredEvent { position: None,
                origin: None,
                commit_position: 0,
                entity_key: None,
                iid: Iid([prefix; 16]),
                system_from: key.system_time,
                valid_time: Interval::ALL,
                operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(index as i64 + 1)), ("v".into(), value)])),
                recency: None,
            }
        }).collect::<Vec<_>>();
        for event in &events {
            write.append(table.clone(), event.clone()).unwrap();
        }
        state.apply(&write.stage().unwrap()).unwrap();
        (state, table, events)
    }

    fn descriptor_scan(snapshot: Snapshot, table: TableRef, storage: Arc<BufferPool>) -> (Scan, Execution, Arc<MemoryBudget>) {
        let database = DatabaseSnapshot::from_read(rtdb_testkit::snapshot::over_bare_snapshot(snapshot), storage, crate::open_source);
        let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)]), false).unwrap();
        let binding = catalog.table(&QualifiedTable { database: "xtdb".into(), table }).unwrap().unwrap();
        let field = Field { id: ColumnId(0), name: "v".into(), qualifier: None, qualified_only: false, unnamed: false, data_type: binding.columns["v"].clone() };
        let scan = Scan {
            table: binding, columns: vec![field], valid_time: TemporalFilter::All, system_time: TemporalFilter::All,
            clamp_valid_time: false, access: rtdb_plan::ScanAccess::default(), predicates: Vec::new(), nullness: Default::default(),
        };
        let memory = MemoryBudget::new(1 << 24);
        let context = QueryContext::new(catalog, Arc::clone(&memory), Timestamp(100), "UTC", QueryOptions::default(), &CancellationToken::new()).unwrap();
        let execution = Execution {
            parameters: Arc::new(BoundParameters::infer(Vec::new(), &memory).unwrap()),
            outer: OuterRows::empty(&memory).unwrap(), context, bindings: None, analysis: None,
        };
        (scan, execution, memory)
    }

    #[tokio::test]
    async fn ordered_execution_uses_the_physical_access_choice() {
        use rtdb_plan::{OrderedTopK, Relation, RelationNode, ScanAccess, SortExpr};
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct IndexProbe(AtomicUsize);

        #[async_trait]
        impl crate::IndexAccess for IndexProbe {
            fn serves(&self, ask: &IndexAsk<'_>) -> crate::IndexSupport {
                match ask {
                    IndexAsk::Ordered(OrderedAsk::Window { .. }) => crate::IndexSupport::Captured,
                    _ => crate::IndexSupport::Unsupported,
                }
            }

            async fn narrow<'a>(&'a self, _: crate::ScanRequest<'a>, _: &IndexAsk<'_>) -> Result<Option<Narrowing<'a>>> {
                self.0.fetch_add(1, Ordering::Relaxed);
                Ok(None)
            }
        }

        let (state, table, _) = live_table();
        let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let (mut scan, mut execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
        let probe = Arc::new(IndexProbe(AtomicUsize::new(0)));
        execution.context = execution.context.with_indexes(Arc::from([Arc::clone(&probe) as Arc<dyn crate::IndexAccess>]));
        let order_by = vec![SortExpr { expr: scan.columns[0].expression(), descending: false, nulls_first: false }];
        let sorted = |scan| {
            let input = Arc::new(Relation::scan(scan).unwrap());
            Arc::new(Relation::new(input.schema().clone(), RelationNode::SortLimit {
                input, order_by: order_by.clone(), offset: None, fetch: Some(Expr::Literal(Value::I64(1))),
            }).unwrap())
        };
        let physical = rtdb_query_operators::lower(sorted(scan.clone()));
        let direct = rtdb_query_operators::EmittedRelation::emit(physical, &[], &memory, rtdb_plan::EmissionMode::Execution).unwrap();
        assert!(crate::operators::build_ordered_columns(direct, execution.clone(), vec![0]).await.unwrap().is_none());
        assert_eq!(probe.0.load(Ordering::Relaxed), 0);

        scan.access = ScanAccess::Ordered(OrderedTopK { order: order_by.clone(), residuals: vec![], distinct: false });
        let physical = rtdb_query_operators::lower(sorted(scan));
        let ordered = rtdb_query_operators::EmittedRelation::emit(physical, &[], &memory, rtdb_plan::EmissionMode::Execution).unwrap();
        assert!(crate::operators::build_ordered_columns(ordered, execution, vec![0]).await.unwrap().is_none());
        assert_eq!(probe.0.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn late_scan_reuses_all_passing_predicate_columns_and_their_charge() {
        let (state, table, _) = live_table();
        let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let (mut scan, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
        for (id, name) in [(1, "_valid_to"), (2, "_system_from")] {
            scan.columns.push(Field { id: ColumnId(id), name: name.into(), qualifier: None, qualified_only: false,
                unnamed: false, data_type: scan.table.scan_column_type(name) });
        }
        let time = Value::Timestamp { value: 100, unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) };
        let predicate = Expr::binary(BinaryOp::And,
            Expr::binary(BinaryOp::Gt, scan.columns[0].expression(), Expr::Literal(Value::I64(0))),
            Expr::binary(BinaryOp::GtEq, scan.columns[2].expression(), Expr::Literal(time.clone())),
        );
        let schema = Schema::new(scan.columns.clone()).unwrap();
        let predicates = Predicates::new(Arc::new(schema), vec![predicate].into());
        let cursor = ScanCursor::open(scan, execution.clone(), None).await.unwrap();
        let mut filtered = cursor.filtered(&predicates, execution).unwrap();
        let mut pages = Vec::new();
        while let Some(page) = filtered.next_batch().await.unwrap() { pages.push(page); }
        drop(filtered);

        let mut values = Vec::new();
        for page in pages {
            let payload = page.column_reservation(0);
            let timestamp = page.column_reservation(2);
            assert!(timestamp.backing().iter().any(|owner| Arc::ptr_eq(payload, owner)));
            assert!(!Arc::ptr_eq(page.column_reservation(0), page.column_reservation(1)));
            for row in 0..page.len {
                let Value::I64(value) = page.columns[0].value(row).unwrap() else { panic!("Expected i64 payload"); };
                values.push(value);
                assert_eq!(page.columns[1].value(row).unwrap(), Value::Null);
                assert_eq!(page.columns[2].value(row).unwrap(), time);
            }
        }
        values.sort_unstable();
        assert_eq!(values, [1, 2, 3]);
        assert_eq!(memory.used_bytes(), 0);
    }


    #[tokio::test]
    async fn a_covered_point_seeks_past_older_rows_in_the_live_merge() {
        let state = PartitionState::empty(TrieConfig::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
        let table = TableRef::new("public", "docs");
        let memory = MemoryBudget::new(1 << 27);
        let first = Iid([0; 16]);
        let second = Iid([1; 16]);
        for (tx_id, (system_time, rows)) in [
            (Timestamp(99), vec![(first, 1); 2048]),
            (Timestamp(100), vec![(first, 2), (second, 3)]),
        ].into_iter().enumerate() {
            let mut write = TransactionBuffer::new(state.value().snapshot(),
                TransactionKey { tx_id: TxId(tx_id as i64), system_time }, Arc::clone(&memory)).unwrap();
            for (iid, value) in rows {
                write.append(table.clone(), StoredEvent { position: None,
                    origin: None, commit_position: 0, entity_key: None, iid, system_from: system_time, valid_time: Interval::ALL,
                    operation: StoredOperation::Put(StructFields::from([("v".into(), Value::I64(value))])), recency: None,
                }).unwrap();
            }
            state.apply(&write.stage().unwrap()).unwrap();
        }
        let snapshot = state.value().snapshot();
        let store = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let (mut scan, execution, _) = descriptor_scan(snapshot, table, store);
        scan.system_time = TemporalFilter::Default;
        let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();
        let mut values = Vec::new();
        while let Some(page) = cursor.next_page().await.unwrap() {
            values.extend(page.rows().iter().map(|row| row.values[0].clone()));
        }
        values.sort_by_key(|value| match value { Value::I64(value) => *value, other => panic!("{other:?}") });
        assert_eq!(values, [Value::I64(2), Value::I64(3)]);
    }

    #[test]
    fn point_and_history_resolution_agree_on_fragment_bounds_and_disclosure() {
        let event = |system, lower, upper, op| EventHeader {
            position: None, iid: Iid([1; 16]), system_from: Timestamp(system), commit_position: 0,
            valid_time: Interval::from_micros(lower, upper).unwrap(), op,
        };
        let histories = [
            vec![event(30, 0, 100, EventOp::Put), event(20, 0, 30, EventOp::Put),
                event(20, 70, 100, EventOp::Delete), event(15, 50, 50, EventOp::Delete),
                event(10, 0, 100, EventOp::Put)],
            vec![event(30, 0, 100, EventOp::Erase), event(10, 0, 100, EventOp::Put)],
            vec![event(20, 0, 100, EventOp::Put), event(20, 0, 100, EventOp::Redacted),
                event(10, 0, 100, EventOp::Put)],
            vec![event(20, 40, 60, EventOp::Redacted), event(10, 0, 100, EventOp::Put)],
        ];
        let memory = MemoryBudget::new(1 << 20);
        for events in histories {
            for system in [9, 10, 19, 20, 29, 30] {
                for valid in [0, 29, 30, 49, 50, 69, 70, 99, 100] {
                    let bounds = TemporalBounds {
                        valid_time: Interval::at(Timestamp(valid)).unwrap(),
                        system_time: Interval::at(Timestamp(system)).unwrap(),
                    };
                    for clamp in [false, true] {
                        let mut history =
                            HistoryResolver::new_in(bounds, clamp, Arc::clone(&memory));
                        let expected: Result<Vec<_>> = events.iter().enumerate().try_fold(
                            Vec::new(),
                            |mut rows, (source, event)| {
                                history.resolve_fragments(event, |valid_time, system_time| {
                                    rows.push(ResolvedRow {
                                        source,
                                        valid_time,
                                        system_time,
                                    });
                                    Ok(())
                                })?;
                                Ok(rows)
                            },
                        );
                        let mut resolver = AsOfResolver::new(bounds, clamp).unwrap();
                        let mut resolve = || -> Result<Vec<ResolvedRow<usize>>> {
                            for (source, &event) in events.iter().enumerate() {
                                if let ControlFlow::Break(fragment) = resolver.resolve(event)? {
                                    return Ok(fragment.into_iter().map(|fragment| ResolvedRow {
                                        source, valid_time: fragment.valid_time, system_time: fragment.system_time,
                                    }).collect());
                                }
                            }
                            Ok(Vec::new())
                        };
                        assert_eq!(resolve(), expected, "{events:?} at {bounds:?}, clamp={clamp}");
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn a_range_predicate_selects_resolved_rows_before_copying_wide_payloads() {
        use rtdb_plan::Relation;

        let (state, table, events) = live_table_with_values([Value::I64(10), Value::I64(20), Value::Null]);
        let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(101) };
        let mut write = TransactionBuffer::new(state.value().snapshot(), key, MemoryBudget::new(1 << 28)).unwrap();
        write.append(table.clone(), StoredEvent {
            system_from: key.system_time,
            valid_time: Interval::from_micros(50, 150).unwrap(),
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::I64(1)), ("v".into(), Value::I64(90)), ("payload".into(), Value::Utf8("x".repeat(2 << 20))),
            ])),
            ..events[0].clone()
        }).unwrap();
        state.apply(&write.stage().unwrap()).unwrap();

        let store = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let (mut scan, mut execution, memory) = descriptor_scan(state.value().snapshot(), table, store);
        let memory = memory.scope_with_limit(1 << 19);
        execution.context = execution.context.execution_child_with_memory(Arc::clone(&memory));
        scan.valid_time = TemporalFilter::Default;
        let id = Field { id: ColumnId(1), name: "_id".into(), data_type: LogicalType::Scalar(ScalarType::I64), ..scan.columns[0].clone() };
        let payload = Field { id: ColumnId(2), name: "payload".into(), data_type: scan.table.columns["payload"].clone(), ..scan.columns[0].clone() };
        let value = scan.columns[0].expression();
        scan.columns.insert(0, id);
        scan.columns.push(payload);
        scan.predicates = vec![Expr::binary(BinaryOp::And,
            Expr::binary(BinaryOp::GtEq, value.clone(), Expr::Literal(Value::I64(10))),
            Expr::binary(BinaryOp::Lt, value, Expr::Literal(Value::I64(30))),
        )];

        for (system_time, expected) in [
            (TemporalFilter::Default, vec![(2, 20)]),
            (TemporalFilter::At(Expr::Literal(Value::Timestamp {
                value: 100, unit: TimeUnit::Microsecond, timezone: Some("UTC".into()),
            })), vec![(1, 10), (2, 20)]),
        ] {
            scan.system_time = system_time;
            let relation = Arc::new(Relation::scan(scan.clone()).unwrap());
            let runtime = rtdb_query_operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
            let mut cursor = crate::operators::build_columns(runtime, execution.clone()).await.unwrap().unwrap();
            let mut actual = Vec::new();
            while let Some(batch) = cursor.next_batch().await.unwrap() {
                for row in 0..batch.len {
                    let (Value::I64(id), Value::I64(value)) = (batch.columns[0].value(row).unwrap(), batch.columns[1].value(row).unwrap()) else {
                        panic!("The range scan should return the ID and its selected value");
                    };
                    assert_eq!(batch.columns[2].value(row).unwrap(), Value::Null);
                    actual.push((id, value));
                }
            }
            actual.sort_unstable();
            assert_eq!(actual, expected);
        }
    }

    #[tokio::test]
    async fn late_half_float_comparison_filters_the_visible_version() {
        let one = Value::F16(0x3c00);
        let (state, table, events) = live_table_with_values([one.clone(), one.clone(), Value::Null]);
        let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(101) };
        let mut write = TransactionBuffer::new(state.value().snapshot(), key, MemoryBudget::new(1 << 20)).unwrap();
        write.append(table.clone(), StoredEvent {
            system_from: key.system_time,
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::I64(1)), ("v".into(), Value::F16(0x4000)),
            ])),
            ..events[0].clone()
        }).unwrap();
        state.apply(&write.stage().unwrap()).unwrap();

        let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let (mut scan, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
        scan.columns.push(Field { id: ColumnId(1), name: "_id".into(), qualifier: None, qualified_only: false,
            unnamed: false, data_type: scan.table.scan_column_type("_id") });
        let schema = Schema::new(scan.columns.clone()).unwrap();
        let predicate = Expr::binary(BinaryOp::Eq, scan.columns[0].expression(), Expr::Literal(one.clone()));
        assert!(ScanFilter::new(&schema, &predicate, false, &memory).unwrap().is_some());
        let predicates = Predicates::new(Arc::new(schema), vec![predicate].into());
        for (at, expected) in [(100, vec![1, 2]), (101, vec![2])] {
            scan.system_time = TemporalFilter::At(Expr::Literal(Value::Timestamp {
                value: at, unit: TimeUnit::Microsecond, timezone: Some("UTC".into()),
            }));
            let input = ScanCursor::open(scan.clone(), execution.clone(), None).await.unwrap();
            let mut cursor = input.filtered(&predicates, execution.clone()).unwrap();
            let mut ids = Vec::new();
            while let Some(page) = cursor.next_batch().await.unwrap() {
                for row in 0..page.len {
                    assert_eq!(page.columns[0].value(row).unwrap(), one);
                    let Value::I64(id) = page.columns[1].value(row).unwrap() else { panic!("Expected a visible ID"); };
                    ids.push(id);
                }
            }
            ids.sort_unstable();
            assert_eq!(ids, expected);
        }
    }




    #[tokio::test]
    async fn arrow_search_ranked_verification_scores_the_resolved_payload() {
        use crate::CandidateVerifier;

        let (state, table, _) = live_table_with_values([Value::Utf8("open invoice".into())]);
        let snapshot = state.value().snapshot();
        let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let (mut scan, execution, _) = descriptor_scan(snapshot.clone(), table.clone(), Arc::clone(&storage));
        let query = rtdb_text::Query::parse("invoice");
        scan.predicates.push(Expr::Call { name: "match".into(), args: vec![
            scan.columns[0].expression(), Expr::Literal(Value::Utf8("invoice".into())),
        ], return_type: LogicalType::Scalar(ScalarType::Bool).maybe() });
        let bounds = bounds(&scan, &snapshot, &execution).await.unwrap();
        let search_queries = SearchQueries::default();
        let constants = &ExecutionConstants { execution: &execution, search_queries: &search_queries };
        let verifier = ScanVerifier { scan: &scan, execution: &execution, constants, pushdowns: None, partition: &snapshot, storage: &storage,
            canonical_entity_iids: false, counts: Default::default(), ranked_projection_memory: None };
        let source = snapshot.iter_segments(&table).next().unwrap().row(0).unwrap();
        let version = source.header().unwrap().version();
        let row = crate::ResolvedSearchRow { version, origin: None, location: crate::SearchRowLocation::Live(source), visibility: bounds };
        let scorer = rtdb_text::Scorer::new(query.clone(), None);
        let expected = scorer.bm25_arrow(&rtdb_text::Analyzer::Simple.analyze("open invoice"));
        let result = verifier.verify_ranked(&BTreeSet::from([version.iid]), Some(vec![row]), ColumnId(0), None, &scorer)
            .await.unwrap().unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].version(), version);
        assert_eq!(result[0].score().to_bits(), expected.to_bits());
    }

    /// A row resolved against a trie this snapshot does not read is re-read from the primary index,
    /// while a resolved row this snapshot holds under another version is a fault, not a reason to re-read.
    #[tokio::test]
    async fn arrow_search_ranked_verification_rereads_only_rows_the_snapshot_does_not_hold() {
        use crate::CandidateVerifier;

        let (state, table, _) = live_table_with_values([Value::Utf8("open invoice".into()), Value::Utf8("paid invoice".into())]);
        let snapshot = state.value().snapshot();
        let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let (mut scan, execution, _) = descriptor_scan(snapshot.clone(), table.clone(), Arc::clone(&storage));
        let query = rtdb_text::Query::parse("invoice");
        scan.predicates.push(Expr::Call { name: "match".into(), args: vec![
            scan.columns[0].expression(), Expr::Literal(Value::Utf8("invoice".into())),
        ], return_type: LogicalType::Scalar(ScalarType::Bool).maybe() });
        let bounds = bounds(&scan, &snapshot, &execution).await.unwrap();
        let search_queries = SearchQueries::default();
        let constants = &ExecutionConstants { execution: &execution, search_queries: &search_queries };
        let verifier = ScanVerifier { scan: &scan, execution: &execution, constants, pushdowns: None, partition: &snapshot, storage: &storage,
            canonical_entity_iids: false, counts: Default::default(), ranked_projection_memory: None };
        let segment = snapshot.iter_segments(&table).next().unwrap();
        let (first, second) = (segment.row(0).unwrap(), segment.row(1).unwrap());
        let version = first.header().unwrap().version();
        assert_ne!(second.header().unwrap().version(), version);
        let scorer = rtdb_text::Scorer::new(query, None);

        let replaced = crate::ResolvedSearchRow { version, origin: None, visibility: bounds,
            location: crate::SearchRowLocation::Persisted { trie: fixture_l0(state.value().live()), page: 0, row: 0 } };
        let reread = verifier.verify_ranked(&BTreeSet::from([version.iid]), Some(vec![replaced]), ColumnId(0), None, &scorer)
            .await.unwrap().unwrap();
        assert_eq!(reread.len(), 1);
        assert_eq!(reread[0].version(), version);

        let misplaced = crate::ResolvedSearchRow { version, origin: None, location: crate::SearchRowLocation::Live(second), visibility: bounds };
        let error = verifier.verify_ranked(&BTreeSet::from([version.iid]), Some(vec![misplaced]), ColumnId(0), None, &scorer)
            .await.err().expect("a misplaced row is refused");
        assert_eq!(error.code, "rtdb.query/search-row");
    }




    async fn assert_descriptor_lifetime(snapshot: Snapshot, table: TableRef, store: Arc<MemoryStore>, persisted: Option<usize>) {
        let metadata_charge = persisted.unwrap_or_default();
        let mut held = 0;
        let files_used = usize::from(persisted.is_some());
        let storage = Arc::new(BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock));
        let (scan, execution, memory) = descriptor_scan(snapshot, table, Arc::clone(&storage));
        let before_cursor = memory.used_bytes();
        let mut cursor = ScanCursor::open(scan.clone(), execution.clone(), None).await.unwrap();
        let cursor_open = memory.used_bytes();
        let candidate_extent = if files_used == 0 { 0 } else { std::mem::size_of::<&CatalogTrie>() + 256 };
        let selected_extent = if files_used == 0 { 0 } else { std::mem::size_of::<usize>() + 256 };
        let file_extent = if files_used == 0 { 0 } else { std::mem::size_of::<(PageReader, (ObjectKey, rtdb_keys::storage::cache::View))>() + 256 };
        let stack_extent = if files_used == 0 { 0 } else { 4 * std::mem::size_of::<MetadataVisit>() + 256 };
        if files_used != 0 {
            let pressure = memory.reserve(memory.limit_bytes() - cursor_open - (candidate_extent - 1)).unwrap();
            let retained = cursor_open + pressure.bytes();
            let error = cursor.next_page().await.err().unwrap();
            assert_eq!(error.code, "rtdb/memory-budget-exceeded");
            let expected = format!("Cannot reserve {candidate_extent} bytes from budget {} with {retained} retained", memory.limit_bytes());
            assert_eq!(error.message.as_deref(), Some(expected.as_str()));
            let partition = cursor.front_partition().unwrap();
            assert!(!partition.initialized());
            assert!(partition.file_count() == 0);
            assert!(partition.pages().is_empty());
            assert!(!partition.has_task_plan());
            assert!(partition.loaded_pages() == 0);
            assert!(partition.buffered_pages() == 0);
            assert_eq!(storage.retained_bytes(), 0);
            assert_eq!(memory.used_bytes(), retained);
            drop(pressure);
            assert_eq!(memory.used_bytes(), cursor_open);

            let summary_extent = std::mem::size_of::<PageSummary>() + 256;
            let selector_extent = 3 * (std::mem::size_of::<&PageSummary>() + 256);
            for (requested, earlier) in [
                (summary_extent, candidate_extent),
                (selector_extent, candidate_extent + summary_extent),
                (selected_extent, candidate_extent + summary_extent + selector_extent),
            ] {
                let pressure = memory.reserve(memory.limit_bytes() - cursor_open - earlier - requested + 1).unwrap();
                let retained = cursor_open + pressure.bytes() + earlier;
                let error = cursor.next_page().await.err().unwrap();
                let expected = format!("Cannot reserve {requested} bytes from budget {} with {retained} retained", memory.limit_bytes());
                assert_eq!(error.code, "rtdb/memory-budget-exceeded");
                assert_eq!(error.message.as_deref(), Some(expected.as_str()));
                let partition = cursor.front_partition().unwrap();
                assert!(!partition.initialized());
                assert!(partition.file_count() == 0);
                assert!(partition.pages().is_empty());
                assert!(!partition.has_task_plan());
                assert_eq!(storage.retained_bytes(), 0);
                assert_eq!(memory.used_bytes(), cursor_open + pressure.bytes());
            }
            assert_eq!(memory.used_bytes(), cursor_open);

            let headroom = candidate_extent + selected_extent + metadata_charge + file_extent - 1;
            let pressure = memory.reserve(memory.limit_bytes() - cursor_open - headroom).unwrap();
            let retained = cursor_open + pressure.bytes() + candidate_extent + selected_extent + metadata_charge;
            let error = cursor.next_page().await.err().unwrap();
            assert_eq!(error.code, "rtdb/memory-budget-exceeded");
            let expected = format!("Cannot reserve {file_extent} bytes from budget {} with {retained} retained", memory.limit_bytes());
            assert_eq!(error.message.as_deref(), Some(expected.as_str()));
            let partition = cursor.front_partition().unwrap();
            assert!(partition.file_count() == 0);
            assert!(partition.file_descriptor_bytes().is_none());
            assert!(!partition.has_task_plan());
            assert!(partition.loaded_pages() == 0);
            held = storage.retained_bytes();
            assert!(held > 0, "the pool holds the decoded metadata file");
            assert_eq!(memory.used_bytes(), cursor_open + pressure.bytes());
            drop((cursor, pressure));
            assert_eq!(memory.used_bytes(), before_cursor);
            cursor = ScanCursor::open(scan.clone(), execution.clone(), None).await.unwrap();
            assert_eq!(memory.used_bytes(), cursor_open);

            let previous_stack = 2 * std::mem::size_of::<MetadataVisit>() + 256;
            let headroom = candidate_extent + selected_extent + metadata_charge + file_extent + previous_stack + stack_extent - 1;
            let pressure = memory.reserve(memory.limit_bytes() - cursor_open - headroom).unwrap();
            let retained = cursor_open + pressure.bytes() + candidate_extent + selected_extent + metadata_charge + file_extent + previous_stack;
            let error = cursor.next_page().await.err().unwrap();
            assert_eq!(error.code, "rtdb/memory-budget-exceeded");
            let expected = format!("Cannot reserve {stack_extent} bytes from budget {} with {retained} retained", memory.limit_bytes());
            assert_eq!(error.message.as_deref(), Some(expected.as_str()));
            let partition = cursor.front_partition().unwrap();
            assert!(!partition.initialized());
            assert!(partition.file_count() == 0);
            assert!(partition.pages().is_empty());
            assert!(!partition.has_task_plan());
            assert!(partition.loaded_pages() == 0);
            assert!(partition.buffered_pages() == 0);
            assert_eq!(storage.retained_bytes(), held);
            assert_eq!(memory.used_bytes(), cursor_open + pressure.bytes());
            drop(pressure);
            assert_eq!(memory.used_bytes(), cursor_open);
        }
        let old_extent = 2 * std::mem::size_of::<Page>() + 256;
        let replacement_extent = 4 * std::mem::size_of::<Page>() + 256;
        let headroom = candidate_extent + selected_extent + metadata_charge + file_extent + stack_extent + old_extent + replacement_extent - 1;
        let pressure = memory.reserve(memory.limit_bytes() - cursor_open - headroom).unwrap();
        let retained_at_growth = cursor_open + pressure.bytes() + candidate_extent + selected_extent + metadata_charge + file_extent + stack_extent + old_extent;
        let error = cursor.next_page().await.err().unwrap();
        assert_eq!(error.code, "rtdb/memory-budget-exceeded");
        let expected = format!("Cannot reserve {replacement_extent} bytes from budget {} with {retained_at_growth} retained", memory.limit_bytes());
        assert_eq!(error.message.as_deref(), Some(expected.as_str()));
        let partition = cursor.front_partition().unwrap();
        assert!(partition.pages().is_empty());
        assert!(partition.page_descriptor_bytes().is_none());
        assert!(!partition.has_task_plan());
        assert!(partition.loaded_pages() == 0);
        assert!(partition.file_count() == 0);
        assert!(partition.file_descriptor_bytes().is_none());
        assert_eq!(storage.retained_bytes(), held);
        assert_eq!(memory.used_bytes(), cursor_open + pressure.bytes());
        drop((cursor, pressure));
        assert_eq!(memory.used_bytes(), before_cursor);

        if files_used != 0 {
            let mut cursor = ScanCursor::open(scan.clone(), execution.clone(), None).await.unwrap();
            let partition = cursor.front_partition_mut().unwrap();
            partition.initialize().await.unwrap();
            let plan_memory = MemoryBudget::new(memory.limit_bytes());
            let plan = ScanTaskPlan::new(partition.pages().iter().map(|page| PageRange { lower: page.lower, upper: page.upper }), &plan_memory).unwrap();
            assert_eq!(memory.used_bytes(), cursor_open + file_extent + replacement_extent + plan_memory.used_bytes());
            drop(plan);
            drop(partition.take_task_plan().unwrap());
            assert_eq!(memory.used_bytes(), cursor_open + file_extent + replacement_extent);
            drop(cursor);
            assert_eq!(memory.used_bytes(), before_cursor);
        }

        let mut cursor = ScanCursor::open(scan, execution.clone(), None).await.unwrap();
        assert_eq!(memory.used_bytes(), cursor_open);
        let mut rows = Vec::new();
        while let Some(page) = cursor.next_page().await.unwrap() {
            let partition = cursor.front_partition().unwrap();
            assert_eq!(partition.file_count(), files_used);
            assert_eq!(partition.file_descriptor_bytes().unwrap_or(0), file_extent);
            assert_eq!(partition.pages().len(), 3);
            assert_eq!(partition.page_descriptor_bytes(), Some(replacement_extent));
            rows.extend(page.rows().iter().map(|row| row.values[0].clone()));
        }
        assert_eq!(rows, [Value::I64(1), Value::I64(2), Value::I64(3)]);
        let counts = cursor.scan_counts().unwrap();
        assert_eq!(counts.files_used, files_used as u64);
        assert_eq!((counts.pages_used, counts.rows_read), (3, 3));
        assert!(cursor.parts.is_empty());
        assert_eq!(memory.used_bytes(), cursor_open);
        drop(cursor);
        assert_eq!(memory.used_bytes(), before_cursor);
        drop(execution);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn live_page_descriptors_admit_growth_and_release_on_partition_close() {
        let (state, table, _) = live_table();
        let snapshot = state.value().snapshot();
        let segments = snapshot.segments(&table);
        assert_eq!(segments.len(), 1);
        assert_eq!(segments[0].trie().leaves().len(), 3);
        assert!(snapshot.trie_entries(&table).is_empty());
        assert_descriptor_lifetime(snapshot, table, Arc::new(MemoryStore::default()), None).await;
    }

    fn catalogued<'a>(request: &crate::ScanRequest<'a>, trie: &TrieKey) -> &'a CatalogTrie {
        request.snapshot.trie_catalog().trie(&request.scan.table.name.table, trie).expect("the fixture catalogues its trie")
    }

    async fn persisted_page_fixture() -> (PartitionState, TableRef, Vec<StoredEvent>, Arc<MemoryStore>, usize) {
        persisted_pages(false).await
    }

    #[tokio::test]
    async fn a_published_trie_is_read_under_its_descriptor_object_names() {
        use rtdb_format::log::proto::publication;
        use rtdb_types::object_keys::PhysicalObjectName;

        let (state, table, events, store, _) = persisted_page_fixture().await;
        let snapshot = state.value().snapshot();
        let slug = snapshot.table_entry(&table).unwrap().slug.clone();
        let keyed = snapshot.trie_entries(&table).into_iter().find(|trie| trie.key.level() == 0).unwrap().clone();
        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
        let object = |sequence, length| Some(publication::PhysicalObject { sealed: None,
            name: Some(PhysicalObjectName { sequence, ..producer }.history_name().into()), sha256: Some(vec![0; 32]), length, version: None,
        });
        let data = store.read_object(&keyed.data_key(&slug).unwrap(), ObjectRead::Whole).await.unwrap();
        let metadata = store.read_object(&keyed.metadata_key(&slug).unwrap(), ObjectRead::Whole).await.unwrap();
        let published = CatalogTrie::published(&publication::File {
            data: object(1, Some(data.len() as u64)), metadata: object(2, None), trie_key: Some(keyed.key.to_string()), ..Default::default()
        }).unwrap();
        store.put(&published.data_key(&slug).unwrap(), data.to_vec().into()).await.unwrap();
        store.put(&published.metadata_key(&slug).unwrap(), metadata.to_vec().into()).await.unwrap();
        store.delete(&keyed.data_key(&slug).unwrap()).await.unwrap();
        store.delete(&keyed.metadata_key(&slug).unwrap()).await.unwrap();
        let storage = Arc::new(BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock));
        let (_, execution, _) = descriptor_scan(snapshot, table, Arc::clone(&storage));
        let context = execution.context.as_ref();
        let expected: Vec<_> = events.iter().map(|event| event.iid).collect();

        let mut iids = Vec::new();
        assert_eq!(visit_trie_iids(context, Arc::clone(&storage), &slug, &published, 3, |iid| { iids.push(iid); Ok(()) }).await.unwrap(), Some(3));
        assert_eq!(iids, expected);
        let (lower, upper) = (*expected.iter().min().unwrap(), *expected.iter().max().unwrap());
        use rtdb_fold::persisted::{trie_events_in, EventSelection};
        let mut routed = Vec::new();
        trie_events_in(&storage, &context.memory, &context.cancellation, &slug, &published, EventSelection::Span(lower, upper), None,
            |event| { routed.push(event.iid); Ok(()) }).await.unwrap();
        routed.sort();
        let mut sorted = expected.clone();
        sorted.sort();
        assert_eq!(routed, sorted, "a point read routes through the metadata file under its published name");

        let identity_column = ["_id".to_owned()];
        let mut identities = Vec::new();
        trie_events_in(&storage, &context.memory, &context.cancellation, &slug, &published, EventSelection::Span(lower, upper), Some(&identity_column),
            |event| {
                let StoredOperation::Put(cells) = event.operation else { panic!("a fixture row"); };
                assert_eq!(cells.len(), 1);
                assert!(cells.get("_id").is_some());
                identities.push(event.iid);
                Ok(())
            }).await.unwrap();
        identities.sort();
        assert_eq!(identities, sorted, "projecting just identity nominates the same stored rows");
        let selected = [sorted[0], sorted[2]];
        let mut matched = Vec::new();
        trie_events_in(&storage, &context.memory, &context.cancellation, &slug, &published, EventSelection::Selected(&selected), None,
            |event| { matched.push(event.iid); Ok(()) }).await.unwrap();
        matched.sort();
        assert_eq!(matched, selected);
    }

    #[tokio::test]
    async fn spatial_arrow_trie_fallback_visits_iids_and_counts_persisted_events() {
        let (state, table, events, store, _) = persisted_page_fixture().await;
        let snapshot = state.value().snapshot();
        let slug = snapshot.table_entry(&table).unwrap().slug.clone();
        let trie = snapshot.trie_entries(&table).into_iter().find(|trie| trie.key.level() == 0).unwrap().clone();
        let storage = Arc::new(BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock));
        let (_, execution, _) = descriptor_scan(snapshot, table, Arc::clone(&storage));
        let context = execution.context.as_ref();
        let mut iids = Vec::new();
        let rows = visit_trie_iids(context, Arc::clone(&storage), &slug, &trie, 3, |iid| {
            iids.push(iid);
            Ok(())
        }).await.unwrap();
        assert_eq!(rows, Some(3));
        assert_eq!(iids, events.iter().map(|event| event.iid).collect::<Vec<_>>());
        assert_eq!(trie_row_count_up_to(context, Arc::clone(&storage), &slug, &trie, 3).await.unwrap(), Some(3));
        assert_eq!(trie_row_count_up_to(context, storage, &slug, &trie, 2).await.unwrap(), None);
    }

    #[tokio::test]
    async fn spatial_iid_nomination_admits_wide_pages_and_refuses_over_limit_before_reading_body() {
        let (state, table, mut events) = live_table();
        let captured = state.value();
        let snapshot = captured.snapshot();
        let slug = snapshot.table_entry(&table).unwrap().slug.clone();
        let trie = CatalogTrie::notification(fixture_l0(captured.live()), 0, None).unwrap();
        let key = trie.data_key(&slug).unwrap();
        for (index, event) in events.iter_mut().enumerate() {
            let StoredOperation::Put(document) = &mut event.operation else { panic!("Expected a put") };
            let payload = if index == 0 { "small".into() } else { "payload".repeat(64 << 10) };
            document.insert("v".into(), Value::Utf8(payload));
        }
        let fields = StructFields::from([
            ("_id".into(), LogicalType::Scalar(ScalarType::I64)),
            ("v".into(), LogicalType::Scalar(ScalarType::Utf8)),
        ]);
        let pages = [&events[..1], &events[1..]].map(|events| {
            build_event_batch(events, Some(fields.clone()), Some(rtdb_types::RunEndWidth::I32)).unwrap()
        });
        let data = write_file(pages[0].schema_ref(), &pages).unwrap();
        let store = Arc::new(MemoryStore::default());
        store.put(&key, data.into()).await.unwrap();
        let storage = Arc::new(BufferPool::new(store.clone(), 128 << 20, &rtdb_testkit::TestHostClock));
        let (_, execution, _) = descriptor_scan(snapshot, table, Arc::clone(&storage));
        let mut context = execution.context.as_ref().clone();
        context.memory = MemoryBudget::new(256 << 10);
        let mut iids = Vec::new();
        let mut visit = |iid| { iids.push(iid); Ok(()) };

        let small_pool = Arc::new(BufferPool::new(store, 128 << 10, &rtdb_testkit::TestHostClock));
        assert_eq!(visit_trie_iids(&context, Arc::clone(&small_pool), &slug, &trie, 2, &mut visit).await.unwrap(), None);
        assert_eq!(visit_trie_iids(&context, small_pool, &slug, &trie, 3, &mut visit).await.unwrap_err().code,
            "rtdb.storage/memory-limit");

        assert_eq!(visit_trie_iids(&context, Arc::clone(&storage), &slug, &trie, 3, &mut visit).await.unwrap(), Some(3));
        let mut reader = PageReader::new(&storage, key.clone());
        let warmup = MemoryBudget::new(16 << 20);
        let layout = Arc::clone(&reader.open(&warmup).await.unwrap().layout);
        assert!(layout.cached_builder_bound().is_none());
        let builder_bound = layout.add_builder_bound(0).unwrap();
        for page in 0..2 {
            let (batch, charged) = reader.decode_scan_page(page, &warmup, None, Vec::new).await.unwrap();
            assert_eq!(layout.cached_builder_bound(), Some(Some(builder_bound)));
            let bound = charged.unwrap().bytes();
            if page == 1 { assert!(bound > context.memory.limit_bytes()); }
            assert!(crate::open_source(&storage).cache_page(&key, page, Arc::new(ScanPage { batch, bound })));
        }

        assert_eq!(visit_trie_iids(&context, Arc::clone(&storage), &slug, &trie, 2, &mut visit).await.unwrap(), None);
        assert_eq!(visit_trie_iids(&context, storage, &slug, &trie, 3, &mut visit).await.unwrap(), Some(3));
        assert_eq!(iids, [0, 0, 0, 1, 2, 0, 0, 1, 2].map(|index| events[index].iid));
        assert_eq!(context.memory.used_bytes(), 0);
    }

    /// Persists one page per event; `misplaced` writes the second event's page in the first one's place too.
    async fn persisted_pages(misplaced: bool) -> (PartitionState, TableRef, Vec<StoredEvent>, Arc<MemoryStore>, usize) {
        persisted_pages_with_directory(misplaced, false).await
    }

    async fn persisted_pages_with_directory(misplaced: bool, publish_directory: bool) -> (PartitionState, TableRef, Vec<StoredEvent>, Arc<MemoryStore>, usize) {
        let (state, table, events) = live_table();
        let captured = state.value();
        let table_entry = captured.table_catalog().entry(&table).unwrap();
        let trie = fixture_l0(captured.live());
        let put_fields = captured.live().tables()[&table].column_types().clone();
        let mut builder = MetadataBuilder::new(false, false, rtdb_testkit::keys::stats_seed());
        let mut children = [None; 4];
        let mut pages = Vec::new();
        for (slot, event) in children.iter_mut().zip(&events) {
            let page = build_event_batch(std::slice::from_ref(event), Some(put_fields.clone()), None).unwrap();
            *slot = Some(builder.write_leaf(&page).unwrap());
            pages.push(page);
        }
        builder.write_iid_branch(children).unwrap();
        let (metadata, statistics) = builder.finish().unwrap();
        if misplaced { pages[0] = pages[1].clone(); }
        let data = write_file(pages[0].schema().as_ref(), &pages).unwrap();
        let probe = MemoryBudget::new(1 << 24);
        let (meta, run_index) = if publish_directory {
            let directory = PageDirectory::capture(&mut Cursor::new(data.as_slice()), &probe).unwrap();
            let (bytes, index) = metadata.write_run_index(&directory, Vec::new()).unwrap();
            (bytes, Some(index))
        } else { (metadata.write().unwrap(), None) };
        let opened = MetadataFile::read_reserved(Cursor::new(meta.clone()), run_index.as_ref().map(|index| (index, meta.len() as u64)), &probe).unwrap();
        let metadata_charge = opened.reservation.bytes();
        drop(opened);
        assert_eq!(probe.used_bytes(), 0);

        let store = Arc::new(MemoryStore::default());
        let mut addition = CatalogTrie::notification(trie.clone(), data.len() as i64, Some(statistics)).unwrap();
        if publish_directory {
            addition.metadata_file_size = Some(meta.len() as u64);
            addition.run_index = run_index;
        }
        let nascent = CatalogTrie::notification("l01-r20200101-b00".parse().unwrap(), 0, None).unwrap();
        store.put(&ObjectKey::new(table_entry.slug.metadata_key(&trie)).unwrap(), meta.into()).await.unwrap();
        store.put(&ObjectKey::new(table_entry.slug.data_key(&trie)).unwrap(), data.into()).await.unwrap();
        state.add_tries(&BTreeMap::from([(table.clone(), vec![addition, nascent])]), Timestamp(200)).unwrap();
        (state, table, events, store, metadata_charge)
    }

    #[tokio::test]
    async fn cold_sparse_projection_skips_uncacheable_put_children_and_keeps_arrow_lists() {
        let values = (1..=3).map(|n| Value::Struct(StructFields::from([
            ("set".into(), Value::Set(vec![Value::I64(n)])),
            ("pair".into(), Value::FixedSizeList(vec![Value::I64(n), Value::I64(-n)].into())),
        ]))).collect::<Vec<_>>();
        let (state, table, mut events) = live_table_with_values(values.clone());
        for event in &mut events {
            let StoredOperation::Put(document) = &mut event.operation else { panic!("Expected a put") };
            document.insert("unselected".into(), Value::Utf8("x".repeat(128 << 10)));
        }
        let captured = state.value();
        let table_entry = captured.table_catalog().entry(&table).unwrap();
        let trie = fixture_l0(captured.live());
        let mut put_fields = captured.live().tables()[&table].column_types().clone();
        put_fields.insert("unselected".into(), LogicalType::Scalar(ScalarType::Utf8));
        let page = build_event_batch(&events, Some(put_fields), None).unwrap();
        let mut metadata = MetadataBuilder::new(false, false, rtdb_testkit::keys::stats_seed());
        metadata.write_leaf(&page).unwrap();
        let (metadata, statistics) = metadata.finish().unwrap();
        let data = write_file(page.schema().as_ref(), &[page]).unwrap();
        let memory = MemoryBudget::new(1 << 20);
        let file = rtdb_format::ipc::inspect_file(&mut Cursor::new(data.as_slice())).unwrap();
        assert!(file.page_decoding_bounds[0] > memory.limit_bytes());
        let addition = CatalogTrie::notification(trie.clone(), data.len() as i64, Some(statistics)).unwrap();
        let store = Arc::new(MemoryStore::default());
        store.put(&ObjectKey::new(table_entry.slug.metadata_key(&trie)).unwrap(), metadata.write().unwrap().into()).await.unwrap();
        let key = ObjectKey::new(table_entry.slug.data_key(&trie)).unwrap();
        store.put(&key, data.into()).await.unwrap();
        let nascent = CatalogTrie::notification("l01-r20200101-b00".parse().unwrap(), 0, None).unwrap();
        state.add_tries(&BTreeMap::from([(table.clone(), vec![addition, nascent])]), Timestamp(200)).unwrap();
        let storage = Arc::new(BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock));
        let (mut scan, mut execution, _) = descriptor_scan(absorbed_fixture_snapshot(&state), table, Arc::clone(&storage));
        Arc::make_mut(&mut execution.context).memory = Arc::clone(&memory);
        scan.access.restrict([events[0].iid, events[2].iid].into());
        let logical = scan.columns[0].data_type.clone();
        let field = rtdb_columnar::to_field("v", &logical).unwrap();
        let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();

        let batch = cursor.next_batch().await.unwrap().unwrap();
        let selected = &batch.columns[0];
        assert!(matches!(selected, rtdb_query_columnar::Column::Selected(_)));
        let (result, _scratch) = rtdb_query_columnar::relayout_output(selected, &logical, &field, &memory).unwrap().unwrap();

        assert_eq!(result.len(), 2);
        let structs = result.as_any().downcast_ref::<arrow_array::StructArray>().unwrap();
        assert!(structs.column(0).as_any().is::<arrow_array::ListArray>());
        assert!(structs.column(1).as_any().is::<arrow_array::FixedSizeListArray>());
        for (row, expected) in [&values[0], &values[2]].into_iter().enumerate() {
            assert_eq!(rtdb_columnar::read_value(&field, result.as_ref(), row).unwrap(), *expected);
        }
        assert!(cursor.next_batch().await.unwrap().is_none());
        let counts = cursor.scan_counts().unwrap();
        assert_eq!((counts.files_used, counts.pages_used, counts.rows_read), (1, 1, 3));
        assert!(crate::open_source(&storage).cached_page(&key, 0).is_none());
    }

    #[tokio::test]
    async fn fts_arrow_point_scan_gathers_the_selected_persisted_event() {
        use crate::{ResolvedSearchRow, IndexAccess, ScanRequest, SearchRowLocation};

        struct Point { trie: TrieKey, version: rtdb_types::RowVersion }
        #[async_trait]
        impl IndexAccess for Point {
            fn serves(&self, ask: &IndexAsk<'_>) -> crate::IndexSupport {
                match ask {
                    IndexAsk::Points(_) => crate::IndexSupport::Snapshot,
                    _ => crate::IndexSupport::Unsupported,
                }
            }

            async fn narrow<'a>(&'a self, request: ScanRequest<'a>, ask: &IndexAsk<'_>) -> Result<Option<Narrowing<'a>>> {
                let IndexAsk::Points(keys) = ask else { return Ok(None); };
                assert_eq!(keys.iter().copied().collect::<Vec<_>>(), [self.version.iid]);
                Ok(Some(Narrowing::Rows(RowNarrowing::Points(vec![ResolvedSearchRow { version: self.version, origin: None, visibility: request.bounds,
                    location: SearchRowLocation::Persisted { trie: self.trie.clone(), page: 1, row: 0 } }]))))
            }
        }

        let (state, table, events, store, _) = persisted_page_fixture().await;
        let storage = Arc::new(BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock));
        let snapshot = state.value().snapshot();
        let trie = snapshot.trie_catalog().iter_tries(&table).find(|trie| trie.state == TrieState::Live).unwrap().key.clone();
        let (mut scan, mut execution, _) = descriptor_scan(snapshot, table, storage);
        let version = events[1].header().version();
        scan.access.restrict([version.iid].into());
        scan.valid_time = TemporalFilter::Default;
        scan.system_time = TemporalFilter::Default;
        execution.context = execution.context.clone().with_indexes(Arc::from([Arc::new(Point { trie, version }) as Arc<dyn IndexAccess>]));
        let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();
        assert!(matches!(cursor.parts.front(), Some(ScanPart::Resolved(_))));
        let page = cursor.next_batch().await.unwrap().unwrap();
        assert_eq!(page.len, 1);
        assert_eq!(page.columns[0].value(0).unwrap(), Value::I64(2));
    }

    struct ScanStore {
        inner: Arc<MemoryStore>,
        data: ObjectKey,
        ranged: bool,
        shares_plaintext: bool,
        reject_data_head: bool,
        reads: std::sync::Mutex<Vec<Range<u64>>>,
    }

    #[async_trait]
    impl rtdb_store::ObjectStore for ScanStore {
        async fn head(&self, key: &ObjectKey) -> StorageResult<StoredObject> {
            assert!(!self.reject_data_head || key != &self.data);
            self.inner.head(key).await
        }
        async fn read_object(&self, key: &ObjectKey, read: ObjectRead<'_>) -> StorageResult<Bytes> {
            match read {
                ObjectRead::Whole | ObjectRead::Sealed(_) | ObjectRead::Fresh => self.read_object(key, ObjectRead::Range(0..self.head(key).await?.size)).await,
                ObjectRead::Expecting(sha256) => rtdb_store::read_expecting(self, key, sha256).await,
                ObjectRead::FreshExact(length) => rtdb_store::read_fresh_exact(self, key, length).await,
                ObjectRead::Range(range) => {
                    if key == &self.data { self.reads.lock().unwrap().push(range.clone()); }
                    self.inner.read_object(key, ObjectRead::Range(range)).await
                }
            }
        }
        async fn get_tagged(&self, key: &ObjectKey) -> StorageResult<Option<(bytes::Bytes, rtdb_store::Tag)>> {
            self.inner.get_tagged(key).await
        }
        async fn put_if(&self, key: &ObjectKey, bytes: Bytes, precondition: rtdb_store::Condition) -> StorageResult<rtdb_store::PutOutcome> { self.inner.put_if(key, bytes, precondition).await }
        async fn put_file(&self, key: &ObjectKey, path: &std::path::Path) -> StorageResult<()> { self.inner.put_file(key, path).await }
        async fn list(&self, directory: Option<&ObjectKey>) -> StorageResult<Vec<StoredObject>> { self.inner.list(directory).await }
        async fn delete(&self, key: &ObjectKey) -> StorageResult<()> { self.inner.delete(key).await }
    }

    #[async_trait]
    impl ObjectStore for ScanStore {
        fn reserved_reads(&self) -> &dyn ReservedReads { self }
        fn into_reserved_reads(self: std::sync::Arc<Self>) -> std::sync::Arc<dyn ReservedReads> { self }
        async fn put_unit(&self, name: &rtdb_keys::UnitName, _form: rtdb_columnar::page_layout::ObjectForm, bytes: Bytes) -> rtdb_types::store::Result<rtdb_keys::storage::StoredUnit> { rtdb_keys::storage::raw_unit::put(self, name, bytes).await }
        async fn put_unit_file(&self, name: &rtdb_keys::UnitName, _form: rtdb_columnar::page_layout::ObjectForm, source: &std::path::Path) -> rtdb_types::store::Result<rtdb_keys::storage::StoredUnit> { rtdb_keys::storage::raw_unit::put_file(self, name, source).await }
    }

    impl ReservedReads for ScanStore {
        fn supports_scan_ranges(&self, key: &ObjectKey) -> bool { key != &self.data || self.ranged }
        fn permits_shared_read_cache(&self) -> bool { self.shares_plaintext && self.inner.reserved_reads().permits_shared_read_cache() }
    }

    #[tokio::test]
    async fn a_cold_point_scan_returns_arrow_after_reading_the_selected_page() {
        let (state, table, events, store, _) = persisted_page_fixture().await;
        let data = store.list(None).await.unwrap().into_iter()
            .find(|object| object.key.as_str().contains("/data/")).unwrap().key;
        let bytes = store.read_object(&data, ObjectRead::Whole).await.unwrap();
        let tail = bytes.len() - 10;
        let footer = tail - arrow_ipc::reader::read_footer_length(bytes[tail..].try_into().unwrap()).unwrap();
        let decoder = PageDecoder::from_footer(&bytes[footer..tail], footer as u64, None).unwrap();
        for ranged in [true, false] {
            let store = Arc::new(ScanStore { inner: Arc::clone(&store), data: data.clone(), ranged, shares_plaintext: true, reject_data_head: false, reads: Default::default() });
            let storage = Arc::new(BufferPool::new(store.clone(), 1 << 20, &rtdb_testkit::TestHostClock));
            let (mut scan, execution, _) = descriptor_scan(state.value().snapshot(), table.clone(), storage);
            scan.access.restrict([events[1].iid].into());
            let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();
            let page = cursor.next_batch().await.unwrap().unwrap();
            let [rtdb_query_columnar::Column::Arrow { array, .. }] = page.columns.as_slice() else {
                panic!("Expected a projected Arrow column");
            };
            let values = array.as_any().downcast_ref::<arrow_array::Int64Array>().unwrap();
            assert_eq!(values.values().as_ref(), &[2]);
            assert_eq!(page.len, 1);
            assert!(cursor.next_batch().await.unwrap().is_none());

            let expected = if ranged {
                vec![tail as u64..bytes.len() as u64, footer as u64..tail as u64, decoder.page_range(1).unwrap()]
            } else {
                vec![0..bytes.len() as u64]
            };
            assert_eq!(*store.reads.lock().unwrap(), expected);
        }
    }

    #[tokio::test]
    async fn published_page_directory_opens_cold_point_and_dense_scans_directly() {
        let (state, table, events, inner, _) = persisted_pages_with_directory(false, true).await;
        let data = inner.list(None).await.unwrap().into_iter()
            .find(|object| object.key.as_str().contains("/data/")).unwrap().key;
        let bytes = inner.read_object(&data, ObjectRead::Whole).await.unwrap();
        let tail = bytes.len() - 10;
        let footer = tail - arrow_footer_length(&bytes[tail..]).unwrap();
        let decoder = PageDecoder::from_footer(&bytes[footer..tail], footer as u64, None).unwrap();

        for point in [true, false] {
            let observed = Arc::new(ScanStore { inner: Arc::clone(&inner), data: data.clone(), ranged: true, shares_plaintext: true,
                reject_data_head: true, reads: Default::default() });
            let storage = Arc::new(BufferPool::new(observed.clone(), 1 << 20, &rtdb_testkit::TestHostClock));
            let (mut scan, execution, _) = descriptor_scan(state.value().snapshot(), table.clone(), storage);
            if point { scan.access.restrict([events[1].iid].into()); }
            let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();
            let mut rows = 0;
            while let Some(page) = cursor.next_batch().await.unwrap() { rows += page.len; }
            assert_eq!(rows, if point { 1 } else { events.len() });
            let reads = observed.reads.lock().unwrap();
            if point { assert_eq!(reads.as_slice(), [decoder.page_range(1).unwrap()]); }
            else {
                assert_eq!(reads.len(), events.len());
                assert!(reads.iter().all(|range| range.end <= footer as u64));
            }
        }
    }

    #[tokio::test]
    async fn run_index_point_reads_only_the_prefix_and_reuses_it_for_gathering() {
        let (state, table, events, inner, _) = persisted_pages_with_directory(false, true).await;
        let snapshot = state.value().snapshot();
        let record = snapshot.trie_catalog().iter_tries(&table).find(|trie| trie.state == TrieState::Live).unwrap();
        let index = record.run_index.unwrap();
        let key = ObjectKey::new(snapshot.table_entry(&table).unwrap().slug.metadata_key(&record.key)).unwrap();
        let observed = Arc::new(ScanStore { inner: Arc::clone(&inner), data: key.clone(), ranged: true, shares_plaintext: true,
            reject_data_head: true, reads: Default::default() });
        let storage = Arc::new(BufferPool::new(observed.clone(), 8 << 20, &rtdb_testkit::TestHostClock));
        let (scan, execution, memory) = descriptor_scan(snapshot.clone(), table, storage.clone());
        let constants = ExecutionConstants { execution: &execution, search_queries: &SearchQueries::default() };
        let verifier = ScanVerifier { scan: &scan, execution: &execution, constants: &constants, pushdowns: None,
            partition: &snapshot, storage: &storage, canonical_entity_iids: false, counts: Default::default(), ranked_projection_memory: None };
        let at = Interval::at(Timestamp(150)).unwrap();
        let keys = [events[1].iid].into();
        let slug = &snapshot.table_entry(&scan.table.name.table).unwrap().slug;
        let request = crate::ScanRequest { database: "xtdb", scan: &scan, candidate_iids: None, snapshot: &snapshot,
            storage: &storage, bounds: TemporalBounds { valid_time: at, system_time: at }, memory: &memory,
            current_time: execution.context.current_time, cancellation: &execution.context.cancellation,
            constants: &constants, verifier: &verifier, read: execution.context.catalog.database("xtdb").unwrap() };
        assert_eq!(primary_point_events(&request, slug, record, Some(IidScope::Set(&keys)), 0, false, None,
            |_, _| panic!("An over-budget page must not be opened")).await.unwrap(), None);
        let rows = crate::table_point_rows(&request, &keys).await.unwrap().unwrap();
        let columns = verifier.gather_search_rows(&scan, &rows, None, None).await.unwrap();
        assert_eq!(columns.columns[0].value(0).unwrap(), Value::I64(2));
        assert_eq!(observed.reads.lock().unwrap().as_slice(), [0..u64::from(index.prefix_length)]);

        let original = inner.read_object(&key, ObjectRead::Whole).await.unwrap();
        let mut damaged = original.to_vec();
        damaged[0] ^= 1;
        inner.delete(&key).await.unwrap();
        inner.put(&key, damaged.into()).await.unwrap();
        let storage = Arc::new(BufferPool::new(observed, 8 << 20, &rtdb_testkit::TestHostClock));
        assert!(read_point_directory(&storage, &key, Some(record), &memory).await.is_err(), "a prefix without its magic is refused");
    }

    #[tokio::test]
    async fn a_point_reuses_its_projected_page_without_a_shared_plaintext_cache() {
        let (state, table, events, inner, _) = persisted_pages_with_directory(false, true).await;
        let snapshot = state.value().snapshot();
        let data = inner.list(None).await.unwrap().into_iter()
            .find(|object| object.key.as_str().contains("/data/")).unwrap().key;
        let observed = Arc::new(ScanStore { inner, data, ranged: true, shares_plaintext: false,
            reject_data_head: true, reads: Default::default() });
        let storage = Arc::new(BufferPool::new(observed.clone(), 8 << 20, &rtdb_testkit::TestHostClock));
        let (scan, execution, _) = descriptor_scan(snapshot.clone(), table, storage.clone());
        let constants = ExecutionConstants { execution: &execution, search_queries: &SearchQueries::default() };
        let verifier = ScanVerifier { scan: &scan, execution: &execution, constants: &constants, pushdowns: None,
            partition: &snapshot, storage: &storage, canonical_entity_iids: false, counts: Default::default(), ranked_projection_memory: None };
        let at = Interval::at(Timestamp(150)).unwrap();
        let keys = [events[1].iid].into();
        for reads in 1..=2 {
            let batch = verifier.point_batch(&scan, TemporalBounds { valid_time: at, system_time: at },
                execution.context.catalog.database("xtdb").unwrap(), &keys).await.unwrap().unwrap().unwrap();
            assert_eq!(batch.columns[0].value(0).unwrap(), Value::I64(2));
            assert_eq!(observed.reads.lock().unwrap().len(), reads);
        }
    }

    #[tokio::test]
    async fn scan_read_ahead_coalesces_adjacent_tasks_and_delivers_verified_pages() {
        let (state, table, _, inner, _) = persisted_pages_with_directory(false, true).await;
        let key = inner.list(None).await.unwrap().into_iter()
            .find(|object| object.key.as_str().contains("/data/")).unwrap().key;
        let base = absorbed_fixture_snapshot(&state);
        let mut overlay = TransactionBuffer::new(base,
            TransactionKey { tx_id: TxId(1), system_time: Timestamp(200) }, MemoryBudget::new(1 << 20)).unwrap();
        overlay.declare_table(table.clone(), ["v".to_owned()]).unwrap();
        let snapshot = overlay.snapshot().unwrap();
        assert!(snapshot.iter_segments(&table).any(|segment| segment.row_count() == 0));
        let bytes = inner.read_object(&key, ObjectRead::Whole).await.unwrap();
        let tail = bytes.len() - 10;
        let footer = tail - arrow_footer_length(&bytes[tail..]).unwrap();
        let decoder = PageDecoder::from_footer(&bytes[footer..tail], footer as u64, None).unwrap();
        let first = decoder.page_range(0).unwrap();
        let second = decoder.page_range(1).unwrap();
        let last = decoder.page_range(2).unwrap();

        for (stop_after_first, corrupt) in [(true, false), (false, false), (false, true)] {
            if corrupt {
                let mut damaged = bytes.to_vec();
                damaged[last.start as usize] ^= 1;
                inner.delete(&key).await.unwrap();
                inner.put(&key, damaged.into()).await.unwrap();
            }
            let observed = Arc::new(ScanStore { inner: Arc::clone(&inner), data: key.clone(), ranged: true, shares_plaintext: true,
                reject_data_head: true, reads: Default::default() });
            let directory = tempfile::tempdir().unwrap();
            let cache = rtdb_keys::storage::disk_cache::DiskCache::open(directory.path(), 8 << 20, MemoryBudget::new(64 << 20), &rtdb_testkit::TestHostClock).unwrap();
            let scoped = cache.scope(ObjectKey::new("db").unwrap(), observed.clone()).unwrap();
            let storage = Arc::new(BufferPool::new(scoped, 8 << 20, &rtdb_testkit::TestHostClock));
            let (scan, execution, _) = descriptor_scan(snapshot.clone(), table.clone(), storage);
            let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();
            let page = cursor.next_batch().await.unwrap().unwrap();
            assert_eq!(page.len, 1);
            assert_eq!(page.columns[0].value(0).unwrap(), Value::I64(1));
            assert_eq!(observed.reads.lock().unwrap().as_slice(), [first.clone()]);
            if !stop_after_first {
                let page = cursor.next_batch().await.unwrap().unwrap();
                assert_eq!(page.len, 1);
                assert_eq!(page.columns[0].value(0).unwrap(), Value::I64(2));
                if corrupt {
                    assert!(cursor.next_batch().await.err().unwrap().to_string().contains("published digest"));
                } else {
                    let page = cursor.next_batch().await.unwrap().unwrap();
                    assert_eq!(page.len, 1);
                    assert_eq!(page.columns[0].value(0).unwrap(), Value::I64(3));
                    assert!(cursor.next_batch().await.unwrap().is_none());
                }
                assert_eq!(observed.reads.lock().unwrap().as_slice(), [first.clone(), second.start..last.end]);
            }
            drop(cursor);
            cache.close_and_wait().await;
        }
    }

    #[tokio::test]
    async fn a_point_read_resolves_a_trie_without_table_history_from_its_selected_page() {
        let (state, table, events, store, _) = persisted_page_fixture().await;
        let snapshot = absorbed_fixture_snapshot(&state);
        assert!(snapshot.trie_catalog().iter_tries(&table).all(|trie| trie.artefact(rtdb_types::object_keys::ENTITY_HISTORY_KIND,
            &rtdb_types::object_keys::entity_history_id(), rtdb_types::object_keys::ENTITY_HISTORY_VERSION).is_none()));
        let (mut scan, execution, _) = descriptor_scan(snapshot, table, Arc::new(BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock)));
        let at = |micros| TemporalFilter::At(Expr::Literal(Value::Timestamp { value: micros, unit: rtdb_types::TimeUnit::Microsecond, timezone: Some("UTC".into()) }));
        (scan.valid_time, scan.system_time) = (at(150), at(150));
        scan.access.restrict([events[1].iid].into());
        let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();
        let page = cursor.next_batch().await.unwrap().unwrap();
        let [rtdb_query_columnar::Column::Arrow { array, .. }] = page.columns.as_slice() else { panic!("Expected a projected Arrow column"); };
        assert_eq!(array.as_any().downcast_ref::<arrow_array::Int64Array>().unwrap().values().as_ref(), &[2]);
        assert!(cursor.next_batch().await.unwrap().is_none());
        let counts = cursor.scan_counts().unwrap();
        assert_eq!((counts.files_used, counts.pages_used, counts.rows_read), (0, 1, 1), "the point path reads one page and opens no scan");
    }

    #[tokio::test]
    async fn buffered_primary_points_surface_a_page_fault_only_when_the_visitor_reaches_it() {
        use rtdb_format::{data::build_event_batch_with_recency, metadata::MetadataBuilder};

        let (state, table, events, store, _) = persisted_page_fixture().await;
        let value = state.value();
        let entry = value.table_catalog().entry(&table).unwrap();
        let trie = fixture_l0(value.live());
        let key = ObjectKey::new(entry.slug.data_key(&trie)).unwrap();
        let metadata_key = ObjectKey::new(entry.slug.metadata_key(&trie)).unwrap();
        let put_fields = value.live().tables()[&table].column_types().clone();
        let mut first = events[..2].to_vec();
        for event in &mut first { event.recency = Some(Timestamp(100)); }
        let mut second = events[0].clone();
        second.system_from = Timestamp(75);
        second.recency = Some(Timestamp::MAX);
        let pages = [
            build_event_batch_with_recency(&first, Some(put_fields.clone()), None, true).unwrap(),
            build_event_batch_with_recency(&[second], Some(put_fields), None, true).unwrap(),
        ];
        let mut metadata = MetadataBuilder::new(true, false, rtdb_testkit::keys::stats_seed());
        let first_leaf = metadata.write_leaf(&pages[0]).unwrap();
        let second_leaf = metadata.write_leaf(&pages[1]).unwrap();
        metadata.write_recency_branch(vec![(Timestamp(100), first_leaf), (Timestamp::MAX, second_leaf)]).unwrap();
        let (metadata, _) = metadata.finish().unwrap();
        store.delete(&metadata_key).await.unwrap();
        store.put(&metadata_key, metadata.write().unwrap().into()).await.unwrap();
        store.delete(&key).await.unwrap();
        store.put(&key, write_file(pages[0].schema().as_ref(), &pages).unwrap().into()).await.unwrap();

        let storage = Arc::new(BufferPool::new(store.clone(), 8 << 20, &rtdb_testkit::TestHostClock));
        let snapshot = value.snapshot();
        let (scan, execution, memory) = descriptor_scan(snapshot.clone(), table, storage.clone());
        let search_queries = SearchQueries::default();
        let constants = &ExecutionConstants { execution: &execution, search_queries: &search_queries };
        let verifier = ScanVerifier { scan: &scan, execution: &execution, constants, pushdowns: None, partition: &snapshot,
            storage: &storage, canonical_entity_iids: false, counts: Default::default(), ranked_projection_memory: None };
        let point = Interval::at(Timestamp(150)).unwrap();
        let request = crate::ScanRequest { database: "xtdb", scan: &scan, candidate_iids: None, snapshot: &snapshot, storage: &storage,
            bounds: TemporalBounds { valid_time: point, system_time: point }, memory: &memory,
            current_time: execution.context.current_time, cancellation: &execution.context.cancellation,
            constants, verifier: &verifier, read: execution.context.catalog.database("xtdb").unwrap() };
        let mut reader = PageReader::new(&storage, key.clone());
        let bad = reader.open(&memory).await.unwrap().layout.decoder.page_range(1).unwrap().start as usize;
        assert!(reader.open_cached_layout(&memory));
        drop(reader);
        let mut bytes = store.read_object(&key, ObjectRead::Whole).await.unwrap().to_vec();
        bytes[bad..bad + 8].fill(0);
        store.delete(&key).await.unwrap();
        store.put(&key, bytes.into()).await.unwrap();

        let keys = [events[0].iid].into();
        let scope = Some(IidScope::Set(&keys));
        for cached in [false, true] {
            if cached {
                let mut reader = PageReader::new(&storage, key.clone());
                let (batch, charge) = reader.decode_scan_page(0, &memory, None, Vec::new).await.unwrap();
                let bound = charge.unwrap().bytes();
                assert!(crate::open_source(&storage).cache_page(&key, 0, Arc::new(ScanPage { batch, bound })));
            }
            for (continue_after_first, read_ahead) in [(false, true), (true, true), (true, false)] {
                let mut visited = Vec::new();
                let result = primary_point_events(&request, &entry.slug, catalogued(&request, &trie), scope, usize::MAX, read_ahead, None,
                    |event, _| { visited.push(event.header.iid); Ok(continue_after_first) }).await;
                assert_eq!(visited, [events[0].iid]);
                if continue_after_first { assert!(result.is_err()); } else { assert_eq!(result.unwrap(), None); }
            }
        }
    }

    #[tokio::test]
    async fn buffered_primary_points_drain_pending_page_reservations_on_exhaustion() {
        let memory = &MemoryBudget::new(1024);
        let both_reads = &tokio::sync::Barrier::new(2);
        let finished = &std::sync::atomic::AtomicBool::new(false);
        let read = |page| -> BoxFuture<'_, Result<Arc<MemoryReservation>>> {
            Box::pin(async move {
                if page == 0 {
                    both_reads.wait().await;
                    return memory.reserve(2048);
                }
                let lease = memory.reserve(1024)?;
                both_reads.wait().await;
                tokio::task::yield_now().await;
                finished.store(true, std::sync::atomic::Ordering::Relaxed);
                Ok(lease)
            })
        };
        let result = tokio::time::timeout(std::time::Duration::from_secs(5),
            visit_buffered_pages([0, 1].into_iter(), read, |_, _| panic!("The first page failed")),
        ).await.unwrap();
        assert!(result.unwrap_err().is(AnomalyKind::ResourceExhausted));
        assert!(finished.load(std::sync::atomic::Ordering::Relaxed));
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn primary_point_reads_keep_the_origins_locations_and_exact_keys_of_colliding_rows() {
        let (state, table, events) = live_table();
        let value = state.value();
        let entry = value.table_catalog().entry(&table).unwrap();
        let trie = fixture_l0(value.live());
        let origins = [0, 1, 2].map(|row| rtdb_types::EventOrigin::at([1; 16], row, trie.through()));
        let mut first = events[0].clone();
        first.entity_key = Some(vec![1].into());
        first.origin = Some(origins[0]);
        let mut second = first.clone();
        second.entity_key = Some(vec![2].into());
        second.origin = Some(origins[1]);
        second.system_from = Timestamp(75);
        let mut other = first.clone();
        other.iid = Iid([0x20; 16]);
        other.entity_key = Some(vec![3].into());
        other.origin = Some(origins[2]);
        let puts = value.live().tables()[&table].column_types().clone();
        let page = build_event_batch(&[first, second, other], Some(puts), None).unwrap();
        let data = write_file(page.schema().as_ref(), std::slice::from_ref(&page)).unwrap();
        let mut builder = MetadataBuilder::new(false, false, rtdb_testkit::keys::stats_seed());
        builder.write_leaf(&page).unwrap();
        let (metadata, summary) = builder.finish().unwrap();
        let addition = CatalogTrie::notification(trie.clone(), data.len() as i64, Some(summary)).unwrap();
        let store = Arc::new(MemoryStore::default());
        let key = ObjectKey::new(entry.slug.data_key(&trie)).unwrap();
        store.put(&key, data.into()).await.unwrap();
        let metadata_key = ObjectKey::new(entry.slug.metadata_key(&trie)).unwrap();
        store.put(&metadata_key, metadata.write().unwrap().into()).await.unwrap();
        state.add_tries(&BTreeMap::from([(table.clone(), vec![addition])]), Timestamp(200)).unwrap();
        let storage = Arc::new(BufferPool::new(store, 16 << 20, &rtdb_testkit::TestHostClock));
        let snapshot = state.snapshot();
        let (scan, execution, memory) = descriptor_scan(snapshot.clone(), table, storage.clone());
        let search_queries = SearchQueries::default();
        let constants = &ExecutionConstants { execution: &execution, search_queries: &search_queries };
        let verifier = ScanVerifier { scan: &scan, execution: &execution, constants, pushdowns: None, partition: &snapshot,
            storage: &storage, canonical_entity_iids: false, counts: Default::default(), ranked_projection_memory: None };
        let point = Interval::at(Timestamp(150)).unwrap();
        let request = crate::ScanRequest { database: "xtdb", scan: &scan, candidate_iids: None, snapshot: &snapshot, storage: &storage,
            bounds: TemporalBounds { valid_time: point, system_time: point }, memory: &memory,
            current_time: execution.context.current_time, cancellation: &execution.context.cancellation,
            constants, verifier: &verifier, read: execution.context.catalog.database("xtdb").unwrap() };
        let keys = [events[0].iid].into();
        let scope = Some(IidScope::Set(&keys));
        for cached in [false, true] {
            if cached {
                let mut reader = PageReader::new(&storage, key.clone());
                let (batch, charge) = reader.decode_scan_page(0, &memory, None, Vec::new).await.unwrap();
                let bound = charge.unwrap().bytes();
                assert!(crate::open_source(&storage).cache_page(&key, 0, Arc::new(ScanPage { batch, bound })));
            }
            assert_eq!(primary_point_events(&request, &entry.slug, catalogued(&request, &trie), scope, 2, false, None, |_, _| {
                panic!("The entire page must fit before it visits any rows")
            }).await.unwrap(), None);
            let mut recorded = Vec::new();
            assert_eq!(primary_point_events(&request, &entry.slug, catalogued(&request, &trie), scope, usize::MAX, false, None, |event, key| {
                let crate::SearchRowLocation::Persisted { trie: actual, page, row } = event.location else {
                    panic!("Expected a persisted point location");
                };
                assert_eq!(actual, trie);
                recorded.push((page, row, event.origin, key.unwrap().to_vec()));
                Ok(true)
            }).await.unwrap(), Some(3));
            assert_eq!(recorded, [(0, 0, Some(origins[0]), vec![1]), (0, 1, Some(origins[1]), vec![2])]);
            assert!(crate::table_point_rows(&request, &keys).await.unwrap().is_none());
        }
    }

    #[tokio::test]
    async fn a_point_read_of_a_fork_ancestors_file_skips_its_assertions_above_the_cap_and_reaches_the_older_version() {
        let (state, table, events) = live_table();
        let value = state.value();
        let entry = value.table_catalog().entry(&table).unwrap();
        let trie = fixture_l0(value.live());
        let older = events[0].clone();
        let newer = StoredEvent { system_from: Timestamp(175), ..older.clone() };
        let erase = StoredEvent { system_from: Timestamp(180), operation: StoredOperation::Erase, ..older.clone() };
        let puts = value.live().tables()[&table].column_types().clone();
        let page = build_event_batch(&[erase, newer, older], Some(puts), None).unwrap();
        let data = write_file(page.schema().as_ref(), std::slice::from_ref(&page)).unwrap();
        let mut builder = MetadataBuilder::new(false, false, rtdb_testkit::keys::stats_seed());
        builder.write_leaf(&page).unwrap();
        let (metadata, summary) = builder.finish().unwrap();
        let addition = CatalogTrie::notification(trie.clone(), data.len() as i64, Some(summary)).unwrap();
        let store = Arc::new(MemoryStore::default());
        store.put(&ObjectKey::new(entry.slug.data_key(&trie)).unwrap(), data.into()).await.unwrap();
        store.put(&ObjectKey::new(entry.slug.metadata_key(&trie)).unwrap(), metadata.write().unwrap().into()).await.unwrap();
        state.add_tries(&BTreeMap::from([(table.clone(), vec![addition])]), Timestamp(200)).unwrap();
        let storage = Arc::new(BufferPool::new(store, 16 << 20, &rtdb_testkit::TestHostClock));
        let snapshot = state.snapshot();
        let (scan, execution, memory) = descriptor_scan(snapshot.clone(), table, storage.clone());
        let search_queries = SearchQueries::default();
        let constants = &ExecutionConstants { execution: &execution, search_queries: &search_queries };
        let verifier = ScanVerifier { scan: &scan, execution: &execution, constants, pushdowns: None, partition: &snapshot,
            storage: &storage, canonical_entity_iids: false, counts: Default::default(), ranked_projection_memory: None };
        let point = Interval::at(Timestamp(190)).unwrap();
        let request = crate::ScanRequest { database: "xtdb", scan: &scan, candidate_iids: None, snapshot: &snapshot, storage: &storage,
            bounds: TemporalBounds { valid_time: point, system_time: point }, memory: &memory,
            current_time: execution.context.current_time, cancellation: &execution.context.cancellation,
            constants, verifier: &verifier, read: execution.context.catalog.database("xtdb").unwrap() };
        let keys = [events[0].iid].into();
        let capped = catalogued(&request, &trie).clone().with_fork_cap(Some(Timestamp(150)));
        let mut visited = Vec::new();
        primary_point_events(&request, &entry.slug, &capped, Some(IidScope::Set(&keys)), usize::MAX, false, None, |event, _| {
            visited.push((event.header.system_from, event.header.op));
            Ok(true)
        }).await.unwrap();
        assert_eq!(visited, [(Timestamp(180), EventOp::Erase), (Timestamp(100), EventOp::Put)],
            "the put at 175 is the parent's after the cut; its erase at 180 still reaches the fork");
    }

    #[test]
    fn cached_primary_point_page_seeks_the_entire_equal_iid_run() {
        let (state, table, mut events) = live_table();
        let put_fields = state.value().live().tables()[&table].column_types().clone();
        let mut earlier = events[1].clone();
        earlier.system_from = Timestamp(75);
        events.insert(2, earlier);
        let memory = MemoryBudget::new(1 << 20);
        for layout in [None, Some(rtdb_types::RunEndWidth::I16)] {
            let batch = build_event_batch(&events, Some(put_fields.clone()), layout).unwrap();
            let cached = ScanPage { batch: IndexBatch::new(batch, &memory).unwrap(), bound: 0 };
            assert_eq!(cached.point_ordinals(events[1].iid).unwrap(), 1..3);
            assert_eq!(cached.point_ordinals(events[0].iid).unwrap(), 0..1);
            assert_eq!(cached.point_ordinals(events[3].iid).unwrap(), 3..4);
            assert!(cached.point_ordinals(Iid([32; 16])).unwrap().is_empty());
            assert!(cached.point_ordinals(Iid([255; 16])).unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn a_repeated_primary_point_read_is_served_from_the_page_the_first_read_cached() {
        let (state, table, events, store, _) = persisted_page_fixture().await;
        let value = state.value();
        let entry = value.table_catalog().entry(&table).unwrap();
        let trie = fixture_l0(value.live());
        let key = ObjectKey::new(entry.slug.data_key(&trie)).unwrap();
        let snapshot = value.snapshot();
        for read_ahead in [false, true] {
            let storage = Arc::new(BufferPool::new(store.clone(), 16 << 20, &rtdb_testkit::TestHostClock));
            let (scan, execution, memory) = descriptor_scan(snapshot.clone(), table.clone(), storage.clone());
            let search_queries = SearchQueries::default();
            let constants = &ExecutionConstants { execution: &execution, search_queries: &search_queries };
            let verifier = ScanVerifier { scan: &scan, execution: &execution, constants, pushdowns: None, partition: &snapshot,
                storage: &storage, canonical_entity_iids: false, counts: Default::default(), ranked_projection_memory: None };
            let point = Interval::at(Timestamp(150)).unwrap();
            let request = crate::ScanRequest { database: "xtdb", scan: &scan, candidate_iids: None, snapshot: &snapshot, storage: &storage,
                bounds: TemporalBounds { valid_time: point, system_time: point }, memory: &memory,
                current_time: execution.context.current_time, cancellation: &execution.context.cancellation,
                constants, verifier: &verifier, read: execution.context.catalog.database("xtdb").unwrap() };
            let keys = [events[0].iid].into();
            let read = || async {
                let mut visited = Vec::new();
                primary_point_events(&request, &entry.slug, catalogued(&request, &trie), Some(IidScope::Set(&keys)), usize::MAX, read_ahead, None, |event, _| {
                    let crate::SearchRowLocation::Persisted { page, row, .. } = event.location else { panic!("Expected a persisted point location") };
                    visited.push((event.header.iid, page, row));
                    Ok(true)
                }).await.unwrap();
                visited
            };

            let first = read().await;
            assert!(crate::open_source(&storage).cached_page(&key, first[0].1 as usize).is_some());
            let misses = storage.budget().misses();
            assert_eq!(read().await, first);
            assert_eq!(storage.budget().misses(), misses);
            assert!(crate::table_point_rows(&request, &keys).await.unwrap().is_some_and(|rows| !rows.is_empty()));
            assert_eq!(storage.budget().misses(), misses);
        }
    }

    #[tokio::test]
    async fn point_and_gap_reads_surface_a_missing_data_file_instead_of_declining() {
        let (state, table, events, store, _) = persisted_page_fixture().await;
        let value = state.value();
        let entry = value.table_catalog().entry(&table).unwrap();
        let trie = fixture_l0(value.live());
        store.delete(&ObjectKey::new(entry.slug.data_key(&trie)).unwrap()).await.unwrap();
        let storage = Arc::new(BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock));
        let snapshot = value.snapshot();
        let (scan, execution, memory) = descriptor_scan(snapshot.clone(), table, storage.clone());
        let search_queries = SearchQueries::default();
        let constants = &ExecutionConstants { execution: &execution, search_queries: &search_queries };
        let verifier = ScanVerifier { scan: &scan, execution: &execution, constants, pushdowns: None, partition: &snapshot,
            storage: &storage, canonical_entity_iids: false, counts: Default::default(), ranked_projection_memory: None };
        let point = Interval::at(Timestamp(150)).unwrap();
        let mut request = crate::ScanRequest { database: "xtdb", scan: &scan, candidate_iids: None, snapshot: &snapshot, storage: &storage,
            bounds: TemporalBounds { valid_time: point, system_time: point }, memory: &memory,
            current_time: execution.context.current_time, cancellation: &execution.context.cancellation,
            constants, verifier: &verifier, read: execution.context.catalog.database("xtdb").unwrap() };
        let keys = [events[0].iid].into();
        assert!(crate::table_point_rows(&request, &keys).await.is_err(), "a missing data file must not read as an inapplicable fast path");
        request.bounds = TemporalBounds { valid_time: Interval::ALL, system_time: Interval::ALL };
        assert!(crate::uncovered_history_iids(&request, &BTreeSet::new(), None, 16).await.is_err());
    }

    #[tokio::test]
    async fn a_gap_read_charges_the_page_and_counts_filtered_primary_rows() {
        let (state, table, events, store, _) = persisted_page_fixture().await;
        let value = state.value();
        let entry = value.table_catalog().entry(&table).unwrap();
        let trie = fixture_l0(value.live());
        let storage = Arc::new(BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock));
        let snapshot = value.snapshot();
        let (scan, execution, memory) = descriptor_scan(snapshot.clone(), table, storage.clone());
        let search_queries = SearchQueries::default();
        let constants = &ExecutionConstants { execution: &execution, search_queries: &search_queries };
        let verifier = ScanVerifier { scan: &scan, execution: &execution, constants, pushdowns: None, partition: &snapshot,
            storage: &storage, canonical_entity_iids: false, counts: Default::default(), ranked_projection_memory: None };
        let request = crate::ScanRequest { database: "xtdb", scan: &scan, candidate_iids: None, snapshot: &snapshot, storage: &storage,
            bounds: TemporalBounds { valid_time: Interval::ALL, system_time: Interval::ALL }, memory: &memory,
            current_time: execution.context.current_time, cancellation: &execution.context.cancellation,
            constants, verifier: &verifier, read: execution.context.catalog.database("xtdb").unwrap() };
        let before = memory.used_bytes();
        let mut visited = Vec::new();
        assert_eq!(primary_point_events(&request, &entry.slug, catalogued(&request, &trie), None, 2, false, None, |event, _| {
            assert!(memory.used_bytes() > before);
            if event.header.iid == events[0].iid { visited.push(event.header.iid); }
            Ok(true)
        }).await.unwrap(), None);
        assert_eq!(visited, [events[0].iid]);
        assert_eq!(memory.used_bytes(), before);
    }

    #[tokio::test]
    async fn gap_nomination_without_entity_history_declines_a_wide_first_page_before_reading_its_body() {
        let (state, table, events) = live_table_with_values([Value::Utf8("wide".into())]);
        let value = state.value();
        let entry = value.table_catalog().entry(&table).unwrap();
        let trie = fixture_l0(value.live());
        let put_fields = value.live().tables()[&table].column_types().clone();
        let mut event = events[0].clone();
        event.operation = StoredOperation::Put(StructFields::from([
            ("_id".into(), Value::I64(1)), ("v".into(), Value::Utf8("wide".repeat(16_384))),
        ]));
        let rows: Vec<_> = (0..33).rev().map(|row| StoredEvent { system_from: Timestamp(100 + row), ..event.clone() }).collect();
        let page = build_event_batch(&rows, Some(put_fields), None).unwrap();
        let mut metadata = MetadataBuilder::new(false, false, rtdb_testkit::keys::stats_seed());
        metadata.write_leaf(&page).unwrap();
        let (metadata, statistics) = metadata.finish().unwrap();
        let bytes = write_file(page.schema().as_ref(), &[page]).unwrap();
        let tail = bytes.len() - 10;
        let footer = tail - arrow_ipc::reader::read_footer_length(bytes[tail..].try_into().unwrap()).unwrap();
        let decoder = PageDecoder::from_footer(&bytes[footer..tail], footer as u64, None).unwrap();
        let expected = [tail as u64..bytes.len() as u64, footer as u64..tail as u64, decoder.page_metadata_range(0).unwrap()];
        let inner = Arc::new(MemoryStore::default());
        let data = ObjectKey::new(entry.slug.data_key(&trie)).unwrap();
        let addition = CatalogTrie::notification(trie.clone(), bytes.len() as i64, Some(statistics)).unwrap();
        inner.put(&data, bytes.into()).await.unwrap();
        inner.put(&ObjectKey::new(entry.slug.metadata_key(&trie)).unwrap(), metadata.write().unwrap().into()).await.unwrap();
        state.add_tries(&BTreeMap::from([(table.clone(), vec![addition])]), Timestamp(200)).unwrap();

        let store = Arc::new(ScanStore { inner, data, ranged: true, shares_plaintext: true, reject_data_head: false, reads: Default::default() });
        let storage = Arc::new(BufferPool::new(store.clone(), 1 << 20, &rtdb_testkit::TestHostClock));
        let snapshot = state.value().snapshot();
        let live_trie = snapshot.trie_catalog().trie(&table, &trie).unwrap();
        let (scan, execution, memory) = descriptor_scan(snapshot.clone(), table, storage.clone());
        let search_queries = SearchQueries::default();
        let constants = &ExecutionConstants { execution: &execution, search_queries: &search_queries };
        let verifier = ScanVerifier { scan: &scan, execution: &execution, constants, pushdowns: None, partition: &snapshot,
            storage: &storage, canonical_entity_iids: false, counts: Default::default(), ranked_projection_memory: None };
        let request = crate::ScanRequest { database: "xtdb", scan: &scan, candidate_iids: None, snapshot: &snapshot, storage: &storage,
            bounds: TemporalBounds { valid_time: Interval::ALL, system_time: Interval::ALL }, memory: &memory,
            current_time: execution.context.current_time, cancellation: &execution.context.cancellation,
            constants, verifier: &verifier, read: execution.context.catalog.database("xtdb").unwrap() };

        let inspected = crate::entity_history::visit_trie_events(&request, &entry.slug, live_trie, None, 32, |_, _| {
            panic!("An over-limit page must never reach the visitor");
        }).await.unwrap();
        assert_eq!(inspected, None);
        assert_eq!(*store.reads.lock().unwrap(), expected);
    }

    #[tokio::test]
    async fn stacked_filters_and_limit_keep_cold_scan_vectors() {
        use rtdb_plan::{BinaryOp, NamedExpr, Relation};

        let (state, table, _, store, _) = persisted_page_fixture().await;
        let storage = Arc::new(BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock));
        let (scan, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
        let mut output = scan.columns[0].clone();
        let expression = output.expression();
        output.id = ColumnId(10);
        output.name = "payload".into();
        let relation = Arc::new(Relation::scan(scan).unwrap());
        let relation = Arc::new(relation.project(vec![NamedExpr { field: output.clone(), expr: expression }]).unwrap());
        let integer = |n| Expr::Literal(Value::I64(n));
        let relation = Arc::new(relation.filter(Expr::binary(BinaryOp::Gt, output.expression(), integer(0))).unwrap());
        let relation = Arc::new(relation.filter(Expr::binary(BinaryOp::Lt, output.expression(), integer(4))).unwrap());
        let relation = Arc::new(relation.limit(Some(integer(1)), Some(integer(1))).unwrap());
        let runtime = rtdb_query_operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
        let mut cursor = crate::operators::build_columns(runtime, execution).await.unwrap().expect("Expected a batch cursor");
        let page = cursor.next_batch().await.unwrap().unwrap();
        let [rtdb_query_columnar::Column::Arrow { array, .. }] = page.columns.as_slice() else {
            panic!("Expected the cold scan payload to stay in Arrow");
        };
        let values = array.as_any().downcast_ref::<arrow_array::Int64Array>().unwrap();
        assert_eq!(values.values().as_ref(), &[2]);
        assert!(cursor.next_batch().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn computed_sort_key_keeps_payload_columns_through_arrow_spill() {
        use rtdb_plan::{BinaryOp, Relation, SortExpr};

        let (state, table, _, store, _) = persisted_page_fixture().await;
        let storage = Arc::new(BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock));
        let (scan, mut execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
        let context = Arc::get_mut(&mut execution.context).unwrap();
        context.options.sort_memory_bytes = 1;
        context.options.batch_rows = 1;
        let value = scan.columns[0].expression();
        let sort_key = |expr| SortExpr { expr, descending: false, nulls_first: false };
        let key = sort_key(Expr::binary(BinaryOp::Subtract, Expr::Literal(Value::I64(0)), value.clone()));
        let first = sort_key(Expr::binary(BinaryOp::Subtract, value.clone(), value.clone()));
        let relation = Arc::new(Relation::scan(scan).unwrap());
        for order in [vec![key.clone()], vec![first, key, sort_key(value)]] {
            let relation = Arc::new(Arc::clone(&relation).sort(order).unwrap());
            let runtime = rtdb_query_operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
            let mut cursor = crate::operators::build_columns(runtime, execution.clone()).await.unwrap().expect("Expected a batch sort");
            let mut values = Vec::new();
            while let Some(page) = cursor.next_batch().await.unwrap() {
                let [rtdb_query_columnar::Column::Arrow { array, .. }] = page.columns.as_slice() else {
                    panic!("Expected only the selected Arrow payload");
                };
                let array = array.as_any().downcast_ref::<arrow_array::Int64Array>().unwrap();
                values.extend(array.values().iter().copied());
            }
            assert_eq!(values, [3, 2, 1]);
        }
        assert!(execution.context.spill_peak_bytes() > 0);
    }

    #[tokio::test]
    async fn columnar_sort_limit_opens_aggregate_input_before_evaluating_fetch() {
        use rtdb_plan::{AggregateExpr, AggregateFunction, Relation, RelationNode, Schema, SortExpr};

        let (state, table, _, store, _) = persisted_page_fixture().await;
        let storage = Arc::new(BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock));
        let (mut scan, mut execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
        scan.valid_time = TemporalFilter::At(Expr::Literal(Value::Utf8("invalid instant".into())));
        execution.parameters = Arc::new(BoundParameters::infer(vec![Value::Utf8("invalid fetch".into())], &memory).unwrap());
        let field = Field { id: ColumnId(10), name: "n".into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64) };
        let key = field.expression();
        let schema = Schema::new(vec![field.clone()]).unwrap();
        let input = Arc::new(Relation::scan(scan).unwrap());
        let input = Arc::new(Relation::new(schema.clone(), RelationNode::Aggregate {
            input, groups: vec![], aggregates: vec![AggregateExpr {
                field, function: AggregateFunction::CountStar, argument: None, distinct: false, filter: None, order_by: vec![],
            }],
        }).unwrap());
        let relation = Arc::new(Relation::new(schema, RelationNode::SortLimit {
            input, order_by: vec![SortExpr { expr: key, descending: false, nulls_first: false }],
            offset: None, fetch: Some(Expr::Parameter { index: 0, data_type: LogicalType::Scalar(ScalarType::I64) }),
        }).unwrap());
        let runtime = rtdb_query_operators::EmittedRelation::derive(relation, execution.parameters.types(), &memory).unwrap();
        let row = semantic_pages(Arc::clone(&runtime), execution.clone()).await.err().unwrap();
        let columnar = crate::operators::build_columns(runtime, execution).await.err().unwrap();
        assert_ne!(row.code, "xtdb/expected-number");
        assert_eq!(columnar.code, row.code);
    }

    #[tokio::test]
    async fn columnar_zero_fetch_with_offset_still_evaluates_the_order_key() {
        use rtdb_plan::{BinaryOp, Relation, RelationNode, SortExpr};

        let (state, table, _, store, _) = persisted_page_fixture().await;
        let storage = Arc::new(BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock));
        let (scan, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
        let column = scan.columns[0].expression();
        let zero = Expr::binary(BinaryOp::Subtract, column.clone(), column);
        let key = Expr::binary(BinaryOp::Divide, Expr::Literal(Value::I64(1)), zero);
        let input = Arc::new(Relation::scan(scan).unwrap());
        let root = Arc::new(Relation::new(input.schema().clone(), RelationNode::SortLimit {
            input, order_by: vec![SortExpr { expr: key, descending: false, nulls_first: false }],
            offset: Some(Expr::Literal(Value::I64(1))), fetch: Some(Expr::Literal(Value::I64(0))),
        }).unwrap());
        let runtime = rtdb_query_operators::EmittedRelation::derive(root, &[], &memory).unwrap();
        let mut row = semantic_pages(Arc::clone(&runtime), execution.clone()).await.unwrap();
        let mut columnar = crate::operators::build_columns(runtime, execution).await.unwrap().unwrap();
        let error = row.next_page().await.err().unwrap();
        assert_eq!(error.code, "xtdb.expression/division-by-zero");
        assert_eq!(columnar.next_batch().await.err().unwrap().code, error.code);
    }

    #[tokio::test]
    async fn multi_column_distinct_and_set_operations_select_arrow_rows() {
        use rtdb_plan::{BinaryOp, NamedExpr, Relation, RelationNode, SetOperator};

        let (state, table, _, store, _) = persisted_page_fixture().await;
        let storage = Arc::new(BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock));
        let (scan, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
        let first = scan.columns[0].clone();
        let mut second = first.clone();
        second.id = ColumnId(10);
        second.name = "again".into();
        let project = Arc::new(Arc::new(Relation::scan(scan).unwrap()).project(vec![
            NamedExpr { field: first.clone(), expr: first.expression() },
            NamedExpr { field: second, expr: first.expression() },
        ]).unwrap());
        let set = |left: Arc<Relation>, right, operator, all| {
            Arc::new(Relation::new(left.schema().clone(), RelationNode::Set { left, right, operator, all }).unwrap())
        };
        let repeated = set(Arc::clone(&project), Arc::clone(&project), SetOperator::Union, true);
        let right = Arc::new(Arc::clone(&project).filter(Expr::binary(BinaryOp::Eq, first.expression(), Expr::Literal(Value::I64(2)))).unwrap());
        let distinct = Arc::new(Relation::new(repeated.schema().clone(), RelationNode::Distinct { input: Arc::clone(&repeated) }).unwrap());
        for (relation, expected) in [
            (distinct, vec![1, 2, 3]),
            (set(Arc::clone(&repeated), Arc::clone(&right), SetOperator::Union, false), vec![1, 2, 3]),
            (set(Arc::clone(&repeated), Arc::clone(&right), SetOperator::Intersect, true), vec![2]),
            (set(Arc::clone(&repeated), Arc::clone(&right), SetOperator::Except, true), vec![1, 3, 1, 2, 3]),
            (set(Arc::clone(&repeated), Arc::clone(&right), SetOperator::Except, false), vec![1, 3]),
        ] {
            let runtime = rtdb_query_operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
            let mut cursor = crate::operators::build_columns(runtime, execution.clone()).await.unwrap().expect("Expected a set batch cursor");
            let mut actual = Vec::new();
            while let Some(page) = cursor.next_batch().await.unwrap() {
                let [rtdb_query_columnar::Column::Arrow { array: first, .. }, rtdb_query_columnar::Column::Arrow { array: second, .. }] = page.columns.as_slice() else {
                    panic!("Expected the set output to retain Arrow columns");
                };
                let first = first.as_any().downcast_ref::<arrow_array::Int64Array>().unwrap();
                let second = second.as_any().downcast_ref::<arrow_array::Int64Array>().unwrap();
                assert_eq!(first.values(), second.values());
                actual.extend(first.values().iter().copied());
            }
            assert_eq!(actual, expected);
        }
    }

    #[tokio::test]
    async fn inner_equi_join_of_cold_pages_keeps_multiple_key_columns_in_arrow() {
        use rtdb_plan::{BinaryOp, JoinKind, Relation};

        let (state, table, _, store, _) = persisted_page_fixture().await;
        let storage = Arc::new(BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock));
        let (mut left, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
        let id = Field { id: ColumnId(1), name: "_id".into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64) };
        left.columns.push(id);
        let mut right = left.clone();
        for field in &mut right.columns { field.id.0 += 10; }
        let key = |index: usize| Expr::binary(BinaryOp::Eq, left.columns[index].expression(), right.columns[index].expression());
        let condition = Expr::binary(BinaryOp::And, key(0), key(1));
        let relation = Arc::new(Relation::join(Arc::new(Relation::scan(left).unwrap()), Arc::new(Relation::scan(right).unwrap()),
            JoinKind::Inner, Some(condition)).unwrap());
        let runtime = rtdb_query_operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
        let mut cursor = crate::operators::build_columns(runtime, execution).await.unwrap().expect("Expected Arrow equijoin execution");
        let mut rows = Vec::new();
        while let Some(batch) = cursor.next_batch().await.unwrap() {
            assert!(batch.columns.iter().all(|column| !matches!(column, rtdb_query_columnar::Column::Values(_))));
            for row in 0..batch.len {
                rows.push(batch.columns.iter().map(|column| column.value(row).unwrap()).collect::<Vec<_>>());
            }
        }
        assert_eq!(rows, (1..=3).map(|value| vec![Value::I64(value); 4]).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn equijoin_spill_replays_arrow_partitions_in_the_original_order() {
        use rtdb_plan::{BinaryOp, JoinKind, Relation};

        let (state, table, _, store, _) = persisted_page_fixture().await;
        for spill_limit in [8192, 1] {
            let storage = Arc::new(BufferPool::new(store.clone(), 1 << 20, &rtdb_testkit::TestHostClock));
            let (left, mut execution, memory) = descriptor_scan(state.value().snapshot(), table.clone(), storage);
            let context = Arc::get_mut(&mut execution.context).unwrap();
            context.options.join_build_rows = 1;
            context.spill = Arc::new(rtdb_query_operators::spill::SpillRegion::for_storage(spill_limit, false, &rtdb_keys::storage::spill::LocalSpillStorage));
            let mut right = left.clone();
            right.columns[0].id = ColumnId(10);
            let condition = Expr::binary(BinaryOp::Eq, left.columns[0].expression(), right.columns[0].expression());
            let relation = Arc::new(Relation::join(
                Arc::new(Relation::scan(left).unwrap()), Arc::new(Relation::scan(right).unwrap()),
                JoinKind::Inner, Some(condition),
            ).unwrap());
            let runtime = rtdb_query_operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
            if spill_limit == 1 {
                let mut cursor = crate::operators::build_columns(runtime, execution.clone()).await.unwrap().expect("Expected Arrow join");
                assert_eq!(cursor.next_batch().await.err().unwrap().code, "rtdb.query/spill-limit");
                assert_eq!(execution.context.spill_bytes(), 0);
                continue;
            }
            let mut baseline = semantic_pages(Arc::clone(&runtime), execution.clone()).await.unwrap();
            let mut expected = Vec::new();
            while let Some(page) = baseline.next_page().await.unwrap() {
                expected.extend(page.rows().iter().map(|row| row.values.clone()));
            }
            drop(baseline);
            assert_eq!(execution.context.spill_bytes(), 0);
            let mut cursor = crate::operators::build_columns(runtime, execution.clone()).await.unwrap().expect("Expected columnar join");
            let mut actual = Vec::new();
            while let Some(batch) = cursor.next_batch().await.unwrap() {
                assert!(batch.columns.iter().all(|column| !matches!(column, rtdb_query_columnar::Column::Values(_))));
                actual.extend((0..batch.len).map(|row| batch.columns.iter().map(|column| column.value(row).unwrap()).collect::<Vec<_>>()));
            }
            assert_eq!(actual, expected);
            assert_eq!(actual.len(), 3);
            for value in 1..=3 {
                assert!(actual.contains(&vec![Value::I64(value); 2]));
            }
            assert!(execution.context.spill_peak_bytes() > 0);
            assert_eq!(execution.context.spill_bytes(), 0);
        }
    }

    #[tokio::test]
    async fn vector_payloads_keep_their_arrow_children_through_join_and_sort_spills() {
        use arrow_array::{Float32Array, Float64Array};
        use rtdb_plan::{BinaryOp, JoinKind, Relation, RelationNode, SortExpr};
        use rtdb_types::ListKind;

        let nan32 = f32::from_bits(0x7fc0_2357);
        let nan64 = f64::from_bits(0x7ff8_0000_0000_4321);
        let (state, table, _) = live_table_with_values([
            Value::FixedSizeList(vec![Value::F32(nan32), Value::F32(-0.0), Value::Null].into()),
            Value::Null,
            Value::list(vec![Value::F32(-0.0), Value::F64(nan64), Value::Null]),
        ]);
        let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let (mut scan, mut execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
        let options = &mut Arc::get_mut(&mut execution.context).unwrap().options;
        options.join_build_rows = 0;
        options.sort_memory_bytes = 1;
        let id = Field { id: ColumnId(1), name: "_id".into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64) };
        scan.columns.push(id.clone());
        let right_id = Field { id: ColumnId(2), ..id.clone() };
        let right = Arc::new(Relation::new(Schema::new(vec![right_id.clone()]).unwrap(), RelationNode::Values {
            rows: (1..=3).rev().map(|value| vec![Expr::Literal(Value::I64(value))]).collect(),
        }).unwrap());
        let condition = Expr::binary(BinaryOp::Eq, id.expression(), right_id.expression());
        let join = Arc::new(Relation::join(Arc::new(Relation::scan(scan).unwrap()), right, JoinKind::Inner, Some(condition)).unwrap());
        let plan = Arc::new(join.sort(vec![SortExpr { expr: id.expression(), descending: false, nulls_first: false }]).unwrap());
        let runtime = rtdb_query_operators::EmittedRelation::derive(plan, &[], &memory).unwrap();
        let baseline = memory.used_bytes();
        let mut output = crate::operators::build_columns(runtime.clone(), execution.clone()).await.unwrap().unwrap();
        let mut seen = 0;
        while let Some(batch) = output.next_batch().await.unwrap() {
            for row in 0..batch.len {
                seen += 1;
                assert_eq!(batch.columns[1].value(row).unwrap(), Value::I64(seen));
                let cell = batch.columns[0].expression_cell(row).expect("Expected a vector or a null at an Arrow position");
                if seen == 2 {
                    assert!(cell.is_null().unwrap());
                    continue;
                }
                assert_eq!(cell.sequence_kind(), Some(if seen == 1 { ListKind::FixedSizeList(3) } else { ListKind::List }));
                let [first, second, last] = cell.sequence().unwrap().map(|cell| cell.physical().unwrap())
                    .collect::<Vec<_>>().try_into().unwrap_or_else(|_| panic!("Expected three vector components"));
                let first_bits = first.array.as_any().downcast_ref::<Float32Array>().unwrap().value(first.row).to_bits();
                if seen == 1 {
                    assert_eq!(first_bits, nan32.to_bits());
                    let second = second.array.as_any().downcast_ref::<Float32Array>().unwrap().value(second.row);
                    assert_eq!(second.to_bits(), (-0.0f32).to_bits());
                } else {
                    assert_eq!(first_bits, (-0.0f32).to_bits());
                    let second = second.array.as_any().downcast_ref::<Float64Array>().unwrap().value(second.row);
                    assert_eq!(second.to_bits(), nan64.to_bits());
                }
                assert!(last.is_null().unwrap());
            }
        }
        assert_eq!(seen, 3);
        assert!(execution.context.spill_peak_bytes() > 0);
        assert_eq!(execution.context.spill_bytes(), 0);
        drop(output);
        assert_eq!(memory.used_bytes(), baseline);
    }

    #[tokio::test]
    async fn spilled_full_and_right_joins_keep_unmatched_arrow_positions() {
        use rtdb_plan::{BinaryOp, JoinKind, Relation};
        let (state, table, _, store, _) = persisted_page_fixture().await;
        for kind in [JoinKind::Full, JoinKind::Right] {
            let storage = Arc::new(BufferPool::new(store.clone(), 1 << 20, &rtdb_testkit::TestHostClock));
            let (left, mut execution, memory) = descriptor_scan(state.value().snapshot(), table.clone(), storage);
            let context = Arc::get_mut(&mut execution.context).unwrap();
            context.options.join_build_rows = 1;
            let mut right = left.clone();
            right.columns[0].id = ColumnId(10);
            let key = Expr::binary(BinaryOp::Add, left.columns[0].expression(), Expr::Literal(Value::I64(1)));
            let condition = Expr::binary(BinaryOp::Eq, key, right.columns[0].expression());
            let relation = Arc::new(Relation::join(
                Arc::new(Relation::scan(left).unwrap()), Arc::new(Relation::scan(right).unwrap()), kind, Some(condition),
            ).unwrap());
            let runtime = rtdb_query_operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
            let mut baseline = semantic_pages(Arc::clone(&runtime), execution.clone()).await.unwrap();
            let mut expected = Vec::new();
            while let Some(page) = baseline.next_page().await.unwrap() { expected.extend(page.rows().iter().map(|row| row.values.clone())); }
            drop(baseline);
            let mut columns = crate::operators::build_columns(runtime, execution.clone()).await.unwrap().expect("Expected Arrow spill");
            let mut actual = Vec::new();
            while let Some(batch) = columns.next_batch().await.unwrap() {
                assert!(execution.context.spill_bytes() > 0);
                assert!(batch.columns.iter().any(|column| !matches!(column, rtdb_query_columnar::Column::Values(_))));
                actual.extend((0..batch.len).map(|row| batch.columns.iter().map(|column| column.value(row).unwrap()).collect::<Vec<_>>()));
            }
            assert_eq!(actual, expected);
            assert_eq!(actual.len(), if kind == JoinKind::Full { 4 } else { 3 });
            for row in [[Value::I64(1), Value::I64(2)], [Value::I64(2), Value::I64(3)], [Value::Null, Value::I64(1)]] {
                assert!(actual.contains(&row.to_vec()));
            }
            if kind == JoinKind::Full {
                assert!(actual.contains(&vec![Value::I64(3), Value::Null]));
            }
            assert_eq!(execution.context.spill_bytes(), 0);
        }
    }

    #[tokio::test]
    async fn computed_projection_keeps_cold_scan_payloads_and_list_children_in_arrow() {
        use rtdb_plan::{NamedExpr, Relation};

        let (state, table, _, store, _) = persisted_page_fixture().await;
        let storage = Arc::new(BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock));
        let (scan, mut execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
        Arc::get_mut(&mut execution.context).unwrap().options.batch_rows = 1;
        let value = scan.columns[0].clone();
        let pair = Expr::List(vec![value.expression(), value.expression()]);
        let remainder = Expr::Call {
            name: "mod".into(), args: vec![value.expression(), Expr::Literal(Value::I64(2))],
            return_type: LogicalType::Scalar(ScalarType::I64),
        };
        assert!(rtdb_query_functions::projection::shaped(&remainder));
        let named = |id, name: &str, expr: Expr| NamedExpr {
            field: Field { id: ColumnId(id), name: name.into(), data_type: expr.data_type(), ..value.clone() },
            expr,
        };
        let scan = Arc::new(Relation::scan(scan).unwrap());
        let relation = Arc::new(scan.project(vec![
            named(1, "source", value.expression()), named(2, "pair", pair), named(3, "remainder", remainder),
        ]).unwrap());
        let prepared = crate::PreparedQuery::new(Arc::clone(&relation)).unwrap();
        let mut output = prepared.execute_columns(Arc::clone(&execution.context), vec![]).await.unwrap();
        let runtime = rtdb_query_operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
        let mut baseline = semantic_pages(Arc::clone(&runtime), execution.clone()).await.unwrap();
        let mut cursor = crate::operators::build_columns(runtime, execution).await.unwrap().expect("Expected columnar projection");
        let mut observed = 0;
        while let Some(batch) = cursor.next_batch().await.unwrap() {
            assert!(matches!(batch.columns[0], rtdb_query_columnar::Column::Arrow { .. }));
            let rtdb_query_columnar::Column::Arrow { array, .. } = &batch.columns[1] else { panic!("Expected an Arrow list"); };
            assert!(array.as_any().is::<arrow_array::ListArray>());
            let rtdb_query_columnar::Column::Arrow { array, .. } = &batch.columns[2] else { panic!("Expected an Arrow remainder"); };
            assert!(array.as_any().is::<arrow_array::Int64Array>());
            let page = baseline.next_page().await.unwrap().unwrap();
            assert_eq!(page.len(), batch.len);
            for (row, expected) in page.rows().iter().enumerate() {
                let actual = batch.columns.iter().map(|column| column.value(row).unwrap()).collect::<Vec<_>>();
                assert_eq!(actual, expected.values);
                observed += 1;
            }
        }
        assert_eq!(observed, 3);
        assert!(baseline.next_page().await.unwrap().is_none());
        for _ in 0..observed {
            assert_eq!(output.next_batch().await.unwrap().unwrap().batch().num_rows(), 1);
        }
        assert!(output.next_batch().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn semi_and_anti_joins_pick_probe_vectors_once_per_row() {
        use rtdb_plan::{BinaryOp, JoinKind, Relation};

        let (state, table, _) = live_table_with_values(vec![
            Value::I64(1), Value::I64(1), Value::Null,
        ]);
        let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let (left, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
        let mut right = left.clone();
        right.columns[0].id = ColumnId(10);
        let left_value = left.columns[0].expression();
        let right_value = right.columns[0].expression();
        right.predicates.push(Expr::binary(BinaryOp::Eq, right_value.clone(), Expr::Literal(Value::I64(1))));
        let condition = Expr::binary(BinaryOp::Eq, left_value, right_value);
        let left = Arc::new(Relation::scan(left).unwrap());
        let right = Arc::new(Relation::scan(right).unwrap());
        for kind in [JoinKind::Semi, JoinKind::Anti] {
            let relation = Arc::new(Relation::join(Arc::clone(&left), Arc::clone(&right), kind, Some(condition.clone())).unwrap());
            let runtime = rtdb_query_operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
            let mut expected = semantic_pages(Arc::clone(&runtime), execution.clone()).await.unwrap();
            let mut cursor = crate::operators::build_columns(runtime, execution.clone()).await.unwrap().expect("Expected columnar join");
            let mut actual = Vec::new();
            let mut baseline = Vec::new();
            while let Some(batch) = cursor.next_batch().await.unwrap() {
                assert!(matches!(batch.columns.as_slice(), [rtdb_query_columnar::Column::Arrow { .. } | rtdb_query_columnar::Column::Selected(_)]));
                actual.extend((0..batch.len).map(|row| batch.columns[0].value(row).unwrap()));
            }
            while let Some(page) = expected.next_page().await.unwrap() {
                baseline.extend(page.rows().iter().map(|row| row.values[0].clone()));
            }
            assert_eq!(actual, baseline);
            let values = match kind { JoinKind::Semi => vec![Value::I64(1); 2], _ => vec![Value::Null] };
            assert_eq!(actual, values);
        }
    }

    #[tokio::test]
    async fn computed_join_with_a_residual_expression_keeps_arrow_payloads() {
        use rtdb_plan::{BinaryOp, JoinKind, Relation};

        let (state, table, _) = live_table_with_values([Value::I64(1), Value::I64(2), Value::I64(3), Value::Null]);
        let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let (left, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
        let mut right = left.clone();
        right.columns[0].id = ColumnId(10);
        let left_value = left.columns[0].expression();
        let right_value = right.columns[0].expression();
        let key = Expr::binary(BinaryOp::Add, left_value.clone(), Expr::Literal(Value::I64(1)));
        let equality = Expr::binary(BinaryOp::Eq, key, right_value.clone());
        let residual = Expr::binary(BinaryOp::Lt,
            Expr::binary(BinaryOp::Add, left_value, Expr::Literal(Value::I64(0))), right_value);
        let relation = Arc::new(Relation::join(
            Arc::new(Relation::scan(left).unwrap()), Arc::new(Relation::scan(right).unwrap()),
            JoinKind::Inner, Some(Expr::binary(BinaryOp::And, equality, residual)),
        ).unwrap());
        let runtime = rtdb_query_operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
        let mut rows = semantic_pages(Arc::clone(&runtime), execution.clone()).await.unwrap();
        let mut columns = crate::operators::build_columns(runtime, execution).await.unwrap().expect("Expected Arrow join");
        let mut expected = Vec::new();
        let mut actual = Vec::new();
        while let Some(page) = rows.next_page().await.unwrap() {
            expected.extend(page.rows().iter().map(|row| row.values.clone()));
        }
        while let Some(page) = columns.next_batch().await.unwrap() {
            assert_eq!(page.columns.len(), 2);
            assert!(page.columns.iter().all(|column| !matches!(column, rtdb_query_columnar::Column::Values(_))));
            actual.extend((0..page.len).map(|row| page.columns.iter().map(|column| column.value(row).unwrap()).collect::<Vec<_>>()));
        }
        assert_eq!(actual, expected);
        assert_eq!(actual.len(), 2);
        for value in 1..=2 {
            assert!(actual.contains(&vec![Value::I64(value), Value::I64(value + 1)]));
        }
    }

    #[tokio::test]
    async fn ordered_list_and_percentile_aggregates_select_arrow_positions() {
        use rtdb_plan::{AggregateExpr, AggregateFunction, BinaryOp, NamedExpr, PercentileFraction, PercentileKind, Relation, RelationNode, Schema, SetOperator, SortExpr};
        let (state, table, _) = live_table_with_values([Value::I64(1), Value::I64(3), Value::I64(2)]);
        let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let (scan, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
        let expression = scan.columns[0].expression();
        let value_field = scan.columns[0].clone();
        let mut order = value_field.clone();
        order.id = ColumnId(8);
        order.name = "order_key".into();
        order.data_type = LogicalType::Scalar(ScalarType::I64).maybe();
        let scan = Arc::new(Relation::scan(scan).unwrap());
        let schema = scan.schema().clone();
        let tail = Arc::new(Relation::new(schema.clone(), RelationNode::Values {
            rows: vec![vec![Expr::Literal(Value::I64(2))], vec![Expr::Literal(Value::Null)]],
        }).unwrap());
        let joined = Arc::new(Relation::new(schema, RelationNode::Set { left: scan, right: tail, operator: SetOperator::Union, all: true }).unwrap());
        let input = Arc::new(joined.project(vec![
            NamedExpr { field: value_field.clone(), expr: expression.clone() },
            NamedExpr { field: order.clone(), expr: Expr::binary(BinaryOp::Subtract, Expr::Literal(Value::I64(0)), expression.clone()) },
        ]).unwrap());
        let mut field = value_field;
        field.id = ColumnId(9);
        field.name = "collected".into();
        field.data_type = LogicalType::list(expression.data_type()).maybe();
        let mut discrete = field.clone();
        discrete.id = ColumnId(10);
        discrete.name = "discrete".into();
        discrete.data_type = expression.data_type().maybe();
        let mut continuous = discrete.clone();
        continuous.id = ColumnId(11);
        continuous.name = "continuous".into();
        continuous.data_type = LogicalType::Scalar(ScalarType::F64).maybe();
        let percentile = |field: rtdb_plan::Field, kind| AggregateExpr { field, function: AggregateFunction::Percentile {
            kind, fraction: PercentileFraction::Literal(0.75), descending: false,
        }, argument: Some(expression.clone()), distinct: false, filter: None, order_by: vec![] };
        let relation = Arc::new(Relation::new(Schema::new(vec![field.clone(), discrete.clone(), continuous.clone()]).unwrap(), RelationNode::Aggregate {
            input, groups: vec![],
            aggregates: vec![AggregateExpr {
                field, function: AggregateFunction::ArrayAgg, argument: Some(expression.clone()),
                distinct: true, filter: Some(Expr::binary(BinaryOp::Gt, expression.clone(), Expr::Literal(Value::I64(1)))),
                order_by: vec![SortExpr { expr: order.expression(), descending: false, nulls_first: false }],
            }, percentile(discrete, PercentileKind::Discrete), percentile(continuous, PercentileKind::Continuous)],
        }).unwrap());
        let runtime = rtdb_query_operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
        let mut rows = semantic_pages(Arc::clone(&runtime), execution.clone()).await.unwrap();
        let mut columns = crate::operators::build_columns(runtime, execution).await.unwrap().expect("Expected Arrow aggregate");
        let page = columns.next_batch().await.unwrap().unwrap();
        assert!(page.columns.iter().all(|column| !matches!(column, rtdb_query_columnar::Column::Values(_))));
        let actual = page.columns.iter().map(|column| column.value(0).unwrap()).collect::<Vec<_>>();
        assert_eq!(actual, [Value::list(vec![Value::I64(3), Value::I64(2)]), Value::I64(2), Value::F64(2.25)]);
        assert_eq!(actual, rows.next_page().await.unwrap().unwrap().rows()[0].values);
        assert!(columns.next_batch().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn limit_zero_leaves_the_arrow_membership_build_unopened() {
        use rtdb_plan::{BinaryOp, Relation, RelationNode, Schema, TemporalFilter};
        let (state, table, _) = live_table_with_values([Value::I64(1)]);
        let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let (probe, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
        let mut build = probe.clone();
        build.columns[0].id = ColumnId(10);
        build.valid_time = TemporalFilter::At(Expr::Literal(Value::Bool(true)));
        let comparison = Expr::binary(BinaryOp::Eq, probe.columns[0].expression(), build.columns[0].expression());
        let input = Arc::new(Relation::scan(probe).unwrap());
        let dependent = Arc::new(Relation::scan(build).unwrap());
        let output = rtdb_plan::Field { id: ColumnId(11), name: "member".into(), qualifier: None,
            qualified_only: false, unnamed: false, data_type: LogicalType::Scalar(ScalarType::Bool).maybe() };
        let schema = input.schema().concat(&Schema::new(vec![output.clone()]).unwrap()).unwrap();
        let mark = Arc::new(Relation::new(schema, RelationNode::Mark { input, dependent, arguments: vec![],
            condition: None, comparison, output }).unwrap());
        let relation = Arc::new(mark.limit(None, Some(Expr::Literal(Value::I64(0)))).unwrap());
        let runtime = rtdb_query_operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
        let mut rows = semantic_pages(Arc::clone(&runtime), execution.clone()).await.unwrap();
        let mut columns = crate::operators::build_columns(runtime, execution).await.unwrap().expect("Expected Arrow membership");
        assert!(rows.next_page().await.unwrap().is_none());
        assert!(columns.next_batch().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn uuid_groups_keep_their_first_arrow_key_positions() {
        use rtdb_plan::{AggregateExpr, AggregateFunction, NamedExpr, Relation, RelationNode, Schema};
        let one = Value::Uuid([1; 16]);
        let two = Value::Uuid([2; 16]);
        let (state, table, _) = live_table_with_values([two.clone(), one.clone(), two.clone()]);
        let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let (scan, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
        let key = scan.columns[0].clone();
        let count = rtdb_plan::Field { id: ColumnId(8), name: "count".into(), qualifier: None,
            qualified_only: false, unnamed: false, data_type: LogicalType::Scalar(ScalarType::I64) };
        let relation = Arc::new(Relation::new(Schema::new(vec![key.clone(), count.clone()]).unwrap(), RelationNode::Aggregate {
            input: Arc::new(Relation::scan(scan).unwrap()), groups: vec![NamedExpr { field: key.clone(), expr: key.expression() }],
            aggregates: vec![AggregateExpr { field: count, function: AggregateFunction::CountStar, argument: None, distinct: false, filter: None, order_by: vec![] }],
        }).unwrap());
        let runtime = rtdb_query_operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
        let mut pages = semantic_pages(Arc::clone(&runtime), execution.clone()).await.unwrap();
        let mut columns = crate::operators::build_columns(runtime, execution).await.unwrap().expect("Expected Arrow grouping");
        let batch = columns.next_batch().await.unwrap().unwrap();
        assert!(batch.columns.iter().all(|column| !matches!(column, rtdb_query_columnar::Column::Values(_))));
        let actual = (0..batch.len).map(|row| batch.columns.iter().map(|column| column.value(row).unwrap()).collect::<Vec<_>>()).collect::<Vec<_>>();
        assert_eq!(actual, [vec![two, Value::I64(2)], vec![one, Value::I64(1)]]);
        assert_eq!(actual, pages.next_page().await.unwrap().unwrap().rows().iter().map(|row| row.values.clone()).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn a_projected_arrow_join_fills_flight_transport_batches() {
        use rtdb_plan::{BinaryOp, JoinKind, NamedExpr, Relation};

        let (state, table, _) = live_table_with_values([Value::I64(1), Value::I64(1), Value::I64(1)]);
        let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let (left, mut execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
        Arc::get_mut(&mut execution.context).unwrap().options.batch_rows = 2;
        let mut right = left.clone();
        right.columns[0].id = ColumnId(10);
        let field = left.columns[0].clone();
        let equality = Expr::binary(BinaryOp::Eq, field.expression(), right.columns[0].expression());
        let join = Arc::new(Relation::join(Arc::new(Relation::scan(left).unwrap()), Arc::new(Relation::scan(right).unwrap()),
            JoinKind::Inner, Some(equality)).unwrap());
        let relation = Arc::new(join.project(vec![NamedExpr { expr: field.expression(), field }]).unwrap());
        let runtime = rtdb_query_operators::EmittedRelation::derive(Arc::clone(&relation), &[], &memory).unwrap();
        assert!(crate::operators::build_columns(runtime, execution.clone()).await.unwrap().is_some());
        let prepared = crate::PreparedQuery::new(relation).unwrap();
        let mut cursor = prepared.execute_columns(execution.context, vec![]).await.unwrap();
        let mut batches = Vec::new();
        while let Some(batch) = cursor.next_batch().await.unwrap() { batches.push(batch.batch().num_rows()); }
        assert_eq!(batches, [2, 2, 2, 2, 1]);
    }

    #[tokio::test]
    async fn columnar_literal_unions_fill_the_transport_batch_before_publishing_rows() {
        use rtdb_plan::{NamedExpr, Relation, RelationNode, Schema, SetOperator};

        let (state, table, _) = live_table_with_values([Value::I64(1)]);
        let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let (scan, mut execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
        Arc::get_mut(&mut execution.context).unwrap().options.batch_rows = 2;
        let field = scan.columns[0].clone();
        let schema = Schema::new(vec![field.clone()]).unwrap();
        let values = |value| Arc::new(Relation::new(schema.clone(), RelationNode::Values {
            rows: vec![vec![Expr::Literal(Value::I64(value))]],
        }).unwrap());
        let union = |right| Arc::new(Relation::new(schema.clone(), RelationNode::Set {
            left: values(7), right, operator: SetOperator::Union, all: true,
        }).unwrap());
        let success = crate::PreparedQuery::new(union(values(8))).unwrap();
        let mut batches = success.execute_columns(Arc::clone(&execution.context), vec![]).await.unwrap();
        let batch = batches.next_batch().await.unwrap().unwrap();
        let values_out = batch.batch().column(0).as_any().downcast_ref::<arrow_array::Int64Array>().unwrap();
        assert_eq!(values_out.values().as_ref(), &[7, 8]);
        assert!(batches.next_batch().await.unwrap().is_none());

        let projection = Arc::new(values(0).project(vec![NamedExpr {
            field: field.clone(), expr: Expr::Call {
                name: "mod".into(), args: vec![Expr::Literal(Value::I64(5)), field.expression()],
                return_type: field.data_type.clone(),
            },
        }]).unwrap());
        let relation = union(projection);
        let runtime = rtdb_query_operators::EmittedRelation::derive(Arc::clone(&relation), &[], &memory).unwrap();
        assert!(crate::operators::build_columns(runtime, execution.clone()).await.unwrap().is_some());
        let prepared = crate::PreparedQuery::new(relation).unwrap();
        let mut rows = prepared.execute(Arc::clone(&execution.context), vec![]).await.unwrap();
        let mut batches = prepared.execute_columns(execution.context, vec![]).await.unwrap();
        let expected = rows.next_batch().await.err().expect("The second row fails before the first batch is published");
        let actual = batches.next_batch().await.err().expect("The second row fails before the first batch is published");
        assert_eq!(actual.code, expected.code);
        assert!(batches.next_batch().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn computed_scan_and_literal_rows_feed_a_struct_mutation_projection_as_vectors() {
        use rtdb_plan::{NamedExpr, Relation, RelationNode, Schema};

        let (state, table, _, store, _) = persisted_page_fixture().await;
        let storage = Arc::new(BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock));
        let (scan, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
        let source = scan.columns[0].clone();
        let named = |id, name: &str, expr: Expr| NamedExpr {
            field: Field { id: ColumnId(id), name: name.into(), data_type: expr.data_type(), ..source.clone() },
            expr,
        };
        let remainder = Expr::Call {
            name: "mod".into(), args: vec![source.expression(), Expr::Literal(Value::I64(2))],
            return_type: LogicalType::Scalar(ScalarType::I64),
        };
        let literal = Relation::new(Schema::new(vec![source.clone()]).unwrap(), RelationNode::Values {
            rows: (1..=3).map(|value| vec![Expr::Literal(Value::I64(value))]).collect(),
        }).unwrap();
        for input in [Relation::scan(scan).unwrap(), literal] {
            let projected = Arc::new(Arc::new(input).project(vec![
                named(1, "source", source.expression()), named(2, "remainder", remainder.clone()),
            ]).unwrap());
            let key = Expr::Call {
                name: "mod".into(), args: vec![projected.schema().fields()[0].expression(), Expr::Literal(Value::I64(3))],
                return_type: LogicalType::Scalar(ScalarType::I64),
            };
            let document = Expr::RowCopy(projected.schema().fields().to_vec());
            let relation = Arc::new(projected.project(vec![named(3, "key", key), named(4, "doc", document)]).unwrap());
            let runtime = rtdb_query_operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
            let mut baseline = semantic_pages(Arc::clone(&runtime), execution.clone()).await.unwrap();
            let mut cursor = crate::operators::build_columns(runtime, execution.clone()).await.unwrap().expect("Expected a columnar document projection");
            let mut seen = 0;
            while let Some(batch) = cursor.next_batch().await.unwrap() {
                assert!(matches!(batch.columns[0], rtdb_query_columnar::Column::Arrow { .. }));
                let rtdb_query_columnar::Column::Arrow { array, .. } = &batch.columns[1] else { panic!("Expected an Arrow document"); };
                let document = array.as_any().downcast_ref::<arrow_array::StructArray>().unwrap();
                assert_eq!(document.num_columns(), 2);
                assert!(document.columns().iter().all(|column| column.as_any().is::<arrow_array::Int64Array>()));
                let page = baseline.next_page().await.unwrap().unwrap();
                assert_eq!(page.len(), batch.len);
                for (row, expected) in page.rows().iter().enumerate() {
                    let actual = batch.columns.iter().map(|column| column.value(row).unwrap()).collect::<Vec<_>>();
                    assert_eq!(actual, expected.values);
                    seen += 1;
                }
            }
            assert_eq!(seen, 3);
            assert!(baseline.next_page().await.unwrap().is_none());
        }
    }

    #[tokio::test]
    async fn columnar_outer_joins_preserve_null_keys_unmatched_positions_and_empty_inputs() {
        use rtdb_plan::{BinaryOp, JoinKind, Relation};

        let (state, table, _) = live_table_with_values([Value::I64(1), Value::I64(2), Value::Null]);
        let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let (mut left, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
        left.columns.push(Field { id: ColumnId(1), name: "_id".into(), qualifier: None, qualified_only: false,
            unnamed: false, data_type: LogicalType::Scalar(ScalarType::I64) });
        let mut right = left.clone();
        for field in &mut right.columns { field.id.0 += 10; }
        let condition = Expr::binary(BinaryOp::Eq, left.columns[0].expression(), right.columns[0].expression());
        left.predicates.push(Expr::binary(BinaryOp::NotEq, left.columns[1].expression(), Expr::Literal(Value::I64(2))));
        right.predicates.push(Expr::binary(BinaryOp::NotEq, right.columns[1].expression(), Expr::Literal(Value::I64(1))));
        for (kind, empty_side) in [
            (JoinKind::Full, None), (JoinKind::Left, None), (JoinKind::Right, None), (JoinKind::Single, None),
            (JoinKind::Full, Some(0)), (JoinKind::Full, Some(1)),
        ] {
            let (mut left, mut right) = (left.clone(), right.clone());
            if let Some(side) = empty_side {
                let input = if side == 0 { &mut left } else { &mut right };
                input.predicates.push(Expr::Literal(Value::Bool(false)));
            }
            let plan = Arc::new(Relation::join(
                Arc::new(Relation::scan(left).unwrap()), Arc::new(Relation::scan(right).unwrap()), kind, Some(condition.clone()),
            ).unwrap());
            let runtime = rtdb_query_operators::EmittedRelation::derive(plan, &[], &memory).unwrap();
            let mut expected = semantic_pages(Arc::clone(&runtime), execution.clone()).await.unwrap();
            let mut cursor = crate::operators::build_columns(runtime, execution.clone()).await.unwrap().expect("Expected columnar join");
            let mut actual = Vec::new();
            let mut baseline = Vec::new();
            while let Some(batch) = cursor.next_batch().await.unwrap() {
                assert!(batch.columns.iter().all(|column| !matches!(column, rtdb_query_columnar::Column::Values(_))));
                actual.extend((0..batch.len).map(|row| batch.columns.iter().map(|column| column.value(row).unwrap()).collect::<Vec<_>>()));
            }
            while let Some(page) = expected.next_page().await.unwrap() {
                baseline.extend(page.rows().iter().map(|row| row.values.clone()));
            }
            assert_eq!(actual, baseline, "{kind:?} with empty side {empty_side:?}");
            assert!(!actual.is_empty());
        }
    }

    #[tokio::test]
    async fn columnar_single_join_detects_duplicate_matches_before_emitting_a_page() {
        use rtdb_plan::{BinaryOp, JoinKind, Relation};

        let (state, table, _) = live_table_with_values([Value::I64(1), Value::I64(1)]);
        let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let (left, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
        let mut right = left.clone();
        right.columns[0].id = ColumnId(10);
        let condition = Expr::binary(BinaryOp::Eq, left.columns[0].expression(), right.columns[0].expression());
        let plan = Arc::new(Relation::join(
            Arc::new(Relation::scan(left).unwrap()), Arc::new(Relation::scan(right).unwrap()), JoinKind::Single, Some(condition),
        ).unwrap());
        let runtime = rtdb_query_operators::EmittedRelation::derive(plan, &[], &memory).unwrap();
        let mut cursor = crate::operators::build_columns(runtime, execution).await.unwrap().expect("Expected columnar join");
        assert_eq!(cursor.next_batch().await.err().unwrap().code, rtdb_query_operators::cardinality_violation().code);
        assert!(cursor.next_batch().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn outer_unnest_expands_list_positions_and_keeps_arrow_payloads() {
        use rtdb_plan::{Relation, RelationNode, Schema};

        let (state, table, _) = live_table_with_values(vec![
            Value::list(vec![Value::I64(10), Value::I64(20)]),
            Value::Null,
            Value::list(vec![Value::I64(30)]),
        ]);
        let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let (scan, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
        let expr = scan.columns[0].expression();
        let mut element = scan.columns[0].clone();
        element.id = ColumnId(10);
        element.name = "element".into();
        element.data_type = LogicalType::Scalar(ScalarType::I64).maybe();
        let mut ordinal = element.clone();
        ordinal.id = ColumnId(11);
        ordinal.name = "ordinal".into();
        ordinal.data_type = LogicalType::Scalar(ScalarType::I32).maybe();
        let scan = Arc::new(Relation::scan(scan).unwrap());
        let schema = scan.schema().concat(&Schema::new(vec![element.clone(), ordinal.clone()]).unwrap()).unwrap();
        let relation = Arc::new(Relation::new(schema, RelationNode::Unnest {
            input: scan, expr, element, ordinality: Some(ordinal), outer: true,
        }).unwrap());
        let runtime = rtdb_query_operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
        let mut cursor = crate::operators::build_columns(runtime, execution).await.unwrap().expect("Expected a batch unnest");
        let mut elements = Vec::new();
        let mut ordinals = Vec::new();
        while let Some(page) = cursor.next_batch().await.unwrap() {
            assert!(matches!(page.columns[1], rtdb_query_columnar::Column::Selected(_)));
            assert!(matches!(page.columns[2], rtdb_query_columnar::Column::Arrow { .. }));
            for row in 0..page.len {
                elements.push(page.columns[1].value(row).unwrap());
                ordinals.push(page.columns[2].value(row).unwrap());
            }
        }
        assert_eq!(elements, [Value::I64(10), Value::I64(20), Value::Null, Value::I64(30)]);
        assert_eq!(ordinals, [Value::I32(1), Value::I32(2), Value::Null, Value::I32(1)]);
    }

    #[tokio::test]
    async fn row_number_and_relation_ordinality_append_vectors_to_scan_batches() {
        use rtdb_plan::{OrdinalityScope, Relation, RelationNode, Schema, SortExpr, WindowExpr, WindowFunction};

        let (state, table, _, store, _) = persisted_page_fixture().await;
        let storage = Arc::new(BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock));
        let (scan, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
        let key = scan.columns[0].expression();
        let mut field = scan.columns[0].clone();
        field.id = ColumnId(10);
        field.name = "row_no".into();
        field.data_type = LogicalType::Scalar(ScalarType::I64);
        let scan = Arc::new(Relation::scan(scan).unwrap());
        let ordinal = Arc::new(Arc::clone(&scan).with_ordinality(field.clone(), OrdinalityScope::Relation).unwrap());
        let schema = scan.schema().concat(&Schema::new(vec![field.clone()]).unwrap()).unwrap();
        let window = Arc::new(Relation::new(schema, RelationNode::Window {
            input: scan, partition_by: vec![], order_by: vec![SortExpr { expr: key, descending: true, nulls_first: false }],
            expressions: vec![WindowExpr { field, function: WindowFunction::RowNumber }],
        }).unwrap());
        for (relation, expected) in [(ordinal, [1, 2, 3]), (window, [3, 2, 1])] {
            let runtime = rtdb_query_operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
            let mut cursor = crate::operators::build_columns(runtime, execution.clone()).await.unwrap().expect("Expected a batch cursor");
            let mut values = Vec::new();
            let mut ordinals = Vec::new();
            while let Some(page) = cursor.next_batch().await.unwrap() {
                let [rtdb_query_columnar::Column::Arrow { array: value, .. }, rtdb_query_columnar::Column::Arrow { array: ordinal, .. }] = page.columns.as_slice() else {
                    panic!("Expected an Arrow payload and ordinality");
                };
                let get = |array: &dyn arrow_array::Array| array.as_any().downcast_ref::<arrow_array::Int64Array>().unwrap().values().to_vec();
                values.extend(get(value.as_ref()));
                ordinals.extend(get(ordinal.as_ref()));
            }
            assert_eq!(values, expected);
            assert_eq!(ordinals, [1, 2, 3]);
        }
    }

    #[tokio::test]
    async fn materialized_cold_scan_replays_arrow_batches_for_both_references() {
        use rtdb_plan::{BinaryOp, MaterializedBinding, NamedExpr, Relation, RelationNode, SetOperator};

        let (state, table, _, store, _) = persisted_page_fixture().await;
        let storage = Arc::new(BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock));
        let (scan, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
        let scan = Arc::new(Relation::scan(scan).unwrap());
        let schema = scan.schema().clone();
        let binding = Arc::new(MaterializedBinding { name: "cte".into(), relation: scan });
        let reference = Arc::new(Relation::new(schema.clone(), RelationNode::Reference { binding: Arc::clone(&binding) }).unwrap());
        let body = Arc::new(Relation::new(schema.clone(), RelationNode::Set {
            left: Arc::clone(&reference), right: reference, operator: SetOperator::Union, all: true,
        }).unwrap());
        let relation = Arc::new(Relation::new(schema, RelationNode::Let { binding, body }).unwrap());
        let runtime = rtdb_query_operators::EmittedRelation::derive(Arc::clone(&relation), &[], &memory).unwrap();
        for (row_threshold, expect_spill) in [(100, false), (2, true)] {
            let mut execution = execution.clone();
            Arc::make_mut(&mut execution.context).options.materialized_spill_rows = row_threshold;
            let mut cursor = crate::operators::build_columns(Arc::clone(&runtime), execution.clone()).await.unwrap().expect("Expected Arrow CTE execution");
            assert_eq!(execution.context.spill_bytes() > 0, expect_spill);
            let mut values = Vec::new();
            while let Some(batch) = cursor.next_batch().await.unwrap() {
                let [rtdb_query_columnar::Column::Arrow { array, .. }] = batch.columns.as_slice() else { panic!("Expected Arrow output"); };
                let array = array.as_any().downcast_ref::<arrow_array::Int64Array>().unwrap();
                values.extend(array.values().iter().copied());
            }
            assert_eq!(values, [1, 2, 3, 1, 2, 3]);
            drop(cursor);
            assert_eq!(execution.context.spill_bytes(), 0);
        }

        let mut field = relation.schema().fields()[0].clone();
        let expr = Expr::binary(BinaryOp::Add, field.expression(), Expr::Literal(Value::I64(1)));
        field.id = ColumnId(10);
        let projected = Arc::new(relation.project(vec![NamedExpr { field, expr }]).unwrap());
        let runtime = rtdb_query_operators::EmittedRelation::derive(Arc::clone(&projected), &[], &memory).unwrap();
        let mut cursor = crate::operators::build_columns(runtime, execution.clone()).await.unwrap().expect("Expected a nested Arrow CTE");
        let mut values = Vec::new();
        while let Some(batch) = cursor.next_batch().await.unwrap() {
            assert!(matches!(batch.columns[0], rtdb_query_columnar::Column::Arrow { .. }));
            values.extend((0..batch.len).map(|row| batch.columns[0].value(row).unwrap()));
        }
        assert_eq!(values, [2, 3, 4, 2, 3, 4].map(Value::I64));
        drop(cursor);
        assert_eq!(execution.context.spill_bytes(), 0);
        let prepared = crate::PreparedQuery::new(projected).unwrap();
        let mut cursor = prepared.execute_columns(execution.context, vec![]).await.unwrap();
        assert_eq!(cursor.next_batch().await.unwrap().unwrap().batch().num_rows(), 6);
        assert!(cursor.next_batch().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn window_shifts_gather_arrow_cells_across_sorted_batches() {
        use rtdb_plan::{Relation, RelationNode, Schema, SortExpr, WindowExpr, WindowFunction};

        let (state, table, _, store, _) = persisted_page_fixture().await;
        let storage = Arc::new(BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock));
        let (scan, mut execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
        Arc::get_mut(&mut execution.context).unwrap().options.batch_rows = 1;
        let key = scan.columns[0].expression();
        let column = scan.columns[0].id;
        let scan = Arc::new(Relation::scan(scan).unwrap());
        for offset in [1, i64::MAX as u64] {
            let expressions: Vec<_> = [
                ("next", WindowFunction::Lead { column, offset }),
                ("previous", WindowFunction::Lag { column, offset: 1 }),
            ].into_iter().enumerate().map(|(index, (name, function))| {
                let mut field = scan.schema().get(column).unwrap().clone();
                field.id = ColumnId(10 + index as u32);
                field.name = name.into();
                field.data_type = field.data_type.maybe();
                WindowExpr { field, function }
            }).collect();
            let suffix = Schema::new(expressions.iter().map(|expr| expr.field.clone()).collect()).unwrap();
            let schema = scan.schema().concat(&suffix).unwrap();
            let relation = Arc::new(Relation::new(schema, RelationNode::Window {
                input: Arc::clone(&scan), partition_by: vec![], order_by: vec![SortExpr { expr: key.clone(), descending: true, nulls_first: false }], expressions,
            }).unwrap());
            let runtime = rtdb_query_operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
            let mut cursor = crate::operators::build_columns(runtime, execution.clone()).await.unwrap().expect("Expected a batch cursor");
            if offset > 1 {
                let error = cursor.next_batch().await.err().expect("Expected an offset overflow");
                assert!(error.code.ends_with("window-offset"));
                assert!(cursor.next_batch().await.unwrap().is_none());
                continue;
            }
            let mut rows = Vec::new();
            while let Some(page) = cursor.next_batch().await.unwrap() {
                assert_eq!(page.len, 1);
                assert!(matches!(page.columns[0], rtdb_query_columnar::Column::Arrow { .. }));
                assert!(page.columns[1..].iter().all(|column| matches!(column, rtdb_query_columnar::Column::Selected(_))));
                rows.push(page.columns.iter().map(|column| column.value(0).unwrap()).collect::<Vec<_>>());
            }
            assert_eq!(rows, [
                vec![Value::I64(3), Value::I64(2), Value::Null],
                vec![Value::I64(2), Value::I64(1), Value::I64(3)],
                vec![Value::I64(1), Value::Null, Value::I64(2)],
            ]);
        }
    }

    #[tokio::test]
    async fn partitioned_window_keeps_arrow_values_and_shifts_inside_each_group() {
        use rtdb_plan::{Relation, RelationNode, Schema, SortExpr, WindowExpr, WindowFunction};

        let (state, table, _) = live_table_with_values([Value::I64(1), Value::I64(2), Value::I64(1)]);
        let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let (mut scan, mut execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
        Arc::get_mut(&mut execution.context).unwrap().options.batch_rows = 1;
        let group = scan.columns[0].id;
        let mut id = scan.columns[0].clone();
        id.id = ColumnId(1);
        id.name = "_id".into();
        let sort = id.expression();
        scan.columns.push(id.clone());
        let scan = Arc::new(Relation::scan(scan).unwrap());
        let mut ordinal = id.clone();
        ordinal.id = ColumnId(2);
        ordinal.name = "ordinal".into();
        let mut next = id.clone();
        next.id = ColumnId(3);
        next.name = "next_id".into();
        next.data_type = next.data_type.maybe();
        let schema = scan.schema().concat(&Schema::new(vec![ordinal.clone(), next.clone()]).unwrap()).unwrap();
        let relation = Arc::new(Relation::new(schema, RelationNode::Window {
            input: scan,
            partition_by: vec![group],
            order_by: vec![SortExpr { expr: sort, descending: true, nulls_first: false }],
            expressions: vec![
                WindowExpr { field: ordinal, function: WindowFunction::RowNumber },
                WindowExpr { field: next, function: WindowFunction::Lead { column: id.id, offset: 1 } },
            ],
        }).unwrap());
        let runtime = rtdb_query_operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
        let mut cursor = crate::operators::build_columns(Arc::clone(&runtime), execution.clone()).await.unwrap().expect("Expected Arrow window");
        let mut rows = Vec::new();
        while let Some(page) = cursor.next_batch().await.unwrap() {
            assert_eq!(page.len, 1);
            assert!(page.columns[..3].iter().all(|column| matches!(column, rtdb_query_columnar::Column::Arrow { .. })));
            assert!(matches!(page.columns[3], rtdb_query_columnar::Column::Selected(_)));
            rows.push(page.columns.iter().map(|column| column.value(0).unwrap()).collect::<Vec<_>>());
        }
        assert_eq!(rows, [
            vec![Value::I64(1), Value::I64(3), Value::I64(1), Value::I64(1)],
            vec![Value::I64(1), Value::I64(1), Value::I64(2), Value::Null],
            vec![Value::I64(2), Value::I64(2), Value::I64(1), Value::Null],
        ]);
        let mut pages = semantic_pages(runtime, execution).await.unwrap();
        let mut reference = Vec::new();
        while let Some(page) = pages.next_page().await.unwrap() {
            reference.extend(page.rows().iter().map(|row| row.values.clone()));
        }
        assert_eq!(rows, reference);
    }

    #[tokio::test]
    async fn grouped_reductions_keep_first_seen_keys_and_emit_counts_as_arrow() {
        use rtdb_plan::{AggregateExpr, AggregateFunction, NamedExpr, Relation, RelationNode, Schema};

        let (state, table, _) = live_table_with_values([Value::I64(2), Value::I64(1), Value::I64(2)]);
        let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let (scan, mut execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
        Arc::get_mut(&mut execution.context).unwrap().options.batch_rows = 1;
        let group = NamedExpr { field: scan.columns[0].clone(), expr: scan.columns[0].expression() };
        let mut count = group.field.clone();
        count.id = ColumnId(3);
        count.name = "n".into();
        let schema = Schema::new(vec![group.field.clone(), count.clone()]).unwrap();
        let scan = Arc::new(Relation::scan(scan).unwrap());
        let plan = Arc::new(Relation::new(schema, RelationNode::Aggregate {
            input: scan, groups: vec![group], aggregates: vec![AggregateExpr {
                field: count, function: AggregateFunction::CountStar, argument: None, distinct: false, filter: None, order_by: vec![],
            }],
        }).unwrap());
        let prepared = crate::PreparedQuery::new(Arc::clone(&plan)).unwrap();
        let mut output = prepared.execute_columns(Arc::clone(&execution.context), vec![]).await.unwrap();
        let runtime = rtdb_query_operators::EmittedRelation::derive(plan, &[], &memory).unwrap();
        let mut arrow = crate::operators::build_columns(Arc::clone(&runtime), execution.clone()).await.unwrap().expect("Expected Arrow aggregate");
        let batch = arrow.next_batch().await.unwrap().unwrap();
        assert_eq!(batch.len, 2);
        assert!(matches!(batch.columns[0], rtdb_query_columnar::Column::Selected(_)));
        assert!(matches!(batch.columns[1], rtdb_query_columnar::Column::Arrow { .. }));
        let rows: Vec<_> = (0..batch.len).map(|row| batch.columns.iter().map(|column| column.value(row).unwrap()).collect::<Vec<_>>()).collect();
        assert_eq!(rows, [vec![Value::I64(2), Value::I64(2)], vec![Value::I64(1), Value::I64(1)]]);
        assert!(arrow.next_batch().await.unwrap().is_none());
        let mut pages = semantic_pages(runtime, execution).await.unwrap();
        let data = pages.next_page().await.unwrap().unwrap();
        assert_eq!(rows, data.rows().iter().map(|row| row.values.clone()).collect::<Vec<_>>());
        for _ in &rows {
            assert_eq!(output.next_batch().await.unwrap().unwrap().batch().num_rows(), 1);
        }
        assert!(output.next_batch().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn a_data_page_outside_its_metadata_path_fails_every_scan_that_reads_it() {
        let (state, table, _, store, _) = persisted_pages(true).await;
        let storage = Arc::new(BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock));
        for scan_number in 0..2 {
            let (scan, execution, _) = descriptor_scan(state.value().snapshot(), table.clone(), Arc::clone(&storage));
            let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();
            let error = loop {
                match cursor.next_page().await {
                    Ok(Some(_)) => continue,
                    Ok(None) => panic!("scan {scan_number} served the misplaced page"),
                    Err(error) => break error,
                }
            };
            assert!(error.code.ends_with("page-path"), "scan {scan_number}: {error:?}");
        }
    }

    async fn scanned_values(snapshot: Snapshot, table: TableRef, storage: &Arc<BufferPool>) -> Vec<Value> {
        let (scan, execution, _) = descriptor_scan(snapshot, table, Arc::clone(storage));
        let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();
        let mut values = Vec::new();
        while let Some(page) = cursor.next_page().await.unwrap() { values.extend(page.rows().iter().map(|row| row.values[0].clone())); }
        values
    }

    #[tokio::test]
    async fn a_rescan_reads_the_decoded_metadata_and_pages_from_the_pool_without_its_objects() {
        let (state, table, _, store, _) = persisted_page_fixture().await;
        let storage = Arc::new(BufferPool::new(Arc::clone(&store) as Arc<dyn ObjectStore>, 1 << 20, &rtdb_testkit::TestHostClock));
        let expected = [Value::I64(1), Value::I64(2), Value::I64(3)];
        assert_eq!(scanned_values(state.value().snapshot(), table.clone(), &storage).await, expected);
        let objects = store.list(None).await.unwrap();
        assert!(objects.iter().all(|object| !storage.holds(&object.key)), "the pool keeps decoded forms rather than the raw objects");
        assert!(storage.retained_bytes() > 0);
        for object in objects { store.delete(&object.key).await.unwrap(); }
        assert_eq!(scanned_values(state.value().snapshot(), table, &storage).await, expected);
    }

    #[tokio::test]
    async fn scans_succeed_on_pools_sharing_a_cache_smaller_than_their_files() {
        let budget = rtdb_keys::storage::cache::CacheBudget::new(64, &rtdb_testkit::TestHostClock);
        let mut fixtures = Vec::new();
        for _ in 0..2 {
            let (state, table, _, store, _) = persisted_page_fixture().await;
            fixtures.push((state, table, Arc::new(BufferPool::with_budget(store, Arc::clone(&budget)))));
        }
        for _ in 0..2 {
            for (state, table, storage) in &fixtures {
                assert_eq!(scanned_values(state.value().snapshot(), table.clone(), storage).await, [Value::I64(1), Value::I64(2), Value::I64(3)]);
                assert!(budget.retained_bytes() <= budget.limit_bytes());
            }
        }
    }

    #[tokio::test]
    async fn persisted_page_descriptors_admit_growth_before_opening_the_data_file() {
        let (state, table, _, store, metadata) = persisted_page_fixture().await;
        let snapshot = absorbed_fixture_snapshot(&state);
        assert_eq!(snapshot.trie_catalog().iter_tries(&table).count(), 2);
        assert_eq!(snapshot.trie_entries(&table).len(), 1);
        assert!(snapshot.segments(&table).is_empty());
        assert_descriptor_lifetime(snapshot.clone(), table.clone(), Arc::clone(&store), Some(metadata)).await;
        assert_combined_summary_replacement(snapshot, table, store).await;
    }

    #[tokio::test]
    async fn a_newer_point_skips_older_files_for_the_same_iid() {
        let (state, table, events, store, _) = persisted_page_fixture().await;
        let memory = MemoryBudget::new(1 << 20);
        let system_time = Timestamp(150);
        let mut write = TransactionBuffer::new(state.value().snapshot(),
            TransactionKey { tx_id: TxId(1), system_time }, memory).unwrap();
        let mut newer = events[0].clone();
        newer.system_from = system_time;
        newer.operation = StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(1)), ("v".into(), Value::I64(7))]));
        write.append(table.clone(), newer).unwrap();
        let storage = Arc::new(BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock));
        let (mut scan, execution, _) = descriptor_scan(write.snapshot().unwrap(), table, storage);
        scan.access.restrict([events[0].iid].into());
        scan.system_time = TemporalFilter::Default;
        let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();
        assert_eq!(cursor.next_page().await.unwrap().unwrap().rows()[0].values, [Value::I64(7)]);
        assert!(cursor.next_page().await.unwrap().is_none());
        let counts = cursor.scan_counts().unwrap();
        assert_eq!((counts.pages_used, counts.rows_read), (1, 1));
        assert!(counts.pages_pruned > 0);
    }

    #[tokio::test]
    async fn live_segment_priority_counts_pruned_segments_before_persisted_pages() {
        let (state, table, events, store, _) = persisted_page_fixture().await;
        let basis = state.freeze().unwrap().hi();
        state.absorb(basis).unwrap();

        let memory = MemoryBudget::new(1 << 20);
        let key = TransactionKey { tx_id: TxId(1), system_time: basis.system_time };
        let mut applied = TransactionBuffer::new(state.value().snapshot(), key, Arc::clone(&memory)).unwrap();
        for event in [&events[0], &events[2]] { applied.append(table.clone(), event.clone()).unwrap(); }
        state.apply(&applied.stage().unwrap()).unwrap();

        let put_overlay = |snapshot, tx_id, value| {
            let key = TransactionKey { tx_id: TxId(tx_id), system_time: basis.system_time };
            let mut write = TransactionBuffer::new(snapshot, key, Arc::clone(&memory)).unwrap();
            let mut event = events[1].clone();
            event.operation = StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(2)), ("v".into(), Value::I64(value))]));
            write.append(table.clone(), event).unwrap();
            write.snapshot().unwrap()
        };
        let older = put_overlay(state.value().snapshot(), 2, 4);
        let mixed = put_overlay(older, 3, 5);
        let segments = mixed.segments(&table);
        assert_eq!(segments.len(), 3);
        let paths: Vec<_> = segments[2].trie().leaves().into_iter().map(|leaf| leaf.path().as_slice()).collect();
        assert_eq!(paths.as_slice(), &[&[0u8][..], &[2u8][..]]);

        let (mut scan, execution, _) = descriptor_scan(mixed, table, Arc::new(BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock)));
        scan.access.restrict([events[1].iid].into_iter().collect());
        let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();
        let partition = cursor.front_partition_mut().unwrap();
        partition.initialize().await.unwrap();
        let pages = &partition.pages();
        assert_eq!(pages.iter().map(|page| page.priority).collect::<Vec<_>>(), [0, 1, 3]);
        assert!(matches!(&pages[0].source, PageSource::Live { .. }));
        assert!(matches!(&pages[1].source, PageSource::Live { .. }));
        assert!(matches!(&pages[2].source, PageSource::File { file: 0, page: 1, .. }));

        let mut rows = Vec::new();
        while let Some(page) = cursor.next_page().await.unwrap() {
            rows.extend(page.rows().iter().map(|row| row.values[0].clone()));
        }
        assert_eq!(rows, [Value::I64(5)]);
    }

    async fn assert_combined_summary_replacement(snapshot: Snapshot, table: TableRef, store: Arc<MemoryStore>) {
        let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(110) };
        let mut write = TransactionBuffer::new(snapshot, key, MemoryBudget::new(1 << 20)).unwrap();
        write.append(table.clone(), StoredEvent { position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: Iid([0xc0; 16]),
            system_from: key.system_time,
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(4)), ("v".into(), Value::I64(4))])),
            recency: None,
        }).unwrap();
        let mixed = write.snapshot().unwrap();
        assert_eq!(mixed.trie_entries(&table).len(), 1);
        assert_eq!(mixed.segments(&table).len(), 1);
        assert_eq!(mixed.segments(&table)[0].trie().leaves().len(), 1);
        let storage = Arc::new(BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock));
        let (scan, execution, memory) = descriptor_scan(mixed, table, Arc::clone(&storage));
        let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();
        let baseline = memory.used_bytes();
        let candidate = std::mem::size_of::<&CatalogTrie>() + 256;
        let old_summary = std::mem::size_of::<PageSummary>() + 256;
        let new_summary = 2 * std::mem::size_of::<PageSummary>() + 256;
        let live_page = std::mem::size_of::<Page>() + 256;
        let headroom = candidate + old_summary + live_page + new_summary - 1;
        let pressure = memory.reserve(memory.limit_bytes() - baseline - headroom).unwrap();
        let retained = baseline + pressure.bytes() + candidate + old_summary + live_page;
        let error = cursor.next_page().await.err().unwrap();
        let expected = format!("Cannot reserve {new_summary} bytes from budget {} with {retained} retained", memory.limit_bytes());
        assert_eq!(error.code, "rtdb/memory-budget-exceeded");
        assert_eq!(error.message.as_deref(), Some(expected.as_str()));
        let partition = cursor.front_partition().unwrap();
        assert!(!partition.initialized());
        assert!(partition.pages().is_empty());
        assert!(!partition.has_task_plan());
        assert_eq!(storage.retained_bytes(), 0);
        assert_eq!(memory.used_bytes(), baseline + pressure.bytes());
        drop(pressure);
        assert_eq!(memory.used_bytes(), baseline);

        let mut rows = Vec::new();
        while let Some(page) = cursor.next_page().await.unwrap() {
            rows.extend(page.rows().iter().map(|row| row.values[0].clone()));
        }
        assert_eq!(rows, [Value::I64(1), Value::I64(2), Value::I64(3), Value::I64(4)]);
        assert_eq!(cursor.scan_counts().unwrap().files_used, 1);
        drop(cursor);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn retained_metadata_uses_the_captured_clock_and_keeps_receipt_and_original_cells() {
        let state = PartitionState::empty(TrieConfig::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
        let memory = MemoryBudget::new(1 << 24);
        let table = TableRef::new("xt", "txs");
        let receipts = TableRef::new("xt", "idempotency_receipts");
        let head = TransactionKey { tx_id: TxId(2), system_time: Timestamp(100) };
        let timestamp = |value| Value::Timestamp { value, unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) };
        let metadata = |byte| Value::Struct(StructFields::from([("payload".into(), Value::Binary(vec![byte; 64]))]));
        let mut write = TransactionBuffer::new(state.value().snapshot(), head, Arc::clone(&memory)).unwrap();
        for id in 0..3 {
            write.put(table.clone(), StructFields::from([
                ("_id".into(), Value::I64(id)), ("system_time".into(), timestamp(100)), ("receipt_time".into(), timestamp(20)),
                ("user_metadata".into(), metadata(id as u8)),
            ]), Interval::ALL).unwrap();
        }
        for (id, value) in [(0, metadata(42)), (1, Value::Null)] {
            write.put(receipts.clone(), StructFields::from([
                ("_id".into(), Value::I64(id)), ("user_metadata".into(), value),
            ]), Interval::from_micros(10, 50).unwrap()).unwrap();
        }
        state.apply(&write.stage().unwrap()).unwrap();

        let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let database = DatabaseSnapshot::from_read(rtdb_testkit::snapshot::over_bare_snapshot(state.value().snapshot()), storage, crate::open_source);
        let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)]), false).unwrap();
        let table = catalog.table(&QualifiedTable { database: "xtdb".into(), table }).unwrap().unwrap();
        let columns = ["_id", "user_metadata"].into_iter().enumerate().map(|(index, name)| Field {
            id: ColumnId(index as u32), name: name.into(), qualifier: None, qualified_only: false,
            unnamed: false, data_type: table.scan_column_type(name),
        }).collect();
        let scan = Scan {
            table, columns, valid_time: TemporalFilter::All, system_time: TemporalFilter::Default,
            clamp_valid_time: false, access: rtdb_plan::ScanAccess::default(), predicates: Vec::new(), nullness: Default::default(),
        };
        let context = QueryContext::new(catalog, Arc::clone(&memory), Timestamp(1_000), "UTC", QueryOptions::default(), &CancellationToken::new()).unwrap();
        let execution = Execution {
            parameters: Arc::new(BoundParameters::infer(Vec::new(), &memory).unwrap()),
            outer: OuterRows::empty(&memory).unwrap(), context, bindings: None, analysis: None,
        };
        let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();
        let mut pages = Vec::new();
        while let Some(page) = cursor.next_batch().await.unwrap() { pages.push(page); }
        drop((cursor, state));
        let mut values = BTreeMap::new();
        for page in pages {
            assert_eq!(page.columns.len(), 2);
            assert!(matches!(&page.columns[1], Column::Selected(_)));
            for row in 0..page.len {
                let Value::I64(id) = page.columns[0].value(row).unwrap() else { panic!("Expected a transaction id"); };
                values.insert(id, page.columns[1].value(row).unwrap());
            }
        }
        assert_eq!(values, BTreeMap::from([(0, metadata(42)), (1, Value::Null), (2, metadata(2))]));
    }


    #[tokio::test]
    async fn frozen_control_history_resolves_ties_by_position_and_respects_erase() {
        let state = PartitionState::empty(TrieConfig::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
        let table = TableRef::new("public", "bj_archive_fixture");
        let memory = MemoryBudget::new(1 << 24);
        for (id, value) in [(0, 9), (1, 10)] {
            let key = TransactionKey { tx_id: TxId(id), system_time: Timestamp(100) };
            let mut write = TransactionBuffer::new(state.value().snapshot(), key, Arc::clone(&memory)).unwrap();
            for entity in [1, 2] {
                write.put(table.clone(), StructFields::from([
                    ("_id".into(), Value::I64(entity)), ("v".into(), Value::I64(value)),
                ]), Interval::ALL).unwrap();
            }
            state.apply(&write.stage().unwrap()).unwrap();
        }
        let key = TransactionKey { tx_id: TxId(2), system_time: Timestamp(100) };
        let mut write = TransactionBuffer::new(state.value().snapshot(), key, Arc::clone(&memory)).unwrap();
        write.erase(table.clone(), &EntityId::Integer(2)).unwrap();
        state.apply(&write.stage().unwrap()).unwrap();

        let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let database = DatabaseSnapshot::from_read(rtdb_testkit::snapshot::over_bare_snapshot(state.value().snapshot()), storage, crate::open_source);
        let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)]), false).unwrap();
        let name = QualifiedTable { database: "xtdb".into(), table };
        assert!(!catalog.table(&name).unwrap().unwrap().columns.contains_key(ARCHIVE_TX_FROM));
        let catalog = catalog.with_archive_history();
        let binding = catalog.table(&name).unwrap().unwrap();
        let columns = ["v", ARCHIVE_TX_FROM, ARCHIVE_TX_TO, "_system_from", "_system_to"].into_iter().enumerate()
            .map(|(index, name)| Field {
                id: ColumnId(index as u32), name: name.into(), qualifier: None, qualified_only: false,
                unnamed: false, data_type: binding.scan_column_type(name),
            }).collect();
        let scan = Scan {
            table: binding, columns, valid_time: TemporalFilter::All, system_time: TemporalFilter::All,
            clamp_valid_time: false, access: rtdb_plan::ScanAccess::default(), predicates: Vec::new(), nullness: Default::default(),
        };
        let context = QueryContext::new(catalog, Arc::clone(&memory), Timestamp(100), "UTC", QueryOptions::default(), &CancellationToken::new()).unwrap();
        let execution = Execution {
            parameters: Arc::new(BoundParameters::infer(Vec::new(), &memory).unwrap()),
            outer: OuterRows::empty(&memory).unwrap(), context, bindings: None, analysis: None,
        };
        let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();
        let mut rows = Vec::new();
        while let Some(page) = cursor.next_batch().await.unwrap() {
            let timestamp = DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into()));
            for (column, ty) in page.columns[1..].iter().zip([DataType::Int64, DataType::Int64, timestamp.clone(), timestamp]) {
                assert!(matches!(column, Column::Arrow { array, .. } if array.data_type() == &ty));
            }
            for row in 0..page.len {
                rows.push(page.columns.iter().map(|column| column.value(row).unwrap()).collect::<Vec<_>>());
            }
        }
        let time = Value::Timestamp { value: 100, unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) };
        assert_eq!(rows, [
            vec![Value::I64(10), Value::I64(1), Value::Null, time.clone(), Value::Null],
            vec![Value::I64(9), Value::I64(0), Value::I64(1), time, Value::Null],
        ]);
    }

    #[tokio::test]
    async fn live_scan_admits_resolved_history_before_projecting_fragments() {
        let state = PartitionState::empty(TrieConfig::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
        let table = TableRef::new("public", "docs");
        let write_memory = MemoryBudget::new(1 << 20);
        let put = TransactionKey { tx_id: TxId(0), system_time: Timestamp(100) };
        let mut write = TransactionBuffer::new(state.value().snapshot(), put, Arc::clone(&write_memory)).unwrap();
        write.put(table.clone(), StructFields::from([("_id".into(), Value::I64(1)), ("v".into(), Value::I64(9))]), Interval::from_micros(0, 30).unwrap()).unwrap();
        state.apply(&write.stage().unwrap()).unwrap();
        let delete = TransactionKey { tx_id: TxId(1), system_time: Timestamp(200) };
        let mut write = TransactionBuffer::new(state.value().snapshot(), delete, write_memory).unwrap();
        write.delete(table.clone(), &EntityId::Integer(1), Interval::from_micros(10, 20).unwrap()).unwrap();
        state.apply(&write.stage().unwrap()).unwrap();

        let snapshot = state.value().snapshot();
        assert_eq!(snapshot.system_time_cap(), Some(delete.system_time));
        let segments = snapshot.segments(&table);
        assert_eq!(segments.len(), 1);
        let leaves = segments[0].trie().leaves();
        assert_eq!(leaves.len(), 1);
        assert!(leaves[0].path().as_slice().is_empty());
        let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let database = DatabaseSnapshot::from_read(rtdb_testkit::snapshot::over_bare_snapshot(snapshot), storage, crate::open_source);
        let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)]), false).unwrap();
        let binding = catalog.table(&QualifiedTable { database: "xtdb".into(), table }).unwrap().unwrap();
        let time = LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) });
        let columns = [
            ("v", binding.columns["v"].clone()), ("_valid_from", time.clone()), ("_valid_to", time.clone()),
            ("_system_from", time.clone()), ("_system_to", time.maybe()),
        ].into_iter().enumerate().map(|(index, (name, data_type))| Field {
            id: ColumnId(index as u32), name: name.into(), qualifier: None, qualified_only: false, unnamed: false, data_type,
        }).collect();
        let scan = Scan {
            table: binding, columns, valid_time: TemporalFilter::All, system_time: TemporalFilter::All,
            clamp_valid_time: false, access: rtdb_plan::ScanAccess::default(), predicates: Vec::new(), nullness: Default::default(),
        };
        let root = MemoryBudget::new(1 << 24);
        let memory = root.scope();
        let context = QueryContext::new(catalog, Arc::clone(&memory), Timestamp(200), "UTC", QueryOptions::default(), &CancellationToken::new()).unwrap();
        let execution = Execution {
            parameters: Arc::new(BoundParameters::infer(Vec::new(), &memory).unwrap()),
            outer: OuterRows::empty(&memory).unwrap(), context, bindings: None, analysis: None,
        };
        let baseline = root.used_bytes();
        let scratch = std::mem::size_of::<PageSummary>() + std::mem::size_of::<Head>() + std::mem::size_of::<PageBuilder>()
            + std::mem::size_of::<OwnedPage>() + 256 + 4096 + 256;
        let timestamp_bytes = std::mem::size_of::<Timestamp>();
        let previous_ceiling = (2 * 3 + 1) * timestamp_bytes + 256;
        let replacement_ceiling = (2 * 6 + 1) * timestamp_bytes + 256;
        let history = 64 * std::mem::size_of::<ResolvedRow<(u32, u32)>>();
        for (requested, charged) in [
            (replacement_ceiling, scratch + previous_ceiling),
            (history, scratch + previous_ceiling + replacement_ceiling),
        ] {
            let mut cursor = ScanCursor::open(scan.clone(), execution.clone(), None).await.unwrap();
            let partition = cursor.front_partition_mut().unwrap();
            partition.initialize().await.unwrap();
            assert_eq!(partition.pages().len(), 1);
            partition.load(0, None, None).await.unwrap();
            let limit = root.limit_bytes();
            let pressure = root.reserve(limit - root.used_bytes() - charged - requested + 1).unwrap();
            let retained = root.used_bytes() + charged;
            let error = cursor.next_page().await.err().unwrap();
            assert_eq!(error.code, "rtdb/memory-budget-exceeded");
            let expected = format!("Cannot reserve {requested} bytes from budget {limit} with {retained} retained");
            assert_eq!(error.message.as_deref(), Some(expected.as_str()));
            assert!(cursor.front_partition().unwrap().buffered_pages() == 0);
            drop((cursor, pressure));
            assert_eq!(root.used_bytes(), baseline);
            assert_eq!(memory.used_bytes(), baseline);
        }

        let mut cursor = ScanCursor::open(scan, execution.clone(), None).await.unwrap();
        let cursor_open = root.used_bytes();
        let mut rows = Vec::new();
        while let Some(page) = cursor.next_page().await.unwrap() {
            rows.extend(page.rows().iter().map(|row| row.values.clone()));
        }
        let timestamp = |value| Value::Timestamp { value, unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) };
        assert_eq!(rows, [
            vec![Value::I64(9), timestamp(0), timestamp(10), timestamp(100), Value::Null],
            vec![Value::I64(9), timestamp(10), timestamp(20), timestamp(100), timestamp(200)],
            vec![Value::I64(9), timestamp(20), timestamp(30), timestamp(100), Value::Null],
        ]);
        assert!(cursor.parts.is_empty());
        assert_eq!(root.used_bytes(), cursor_open);
        drop((cursor, execution));
        assert_eq!(memory.used_bytes(), 0);
        assert_eq!(root.used_bytes(), 0);
    }
}
