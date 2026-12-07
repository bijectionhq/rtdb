use std::{collections::BTreeSet, sync::Arc};

use futures::{TryStreamExt, stream::FuturesOrdered};
use rtdb_plan::{BinaryOp, Expr, Scan, ScanPath};
use rtdb_query_scan::{CandidateIids, CandidateScores, OrderedScan, PreparedSearchQuery, QueryWinners, RankProjection, ScanMatch, basis::bounds};
use rtdb_value::{error::{Anomaly, AnomalyKind, Result}, id::Iid, time::TemporalBounds, value::Value};

use crate::{CatalogSnapshot, DatabaseSnapshot, IndexAsk, MatchAsk, Narrowing, OrderedAsk, RankedNarrowing, RowNarrowing, VerifiedRankRow};

use crate::{context::Execution, scan::admission::{IidAdmission, ScanAdmission}};

use super::{ExecutionConstants, IndexSet, SearchQueries, verifier::ScanVerifier};

pub(crate) enum PartitionAccess {
    Full,
    Points(CandidateIids),
    RankedText(RankedPartition),
}

pub(crate) enum RankedPartition {
    Empty,
    Winners { candidate_iids: CandidateIids, scores: CandidateScores },
}

pub(crate) enum MatchAnswerSource {
    Index,
    RankedStream,
}

pub(crate) struct PrimaryAccess {
    pub(crate) candidate_iids: Option<CandidateIids>,
    pub(crate) ranking: Option<RankProjection>,
    pub(crate) matches: Vec<ScanMatch>,
}

pub(crate) struct AccessPathSelection<'a> {
    pub(crate) verifier: &'a ScanVerifier<'a>,
    pub(crate) database: &'a DatabaseSnapshot,
}

impl AccessPathSelection<'_> {
    pub(crate) fn planned(scan: &Scan, catalog: &CatalogSnapshot) -> ScanPath {
        let declared = ScanPath::planned(&scan.access);
        if declared != ScanPath::Full || !scan.table.source().is_stored() || !catalog.permits_table(&scan.table.name) {
            return declared;
        }
        let Ok(database) = catalog.database(&scan.table.name.database) else { return declared; };
        if catalog.ranked_candidates(&scan.table.name).is_some()
            || ScanAdmission::inferred_iids(scan, database.partitions(), rtdb_expr::Parameters::Values(&[])).is_some()
        {
            ScanPath::Points
        } else {
            declared
        }
    }

    pub(crate) fn primary_path(scan: &Scan, candidates: Option<&CandidateIids>) -> ScanPath {
        if scan.access.points().is_some() || candidates.is_some() { ScanPath::Points } else { ScanPath::Full }
    }

    pub(crate) fn points(&self, bounds: TemporalBounds) -> Option<&BTreeSet<Iid>> {
        let scan = self.verifier.scan;
        if scan.access.is_plain() && self.verifier.pushdowns.is_none()
            && bounds.valid_time.is_point() && bounds.system_time.is_point()
        {
            scan.access.points().filter(|iids| (1..=128).contains(&iids.len()))
        } else {
            None
        }
    }

    pub(crate) async fn ordered(scan: &Scan, execution: &Execution, window: std::ops::Range<usize>, projection: &[usize]) -> Result<Option<OrderedScan>> {
        if scan.access.ordered().is_none() || rtdb_query_scan::projects_retained_metadata(scan) {
            return Ok(None);
        }
        let context = &execution.context;
        let database = context.catalog.database(&scan.table.name.database)?;
        // A shard's partition serves only the rows its shard owns, which an index's ordered window does not know.
        let [snapshot] = database.partitions() else { return Ok(None); };
        if database.is_shared() { return Ok(None); }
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

    pub(crate) async fn ranked(verifiers: &[ScanVerifier<'_>], database: &DatabaseSnapshot) -> Result<Option<QueryWinners<VerifiedRankRow>>> {
        let Some(first) = verifiers.first() else { return Ok(None); };
        let scan = first.scan;
        let winners = Box::pin(async {
            let Some(top) = scan.access.ranked() else { return Ok(None); };
            let context = &first.execution.context;
            if context.indexes.is_empty() { return Ok(None); }
            let request = crate::ScanRequest { database: &scan.table.name.database, scan, candidate_iids: None,
                snapshot: first.partition, storage: first.storage, bounds: bounds(scan, first.partition, first.execution).await?,
                memory: &context.memory, current_time: context.current_time,
                cancellation: &context.cancellation, constants: first.constants, read: database, verifier: first };
            let Some(limit) = request.ranked_prefix_len(top).await.and_then(std::num::NonZeroUsize::new) else { return Ok(None); };
            let ranking = rtdb_query_scan::QueryRanking::new(limit, verifiers.len(), &context.memory)?;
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
        match winners {
            Err(error) if error.is(AnomalyKind::ResourceExhausted) => Ok(None),
            result => result,
        }
    }

    pub(crate) async fn narrow(&self, bounds: TemporalBounds, winners: Option<Vec<VerifiedRankRow>>,
        iids: IidAdmission<'_>, ranking: Option<&RankProjection>) -> Result<PartitionAccess> {
        let verifier = self.verifier;
        let scan = verifier.scan;
        let execution = verifier.execution;
        let snapshot = verifier.partition;
        let storage = verifier.storage;
        let constants = verifier.constants;
        let name = &scan.table.name.database;
        let database = self.database;
        let indexes = execution.context.indexes_for(name, snapshot)?;
        let ranked_here = winners.is_some();
        let mut candidate_iids = iids.candidates().cloned();
        let mut verified = None;
        if let Some(winners) = winners {
            let request = crate::ScanRequest { database: name, scan, candidate_iids: None, snapshot, storage, bounds, memory: &execution.context.memory,
                current_time: execution.context.current_time, cancellation: &execution.context.cancellation,
                constants, verifier, read: database };
            match request.ranked_selection(winners).await {
                Ok(Some((iids, scores))) => {
                    candidate_iids = Some(iids);
                    verified = Some(scores);
                }
                Ok(None) => {}
                // An unaffordable ranked selection leaves the query to the plain scan, as above.
                Err(error) if error.is(rtdb_value::error::AnomalyKind::ResourceExhausted) => {}
                Err(error) => return Err(error),
            }
        }
        let asks = [
            Some(IndexAsk::Match(MatchAsk::Candidates)),
            Some(IndexAsk::Ordered(OrderedAsk::Candidates)),
            scan.predicates.iter().find_map(|predicate| nearest_ask(scan, predicate)),
            scan.predicates.iter().find_map(|predicate| spatial_ask(scan, predicate)),
        ];
        let asks = &asks;
        // Collected before the loop awaits: closure adaptors held across an await keep the scan's future from being
        // `Send` for every lifetime (rustc's higher-ranked auto-trait check).
        let nominations: Vec<_> = indexes.indexes.iter().flat_map(move |index| {
            asks.iter().flatten().filter(move |ask| indexes.supports(index.as_ref(), ask)).map(move |ask| (index, ask))
        }).filter(|_| matches!(iids, IidAdmission::Nominate) && !ranked_here).collect();
        for (index, ask) in nominations {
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
            // Taken out of the narrowing, which drops here: it borrows the request, which borrows `candidate_iids`.
            let narrowed = match { selection } {
                Some(Narrowing::Candidates(iids)) => Some((iids, None)),
                Some(Narrowing::Ranked(RankedNarrowing::Winners { iids, scores })) => Some((iids, Some(scores))),
                _ => None,
            };
            if let Some((mut candidates, scores)) = narrowed {
                if verifier.pushdowns.is_some() || scan.access.points().is_some() || candidate_iids.is_some() {
                    candidates = match candidates.retain(|iid| {
                        verifier.pushdowns.as_ref().is_none_or(|filters| filters.iid_matches(&scan.columns, iid, verifier.canonical_entity_iids))
                            && candidate_iids.as_ref().map_or_else(
                                || scan.access.points().is_none_or(|existing| existing.contains(&iid)),
                                |existing: &CandidateIids| existing.contains(iid))
                    }, &execution.context.memory) {
                        // An unaffordable candidate set leaves the query to the plain scan, as above.
                        Err(error) if error.is(rtdb_value::error::AnomalyKind::ResourceExhausted) => continue,
                        result => result?,
                    };
                }
                if ranking.is_some() && scores.is_some() {
                    verified = scores;
                }
                candidate_iids = Some(candidates);
            }
        }
        Ok(match (candidate_iids, verified) {
            (Some(iids), _) if ranked_here && iids.is_empty() => PartitionAccess::RankedText(RankedPartition::Empty),
            (Some(candidate_iids), Some(scores)) => PartitionAccess::RankedText(RankedPartition::Winners { candidate_iids, scores }),
            (Some(iids), None) => PartitionAccess::Points(iids),
            (None, _) => PartitionAccess::Full,
        })
    }

    pub(crate) async fn project(&self, bounds: TemporalBounds, candidate_iids: Option<CandidateIids>,
        mut ranking: Option<RankProjection>, queries: &[Option<Arc<PreparedSearchQuery>>],
        match_answers: MatchAnswerSource) -> Result<PrimaryAccess> {
        let verifier = self.verifier;
        let scan = verifier.scan;
        let execution = verifier.execution;
        let snapshot = verifier.partition;
        let storage = verifier.storage;
        let constants = verifier.constants;
        let name = &scan.table.name.database;
        let database = self.database;
        let indexes = execution.context.indexes_for(name, snapshot)?;
        let mut matches = Vec::with_capacity(scan.access.matches().len());
        let request = crate::ScanRequest { database: name, scan, candidate_iids: candidate_iids.as_ref(), snapshot, storage, bounds,
            memory: &execution.context.memory, current_time: execution.context.current_time,
            cancellation: &execution.context.cancellation, constants, verifier, read: database };
        let ranked_analyzer = ranking.as_ref().and_then(|ranking| ranking.scorer.as_ref()).map(|scorer| scorer.query().analyzer());
        if let Some(ranking) = &mut ranking && let Some(analyzer) = ranked_analyzer {
            ranking.live = live_terms(indexes, request, &ranking.source, analyzer).await?;
        }
        for (evaluated, query) in scan.access.matches().iter().zip(queries) {
            let mut answers = None;
            let mut live = None;
            if let Some(query) = query {
                live = ranking.as_ref().filter(|ranking| ranking.source == evaluated.column && ranked_analyzer == Some(evaluated.analyzer))
                    .and_then(|ranking| ranking.live.clone());
                if live.is_none() { live = live_terms(indexes, request, &evaluated.column, evaluated.analyzer).await?; }
                if matches!(match_answers, MatchAnswerSource::Index) {
                    let ask = IndexAsk::Match(MatchAsk::Answers { column: &evaluated.column, query });
                    if let Some(Narrowing::Rows(RowNarrowing::Match(found))) = indexes.narrow(request, &ask).await? {
                        answers = Some(found);
                    }
                }
            }
            matches.push(ScanMatch { query: query.as_deref().map(PreparedSearchQuery::parsed), files: answers, live });
        }
        Ok(PrimaryAccess { candidate_iids, ranking, matches })
    }
}

pub(crate) fn nearest_ask<'a>(scan: &'a Scan, predicate: &'a Expr) -> Option<IndexAsk<'a>> {
    match predicate {
        Expr::Binary { op: BinaryOp::And, left, right } =>
            nearest_ask(scan, left).or_else(|| nearest_ask(scan, right)),
        Expr::Call { name, args, .. } if name.is(rtdb_plan::BuiltinFunction::ApproximateNearest) => {
            let [Expr::Column { id, .. }, probe, limit] = args.as_slice() else { return None; };
            let column = &scan.columns.iter().find(|field| field.id == *id)?.name;
            Some(IndexAsk::Nearest { column, probe, limit })
        }
        _ => None,
    }
}

pub(crate) fn spatial_ask<'a>(scan: &'a Scan, predicate: &'a Expr) -> Option<IndexAsk<'a>> {
    use rtdb_value::spatial_geometry::SpatialGeometryEncoding;

    match predicate {
        Expr::Binary { op: BinaryOp::And, left, right } =>
            spatial_ask(scan, left).or_else(|| spatial_ask(scan, right)),
        Expr::Call { name, args, .. } if name.is(rtdb_plan::BuiltinFunction::SpatialMatch) => {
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

pub(crate) async fn live_terms(indexes: IndexSet<'_>, request: crate::ScanRequest<'_>, column: &str,
    analyzer: rtdb_text::Analyzer) -> Result<Option<Arc<dyn rtdb_query_scan::LiveSearchTerms>>> {
    let ask = IndexAsk::Match(MatchAsk::LiveTerms { column, analyzer });
    Ok(match indexes.narrow(request, &ask).await? {
        Some(Narrowing::Rows(RowNarrowing::LiveTerms(terms))) => Some(terms),
        _ => None,
    })
}
