use std::sync::Arc;

use arrow_schema::DataType;
use futures::{TryStreamExt, stream::FuturesOrdered};
use rtdb_plan::{BinaryOp, Expr, Scan};
use rtdb_query_columnar::{ColumnBatch, gather::{GatherCustody, gather_rows}};
use rtdb_query_scan::{CandidateIids, PreparedSearchQuery, QueryWinners, RankProjection, ScanMatch, basis::bounds};
use rtdb_types::{Anomaly, AnomalyKind, MemoryBudget, Result, TemporalBounds, Value};

use crate::{DatabaseSnapshot, IndexAsk, MatchAsk, Narrowing, OrderedAsk, RankedNarrowing, RowNarrowing, VerifiedRankRow};

use super::{IndexSet, point_read::{PointOutcome, PointRead}, verifier::ScanVerifier};

#[derive(Clone, Copy)]
pub(crate) enum IndexSelection {
    Primary,
    FixedScope,
    Nominate,
}

impl IndexSelection {
    fn enabled(self) -> bool { !matches!(self, Self::Primary) }
}

pub(crate) enum PartitionAccess {
    Primary { candidate_iids: Option<CandidateIids>, ranking: Option<RankProjection>, matches: Vec<ScanMatch> },
    Rows(Option<ColumnBatch>),
}

pub(crate) struct AccessPathSelection<'a> {
    pub(crate) verifier: &'a ScanVerifier<'a>,
    pub(crate) database: &'a DatabaseSnapshot,
    pub(crate) mode: IndexSelection,
}

impl AccessPathSelection<'_> {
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

    pub(crate) async fn choose(&self, bounds: TemporalBounds, mut ranking: Option<RankProjection>,
        queries: &[Option<Arc<PreparedSearchQuery>>], winners: Option<Vec<VerifiedRankRow>>,
        restricted_iids: Option<&CandidateIids>) -> Result<PartitionAccess> {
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
        if self.mode.enabled() && scan.access.is_plain() && verifier.pushdowns.is_none()
            && bounds.valid_time.is_point() && bounds.system_time.is_point()
            && let Some(iids) = scan.access.points().filter(|iids| (1..=128).contains(&iids.len())) {
            match PointRead(verifier).read(scan, bounds, database, iids).await? {
                PointOutcome::Declined => {}
                PointOutcome::Empty => return Ok(PartitionAccess::Rows(None)),
                PointOutcome::Batch(batch) => return Ok(PartitionAccess::Rows(Some(batch))),
            }
        }
        let asks = [
            Some(IndexAsk::Match(MatchAsk::Candidates)),
            Some(IndexAsk::Ordered(OrderedAsk::Candidates)),
            scan.predicates.iter().find_map(|predicate| nearest_ask(scan, predicate)),
            scan.predicates.iter().find_map(|predicate| spatial_ask(scan, predicate)),
        ];
        let asks = &asks;
        let nominations = indexes.indexes.iter().flat_map(move |index| {
            asks.iter().flatten().filter(move |ask| indexes.supports(index.as_ref(), ask)).map(move |ask| (index, ask))
        });
        for (index, ask) in nominations.filter(|_| matches!(self.mode, IndexSelection::Nominate) && !ranked_here) {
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
                if verifier.pushdowns.is_some() || scan.access.points().is_some() || candidate_iids.is_some() {
                    candidates = match candidates.retain(|iid| {
                        verifier.pushdowns.as_ref().is_none_or(|filters| filters.iid_matches(&scan.columns, iid, verifier.canonical_entity_iids))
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
        if ranked_here && candidate_iids.as_ref().is_some_and(CandidateIids::is_empty) {
            return Ok(PartitionAccess::Rows(None));
        }
        if bounds.valid_time.is_point() && bounds.system_time.is_point()
            && let Some(iids) = candidate_iids.as_ref()
            && let Some(scores) = ranking.as_ref().and_then(|rank| rank.verified.as_ref()).or(verified.as_ref()) {
            let score = ranking.as_ref().map(|rank| rank.output);
            match retained_ranked_batch(scan, score, iids, scores, &execution.context.memory) {
                Ok(Some(batch)) => {
                    return Ok(PartitionAccess::Rows(Some(batch)));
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
        if self.mode.enabled() && let Some(ranking) = &mut ranking && let Some(analyzer) = ranked_analyzer {
            ranking.live = live_terms(indexes, request, &ranking.source, analyzer).await?;
        }
        for (evaluated, query) in scan.access.matches().iter().zip(queries) {
            let mut answers = None;
            let mut live = None;
            if self.mode.enabled() && let Some(query) = query {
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
        Ok(PartitionAccess::Primary { candidate_iids, ranking, matches })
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
    use rtdb_types::SpatialGeometryEncoding;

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

