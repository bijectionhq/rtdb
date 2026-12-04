use std::collections::{BTreeMap, BTreeSet};
use std::ops::ControlFlow;
use std::sync::Arc;

use arrow_array::{Array, FixedSizeBinaryArray, Float64Array, Int64Array, builder::FixedSizeBinaryBuilder};
use async_trait::async_trait;
use rtdb_columnar::{MemoryBudget, MemoryReservation};
use rtdb_types::object_keys::TrieKey;
use rtdb_index::snapshot::Snapshot;
use rtdb_fold::live::RowSource;
use rtdb_query_scan::{CandidateIids, ConstantEvaluator, IidScope, MatchAnswers, OrderedIidBuffer, OrderedScan, PreparedSearchQuery};
use rtdb_plan::{ColumnId, Expr, Scan, Schema};
use rtdb_keys::storage::cache::BufferPool;
use rtdb_types::{EventHeader, EventOrigin, Iid, Result, RowVersion, TemporalBounds, Value};
use tokio_util::sync::CancellationToken;

use crate::context::Execution;

#[derive(Default)]
pub(crate) struct SearchQueries(async_lock::Mutex<Vec<((Expr, rtdb_text::Analyzer), Option<Arc<PreparedSearchQuery>>)>>);

/// What an accelerator sees of one partition's scan before it opens.
#[derive(Clone, Copy)]
pub struct ScanRequest<'a> {
    pub database: &'a str,
    pub scan: &'a Scan,
    pub candidate_iids: Option<&'a CandidateIids>,
    pub snapshot: &'a Snapshot,
    pub storage: &'a Arc<BufferPool>,
    pub bounds: TemporalBounds,
    pub memory: &'a Arc<MemoryBudget>,
    pub current_time: rtdb_types::Instant,
    pub cancellation: &'a CancellationToken,
    pub constants: &'a dyn ConstantEvaluator,
    /// The database the scan's query reads, as the read law filtered it: a definition read goes through it.
    pub read: &'a crate::DatabaseSnapshot,
    /// Resolves candidates within this partition exactly as the scan will, for an accelerator that must know which are visible before it can narrow.
    pub verifier: &'a dyn CandidateVerifier,
}

impl<'a> ScanRequest<'a> {
    /// Resolves complete histories for the admitted candidates of this scan.
    pub fn resolve_point<W: Copy>(&self, history: BTreeMap<Iid, Vec<LocatedHistoryEvent<W>>>) -> Result<Option<Vec<(ResolvedSearchRow, Option<W>)>>> {
        let basis = self.verifier.temporal_basis(self.bounds.system_time.upper())?;
        resolve_located_point_in(history, self.bounds, self.scan.clamp_valid_time, basis)
    }

    pub fn iid_scope(&self) -> Option<IidScope<'a>> {
        self.candidate_iids.map(IidScope::Arrow).or_else(|| self.scan.iids.as_ref().map(IidScope::Set))
    }

    pub async fn ranked_prefix_len(&self, top: &rtdb_plan::ScanTopK) -> Option<usize> {
        let count = async |expression: &Expr| {
            let value = self.constants.constant(expression).await.ok()??;
            rtdb_expr::integer(&value).and_then(crate::limit_bounds::checked_row_count)
        };
        let offset = match &top.offset { Some(offset) => count(offset).await?, None => 0 };
        let fetch = count(&top.limit).await?;
        usize::try_from(crate::limit_bounds::sort_prefix_len(offset, Some(fetch))).ok()
    }

    pub async fn ranked_scorer(&self, top: &rtdb_plan::ScanTopK) -> Result<Option<Arc<rtdb_text::Scorer>>> {
        let Some(query) = self.constants.search_query(&top.query, top.analyzer).await? else { return Ok(None); };
        let Some(corpus) = &top.corpus else { return Ok(Some(Arc::clone(query.scorer()))); };
        let [documents, tokens, frequencies] = &**corpus;
        let (Some(documents), Some(tokens), Some(frequencies)) = (
            self.constants.constant(documents).await?,
            self.constants.constant(tokens).await?,
            self.constants.constant(frequencies).await?,
        ) else { return Ok(None); };
        let scorer = rtdb_expr::search_corpus_scorer(query.query().clone(), &documents, &tokens, &frequencies);
        Ok(scorer.ok().map(Arc::new))
    }

    pub fn ranked_id_is_integer(&self, id: ColumnId) -> bool {
        use rtdb_types::{LogicalType, ScalarType};
        let integer = |data_type: &LogicalType| {
            data_type.legs().iter().all(|leg| matches!(leg, LogicalType::Scalar(ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64)))
        };
        self.scan.columns.iter().any(|field| field.id == id && field.name == "_id" && integer(&field.data_type))
            && self.read.partitions().iter().all(|snapshot| snapshot.column_types_for(&self.scan.table.name.table, ["_id".into()]).get("_id")
                .is_none_or(|data_type| *data_type == LogicalType::Nothing || integer(data_type)))
    }

    #[doc(hidden)]
    pub async fn ranked_selection(&self, rows: Vec<crate::VerifiedRankRow>) -> Result<Option<ScanSelection>> {
        let scores = rows.iter().map(|winner| (winner.row.version.iid, winner.key.score)).collect();
        let Some(scores) = CandidateScores::from_verified(scores, self.memory)? else { return Ok(None); };
        let mut candidates = OrderedIidBuffer::with_capacity(scores.iids.len(), self.memory)?;
        for (iid, _) in scores.iter() { candidates.push(iid); }
        let iids = candidates.into_sorted_membership()?;
        let rows = match self.verifier.gather_ranked(rows).await {
            Ok(rows) => rows,
            // Rows the budget cannot hold here are read by the scan XTDB runs, which these scores only narrow.
            Err(error) if error.is(rtdb_types::AnomalyKind::ResourceExhausted) => BTreeMap::new(),
            Err(error) => return Err(error),
        };
        Ok(Some(ScanSelection { iids, scores: Some(scores.with_rows(rows)) }))
    }
}

#[async_trait]
pub trait CandidateVerifier: Send + Sync {
    #[doc(hidden)]
    fn temporal_basis(&self, _exclusive_cap: rtdb_types::Timestamp) -> Result<Option<rtdb_fold::temporal::basis::Basis>> {
        Ok(None)
    }

    /// Resolves the scan, applies its predicates, and scores each surviving UTF-8 cell.
    async fn score_visible(&self, iids: BTreeSet<Iid>, column: ColumnId, ascending_id: Option<ColumnId>, scorer: &rtdb_text::Scorer) -> Result<CandidateScores>;

    /// Uses the pinned row locations when available and resolves the IIDs in primary history otherwise.
    async fn verify_ranked(&self, _iids: &BTreeSet<Iid>, _rows: Option<Vec<ResolvedSearchRow>>, _column: ColumnId, _ascending_id: Option<ColumnId>,
        _scorer: &rtdb_text::Scorer) -> Result<Option<Vec<crate::VerifiedRankRow>>> { Ok(None) }

    /// Gathers the scan's output columns from verified versions after ranking.
    async fn gather_ranked(&self, _rows: Vec<crate::VerifiedRankRow>) -> Result<BTreeMap<Iid, SnapshotRow>> { Ok(BTreeMap::new()) }

    /// The IIDs whose visible version at the scan's cut satisfies every predicate of the scan, or `None` where this verifier cannot say.
    async fn retain_visible(&self, _iids: &CandidateIids) -> Result<Option<CandidateIids>> { Ok(None) }
}

#[derive(Clone)]
pub enum SearchRowLocation {
    Persisted { trie: TrieKey, page: u32, row: u32 },
    Live(RowSource),
}

impl SearchRowLocation {
    pub(crate) fn persisted_page(&self) -> Option<(&TrieKey, u32)> {
        match self {
            Self::Persisted { trie, page, .. } => Some((trie, *page)),
            Self::Live(_) => None,
        }
    }
}

#[derive(Clone)]
pub struct ResolvedSearchRow {
    pub version: RowVersion,
    pub origin: Option<EventOrigin>,
    pub location: SearchRowLocation,
    pub visibility: TemporalBounds,
}

pub struct LocatedHistoryEvent<W> {
    pub header: EventHeader,
    pub origin: Option<EventOrigin>,
    pub location: SearchRowLocation,
    pub witness: Option<W>,
}

pub fn resolve_located_point<W: Copy>(history: BTreeMap<Iid, Vec<LocatedHistoryEvent<W>>>, bounds: TemporalBounds,
    clamp_valid_time: bool, _memory: &Arc<MemoryBudget>) -> Result<Option<Vec<(ResolvedSearchRow, Option<W>)>>> {
    resolve_located_point_in(history, bounds, clamp_valid_time, None)
}

fn resolve_located_point_in<W: Copy>(mut history: BTreeMap<Iid, Vec<LocatedHistoryEvent<W>>>, bounds: TemporalBounds,
    clamp_valid_time: bool, basis: Option<rtdb_fold::temporal::basis::Basis>) -> Result<Option<Vec<(ResolvedSearchRow, Option<W>)>>> {
    let Some(mut resolver) = crate::scan::basis::point_resolver(bounds, clamp_valid_time, basis)? else { return Ok(None); };
    let mut visible = Vec::new();
    for events in history.values_mut() {
        events.sort_unstable_by_key(|event| (std::cmp::Reverse(event.header.precedence()), event.header.valid_time.lower()));
        if events.windows(2).any(|pair| {
            let (left, right) = (&pair[0], &pair[1]);
            if left.header.version() != right.header.version() { return false; }
            match (left.origin, right.origin) {
                (Some(a), Some(b)) if a == b => left.header.op != right.header.op || left.header.valid_time.intersects(right.header.valid_time),
                (Some(a), Some(b)) => a.0[..16] != b.0[..16] || a.source() != b.source() || a.ordinal() == b.ordinal(),
                _ => true,
            }
        }) { return Ok(None); }
        for event in events {
            let ControlFlow::Break(winner) = resolver.resolve(event.header)? else { continue; };
            if let Some(visibility) = winner {
                visible.push((ResolvedSearchRow {
                    version: event.header.version(),
                    origin: event.origin,
                    location: event.location.clone(),
                    visibility,
                }, event.witness));
            }
            break;
        }
    }
    Ok(Some(visible))
}

#[derive(Clone)]
pub struct CandidateScores {
    iids: FixedSizeBinaryArray,
    scores: Float64Array,
    ids: Option<Int64Array>,
    rows: BTreeMap<Iid, SnapshotRow>,
    _reservation: Arc<MemoryReservation>,
}

#[derive(Clone)]
pub struct SnapshotRow {
    pub(crate) batch: Arc<rtdb_query_columnar::ColumnBatch>,
    pub(crate) row: usize,
}

impl CandidateScores {
    pub(crate) fn new(iids: FixedSizeBinaryArray, scores: Float64Array, reservation: Arc<MemoryReservation>) -> Self {
        debug_assert_eq!(iids.len(), scores.len());
        Self { iids, scores, ids: None, rows: BTreeMap::new(), _reservation: reservation }
    }

    pub(crate) fn release_rows(&mut self) { self.rows.clear(); }

    pub fn with_rows(mut self, rows: BTreeMap<Iid, SnapshotRow>) -> Self {
        self.rows = rows;
        self
    }

    pub fn row(&self, iid: Iid) -> Option<SnapshotRow> { self.rows.get(&iid).cloned() }

    pub(crate) fn with_ids(mut self, ids: Option<Int64Array>) -> Self {
        debug_assert!(ids.as_ref().is_none_or(|ids| ids.len() == self.iids.len()));
        self.ids = ids;
        self
    }

    pub fn from_verified(mut scores: Vec<(Iid, f64)>, memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        scores.sort_unstable_by_key(|&(iid, _)| iid);
        if scores.windows(2).any(|pair| pair[0].0 == pair[1].0) { return Ok(None); }
        let reservation = memory.reserve(256usize.saturating_add(scores.len().saturating_mul(48)))?;
        let mut iids = FixedSizeBinaryBuilder::with_capacity(scores.len(), 16);
        for &(iid, _) in &scores {
            iids.append_value(iid.0).map_err(|error| crate::invalid("verifier-iid", error))?;
        }
        let values = Float64Array::from_iter_values(scores.into_iter().map(|(_, score)| score));
        Ok(Some(Self::new(iids.finish(), values, reservation)))
    }

    pub(crate) fn score(&self, iid: Iid) -> Option<f64> {
        let (mut first, mut end) = (0, self.iids.len());
        while first < end {
            let middle = first + (end - first) / 2;
            match self.iids.value(middle).cmp(iid.0.as_slice()) {
                std::cmp::Ordering::Less => first = middle + 1,
                std::cmp::Ordering::Greater => end = middle,
                std::cmp::Ordering::Equal => return Some(self.scores.value(middle)),
            }
        }
        None
    }

    pub fn iter(&self) -> impl Iterator<Item = (Iid, f64)> + '_ {
        (0..self.iids.len()).map(|row| {
            (Iid(self.iids.value(row).try_into().expect("fixed width iid")), self.scores.value(row))
        })
    }

    pub fn ranked(&self) -> impl Iterator<Item = (Iid, f64, Option<i64>)> + '_ {
        self.iter().enumerate().map(|(row, (iid, score))| {
            let id = self.ids.as_ref().filter(|ids| ids.is_valid(row)).map(|ids| ids.value(row));
            (iid, score, id)
        })
    }
}

pub struct ScanSelection {
    pub iids: CandidateIids,
    pub scores: Option<CandidateScores>,
}

/// Narrows a scan before it opens.
/// It returns a superset of the IIDs whose visible row can satisfy the scan's predicates at its bounds, or `None` to leave the scan unnarrowed.
/// The scan applies its visibility and predicates to the candidates.
/// The ranked point path may emit the matching rows its verifier already resolved.
#[async_trait]
pub trait ScanAccelerator: Send + Sync {
    /// Whether this accelerator can serve the scan's captured logical cut and admission head.
    fn supports_captured_admission(&self) -> bool { false }

    fn accepts_arrow_iids(&self) -> bool { false }

    async fn candidate_iids(&self, request: &ScanRequest<'_>) -> Result<Option<BTreeSet<Iid>>>;
    /// Supplies exact ranking work for a point scan at the given cut.
    async fn rank_source<'a>(&'a self, _request: ScanRequest<'a>) -> Result<Option<Box<dyn rtdb_query_scan::RankSource<crate::VerifiedRankRow> + 'a>>> { Ok(None) }

    /// Resolves complete, pinned histories for an explicit set of entities.
    async fn point_rows(&self, _request: &ScanRequest<'_>, _iids: &BTreeSet<Iid>) -> Result<Option<Vec<ResolvedSearchRow>>> { Ok(None) }
    /// Optionally supplies the scores of a ranked point scan alongside its candidate scope.
    async fn select_candidates(&self, request: &ScanRequest<'_>) -> Result<Option<ScanSelection>> {
        let Some(iids) = self.candidate_iids(request).await? else { return Ok(None); };
        match CandidateIids::from_set(iids, request.memory) {
            Ok(iids) => Ok(Some(ScanSelection { iids, scores: None })),
            // An accelerator is an index over the scan XTDB runs; a candidate set the budget cannot hold leaves the query to it.
            Err(error) if error.is(rtdb_types::AnomalyKind::ResourceExhausted) => Ok(None),
            Err(error) => Err(error),
        }
    }
    /// The first matching rows of a point read, in the requested SQL order.
    /// A covered result applies the window and projects the requested scan positions.
    /// A payload seek leaves windowing to the scan after any table predicates are checked.
    /// A distinct seek emits one representative of each qualifying SQL key.
    async fn ordered(&self, _request: &ScanRequest<'_>, _window: std::ops::Range<usize>, _projection: &[usize]) -> Result<Option<OrderedScan>> { Ok(None) }
    /// The values of `match(column, query)` under the simple analyzer on the rows of whichever of the scan's data files the accelerator can answer for, so the scan reads no text there.
    /// Each answer must equal MATCH evaluated on the row.
    async fn match_answers(&self, _request: &ScanRequest<'_>, _column: &str, _query: &str) -> Result<Option<MatchAnswers>> { Ok(None) }
    /// Live postings of the column under the analyzer of the MATCH they answer.
    fn live_search_terms(&self, _request: &ScanRequest<'_>, _column: &str, _analyzer: rtdb_text::Analyzer) -> Option<Arc<dyn LiveSearchTerms>> { None }
    async fn match_answers_prepared(&self, request: &ScanRequest<'_>, column: &str, query: &PreparedSearchQuery) -> Result<Option<MatchAnswers>> {
        if query.query().analyzer() != rtdb_text::Analyzer::Simple { return Ok(None); }
        self.match_answers(request, column, query.text()).await
    }

}

/// Analyzed text from the admitted prefix of the snapshot's live Arrow batches.
pub trait LiveSearchTerms: Send + Sync {
    fn matches(&self, batch: &rtdb_fold::live::IndexBatch, row: usize, query: &rtdb_text::Query) -> Option<bool>;
    fn score(&self, batch: &rtdb_fold::live::IndexBatch, row: usize, scorer: &rtdb_text::Scorer) -> Option<f64>;
}

pub(crate) struct ExecutionConstants<'a> {
    pub(crate) execution: &'a Execution,
    pub(crate) search_queries: &'a SearchQueries,
}

#[async_trait]
impl ConstantEvaluator for ExecutionConstants<'_> {
    async fn constant(&self, expression: &Expr) -> Result<Option<Value>> {
        if !matches!(expression, Expr::Literal(_) | Expr::Parameter { .. }) { return Ok(None); }
        let scope = self.execution.scope()?;
        Ok(Some(self.execution.evaluate(&scope, expression, &Schema::default(), &[]).await?))
    }

    async fn search_query(&self, expression: &Expr, analyzer: rtdb_text::Analyzer) -> Result<Option<Arc<PreparedSearchQuery>>> {
        let mut queries = self.search_queries.0.lock().await;
        if let Some((_, query)) = queries.iter().find(|((bound, prepared), _)| bound == expression && *prepared == analyzer) {
            return Ok(query.clone());
        }
        let query = match self.constant(expression).await? {
            Some(Value::Utf8(text)) => Some(Arc::new(PreparedSearchQuery::new(text, analyzer))),
            _ => None,
        };
        queries.push(((expression.clone(), analyzer), query.clone()));
        Ok(query)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn located_point_preserves_breakpoints_and_witness_without_a_ceiling_allocation() {
        use rtdb_types::{kernel::Pos, EventOp, Interval, Timestamp};

        let iid = Iid([1; 16]);
        let trie = TrieKey::l0(Pos(0)).unwrap();
        let events = [(5, 0, 100, EventOp::Redacted), (20, 0, 40, EventOp::Put),
            (10, 0, 100, EventOp::Put), (20, 60, 100, EventOp::Delete), (30, 40, 60, EventOp::Put)]
            .into_iter().enumerate().map(|(ordinal, (system, lower, upper, op))| {
                let row = ordinal as u32;
                LocatedHistoryEvent {
                    header: EventHeader { iid, system_from: Timestamp(system), position: None,
                        commit_position: row, valid_time: Interval::from_micros(lower, upper).unwrap(), op },
                    origin: None,
                    location: SearchRowLocation::Persisted { trie: trie.clone(), page: 0, row },
                    witness: Some(row),
                }
            }).collect();
        let bounds = TemporalBounds {
            valid_time: Interval::at(Timestamp(50)).unwrap(),
            system_time: Interval::at(Timestamp(25)).unwrap(),
        };
        let rows = resolve_located_point(BTreeMap::from([(iid, events)]), bounds, false,
            &MemoryBudget::new(0)).unwrap().unwrap();
        let [(row, witness)] = rows.as_slice() else { panic!("Expected one visible winner"); };
        assert_eq!(*witness, Some(2));
        assert_eq!(row.version.system_from, Timestamp(10));
        assert_eq!(row.visibility.valid_time, Interval::from_micros(40, 60).unwrap());
        assert_eq!(row.visibility.system_time, Interval::new(Timestamp(10), Timestamp::MAX).unwrap());
    }
}
