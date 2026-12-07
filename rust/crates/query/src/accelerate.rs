pub(crate) mod access_path;
pub(crate) mod point_read;
pub(crate) mod verifier;

use rtdb_query_scan::{CandidateScores, LiveSearchTerms, SnapshotRow};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::ControlFlow;
use std::sync::Arc;

use async_trait::async_trait;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::object_keys::TrieKey;
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_fold_persisted::live::RowSource;
use rtdb_query_scan::{CandidateIids, ConstantEvaluator, IidScope, MatchAnswers, OrderedIidBuffer, OrderedScan, PreparedSearchQuery};
use rtdb_plan::{ColumnId, Expr, Scan, Schema};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{time::{EventHeader, EventOrigin, RowVersion, TemporalBounds}, id::Iid, error::Result, value::Value};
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
    pub current_time: rtdb_value::instant_text::Instant,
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
        self.candidate_iids.map(IidScope::Arrow).or_else(|| self.scan.access.points().map(IidScope::Set))
    }

    pub async fn ranked_prefix_len(&self, top: &rtdb_plan::ScanTopK) -> Option<usize> {
        let count = async |expression: &Expr| {
            let value = self.constants.constant(expression).await.ok()??;
            rtdb_value::numeric::integer(&value).and_then(crate::limit_bounds::checked_row_count)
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
        use rtdb_value::logical::{LogicalType, ScalarType};
        let integer = |data_type: &LogicalType| {
            data_type.legs().iter().all(|leg| matches!(leg, LogicalType::Scalar(ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64)))
        };
        self.scan.columns.iter().any(|field| field.id == id && field.name == "_id" && integer(&field.data_type))
            && self.read.partitions().iter().all(|snapshot| snapshot.column_types_for(&self.scan.table.name.table, ["_id".into()]).get("_id")
                .is_none_or(|data_type| *data_type == LogicalType::Nothing || integer(data_type)))
    }

    #[doc(hidden)]
    pub async fn ranked_selection(&self, rows: Vec<crate::VerifiedRankRow>) -> Result<Option<(CandidateIids, CandidateScores)>> {
        let scores = rows.iter().map(|winner| (winner.row.version.iid, winner.key.score)).collect();
        let Some(scores) = CandidateScores::from_verified(scores, self.memory)? else { return Ok(None); };
        let mut candidates = OrderedIidBuffer::with_capacity(rows.len(), self.memory)?;
        for (iid, _) in scores.iter() { candidates.push(iid); }
        let iids = candidates.into_sorted_membership()?;
        let rows = match self.verifier.gather_ranked(rows).await {
            Ok(rows) => rows,
            // Rows the budget cannot hold here are read by the scan XTDB runs, which these scores only narrow.
            Err(error) if error.is(rtdb_value::error::AnomalyKind::ResourceExhausted) => BTreeMap::new(),
            Err(error) => return Err(error),
        };
        Ok(Some((iids, scores.with_rows(rows))))
    }
}

#[async_trait]
pub trait CandidateVerifier: Send + Sync {
    #[doc(hidden)]
    fn temporal_basis(&self, _exclusive_cap: rtdb_value::timestamp::Timestamp) -> Result<Option<rtdb_fold_core::temporal::basis::Basis>> {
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
    clamp_valid_time: bool, basis: Option<rtdb_fold_core::temporal::basis::Basis>) -> Result<Option<Vec<(ResolvedSearchRow, Option<W>)>>> {
    let Some(mut resolver) = rtdb_query_scan::point_resolver(bounds, clamp_valid_time, basis)? else { return Ok(None); };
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
pub enum IndexAsk<'a> {
    Match(MatchAsk<'a>),
    RankedText,
    Ordered(OrderedAsk<'a>),
    Nearest { column: &'a str, probe: &'a Expr, limit: &'a Expr },
    Spatial {
        column: &'a str,
        encoding: rtdb_value::spatial_geometry::SpatialGeometryEncoding,
        predicate: rtdb_expr::spatial::Predicate,
        region: &'a Expr,
    },
    Points(&'a BTreeSet<Iid>),
}

#[derive(Clone, Copy)]
pub enum MatchAsk<'a> {
    Candidates,
    Answers { column: &'a str, query: &'a PreparedSearchQuery },
    LiveTerms { column: &'a str, analyzer: rtdb_text::Analyzer },
}

#[derive(Clone)]
pub enum OrderedAsk<'a> {
    Candidates,
    Window { rows: std::ops::Range<usize>, projection: &'a [usize] },
}

#[derive(Clone, Copy)]
pub enum IndexSupport {
    Unsupported,
    Snapshot,
    Captured,
}

pub enum Narrowing<'a> {
    Candidates(CandidateIids),
    Ranked(RankedNarrowing<'a>),
    Ordered(OrderedScan),
    Rows(RowNarrowing),
}

impl Narrowing<'_> {
    pub fn from_iids(iids: BTreeSet<Iid>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        CandidateIids::from_set(iids, memory).map(Self::Candidates)
    }
}

pub enum RankedNarrowing<'a> {
    Source(Box<dyn rtdb_query_scan::RankSource<crate::VerifiedRankRow> + 'a>),
    Winners { iids: CandidateIids, scores: CandidateScores },
}

pub enum RowNarrowing {
    Points(Vec<ResolvedSearchRow>),
    Match(MatchAnswers),
    LiveTerms(Arc<dyn LiveSearchTerms>),
}

/// Consults an index over the partition in the request. The primary scan resolves candidate IIDs and applies its predicates.
#[async_trait]
pub trait IndexAccess: Send + Sync {
    fn serves(&self, ask: &IndexAsk<'_>) -> IndexSupport;
    async fn narrow<'a>(&'a self, request: ScanRequest<'a>, ask: &IndexAsk<'_>) -> Result<Option<Narrowing<'a>>>;
}

#[derive(Clone, Copy)]
pub(crate) struct IndexSet<'a> {
    pub(crate) indexes: &'a [Arc<dyn IndexAccess>],
    pub(crate) captured: bool,
}

impl<'a> IndexSet<'a> {
    pub(crate) fn supports(&self, index: &dyn IndexAccess, ask: &IndexAsk<'_>) -> bool {
        match index.serves(ask) {
            IndexSupport::Unsupported => false,
            IndexSupport::Snapshot => !self.captured,
            IndexSupport::Captured => true,
        }
    }

    pub(crate) async fn narrow(self, request: ScanRequest<'a>, ask: &IndexAsk<'_>) -> Result<Option<Narrowing<'a>>> {
        for index in self.indexes {
            if self.supports(index.as_ref(), ask) && let Some(narrowed) = index.narrow(request, ask).await? {
                return Ok(Some(narrowed));
            }
        }
        Ok(None)
    }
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
        use rtdb_value::{coord::Version, time::{EventOp, Interval}, timestamp::Timestamp};

        let iid = Iid([1; 16]);
        let trie = TrieKey::l0(Version(0)).unwrap();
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
