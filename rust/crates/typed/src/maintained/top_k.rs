//! Bounded native top-k incremental maintenance for exact row-local rankings.
//!
//! Retains at most `limit + lookahead` best entries in a deterministic total
//! order (`score`, then unique `key` tiebreaker), together with a sound lower
//! bound (`cutoff`) on every unseen entry when the source was not exhausted.
//!
//! * Unseen entrants strictly worse than `cutoff` stay quiet (`TopKStep::Quiet`).
//! * Deletions or score drops inside top-`k` promote deterministically from the
//!   lookahead buffer while `entries.len() >= limit`.
//! * Lookahead exhaustion or a score drop that leaves fewer than `limit`
//!   certified entries poisons the state and returns `TopKStep::NeedsRefill`
//!   rather than serving a short `k - 1` list or stale order.
//! * Approximate vector and fused-approximate plans are explicitly classified
//!   as [`RankedMaintenance::RecomputeOnly`] and never enter top-k maintenance.

use std::{
    cmp::Ordering,
    collections::BTreeMap,
};

use crate::{model::F64, read::ExactFallback};
pub use crate::query::{Rank, SpatialRowScorer};

/// Maximum retained entries (`limit + lookahead`) one bounded top-k operator holds.
pub const MAX_MAINTAINED_TOP_K: usize = 5_120;

/// Rank direction before deterministic tiebreaking on `K`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TopKOrder {
    /// Smaller scores rank first (spatial distance, spatial leaf order, vector cosine distance).
    Ascending,
    /// Larger scores rank first (BM25 text score, RRF fused score).
    Descending,
}

/// Why a bounded top-k maintainer cannot step incrementally and requires native recomputation/refill.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RefillReason {
    /// Deletions emptied the lookahead buffer below `limit` while unseen entries exist beyond `cutoff`.
    LookaheadExhausted,
    /// A resident entry's score moved at or past `cutoff`, leaving fewer than `limit` certified entries.
    ScoreDropBelowCutoff,
    /// Retained state exceeded the operator's memory ceiling.
    MemoryBound,
    /// An erasure closure or unit-bearing write invalidated retained state (unit-exclusion rule).
    ErasureInvalidated,
    /// A database restore ended the stream's baseline.
    RestoreInvalidated,
    /// BM25 corpus-wide statistics (`N`, `length`, `df`) shifted while unseen candidates or published epochs prevent sound incremental rescoring.
    CorpusStatsDrifted,
    /// Table generation, index projection identity, or schema changed.
    IndexVersionChanged,
    /// A learned vector router lifecycle or calibration epoch changed.
    RouterCalibrated,
    /// A fused leg shift or cross-leg vector distance ceiling requires native recomputation.
    FusedRankShift,
    /// A joined partner table mutation may admit or disqualify ranked hits.
    PartnerMutation,
    /// A left ranked mutation introduced a non-null join key whose partner rows are not cached locally.
    PartnerKeyUncached,
    /// An unseen row change lacked the prior row image needed to maintain exact counters or corpus statistics.
    MissingPriorImage,
    /// A ranked equality key has no valid representation in the partner index.
    InvalidJoinKey,
    /// The initial seed had duplicate keys or an invalid cutoff ordering.
    InvalidSeed,
    /// The operator was already poisoned by an earlier refill/refusal and must be discarded.
    Poisoned,
}

impl RefillReason {
    /// Stable diagnostic code for structured logs and query profiles.
    pub const fn code(self) -> &'static str {
        match self {
            Self::LookaheadExhausted => "lookahead-exhausted",
            Self::ScoreDropBelowCutoff => "score-drop-below-cutoff",
            Self::MemoryBound => "memory-bound",
            Self::ErasureInvalidated => "erasure-invalidated",
            Self::RestoreInvalidated => "restore-invalidated",
            Self::CorpusStatsDrifted => "corpus-stats-drifted",
            Self::IndexVersionChanged => "index-version-changed",
            Self::RouterCalibrated => "router-calibrated",
            Self::FusedRankShift => "fused-rank-shift",
            Self::PartnerMutation => "partner-mutation",
            Self::PartnerKeyUncached => "partner-key-uncached",
            Self::MissingPriorImage => "missing-prior-image",
            Self::InvalidJoinKey => "invalid-join-key",
            Self::InvalidSeed => "invalid-seed",
            Self::Poisoned => "poisoned",
        }
    }

    /// Whether a caller may attempt bounded in-place native refill after this reason
    /// (as opposed to mandatory full rebaseline or invalidation).
    pub const fn is_refillable(self) -> bool {
        matches!(
            self,
            Self::LookaheadExhausted
                | Self::ScoreDropBelowCutoff
                | Self::CorpusStatsDrifted
                | Self::FusedRankShift
                | Self::PartnerKeyUncached
        )
    }
}

/// Canonical `(id, place)` tie-breaker key matching RTDB `RankOrder::{Ascending, Descending, Spatial}`.
pub type RankedRowKey = (Vec<u8>, Vec<u8>);

/// Immutable index version identity bound to a maintained ranked operator.
/// Any change in table generation, index projection identity, or router generation
/// invalidates the operator immediately.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RankedIndexVersion {
    pub table_generation: u64,
    pub projection_identity: [u8; 32],
    /// Active learned router generation when approximate or router-dependent; `None` for exact-only reads.
    pub router_generation: Option<u64>,
}

/// Prior visibility state of a mutated row before a commit batch, used to maintain
/// exact vector counters and BM25 corpus statistics without guessing unseen rows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PriorRowState<T> {
    /// Row did not exist in the selected places before this commit (brand new insert).
    Absent,
    /// Exact prior row state computed from `FeedProjection::Full` `before` image.
    Known(T),
    /// Prior image was unavailable or ambiguous (e.g. missing `before` or multi-slice);
    /// forces `RefillReason::MissingPriorImage` whenever exact counters or corpus stats depend on it.
    Unknown,
}

impl std::fmt::Display for RefillReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Maintained top-k requires refill: {self:?}")
    }
}

impl std::error::Error for RefillReason {}

/// Classification of a ranked or spatial query's incremental watch semantics,
/// explicitly separating bounded maintained answers from wake-only witnesses
/// and recomputed approximate plans.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RankedMaintenance {
    /// Exact row-local ranking maintained with a bounded lookahead buffer (`limit + lookahead`).
    MaintainedTopK { limit: usize, lookahead: usize },
    /// Narrowed dependency witness only; wakes the watcher to recompute natively at the new cut.
    /// `calibrated` is true iff router lifecycle and calibration commits must wake watchers.
    WakeOnlyWitness { calibrated: bool },
    /// Full native recomputation on wake; never claims silent maintenance or unsupported recall.
    /// Structurally disjoint from `ExactFallback`: `approximate == true` always.
    RecomputeOnly { approximate: bool, calibrated: bool },
}

/// Logical ranked query family passed to [`classify_ranked_maintenance`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RankedPlanKind {
    /// BM25 text ranking: scores depend on corpus statistics (`N`, `avgdl`, `df`).
    Text,
    /// Explicitly exact vector ranking (`Nearness::Exact` or `recall == 1.0`).
    VectorExact,
    /// Approximate request answered exactly by fallback (`ReaderLabels` or `NoActiveRouter`).
    VectorExactFallback(ExactFallback),
    /// Approximate vector ranking served via learned router cells (`exact == false`).
    VectorApproximate,
    /// Exact spatial distance ranking (`Near` / `Knn`).
    SpatialDistance,
    /// Exact spatial region ordering (`Within` / `Intersects`).
    SpatialRegion,
    /// Multi-component fusion (`Shape::Fuse`).
    Fused {
        has_approximate_vector: bool,
        has_router_dependent_vector: bool,
    },
}

/// Eligibility inputs for classifying a ranked/spatial watch plan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RankedPlanEligibility {
    pub kind: RankedPlanKind,
    pub limit: usize,
    pub lookahead: usize,
    /// True iff the plan is a single-read, atemporal, non-custody, non-expiring,
    /// non-paged selection whose row scores are computable from admitted row images.
    pub row_local_eligible: bool,
}

/// Classify a ranked/spatial plan into maintained top-k, wake-only witness, or recompute-only.
///
/// Laws enforced:
/// - Approximate vector plans (`VectorApproximate`) and fused plans with any approximate
///   vector component ALWAYS return `RecomputeOnly { approximate: true, calibrated: true }`,
///   never `MaintainedTopK`.
/// - `VectorExactFallback(ExactFallback::ReaderLabels)` stays `WakeOnlyWitness { calibrated: false }`
///   because per-row label visibility prevents raw-feed silent maintenance and no router can serve it.
/// - `VectorExactFallback(ExactFallback::NoActiveRouter)` and fused plans with any router-dependent
///   vector leg stay `WakeOnlyWitness { calibrated: true }` because a future router activation changes
///   the read into approximate calibrated ANN.
/// - Explicitly exact `VectorExact`, pattern-free `Text`, all-exact non-router-dependent `Fused`,
///   and exact `SpatialDistance`/`SpatialRegion` plans are eligible for `MaintainedTopK` when
///   `row_local_eligible && limit > 0 && lookahead > 0 && limit + lookahead <= MAX_MAINTAINED_TOP_K`,
///   otherwise `WakeOnlyWitness { calibrated: false }`.
pub fn classify_ranked_maintenance(plan: RankedPlanEligibility) -> RankedMaintenance {
    let bounded_eligible = || {
        plan.row_local_eligible && plan.limit > 0 && plan.lookahead > 0
            && crate::request_limit::ranked_window(plan.limit, plan.lookahead)
                .is_some_and(|(kept, _)| kept <= MAX_MAINTAINED_TOP_K)
    };
    match plan.kind {
        RankedPlanKind::VectorApproximate => RankedMaintenance::RecomputeOnly {
            approximate: true,
            calibrated: true,
        },
        RankedPlanKind::Fused { has_approximate_vector: true, .. } => RankedMaintenance::RecomputeOnly {
            approximate: true,
            calibrated: true,
        },
        RankedPlanKind::Fused { has_approximate_vector: false, has_router_dependent_vector: true } => {
            RankedMaintenance::WakeOnlyWitness { calibrated: true }
        }
        RankedPlanKind::VectorExactFallback(ExactFallback::ReaderLabels) => {
            RankedMaintenance::WakeOnlyWitness { calibrated: false }
        }
        RankedPlanKind::VectorExactFallback(ExactFallback::NoActiveRouter) => {
            RankedMaintenance::WakeOnlyWitness { calibrated: true }
        }
        RankedPlanKind::Fused { has_approximate_vector: false, has_router_dependent_vector: false }
        | RankedPlanKind::VectorExact
        | RankedPlanKind::Text
        | RankedPlanKind::SpatialDistance
        | RankedPlanKind::SpatialRegion => {
            if bounded_eligible() {
                RankedMaintenance::MaintainedTopK { limit: plan.limit, lookahead: plan.lookahead }
            } else {
                RankedMaintenance::WakeOnlyWitness { calibrated: false }
            }
        }
    }
}

/// Exact vector report counters tracked beside a row-local exact top-k buffer.
/// Any admitted vector insert or delete changes `examined` (and `beyond` when
/// past `within`), so an exact vector reply never claims silence on unseen rows.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ExactVectorCounter {
    pub examined: u64,
    pub beyond: u64,
    pub within: Option<F64>,
}

impl ExactVectorCounter {
    pub fn new(examined: u64, beyond: u64, within: Option<F64>) -> Self {
        Self { examined, beyond, within }
    }

    pub fn record_insert(&mut self, distance: F64) -> Result<(), RefillReason> {
        self.examined = self.examined.checked_add(1).ok_or(RefillReason::Poisoned)?;
        if crate::query::beyond_ceiling(distance, self.within) {
            self.beyond = self.beyond.checked_add(1).ok_or(RefillReason::Poisoned)?;
        }
        Ok(())
    }

    pub fn record_delete(&mut self, distance: F64) -> Result<(), RefillReason> {
        self.examined = self.examined.checked_sub(1).ok_or(RefillReason::Poisoned)?;
        if crate::query::beyond_ceiling(distance, self.within) {
            self.beyond = self.beyond.checked_sub(1).ok_or(RefillReason::Poisoned)?;
        }
        Ok(())
    }
}

/// Deterministic rank key ordered by `order` on `score` and ascending on `key`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RankedKey<S, K> {
    order: TopKOrder,
    pub score: S,
    pub key: K,
}

impl<S, K> RankedKey<S, K> {
    pub fn new(order: TopKOrder, score: S, key: K) -> Self {
        Self { order, score, key }
    }
}

impl<S: Ord, K: Ord> Ord for RankedKey<S, K> {
    fn cmp(&self, other: &Self) -> Ordering {
        debug_assert_eq!(self.order, other.order, "ranked keys in one window share one direction");
        let score_cmp = match self.order {
            TopKOrder::Ascending => self.score.cmp(&other.score),
            TopKOrder::Descending => other.score.cmp(&self.score),
        };
        score_cmp.then_with(|| self.key.cmp(&other.key))
    }
}

impl<S: Ord, K: Ord> PartialOrd for RankedKey<S, K> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// One admitted row change in a commit batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TopKChange<S, K, R> {
    Upsert { key: K, score: S, row: R },
    Delete { key: K },
}

/// One published top-k row delta (`+1` inserted/updated in top-k, `-1` evicted/retracted from top-k).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TopKDelta<S, K, R> {
    pub key: K,
    pub score: S,
    pub row: R,
    pub weight: i64,
}

/// Result of stepping [`MaintainedTopK`] with one consolidated commit batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TopKStep<S, K, R> {
    /// Neither the top-`k` sequence (including scores, order, payloads) nor `truncated` changed.
    Quiet,
    /// Top-`k` or `truncated` changed; carries exact signed deltas and the new complete top-`k`.
    Changed {
        deltas: Vec<TopKDelta<S, K, R>>,
        top: Vec<(K, S, R)>,
        truncated: bool,
    },
    /// Bounded maintenance cannot certify the next top-`k`; caller must refill/recompute natively.
    NeedsRefill(RefillReason),
}

/// Passive bounded top-k operator with lookahead buffer and moving cutoff.
pub struct MaintainedTopK<S, K, R> {
    order: TopKOrder,
    limit: usize,
    lookahead: usize,
    /// The entries the window keeps, `limit + lookahead`, taken once by the verified `ranked_window`.
    capacity: usize,
    max_bytes: u64,
    retained_bytes: u64,
    entries: BTreeMap<RankedKey<S, K>, R>,
    by_key: BTreeMap<K, S>,
    complete: bool,
    cutoff: Option<RankedKey<S, K>>,
    poisoned: Option<RefillReason>,
}

impl<S: Ord + Clone, K: Ord + Clone, R: Clone + PartialEq> MaintainedTopK<S, K, R> {
    /// Seed a bounded top-k operator from admitted baseline rows.
    ///
    /// * `exhausted == true`: `items` contains every matching row of the source; no unseen rows exist
    ///   unless `items.len() > limit + lookahead`, in which case excess entries set `cutoff`.
    /// * `exhausted == false`: `unseen_cutoff` MUST name a sound lower bound (`<=` every unseen row)
    ///   in rank order. Every seeded row at or past `unseen_cutoff` is excluded and tightens `cutoff`.
    #[allow(clippy::too_many_arguments)]
    pub fn seed<F>(
        order: TopKOrder,
        limit: usize,
        lookahead: usize,
        max_bytes: u64,
        items: impl IntoIterator<Item = (K, S, R)>,
        exhausted: bool,
        unseen_cutoff: Option<(S, K)>,
        measure_bytes: F,
    ) -> Result<Self, RefillReason>
    where
        F: Fn(&K, &S, &R) -> u64,
    {
        if limit == 0 {
            return Err(RefillReason::InvalidSeed);
        }
        let (capacity, _) = crate::request_limit::ranked_window(limit, lookahead).ok_or(RefillReason::MemoryBound)?;
        if capacity > MAX_MAINTAINED_TOP_K {
            return Err(RefillReason::MemoryBound);
        }
        let mut cutoff = match (exhausted, unseen_cutoff) {
            (true, _) => None,
            (false, Some((score, key))) => Some(RankedKey::new(order, score, key)),
            (false, None) => return Err(RefillReason::InvalidSeed),
        };
        let mut complete = exhausted;
        let mut entries = BTreeMap::new();
        let mut by_key = BTreeMap::new();
        let mut retained_bytes = 0u64;

        for (key, score, row) in items {
            if by_key.contains_key(&key) {
                return Err(RefillReason::InvalidSeed);
            }
            let rk = RankedKey::new(order, score.clone(), key.clone());
            if let Some(bound) = &cutoff && rk >= *bound {
                continue;
            }
            if entries.len() == capacity {
                if let Some((worst_rk, worst_row)) = entries.last_key_value() {
                    if rk >= *worst_rk {
                        complete = false;
                        cutoff = Some(match cutoff.take() {
                            Some(existing) => existing.min(rk),
                            None => rk,
                        });
                        continue;
                    }
                    let size = checked_entry_bytes(&measure_bytes, &key, &score, &row)?;
                    let evicted_size = checked_entry_bytes(&measure_bytes, &worst_rk.key, &worst_rk.score, worst_row)?;
                    let projected = retained_bytes.saturating_sub(evicted_size).checked_add(size);
                    if projected.is_none_or(|total| total > max_bytes) {
                        return Err(RefillReason::MemoryBound);
                    }
                    if let Some((evicted_rk, _)) = entries.pop_last() {
                        by_key.remove(&evicted_rk.key);
                        retained_bytes = retained_bytes.saturating_sub(evicted_size);
                        complete = false;
                        cutoff = Some(match cutoff.take() {
                            Some(existing) => existing.min(evicted_rk),
                            None => evicted_rk,
                        });
                    }
                    entries.insert(rk, row);
                    by_key.insert(key, score);
                    retained_bytes = retained_bytes.checked_add(size).ok_or(RefillReason::MemoryBound)?;
                } else {
                    complete = false;
                    cutoff = Some(match cutoff.take() {
                        Some(existing) => existing.min(rk),
                        None => rk,
                    });
                }
                continue;
            }
            let size = checked_entry_bytes(&measure_bytes, &key, &score, &row)?;
            let next_retained = retained_bytes.checked_add(size).ok_or(RefillReason::MemoryBound)?;
            if next_retained > max_bytes {
                return Err(RefillReason::MemoryBound);
            }
            entries.insert(rk, row);
            by_key.insert(key, score);
            retained_bytes = next_retained;
        }

        if !complete && entries.len() <= limit {
            return Err(RefillReason::LookaheadExhausted);
        }

        Ok(Self {
            order,
            limit,
            lookahead,
            capacity,
            max_bytes,
            retained_bytes,
            entries,
            by_key,
            complete,
            cutoff,
            poisoned: None,
        })
    }

    pub fn order(&self) -> TopKOrder { self.order }

    pub fn limit(&self) -> usize { self.limit }

    pub fn lookahead(&self) -> usize { self.lookahead }

    pub fn retained_bytes(&self) -> u64 { self.retained_bytes }

    pub fn buffered_len(&self) -> usize { self.entries.len() }

    pub fn is_complete(&self) -> bool { self.complete }

    pub fn is_poisoned(&self) -> bool { self.poisoned.is_some() }

    pub fn poison_reason(&self) -> Option<RefillReason> { self.poisoned }

    pub fn contains_key(&self, key: &K) -> bool {
        self.poisoned.is_none() && self.by_key.contains_key(key)
    }

    pub fn score_of(&self, key: &K) -> Option<&S> {
        if self.poisoned.is_some() {
            return None;
        }
        self.by_key.get(key)
    }

    /// Iterate every resident entry in deterministic rank order (`entries[..]` including lookahead).
    pub fn resident_entries(&self) -> impl Iterator<Item = (&K, &S, &R)> {
        self.entries.iter().map(|(rk, row)| (&rk.key, &rk.score, row))
    }

    /// Borrow the current certified top-`limit` entries in rank order without cloning. Empty if poisoned.
    pub fn top_entries(&self) -> impl Iterator<Item = (&K, &S, &R)> {
        let take = if self.poisoned.is_some() { 0 } else { self.limit };
        self.entries.iter().take(take).map(|(rk, row)| (&rk.key, &rk.score, row))
    }

    pub fn cutoff(&self) -> Option<(&S, &K)> {
        self.cutoff.as_ref().map(|bound| (&bound.score, &bound.key))
    }

    /// True iff the source holds at least one certified resident row beyond the top-`limit` page.
    /// When `!complete`, maintaining `entries.len() > limit` guarantees `truncated()` cannot
    /// become false silently if unseen rows beyond `cutoff` are deleted.
    pub fn truncated(&self) -> bool {
        self.entries.len() > self.limit
    }

    /// Current certified top-`k` rows in deterministic rank order. Empty if poisoned.
    pub fn snapshot(&self) -> Vec<(K, S, R)> {
        if self.poisoned.is_some() {
            return Vec::new();
        }
        self.entries
            .iter()
            .take(self.limit)
            .map(|(rk, row)| (rk.key.clone(), rk.score.clone(), row.clone()))
            .collect()
    }

    /// Checked byte estimate for the current top-`limit` snapshot without cloning any rows.
    /// Zero if poisoned; refuses [`RefillReason::MemoryBound`] on `u64` overflow.
    pub fn snapshot_bytes_checked<F>(&self, measure_bytes: F) -> Result<u64, RefillReason>
    where
        F: Fn(&K, &S, &R) -> u64,
    {
        if self.poisoned.is_some() {
            return Ok(0);
        }
        let mut total = 0u64;
        for (rk, row) in self.entries.iter().take(self.limit) {
            let one = checked_entry_bytes(&measure_bytes, &rk.key, &rk.score, row)?;
            total = total.checked_add(one).ok_or(RefillReason::MemoryBound)?;
        }
        Ok(total)
    }

    /// Exact byte estimate for the current top-`limit` snapshot. Zero if poisoned.
    pub fn snapshot_bytes<F>(&self, measure_bytes: F) -> u64
    where
        F: Fn(&K, &S, &R) -> u64,
    {
        self.snapshot_bytes_checked(measure_bytes).unwrap_or(u64::MAX)
    }

    /// Immediately zero all retained entries and poison on erasure closure.
    pub fn invalidate_erasure(&mut self) {
        self.poison(RefillReason::ErasureInvalidated);
    }

    /// Immediately zero all retained entries and poison on database restore.
    pub fn invalidate_restore(&mut self) {
        self.poison(RefillReason::RestoreInvalidated);
    }

    /// Immediately zero all retained entries and poison with a specific [`RefillReason`].
    pub fn invalidate_with(&mut self, reason: RefillReason) {
        self.poison(reason);
    }

    /// Atomically rescore every resident entry when `self.complete == true` (zero unseen entries),
    /// then apply consolidated commit changes under the new scoring function so any eviction and
    /// cutoff tightening uses the exact new scores.
    ///
    /// If `!self.complete`, immediately poisons with [`RefillReason::CorpusStatsDrifted`] because
    /// unseen entries beyond `cutoff` could overtake the retained window under global score drift.
    pub fn rescore_complete_then_apply<Rescore, Measure>(
        &mut self,
        rescore: Rescore,
        changes: impl IntoIterator<Item = TopKChange<S, K, R>>,
        measure_bytes: Measure,
    ) -> TopKStep<S, K, R>
    where
        Rescore: Fn(&K, &R) -> S,
        Measure: Fn(&K, &S, &R) -> u64,
    {
        if self.poisoned.is_some() {
            return TopKStep::NeedsRefill(RefillReason::Poisoned);
        }
        if !self.complete {
            self.poison(RefillReason::CorpusStatsDrifted);
            return TopKStep::NeedsRefill(RefillReason::CorpusStatsDrifted);
        }

        let prev_top = self.snapshot();
        let prev_truncated = self.truncated();

        let old_entries = std::mem::take(&mut self.entries);
        self.by_key.clear();
        self.retained_bytes = 0;
        for (old_rk, row) in old_entries {
            let new_score = rescore(&old_rk.key, &row);
            let Ok(size) = checked_entry_bytes(&measure_bytes, &old_rk.key, &new_score, &row) else {
                self.poison(RefillReason::MemoryBound);
                return TopKStep::NeedsRefill(RefillReason::MemoryBound);
            };
            let Some(next_retained) = self.retained_bytes.checked_add(size) else {
                self.poison(RefillReason::MemoryBound);
                return TopKStep::NeedsRefill(RefillReason::MemoryBound);
            };
            if next_retained > self.max_bytes {
                self.poison(RefillReason::MemoryBound);
                return TopKStep::NeedsRefill(RefillReason::MemoryBound);
            }
            let new_rk = RankedKey::new(self.order, new_score.clone(), old_rk.key.clone());
            self.by_key.insert(old_rk.key, new_score);
            self.entries.insert(new_rk, row);
            self.retained_bytes = next_retained;
        }

        let mut consolidated: BTreeMap<K, Option<(S, R)>> = BTreeMap::new();
        for change in changes {
            match change {
                TopKChange::Upsert { key, score, row } => {
                    consolidated.insert(key, Some((score, row)));
                }
                TopKChange::Delete { key } => {
                    consolidated.insert(key, None);
                }
            }
        }
        self.apply_consolidated(prev_top, prev_truncated, consolidated, measure_bytes)
    }

    fn poison(&mut self, reason: RefillReason) {
        self.entries.clear();
        self.by_key.clear();
        self.retained_bytes = 0;
        self.cutoff = None;
        self.complete = false;
        self.poisoned = Some(reason);
    }

    /// Apply one consolidated commit batch atomically.
    ///
    /// Multiple changes to the same key within one batch consolidate in order
    /// (last change wins). If the resulting state exhausts lookahead or exceeds
    /// `max_bytes`, all retained state is cleared and poisoned before returning
    /// [`TopKStep::NeedsRefill`].
    pub fn apply_batch<F>(
        &mut self,
        changes: impl IntoIterator<Item = TopKChange<S, K, R>>,
        measure_bytes: F,
    ) -> TopKStep<S, K, R>
    where
        F: Fn(&K, &S, &R) -> u64,
    {
        if self.poisoned.is_some() {
            return TopKStep::NeedsRefill(RefillReason::Poisoned);
        }

        // Consolidate per-key changes in batch order so an insert+delete or
        // multi-update of one key in a single commit is applied once.
        let mut consolidated: BTreeMap<K, Option<(S, R)>> = BTreeMap::new();
        for change in changes {
            match change {
                TopKChange::Upsert { key, score, row } => {
                    consolidated.insert(key, Some((score, row)));
                }
                TopKChange::Delete { key } => {
                    consolidated.insert(key, None);
                }
            }
        }
        if consolidated.is_empty() {
            return TopKStep::Quiet;
        }

        // A certified unseen suffix cannot displace a resident or change
        // truncation while a strict lookahead survives. A resident moving
        // into that suffix still needs its old posting removed.
        if !self.complete && self.entries.len() > self.limit
            && let Some(bound) = &self.cutoff
            && consolidated.iter().all(|(key, next)| {
                !self.by_key.contains_key(key) && next.as_ref().is_none_or(|(score, _)| {
                    RankedKey::new(self.order, score, key)
                        >= RankedKey::new(self.order, &bound.score, &bound.key)
                })
            })
        {
            return TopKStep::Quiet;
        }

        let prev_top = self.snapshot();
        let prev_truncated = self.truncated();
        self.apply_consolidated(prev_top, prev_truncated, consolidated, measure_bytes)
    }

    fn apply_consolidated<F>(
        &mut self,
        prev_top: Vec<(K, S, R)>,
        prev_truncated: bool,
        consolidated: BTreeMap<K, Option<(S, R)>>,
        measure_bytes: F,
    ) -> TopKStep<S, K, R>
    where
        F: Fn(&K, &S, &R) -> u64,
    {
        let capacity = self.capacity;
        let mut dropped_below_cutoff = false;
        let mut upserts: Vec<(RankedKey<S, K>, R)> = Vec::new();

        // Phase 1: remove every retracted or replaced resident key first so freed bytes
        // are visible to pre-insertion memory admission in Phase 2.
        for (key, next) in consolidated {
            let was_resident = if let Some(old_score) = self.by_key.remove(&key) {
                let old_rk = RankedKey::new(self.order, old_score, key.clone());
                if let Some(old_row) = self.entries.remove(&old_rk) {
                    let old_size = entry_bytes(&measure_bytes, &old_rk.key, &old_rk.score, &old_row);
                    self.retained_bytes = self.retained_bytes.saturating_sub(old_size);
                }
                true
            } else {
                false
            };

            let Some((score, row)) = next else {
                continue;
            };
            let rk = RankedKey::new(self.order, score, key);
            if !self.complete
                && let Some(bound) = &self.cutoff
                && rk >= *bound
            {
                if was_resident {
                    dropped_below_cutoff = true;
                }
                continue;
            }
            upserts.push((rk, row));
        }

        // Phase 2: admit upserts in best-rank order so entries strictly worse than the
        // surviving window tighten `cutoff` directly without allocating or triggering
        // spurious `MemoryBound` refusals.
        upserts.sort_by(|a, b| a.0.cmp(&b.0));

        for (rk, row) in upserts {
            if !self.complete
                && let Some(bound) = &self.cutoff
                && rk >= *bound
            {
                continue;
            }
            if self.entries.len() == capacity {
                if let Some((worst_rk, worst_row)) = self.entries.last_key_value() {
                    if rk >= *worst_rk {
                        self.complete = false;
                        self.cutoff = Some(match self.cutoff.take() {
                            Some(existing) => existing.min(rk),
                            None => rk,
                        });
                        continue;
                    }
                    let Ok(size) = checked_entry_bytes(&measure_bytes, &rk.key, &rk.score, &row) else {
                        self.poison(RefillReason::MemoryBound);
                        return TopKStep::NeedsRefill(RefillReason::MemoryBound);
                    };
                    let Ok(evicted_size) = checked_entry_bytes(&measure_bytes, &worst_rk.key, &worst_rk.score, worst_row) else {
                        self.poison(RefillReason::MemoryBound);
                        return TopKStep::NeedsRefill(RefillReason::MemoryBound);
                    };
                    let projected = self.retained_bytes.saturating_sub(evicted_size).checked_add(size);
                    if projected.is_none_or(|total| total > self.max_bytes) {
                        self.poison(RefillReason::MemoryBound);
                        return TopKStep::NeedsRefill(RefillReason::MemoryBound);
                    }
                    if let Some((evicted_rk, _)) = self.entries.pop_last() {
                        self.by_key.remove(&evicted_rk.key);
                        self.retained_bytes = self.retained_bytes.saturating_sub(evicted_size);
                        self.complete = false;
                        self.cutoff = Some(match self.cutoff.take() {
                            Some(existing) => existing.min(evicted_rk),
                            None => evicted_rk,
                        });
                    }
                    let Some(next_retained) = self.retained_bytes.checked_add(size) else {
                        self.poison(RefillReason::MemoryBound);
                        return TopKStep::NeedsRefill(RefillReason::MemoryBound);
                    };
                    self.by_key.insert(rk.key.clone(), rk.score.clone());
                    self.entries.insert(rk, row);
                    self.retained_bytes = next_retained;
                } else {
                    self.complete = false;
                    self.cutoff = Some(match self.cutoff.take() {
                        Some(existing) => existing.min(rk),
                        None => rk,
                    });
                }
                continue;
            }
            let Ok(size) = checked_entry_bytes(&measure_bytes, &rk.key, &rk.score, &row) else {
                self.poison(RefillReason::MemoryBound);
                return TopKStep::NeedsRefill(RefillReason::MemoryBound);
            };
            let Some(next_retained) = self.retained_bytes.checked_add(size) else {
                self.poison(RefillReason::MemoryBound);
                return TopKStep::NeedsRefill(RefillReason::MemoryBound);
            };
            if next_retained > self.max_bytes {
                self.poison(RefillReason::MemoryBound);
                return TopKStep::NeedsRefill(RefillReason::MemoryBound);
            }
            self.by_key.insert(rk.key.clone(), rk.score.clone());
            self.entries.insert(rk, row);
            self.retained_bytes = next_retained;
        }

        if !self.complete && self.entries.len() <= self.limit {
            let reason = if dropped_below_cutoff {
                RefillReason::ScoreDropBelowCutoff
            } else {
                RefillReason::LookaheadExhausted
            };
            self.poison(reason);
            return TopKStep::NeedsRefill(reason);
        }

        let next_top = self.snapshot();
        let next_truncated = self.truncated();
        if prev_top == next_top && prev_truncated == next_truncated {
            return TopKStep::Quiet;
        }

        let mut deltas = Vec::new();
        // Both snapshots have unique ranks. Merge twice to keep all
        // retractions before additions without allocating a second index.
        for (source, other, weight) in [(&prev_top, &next_top, -1), (&next_top, &prev_top, 1)] {
            let mut cursor = 0;
            for (key, score, row) in source {
                let rank = RankedKey::new(self.order, score, key);
                while let Some((other_key, other_score, _)) = other.get(cursor) {
                    if RankedKey::new(self.order, other_score, other_key) >= rank { break; }
                    cursor += 1;
                }
                if other.get(cursor).is_some_and(|(k, s, r)| k == key && s == score && r == row) {
                    continue;
                }
                deltas.push(TopKDelta { key: key.clone(), score: score.clone(), row: row.clone(), weight });
            }
        }

        TopKStep::Changed { deltas, top: next_top, truncated: next_truncated }
    }
}

/// The ordered entry charge covers one identity. The reverse index owns
/// another copy, and a moving cutoff can outlive its evicted entry.
pub(crate) fn ranked_index_bytes<'a, S: 'a, R: 'a>(
    entries: impl Iterator<Item = (&'a RankedRowKey, &'a S, &'a R)>,
    cutoff: Option<(&S, &'a RankedRowKey)>,
) -> Result<u64, RefillReason> {
    let keys = entries.map(|(key, _, _)| key);
    let mut total = 0u64;
    for (id, place) in keys.chain(cutoff.map(|(_, key)| key)) {
        total = total.checked_add(std::mem::size_of::<(RankedRowKey, S)>() as u64)
            .and_then(|n| n.checked_add(id.len() as u64))
            .and_then(|n| n.checked_add(place.len() as u64))
            .and_then(|n| n.checked_add(64))
            .ok_or(RefillReason::MemoryBound)?;
    }
    Ok(total)
}

pub(crate) fn checked_entry_bytes<S, K, R>(
    measure: &impl Fn(&K, &S, &R) -> u64,
    key: &K,
    score: &S,
    row: &R,
) -> Result<u64, RefillReason> {
    let overhead = std::mem::size_of::<K>()
        .checked_add(std::mem::size_of::<S>())
        .and_then(|v| v.checked_add(std::mem::size_of::<R>()))
        .and_then(|v| v.checked_add(64))
        .and_then(|v| u64::try_from(v).ok())
        .ok_or(RefillReason::MemoryBound)?;
    overhead.checked_add(measure(key, score, row)).ok_or(RefillReason::MemoryBound)
}

fn entry_bytes<S, K, R>(measure: &impl Fn(&K, &S, &R) -> u64, key: &K, score: &S, row: &R) -> u64 {
    checked_entry_bytes(measure, key, score, row).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn flat_bytes(_: &String, _: &F64, row: &String) -> u64 {
        row.len() as u64
    }

    fn item(key: &str, score: f64, payload: &str) -> (String, F64, String) {
        (key.to_owned(), F64(score), payload.to_owned())
    }

    fn full_top_k(order: TopKOrder, limit: usize, state: &BTreeMap<String, (F64, String)>) -> (Vec<(String, F64, String)>, bool) {
        let mut all: Vec<_> = state
            .iter()
            .map(|(k, (s, r))| (RankedKey::new(order, *s, k.clone()), r.clone()))
            .collect();
        all.sort_by(|a, b| a.0.cmp(&b.0));
        let truncated = all.len() > limit;
        let top = all.into_iter().take(limit).map(|(rk, r)| (rk.key, rk.score, r)).collect();
        (top, truncated)
    }

    #[test]
    fn ranked_delta_matches_full_difference_for_ties_moves_and_payload_changes() {
        for order in [TopKOrder::Ascending, TopKOrder::Descending] {
            let seed = [item("a", 1.0, "a"), item("b", 1.0, "b"), item("c", 2.0, "c"), item("d", 3.0, "d")];
            let mut truth: BTreeMap<_, _> = seed.iter().cloned().map(|(k, s, r)| (k, (s, r))).collect();
            let mut state = MaintainedTopK::seed(order, 3, 1, 1 << 20, seed, true, None, flat_bytes).unwrap();
            let (before, _) = full_top_k(order, 3, &truth);
            let edits = [item("b", 1.0, "changed"), item("c", 4.0, "c"), item("e", 1.0, "e")];
            let changes = edits.into_iter().map(|(key, score, row)| {
                truth.insert(key.clone(), (score, row.clone()));
                TopKChange::Upsert { key, score, row }
            });
            let step = state.apply_batch(changes, flat_bytes);
            let (top, truncated) = full_top_k(order, 3, &truth);
            let mut deltas = Vec::new();
            for (source, other, weight) in [(&before, &top, -1), (&top, &before, 1)] {
                for (key, score, row) in source.iter().filter(|entry| !other.contains(entry)) {
                    deltas.push(TopKDelta { key: key.clone(), score: *score, row: row.clone(), weight });
                }
            }
            assert_eq!(step, TopKStep::Changed { deltas, top, truncated });
        }
    }

    #[test]
    fn unseen_suffix_needs_no_snapshot_but_a_resident_demotion_exhausts_lookahead() {
        let seed = [item("a", 1.0, "a"), item("b", 2.0, "b"), item("c", 2.0, "c")];
        let mut state = MaintainedTopK::seed(TopKOrder::Ascending, 1, 1, 1 << 20, seed, true, None, flat_bytes).unwrap();
        let edit = |key: &str| TopKChange::Upsert { key: key.to_owned(), score: F64(3.0), row: key.to_owned() };
        assert_eq!(state.apply_batch([edit("c")], flat_bytes), TopKStep::Quiet);
        assert_eq!(state.apply_batch([edit("a")], flat_bytes),
            TopKStep::NeedsRefill(RefillReason::ScoreDropBelowCutoff));
    }

    #[test]
    fn ties_at_k_and_lookahead_promote_deterministically_and_exhaustion_refills() {
        // Items k=2 and k+1=3 tie at distance 10.0; tiebreaker key orders "b" < "c" < "d" < "e".
        let seed = vec![
            item("a", 5.0, "doc-a"),
            item("b", 10.0, "doc-b"),
            item("c", 10.0, "doc-c"),
            item("d", 10.0, "doc-d"),
            item("e", 10.0, "doc-e"),
        ];
        // limit=2, lookahead=2 -> buffers ["a", "b", "c", "d"], cutoff=("e", 10.0), !complete.
        let mut top = MaintainedTopK::seed(TopKOrder::Ascending, 2, 2, 1 << 20, seed, true, None, flat_bytes).unwrap();
        assert!(!top.is_complete());
        assert!(top.truncated());
        assert_eq!(top.cutoff(), Some((&F64(10.0), &"e".to_owned())));
        assert_eq!(top.snapshot(), vec![item("a", 5.0, "doc-a"), item("b", 10.0, "doc-b")]);

        // Unseen entrant strictly worse than cutoff ("f" at 10.0 > "e" at 10.0, or "z" at 25.0) stays quiet.
        assert_eq!(
            top.apply_batch([
                TopKChange::Upsert { key: "f".into(), score: F64(10.0), row: "doc-f".into() },
                TopKChange::Upsert { key: "z".into(), score: F64(25.0), row: "doc-z".into() },
            ], flat_bytes),
            TopKStep::Quiet,
        );

        // Deleting rank 2 ("b") promotes tied lookahead item "c" cleanly while "d" still certifies truncated=true.
        let step = top.apply_batch([TopKChange::Delete { key: "b".into() }], flat_bytes);
        assert_eq!(
            step,
            TopKStep::Changed {
                deltas: vec![
                    TopKDelta { key: "b".into(), score: F64(10.0), row: "doc-b".into(), weight: -1 },
                    TopKDelta { key: "c".into(), score: F64(10.0), row: "doc-c".into(), weight: 1 },
                ],
                top: vec![item("a", 5.0, "doc-a"), item("c", 10.0, "doc-c")],
                truncated: true,
            }
        );

        // One more deletion leaves no resident lookahead beyond limit while !complete -> NeedsRefill!
        assert_eq!(
            top.apply_batch([TopKChange::Delete { key: "c".into() }], flat_bytes),
            TopKStep::NeedsRefill(RefillReason::LookaheadExhausted),
        );
        assert!(top.is_poisoned());
        assert!(top.snapshot().is_empty());
        assert!(!top.truncated());
        assert_eq!(top.retained_bytes(), 0);
        // Subsequent steps remain poisoned.
        assert_eq!(
            top.apply_batch([TopKChange::Upsert { key: "x".into(), score: F64(1.0), row: "x".into() }], flat_bytes),
            TopKStep::NeedsRefill(RefillReason::Poisoned),
        );
    }

    #[test]
    fn f13_q12_deleting_lookahead_and_unseen_row_requests_refill_instead_of_false_quiet() {
        let seed = vec![
            item("a", 1.0, "a"),
            item("b", 2.0, "b"),
            item("c", 3.0, "c"),
            item("d", 4.0, "d"),
        ];
        // limit=2, lookahead=0 cannot certify truncated on an incomplete buffer.
        assert!(matches!(
            MaintainedTopK::seed(TopKOrder::Ascending, 2, 0, 1 << 20, seed.clone(), true, None, flat_bytes),
            Err(RefillReason::LookaheadExhausted),
        ));
        // limit=2, lookahead=1 -> buffers ["a", "b", "c"], cutoff=("d", 4.0), !complete.
        let mut top = MaintainedTopK::seed(TopKOrder::Ascending, 2, 1, 1 << 20, seed, true, None, flat_bytes).unwrap();
        assert!(top.truncated());
        // Deleting both "c" and unseen "d" leaves entries=["a", "b"] (len == limit) with !complete:
        // must request refill rather than returning false Quiet with stale truncated=true.
        assert_eq!(
            top.apply_batch([
                TopKChange::Delete { key: "c".into() },
                TopKChange::Delete { key: "d".into() },
            ], flat_bytes),
            TopKStep::NeedsRefill(RefillReason::LookaheadExhausted),
        );
    }

    #[test]
    fn unseen_entrant_rising_past_k_and_score_drop_below_cutoff_behave_soundly() {
        let seed = vec![
            item("a", 10.0, "a"),
            item("b", 20.0, "b"),
            item("c", 30.0, "c"),
            item("d", 40.0, "d"),
            item("e", 50.0, "e"),
        ];
        // limit=2, lookahead=2 -> buffers ["a"(10), "b"(20), "c"(30), "d"(40)], cutoff=("e", 50).
        let mut top = MaintainedTopK::seed(TopKOrder::Ascending, 2, 2, 1 << 20, seed, true, None, flat_bytes).unwrap();

        // Previously unseen entrant rises to 15.0 -> enters rank 2, pushes "b"(20) to lookahead, evicts "d"(40) tightening cutoff to ("d", 40).
        let step = top.apply_batch(
            [TopKChange::Upsert { key: "u".into(), score: F64(15.0), row: "u".into() }],
            flat_bytes,
        );
        assert_eq!(
            step,
            TopKStep::Changed {
                deltas: vec![
                    TopKDelta { key: "b".into(), score: F64(20.0), row: "b".into(), weight: -1 },
                    TopKDelta { key: "u".into(), score: F64(15.0), row: "u".into(), weight: 1 },
                ],
                top: vec![item("a", 10.0, "a"), item("u", 15.0, "u")],
                truncated: true,
            }
        );
        assert_eq!(top.cutoff(), Some((&F64(40.0), &"d".to_owned())));

        // Score drop of rank 1 ("a") below cutoff (45.0 >= 40.0): lookahead "b"(20) fills rank 2 while "c"(30) still certifies truncated=true.
        let drop_promoted = top.apply_batch(
            [TopKChange::Upsert { key: "a".into(), score: F64(45.0), row: "a".into() }],
            flat_bytes,
        );
        assert_eq!(
            drop_promoted,
            TopKStep::Changed {
                deltas: vec![
                    TopKDelta { key: "a".into(), score: F64(10.0), row: "a".into(), weight: -1 },
                    TopKDelta { key: "b".into(), score: F64(20.0), row: "b".into(), weight: 1 },
                ],
                top: vec![item("u", 15.0, "u"), item("b", 20.0, "b")],
                truncated: true,
            }
        );

        // Next score drop of "u" below cutoff leaves no resident lookahead beyond limit -> ScoreDropBelowCutoff!
        assert_eq!(
            top.apply_batch(
                [TopKChange::Upsert { key: "u".into(), score: F64(50.0), row: "u".into() }],
                flat_bytes,
            ),
            TopKStep::NeedsRefill(RefillReason::ScoreDropBelowCutoff),
        );
    }

    #[test]
    fn complete_buffer_reports_truncation_flip_and_matches_snapshot_across_batches() {
        let mut truth = BTreeMap::from([
            ("a".to_owned(), (F64(9.0), "a1".to_owned())),
            ("b".to_owned(), (F64(7.0), "b1".to_owned())),
            ("c".to_owned(), (F64(5.0), "c1".to_owned())),
        ]);
        let initial: Vec<_> = truth.iter().map(|(k, (s, r))| (k.clone(), *s, r.clone())).collect();
        let mut top = MaintainedTopK::seed(TopKOrder::Descending, 2, 2, 1 << 20, initial, true, None, flat_bytes).unwrap();
        assert!(top.is_complete());
        assert!(top.truncated());

        // Deleting "c" flips truncated true -> false even though top-2 rows stayed ["a", "b"].
        truth.remove("c");
        let step = top.apply_batch([TopKChange::Delete { key: "c".into() }], flat_bytes);
        let (expected_top, expected_trunc) = full_top_k(TopKOrder::Descending, 2, &truth);
        assert_eq!(step, TopKStep::Changed { deltas: Vec::new(), top: expected_top.clone(), truncated: expected_trunc });
        assert!(!top.truncated());

        // Multi-op consolidated batch: insert+delete same key, score tie, payload edit in place.
        truth.insert("d".to_owned(), (F64(9.0), "d1".to_owned()));
        truth.insert("a".to_owned(), (F64(9.0), "a2".to_owned()));
        let step = top.apply_batch([
            TopKChange::Upsert { key: "temp".into(), score: F64(100.0), row: "tmp".into() },
            TopKChange::Delete { key: "temp".into() },
            TopKChange::Upsert { key: "d".into(), score: F64(9.0), row: "d1".into() },
            TopKChange::Upsert { key: "a".into(), score: F64(9.0), row: "a2".into() },
        ], flat_bytes);
        let (expected_top, expected_trunc) = full_top_k(TopKOrder::Descending, 2, &truth);
        match step {
            TopKStep::Changed { top: actual, truncated, .. } => {
                assert_eq!(actual, expected_top);
                assert_eq!(truncated, expected_trunc);
            }
            other => panic!("expected Changed, got {other:?}"),
        }

        // Erasure invalidation zeroes state and poisons immediately.
        top.invalidate_erasure();
        assert!(top.is_poisoned());
        assert_eq!(top.retained_bytes(), 0);
        assert!(top.snapshot().is_empty());
    }

    #[test]
    fn classification_never_maintains_approximate_plans_and_separates_calibration() {
        let check = |kind, row_local_eligible| classify_ranked_maintenance(RankedPlanEligibility {
            kind,
            limit: 16,
            lookahead: 8,
            row_local_eligible,
        });

        assert_eq!(
            check(RankedPlanKind::VectorApproximate, true),
            RankedMaintenance::RecomputeOnly { approximate: true, calibrated: true },
        );
        assert_eq!(
            check(RankedPlanKind::Fused { has_approximate_vector: true, has_router_dependent_vector: true }, true),
            RankedMaintenance::RecomputeOnly { approximate: true, calibrated: true },
        );
        assert_eq!(
            check(RankedPlanKind::Fused { has_approximate_vector: false, has_router_dependent_vector: false }, true),
            RankedMaintenance::MaintainedTopK { limit: 16, lookahead: 8 },
        );
        assert_eq!(
            check(RankedPlanKind::Fused { has_approximate_vector: false, has_router_dependent_vector: false }, false),
            RankedMaintenance::WakeOnlyWitness { calibrated: false },
        );
        assert_eq!(
            check(RankedPlanKind::Fused { has_approximate_vector: false, has_router_dependent_vector: true }, true),
            RankedMaintenance::WakeOnlyWitness { calibrated: true },
        );
        assert_eq!(
            check(RankedPlanKind::VectorExact, true),
            RankedMaintenance::MaintainedTopK { limit: 16, lookahead: 8 },
        );
        assert_eq!(
            check(RankedPlanKind::VectorExact, false),
            RankedMaintenance::WakeOnlyWitness { calibrated: false },
        );
        assert_eq!(
            check(RankedPlanKind::VectorExactFallback(ExactFallback::ReaderLabels), true),
            RankedMaintenance::WakeOnlyWitness { calibrated: false },
        );
        assert_eq!(
            check(RankedPlanKind::VectorExactFallback(ExactFallback::NoActiveRouter), true),
            RankedMaintenance::WakeOnlyWitness { calibrated: true },
        );
        assert_eq!(
            check(RankedPlanKind::Text, true),
            RankedMaintenance::MaintainedTopK { limit: 16, lookahead: 8 },
        );
        assert_eq!(
            check(RankedPlanKind::Text, false),
            RankedMaintenance::WakeOnlyWitness { calibrated: false },
        );
        assert_eq!(
            check(RankedPlanKind::SpatialDistance, true),
            RankedMaintenance::MaintainedTopK { limit: 16, lookahead: 8 },
        );
        assert_eq!(
            check(RankedPlanKind::SpatialRegion, false),
            RankedMaintenance::WakeOnlyWitness { calibrated: false },
        );
    }

    #[test]
    fn exact_vector_counter_tracks_examined_and_beyond_honestly() {
        let mut counter = ExactVectorCounter::new(2, 1, Some(F64(0.5)));
        counter.record_insert(F64(0.8)).unwrap();
        assert_eq!((counter.examined, counter.beyond), (3, 2));
        counter.record_insert(F64(0.2)).unwrap();
        assert_eq!((counter.examined, counter.beyond), (4, 2));
        counter.record_delete(F64(0.8)).unwrap();
        assert_eq!((counter.examined, counter.beyond), (3, 1));
    }

    #[test]
    fn c05_2_all_tied_at_cutoff_refills_on_exhaustion_and_accepts_smaller_tie_entrant() {
        // Five items all tied at distance 10.0 with tiebreaker keys a < b < c < d < e.
        // limit=2, lookahead=1 -> buffers [a, b, c], cutoff=(10.0, d), !complete.
        let seed = vec![
            item("a", 10.0, "a"),
            item("b", 10.0, "b"),
            item("c", 10.0, "c"),
            item("d", 10.0, "d"),
            item("e", 10.0, "e"),
        ];
        let mut top = MaintainedTopK::seed(TopKOrder::Ascending, 2, 1, 1 << 20, seed.clone(), true, None, flat_bytes).unwrap();
        assert!(!top.is_complete());
        assert!(top.truncated());
        assert_eq!(top.cutoff(), Some((&F64(10.0), &"d".to_owned())));

        // Deleting c (resident lookahead) and d (cutoff) while e is unseen MUST refill (F13-Q12).
        assert_eq!(
            top.apply_batch([
                TopKChange::Delete { key: "c".into() },
                TopKChange::Delete { key: "d".into() },
            ], flat_bytes),
            TopKStep::NeedsRefill(RefillReason::LookaheadExhausted),
        );
        assert!(top.is_poisoned());
        assert_eq!(top.retained_bytes(), 0);

        // Unseen entrant at exact cutoff score 10.0 with smaller tiebreaker key "ab" < "d"
        // MUST enter the resident set, evict "c", tighten cutoff to ("c", 10.0), and stay !complete.
        let mut top2 = MaintainedTopK::seed(TopKOrder::Ascending, 2, 1, 1 << 20, seed, true, None, flat_bytes).unwrap();
        let step = top2.apply_batch(
            [TopKChange::Upsert { key: "ab".into(), score: F64(10.0), row: "ab".into() }],
            flat_bytes,
        );
        assert_eq!(
            step,
            TopKStep::Changed {
                deltas: vec![
                    TopKDelta { key: "b".into(), score: F64(10.0), row: "b".into(), weight: -1 },
                    TopKDelta { key: "ab".into(), score: F64(10.0), row: "ab".into(), weight: 1 },
                ],
                top: vec![item("a", 10.0, "a"), item("ab", 10.0, "ab")],
                truncated: true,
            }
        );
        assert!(!top2.is_complete());
        assert_eq!(top2.cutoff(), Some((&F64(10.0), &"c".to_owned())));
    }

    #[test]
    fn pre_insertion_memory_bound_refuses_wide_payloads_and_ignores_unretained_tail() {
        let single_overhead = entry_bytes(&flat_bytes, &"a".to_owned(), &F64(1.0), &"x".to_owned());
        let max_bytes = single_overhead * 3 + 32;

        // Seed admits two small rows plus one lookahead row within max_bytes,
        // and skips a huge unretained tail row past the window without failing MemoryBound.
        let huge = "H".repeat(4096);
        let seed = vec![
            item("a", 1.0, "x"),
            item("b", 2.0, "x"),
            item("c", 3.0, "x"),
            item("d", 4.0, &huge),
        ];
        let mut top = MaintainedTopK::seed(TopKOrder::Ascending, 2, 1, max_bytes, seed, true, None, flat_bytes).unwrap();
        assert_eq!(top.buffered_len(), 3);
        assert!(top.retained_bytes() <= max_bytes);
        assert!(top.snapshot_bytes(flat_bytes) > 0);
        assert!(top.snapshot_bytes(flat_bytes) <= top.retained_bytes());

        // Replacing a resident key with an oversized payload triggers MemoryBound and zeroes retained bytes.
        let step = top.apply_batch(
            [TopKChange::Upsert { key: "a".into(), score: F64(0.5), row: huge.clone() }],
            flat_bytes,
        );
        assert_eq!(step, TopKStep::NeedsRefill(RefillReason::MemoryBound));
        assert!(top.is_poisoned());
        assert_eq!(top.retained_bytes(), 0);
        assert_eq!(top.snapshot_bytes(flat_bytes), 0);

        // Seed refuses an oversized winning row up front before inserting it.
        let err = MaintainedTopK::seed(
            TopKOrder::Ascending,
            2,
            1,
            max_bytes,
            vec![item("a", 1.0, &huge)],
            true,
            None,
            flat_bytes,
        );
        assert!(matches!(err, Err(RefillReason::MemoryBound)));

        // Overflowing entry byte measurement refuses MemoryBound rather than saturating.
        let overflow_err = MaintainedTopK::seed(
            TopKOrder::Ascending,
            2,
            1,
            u64::MAX,
            vec![item("a", 1.0, "x")],
            true,
            None,
            |_: &String, _: &F64, _: &String| u64::MAX,
        );
        assert!(matches!(overflow_err, Err(RefillReason::MemoryBound)));
    }

    #[test]
    fn seed_rejects_zero_limit_and_snapshot_bytes_checked_detects_overflow() {
        assert!(matches!(
            MaintainedTopK::<F64, String, String>::seed(
                TopKOrder::Ascending,
                0,
                1,
                1 << 20,
                Vec::new(),
                true,
                None,
                flat_bytes,
            ),
            Err(RefillReason::InvalidSeed),
        ));

        let top = MaintainedTopK::seed(
            TopKOrder::Ascending,
            2,
            1,
            1 << 20,
            vec![item("a", 1.0, "x"), item("b", 2.0, "y")],
            true,
            None,
            flat_bytes,
        )
        .unwrap();
        assert_eq!(
            top.snapshot_bytes_checked(|_, _, _| u64::MAX),
            Err(RefillReason::MemoryBound),
        );
    }
}
