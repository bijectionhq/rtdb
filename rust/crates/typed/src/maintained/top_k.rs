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

use std::collections::BTreeMap;

use crate::model::F64;
use super::{ranked_key::Worst, ranked_plan::kept_window, window::Window, window_key::{Again, FloatWord, RankWord}};
pub use super::window_key::RankedRowKey;
pub use super::ranked_key::{RankedKey, TopKOrder};
pub use super::ranked_plan::{
    MAX_MAINTAINED_TOP_K, RankedMaintenance, RankedPlanEligibility, RankedPlanKind, RefillReason, classify_ranked_maintenance,
};
pub use crate::query::{Rank, SpatialRowScorer};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod top_k_step;
use top_k_step::{Rescoring, Seeding};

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
            Self::UndirectedVector => "undirected-vector",
            Self::InvalidSeed => "invalid-seed",
            Self::Poisoned => "poisoned",
        }
    }
}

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

/// One admitted row change of a ranked watch. `S` is what the watch judges a row version by, and `R` what it stores of the row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RankedRowChange<S, R> {
    Upsert {
        id: Vec<u8>,
        place: Vec<u8>,
        before: PriorRowState<S>,
        after: S,
        row: R,
    },
    Delete {
        id: Vec<u8>,
        place: Vec<u8>,
        before: PriorRowState<S>,
    },
}

impl std::fmt::Display for RefillReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Maintained top-k requires refill: {self:?}")
    }
}

impl std::error::Error for RefillReason {}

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
        self.examined = top_k_step::one_more(self.examined, true).ok_or(RefillReason::Poisoned)?;
        let beyond = crate::query::beyond_ceiling(distance, self.within);
        self.beyond = top_k_step::one_more(self.beyond, beyond).ok_or(RefillReason::Poisoned)?;
        Ok(())
    }

    pub fn record_delete(&mut self, distance: F64) -> Result<(), RefillReason> {
        self.examined = top_k_step::one_less(self.examined, true).ok_or(RefillReason::Poisoned)?;
        let beyond = crate::query::beyond_ceiling(distance, self.within);
        self.beyond = top_k_step::one_less(self.beyond, beyond).ok_or(RefillReason::Poisoned)?;
        Ok(())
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

/// A score that a window ranks by. The window keeps its word, which has the same order and gives the score back bit for bit.
pub trait Score: Copy + PartialEq {
    type Word: Again;

    fn word(self) -> Self::Word;
    fn of(word: &Self::Word) -> Self;
}

impl Score for F64 {
    type Word = FloatWord;

    fn word(self) -> FloatWord { FloatWord(self.0.to_bits()) }
    fn of(word: &FloatWord) -> Self { Self(f64::from_bits(word.0)) }
}

impl Score for Rank {
    type Word = RankWord;

    fn word(self) -> RankWord { RankWord { score: self.score.word(), cell: self.cell } }
    fn of(word: &RankWord) -> Self { Self { score: F64::of(&word.score), cell: word.cell } }
}

/// Passive bounded top-k operator with lookahead buffer and moving cutoff.
pub struct MaintainedTopK<S: Score, K, R> {
    order: TopKOrder,
    limit: usize,
    lookahead: usize,
    /// The best `limit + lookahead` entries, taken once by the verified `ranked_window`.
    window: Window<S::Word, K, R>,
}

impl<S: Score, K: Again + Clone, R: Clone + PartialEq> MaintainedTopK<S, K, R> {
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
        if !top_k_step::has_places(limit) {
            return Err(RefillReason::InvalidSeed);
        }
        let capacity = kept_window(limit, lookahead).ok_or(RefillReason::MemoryBound)?;
        let cutoff = seed_cutoff(order, exhausted, unseen_cutoff)?;
        let mut top = Self { order, limit, lookahead, window: Window::new(order, capacity, max_bytes, cutoff) };
        for (key, score, row) in items {
            if top.window.knows(&key) {
                return Err(RefillReason::InvalidSeed);
            }
            top.offer(RankedKey::new(order, score.word(), key), row, &measure_bytes)?;
        }
        if !top.window.is_certified(limit) {
            return Err(RefillReason::LookaheadExhausted);
        }
        Ok(top)
    }

    /// Gives the window an entry whose key it does not keep. The caller drops the window when memory refuses it.
    fn offer<F: Fn(&K, &S, &R) -> u64>(&mut self, rank: RankedKey<S::Word, K>, row: R, measure_bytes: &F) -> Result<(), RefillReason> {
        let bytes = checked_entry_bytes(measure_bytes, &rank.key, &S::of(&rank.score), &row).ok();
        if self.window.offer(rank, row, bytes) { Ok(()) } else { Err(RefillReason::MemoryBound) }
    }

    pub fn order(&self) -> TopKOrder { self.order }

    pub fn limit(&self) -> usize { self.limit }

    pub fn lookahead(&self) -> usize { self.lookahead }

    pub fn retained_bytes(&self) -> u64 { self.window.retained_bytes }

    pub fn buffered_len(&self) -> usize { self.window.len() }

    pub fn is_complete(&self) -> bool { self.window.is_whole() }

    pub fn is_poisoned(&self) -> bool { self.window.is_over() }

    pub fn contains_key(&self, key: &K) -> bool { self.window.knows(key) }

    pub fn score_of(&self, key: &K) -> Option<S> { self.window.score(key).map(S::of) }

    /// Iterate every resident entry in deterministic rank order (`entries[..]` including lookahead).
    pub fn resident_entries(&self) -> impl Iterator<Item = (&K, S, &R)> {
        self.window.entries.iter().rev().map(|(Worst(rk), (row, _))| (&rk.key, S::of(&rk.score), row))
    }

    /// Borrow the current certified top-`limit` entries in rank order without cloning. Empty if poisoned.
    pub fn top_entries(&self) -> impl Iterator<Item = (&K, S, &R)> {
        self.window.entries.iter().rev().take(self.limit).map(|(Worst(rk), (row, _))| (&rk.key, S::of(&rk.score), row))
    }

    pub fn cutoff(&self) -> Option<(S, &K)> {
        self.window.cutoff.as_ref().map(|bound| (S::of(&bound.score), &bound.key))
    }

    /// True iff the source holds at least one certified resident row beyond the top-`limit` page.
    /// When the window has a cutoff, maintaining `entries.len() > limit` guarantees `truncated()` cannot
    /// become false silently if unseen rows beyond `cutoff` are deleted.
    pub fn truncated(&self) -> bool { self.window.runs_past(self.limit) }

    /// Current certified top-`k` rows in deterministic rank order. Empty if poisoned.
    pub fn snapshot(&self) -> Vec<(K, S, R)> {
        self.window.entries
            .iter()
            .rev()
            .take(self.limit)
            .map(|(Worst(rk), (row, _))| (rk.key.clone(), S::of(&rk.score), row.clone()))
            .collect()
    }

    /// Checked byte estimate for the current top-`limit` snapshot without cloning any rows.
    /// Zero if poisoned; refuses [`RefillReason::MemoryBound`] on `u64` overflow.
    pub fn snapshot_bytes_checked<F>(&self, measure_bytes: F) -> Result<u64, RefillReason>
    where
        F: Fn(&K, &S, &R) -> u64,
    {
        let mut total = 0u64;
        for (Worst(rk), (row, _)) in self.window.entries.iter().rev().take(self.limit) {
            let one = checked_entry_bytes(&measure_bytes, &rk.key, &S::of(&rk.score), row)?;
            total = top_k_step::total_bytes(total, one).ok_or(RefillReason::MemoryBound)?;
        }
        Ok(total)
    }

    /// Exact byte estimate for the current top-`limit` snapshot. Zero if poisoned.
    pub fn snapshot_bytes<F>(&self, measure_bytes: F) -> u64
    where
        F: Fn(&K, &S, &R) -> u64,
    {
        top_k_step::told_bytes(self.snapshot_bytes_checked(measure_bytes).ok())
    }

    /// Immediately zero all retained entries and poison with a specific [`RefillReason`].
    pub fn invalidate_with(&mut self, reason: RefillReason) {
        self.window.end(reason);
    }

    /// Gives up every entry, and asks for a refill.
    fn give_up(&mut self, reason: RefillReason) -> TopKStep<S, K, R> {
        self.window.end(reason);
        TopKStep::NeedsRefill(reason)
    }

    /// Ranks every entry anew by its score under `rescore`. The caller drops the window when memory refuses one.
    fn rescore_all<Rescore, Measure>(&mut self, rescore: &Rescore, measure_bytes: &Measure) -> Result<(), RefillReason>
    where
        Rescore: Fn(&K, &R) -> S,
        Measure: Fn(&K, &S, &R) -> u64,
    {
        for (Worst(old_rk), (row, _)) in self.window.take_all().into_iter().rev() {
            let new_score = rescore(&old_rk.key, &row);
            self.offer(RankedKey::new(self.order, new_score.word(), old_rk.key), row, measure_bytes)?;
        }
        Ok(())
    }

    /// Atomically rescore every resident entry when the window is complete (zero unseen entries),
    /// then apply consolidated commit changes under the new scoring function so any eviction and
    /// cutoff tightening uses the exact new scores.
    ///
    /// If it is not, immediately poisons with [`RefillReason::CorpusStatsDrifted`] because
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
        match top_k_step::rescoring(self.is_poisoned(), self.is_complete()) {
            Rescoring::Over => return TopKStep::NeedsRefill(RefillReason::Poisoned),
            Rescoring::Drifted => return self.give_up(RefillReason::CorpusStatsDrifted),
            Rescoring::Rescore => {}
        }

        let prev_top = self.snapshot();
        let prev_truncated = self.truncated();
        if let Err(reason) = self.rescore_all(&rescore, &measure_bytes) {
            return self.give_up(reason);
        }
        let consolidated = consolidate(changes);
        self.apply_consolidated(prev_top, prev_truncated, consolidated, measure_bytes)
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
        if self.is_poisoned() {
            return TopKStep::NeedsRefill(RefillReason::Poisoned);
        }

        let consolidated = consolidate(changes);
        if consolidated.is_empty() || self.leaves_unseen(&consolidated) {
            return TopKStep::Quiet;
        }

        let prev_top = self.snapshot();
        let prev_truncated = self.truncated();
        self.apply_consolidated(prev_top, prev_truncated, consolidated, measure_bytes)
    }

    /// Whether every change stays behind the cutoff of a window that holds more than the list.
    ///
    /// A certified unseen suffix cannot displace a resident or change
    /// truncation while a strict lookahead survives. A resident moving
    /// into that suffix still needs its old posting removed.
    fn leaves_unseen(&self, consolidated: &BTreeMap<K, Option<(S, R)>>) -> bool {
        self.truncated()
            && self.window.cutoff.as_ref().is_some_and(|bound| consolidated.iter().all(|(key, next)| {
                let behind = next.as_ref().map(|(score, _)| {
                    RankedKey::new(self.order, &score.word(), key)
                        >= RankedKey::new(self.order, &bound.score, &bound.key)
                });
                top_k_step::stays_unseen(self.window.knows(key), behind)
            }))
    }

    /// Removes every retracted or replaced resident key, so freed bytes are visible to the memory admission of the entries
    /// that come after. Returns the upserts that stand before the cutoff, best rank first, so entries strictly worse than the
    /// surviving window tighten `cutoff` directly without allocating or triggering spurious `MemoryBound` refusals.
    /// Also returns whether a resident moved behind the cutoff.
    #[allow(clippy::type_complexity, reason = "The entries are those that the window takes.")]
    fn retract_changed(&mut self, consolidated: BTreeMap<K, Option<(S, R)>>) -> (Vec<(RankedKey<S::Word, K>, R)>, bool) {
        let mut dropped_below_cutoff = false;
        let mut upserts: Vec<(RankedKey<S::Word, K>, R)> = Vec::new();
        for (key, next) in consolidated {
            let was_resident = self.window.retract(&key);
            let Some((score, row)) = next else {
                continue;
            };
            let rk = RankedKey::new(self.order, score.word(), key);
            let before = self.window.is_before_cutoff(&rk);
            dropped_below_cutoff = top_k_step::dropped_behind(dropped_below_cutoff, was_resident, before);
            if before {
                upserts.push((rk, row));
            }
        }
        upserts.sort_by(|a, b| a.0.cmp(&b.0));
        (upserts, dropped_below_cutoff)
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
        let (upserts, dropped_below_cutoff) = self.retract_changed(consolidated);
        for (rk, row) in upserts {
            if let Err(reason) = self.offer(rk, row, &measure_bytes) {
                self.window.end(reason);
                return TopKStep::NeedsRefill(reason);
            }
        }

        if !self.window.is_certified(self.limit) {
            let reason = if dropped_below_cutoff {
                RefillReason::ScoreDropBelowCutoff
            } else {
                RefillReason::LookaheadExhausted
            };
            self.window.end(reason);
            return TopKStep::NeedsRefill(reason);
        }

        self.tell_change(&prev_top, prev_truncated)
    }

    /// What a reader of the list `prev_top` is told of the one that stands now.
    fn tell_change(&self, prev_top: &[(K, S, R)], prev_truncated: bool) -> TopKStep<S, K, R> {
        let next_top = self.snapshot();
        let next_truncated = self.truncated();
        if top_k_step::same_answer(prev_top == next_top.as_slice(), prev_truncated, next_truncated) {
            return TopKStep::Quiet;
        }

        let mut deltas = Vec::new();
        // Both snapshots have unique ranks. Merge twice to keep all
        // retractions before additions without allocating a second index.
        self.tell_missing(prev_top, &next_top, -1, &mut deltas);
        self.tell_missing(&next_top, prev_top, 1, &mut deltas);
        TopKStep::Changed { deltas, top: next_top, truncated: next_truncated }
    }

    /// Adds a delta of `weight` for each entry of `source` that `other` does not hold as it is. Both are in rank order.
    fn tell_missing(&self, source: &[(K, S, R)], other: &[(K, S, R)], weight: i64, deltas: &mut Vec<TopKDelta<S, K, R>>) {
        let mut cursor = 0;
        for (key, score, row) in source {
            let word = score.word();
            let rank = RankedKey::new(self.order, &word, key);
            let ahead = |(key, score, _): &(K, S, R)| RankedKey::new(self.order, &score.word(), key) < rank;
            while top_k_step::goes_on(other.get(cursor).map(ahead)) {
                cursor += 1;
            }
            if other.get(cursor).is_some_and(|(k, s, r)| k == key && s == score && r == row) {
                continue;
            }
            deltas.push(TopKDelta { key: key.clone(), score: *score, row: row.clone(), weight });
        }
    }
}

/// The cutoff of a seed. One that leaves rows out without a bound certifies no list.
fn seed_cutoff<S: Score, K>(
    order: TopKOrder, exhausted: bool, unseen_cutoff: Option<(S, K)>,
) -> Result<Option<RankedKey<S::Word, K>>, RefillReason> {
    match (top_k_step::seeding(exhausted, unseen_cutoff.is_some()), unseen_cutoff) {
        (Seeding::Whole, _) => Ok(None),
        (Seeding::Bounded, Some((score, key))) => Ok(Some(RankedKey::new(order, score.word(), key))),
        (Seeding::Bounded | Seeding::Unbounded, _) => Err(RefillReason::InvalidSeed),
    }
}

/// The last change of each key, so that an insert and a delete or several
/// updates of one key in a single commit are applied once.
fn consolidate<S, K: Ord, R>(changes: impl IntoIterator<Item = TopKChange<S, K, R>>) -> BTreeMap<K, Option<(S, R)>> {
    let mut consolidated = BTreeMap::new();
    for change in changes {
        match change {
            TopKChange::Upsert { key, score, row } => consolidated.insert(key, Some((score, row))),
            TopKChange::Delete { key } => consolidated.insert(key, None),
        };
    }
    consolidated
}

/// The ordered entry charge covers one identity. The reverse index owns
/// another copy, and a moving cutoff can outlive its evicted entry.
pub(crate) fn ranked_index_bytes<'a, S, R: 'a>(
    entries: impl Iterator<Item = (&'a RankedRowKey, S, &'a R)>,
    cutoff: Option<(S, &'a RankedRowKey)>,
) -> Result<u64, RefillReason> {
    let keys = entries.map(|(key, _, _)| key);
    let mut total = 0u64;
    for (id, place) in keys.chain(cutoff.map(|(_, key)| key)) {
        let entry = std::mem::size_of::<(RankedRowKey, S)>() as u64;
        total = top_k_step::index_bytes(total, entry, id.len() as u64, place.len() as u64).ok_or(RefillReason::MemoryBound)?;
    }
    Ok(total)
}

pub(crate) fn checked_entry_bytes<S, K, R>(
    measure: &impl Fn(&K, &S, &R) -> u64,
    key: &K,
    score: &S,
    row: &R,
) -> Result<u64, RefillReason> {
    let (key_bytes, score_bytes, row_bytes) =
        (std::mem::size_of::<K>() as u64, std::mem::size_of::<S>() as u64, std::mem::size_of::<R>() as u64);
    top_k_step::entry_bytes(key_bytes, score_bytes, row_bytes, measure(key, score, row)).ok_or(RefillReason::MemoryBound)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::read::ExactFallback;

    impl Again for String {
        fn again(&self) -> Self { self.clone() }
    }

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
        assert_eq!(top.cutoff(), Some((F64(10.0), &"e".to_owned())));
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
        assert_eq!(top.cutoff(), Some((F64(40.0), &"d".to_owned())));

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
        top.invalidate_with(RefillReason::ErasureInvalidated);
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
        assert_eq!(top.cutoff(), Some((F64(10.0), &"d".to_owned())));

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
        assert_eq!(top2.cutoff(), Some((F64(10.0), &"c".to_owned())));
    }

    #[test]
    fn pre_insertion_memory_bound_refuses_wide_payloads_and_ignores_unretained_tail() {
        let single_overhead = checked_entry_bytes(&flat_bytes, &"a".to_owned(), &F64(1.0), &"x".to_owned()).unwrap();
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
