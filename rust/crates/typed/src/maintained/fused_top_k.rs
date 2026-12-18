//! Exact multi-component fused (RRF) incremental maintenance and partner-aware
//! ranked-join guard.
//!
//! * [`MaintainedExactFusedTopK`] composes `2..=MAX_FUSE_COMPONENTS` exact vector/text
//!   leg maintainers, each tracking its certified top-`MAX_FUSE_WINDOW` (`128`) window
//!   with lookahead. Approximate or router-dependent legs are excluded by
//!   [`super::top_k::classify_ranked_maintenance`] (`RecomputeOnly` / `WakeOnlyWitness`).
//! * Whenever any leg changes its top-128 window, exact weighted reciprocal-rank scores
//!   ([`crate::query::fusion_score`]), `require_all`, cross-component vector
//!   `within` ceilings, and `RankOrder::Fused` tie-breaking (`score desc, table asc,
//!   place asc, id asc`) are recomputed over the certified legs — never applying stale
//!   per-row RRF deltas when a rank shift moves lower-ranked rows (`C06-2`).
//! * If ANY leg requires refill (`LookaheadExhausted`, `CorpusStatsDrifted`,
//!   `IndexVersionChanged`, `ErasureInvalidated`, `MissingPriorImage`, `MemoryBound`,
//!   etc.) or components disagree on a row image, the entire fused operator zeroes all
//!   retained state, poisons, and returns [`FusedTopKStep::NeedsRefill`].
//! * [`MaintainedRankedJoinGuard`] guards `Ranked::Joined` watches against partner-table
//!   mutations (`C06-2`), ensuring partner-only `ChangePage`s trigger
//!   [`RefillReason::PartnerMutation`] whenever `!left_complete` or any mutated partner
//!   join key intersects resident left candidates.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use crate::{
    filter::Keyset,
    model::{F64, TableName, Value},
    query::{ComponentRanks, MAX_FUSE_COMPONENTS, MAX_FUSE_WINDOW, fusion_score},
};

use super::{
    text_top_k::{ExactTextChange, ExactTextStep, MaintainedExactTextTopK},
    top_k::{
        ExactVectorCounter, PriorRowState, RankedIndexVersion, RankedRowKey, RefillReason, ranked_index_bytes,
    },
    vector_top_k::{ExactVectorChange, ExactVectorStep, MaintainedExactVectorTopK},
};

/// One leg inside [`MaintainedExactFusedTopK`]: either an exact vector or exact text operator.
pub enum FusedLegKind<R> {
    Vector(MaintainedExactVectorTopK<R>),
    Text(MaintainedExactTextTopK<R>),
}

impl<R: Clone + PartialEq> FusedLegKind<R> {
    pub fn limit(&self) -> usize {
        match self {
            Self::Vector(v) => v.limit(),
            Self::Text(t) => t.limit(),
        }
    }

    pub fn retained_bytes(&self) -> u64 {
        match self {
            Self::Vector(v) => v.retained_bytes(),
            Self::Text(t) => t.retained_bytes(),
        }
    }

    pub fn is_complete(&self) -> bool {
        match self {
            Self::Vector(v) => v.is_complete(),
            Self::Text(t) => t.is_complete(),
        }
    }

    pub fn is_poisoned(&self) -> bool {
        match self {
            Self::Vector(v) => v.is_poisoned(),
            Self::Text(t) => t.is_poisoned(),
        }
    }

    pub fn truncated(&self) -> bool {
        match self {
            Self::Vector(v) => v.truncated(),
            Self::Text(t) => t.truncated(),
        }
    }

    pub fn served(&self) -> Option<ExactVectorCounter> {
        match self {
            Self::Vector(v) => Some(v.counter()),
            Self::Text(_) => None,
        }
    }

    pub fn snapshot(&self) -> Vec<(RankedRowKey, F64, R)> {
        match self {
            Self::Vector(v) => v.snapshot(),
            Self::Text(t) => t.snapshot(),
        }
    }

    pub fn check_index_version(&mut self, current: &RankedIndexVersion) -> Result<(), RefillReason> {
        match self {
            Self::Vector(v) => v.check_index_version(current),
            Self::Text(t) => t.check_index_version(current),
        }
    }

    pub fn invalidate_with(&mut self, reason: RefillReason) {
        match self {
            Self::Vector(v) => v.invalidate_with(reason),
            Self::Text(t) => t.invalidate_with(reason),
        }
    }
}

/// One component leg of [`MaintainedExactFusedTopK`].
pub struct FusedLeg<R> {
    pub table: TableName,
    pub weight: F64,
    pub has_vector_ceiling: bool,
    pub kind: FusedLegKind<R>,
}

/// Per-leg changes supplied to [`MaintainedExactFusedTopK::apply_batch`].
pub enum FusedLegChange<R> {
    Vector(Vec<ExactVectorChange<R>>),
    Text(Vec<ExactTextChange<R>>),
}

/// One ranked entry in a fused top-`limit` snapshot, ordered by `RankOrder::Fused`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FusedTopEntry<R> {
    pub table: TableName,
    pub place: Vec<u8>,
    pub id: Vec<u8>,
    pub score: F64,
    pub ranks: ComponentRanks,
    pub row: R,
}

/// Result of stepping [`MaintainedExactFusedTopK`] over one commit batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FusedTopKStep<R> {
    /// Fused top-`limit`, overall `truncated`, and all per-leg `truncated`/`served` are unchanged.
    Quiet,
    /// Fused top-`limit`, `truncated`, or any component's `truncated`/`served` changed.
    Changed {
        top: Vec<FusedTopEntry<R>>,
        truncated: bool,
        leg_truncated: Vec<bool>,
        leg_served: Vec<Option<ExactVectorCounter>>,
    },
    /// Maintenance ended; all leg state has been zeroed and caller must recompute natively.
    NeedsRefill(RefillReason),
}

/// Passive exact multi-component RRF maintainer over `2..=32` exact legs.
pub struct MaintainedExactFusedTopK<R> {
    limit: usize,
    require_all: bool,
    legs: Vec<FusedLeg<R>>,
    /// Pre-`require_all` top-`limit` fused window (matches RTDB `fuse_rank` before `require_all`).
    current_window: Vec<FusedTopEntry<R>>,
    /// Post-`require_all` visible fused hits (used for quietness / wake comparison).
    current_top: Vec<FusedTopEntry<R>>,
    current_truncated: bool,
    current_leg_truncated: Vec<bool>,
    current_leg_served: Vec<Option<ExactVectorCounter>>,
    poisoned: Option<RefillReason>,
}

impl<R: Clone + PartialEq> MaintainedExactFusedTopK<R> {
    /// Construct from already-seeded exact component legs.
    ///
    /// Every leg MUST have `limit == MAX_FUSE_WINDOW as usize` (`128`), finite non-negative weight
    /// with at least one positive weight, and `2..=MAX_FUSE_COMPONENTS` legs.
    /// `within_ceilings(table, row)` enforces every vector component's `within` ceiling on `table`
    /// (returning `Ok(true)` if admitted, `Ok(false)` if excluded, or `Err(RefillReason::FusedRankShift)`
    /// if the ceiling cannot be verified from `row`).
    pub fn new<C>(
        limit: usize,
        require_all: bool,
        legs: Vec<FusedLeg<R>>,
        within_ceilings: C,
    ) -> Result<Self, RefillReason>
    where
        C: Fn(&TableName, &R) -> Result<bool, RefillReason>,
    {
        if !(2..=MAX_FUSE_COMPONENTS).contains(&legs.len())
            || limit == 0
            || limit > MAX_FUSE_WINDOW as usize
        {
            return Err(RefillReason::InvalidSeed);
        }
        if legs.iter().any(|leg| {
            !leg.weight.0.is_finite()
                || leg.weight.0 < 0.0
                || leg.kind.limit() != MAX_FUSE_WINDOW as usize
                || leg.kind.is_poisoned()
        }) || legs.iter().all(|leg| leg.weight.0 == 0.0)
        {
            return Err(RefillReason::InvalidSeed);
        }

        let (current_window, current_top, current_truncated, current_leg_truncated, current_leg_served) =
            recompute_fused(limit, require_all, &legs, &within_ceilings)?;

        Ok(Self {
            limit,
            require_all,
            legs,
            current_window,
            current_top,
            current_truncated,
            current_leg_truncated,
            current_leg_served,
            poisoned: None,
        })
    }

    pub fn limit(&self) -> usize { self.limit }

    pub fn leg_count(&self) -> usize { self.legs.len() }

    pub fn all_legs_complete(&self) -> bool {
        self.poisoned.is_none() && self.legs.iter().all(|leg| leg.kind.is_complete())
    }

    pub fn is_poisoned(&self) -> bool { self.poisoned.is_some() }

    pub fn retained_bytes(&self) -> u64 {
        self.legs.iter().fold(0u64, |acc, leg| acc.saturating_add(leg.kind.retained_bytes()))
    }

    /// Checked total retained bytes across all component legs plus both materialized fused
    /// snapshots (`current_window` and `current_top`) without cloning rows (`F10-03`).
    pub fn retained_bytes_checked<F>(&self, measure_bytes: F) -> Result<u64, RefillReason>
    where
        F: Fn(&RankedRowKey, &F64, &R) -> u64,
    {
        if self.poisoned.is_some() {
            return Ok(0);
        }
        let mut total = 0u64;
        for leg in &self.legs {
            total = total
                .checked_add(leg.kind.retained_bytes())
                .ok_or(RefillReason::MemoryBound)?;
        }
        let window_bytes = entries_bytes_checked(&self.current_window, &measure_bytes)?;
        let top_bytes = entries_bytes_checked(&self.current_top, &measure_bytes)?;
        total
            .checked_add(window_bytes)
            .and_then(|n| n.checked_add(top_bytes))
            .ok_or(RefillReason::MemoryBound)
    }

    /// Post-`require_all` visible fused hits.
    pub fn snapshot(&self) -> &[FusedTopEntry<R>] {
        if self.poisoned.is_some() {
            &[]
        } else {
            &self.current_top
        }
    }

    /// Pre-`require_all` top-`limit` fused window (matching RTDB `fuse_rank` before host
    /// `require_all` filtering, enabling exact `observe_fact_content` parity on direct hits).
    pub fn pre_require_all_window(&self) -> &[FusedTopEntry<R>] {
        if self.poisoned.is_some() {
            &[]
        } else {
            &self.current_window
        }
    }

    /// Checked byte estimate for the current fused pre-`require_all` top-`limit` window without cloning rows.
    pub fn snapshot_bytes_checked<F>(&self, measure_bytes: F) -> Result<u64, RefillReason>
    where
        F: Fn(&RankedRowKey, &F64, &R) -> u64,
    {
        if self.poisoned.is_some() {
            return Ok(0);
        }
        entries_bytes_checked(&self.current_window, &measure_bytes)
    }

    /// True iff pre-`require_all` fused candidates exceeded `limit` (matching RTDB `fuse_rank`
    /// `resume.is_some()` and Bijection `engine.rs` `!done`).
    pub fn pre_require_all_truncated(&self) -> bool {
        self.poisoned.is_none() && self.current_truncated
    }

    pub fn truncated(&self) -> bool {
        self.pre_require_all_truncated()
    }

    pub fn leg_truncated(&self) -> &[bool] { &self.current_leg_truncated }

    pub fn leg_served(&self) -> &[Option<ExactVectorCounter>] { &self.current_leg_served }

    /// Visit every resident row across all legs without cloning.
    pub fn visit_resident_rows(&self, mut visit: impl FnMut(&TableName, &R)) {
        if self.poisoned.is_some() {
            return;
        }
        for leg in &self.legs {
            match &leg.kind {
                FusedLegKind::Vector(v) => {
                    for (_, _, row) in v.resident_entries() {
                        visit(&leg.table, row);
                    }
                }
                FusedLegKind::Text(t) => {
                    for (_, _, row) in t.resident_entries() {
                        visit(&leg.table, row);
                    }
                }
            }
        }
    }

    pub fn check_leg_versions(&mut self, versions: &[RankedIndexVersion]) -> Result<(), RefillReason> {
        if self.poisoned.is_some() {
            return Err(RefillReason::Poisoned);
        }
        if versions.len() != self.legs.len() {
            self.invalidate_with(RefillReason::IndexVersionChanged);
            return Err(RefillReason::IndexVersionChanged);
        }
        for (leg, version) in self.legs.iter_mut().zip(versions) {
            if let Err(reason) = leg.kind.check_index_version(version) {
                self.invalidate_with(reason);
                return Err(reason);
            }
        }
        Ok(())
    }

    pub fn invalidate_erasure(&mut self) {
        self.invalidate_with(RefillReason::ErasureInvalidated);
    }

    pub fn invalidate_restore(&mut self) {
        self.invalidate_with(RefillReason::RestoreInvalidated);
    }

    pub fn invalidate_with(&mut self, reason: RefillReason) {
        for leg in &mut self.legs {
            leg.kind.invalidate_with(reason);
        }
        self.current_window.clear();
        self.current_top.clear();
        self.current_truncated = false;
        self.current_leg_truncated.clear();
        self.current_leg_served.clear();
        self.poisoned = Some(reason);
    }

    /// Step all legs with their per-leg batch changes and recompute exact weighted RRF
    /// whenever any leg changes. Any leg refill poisons the entire fused operator.
    pub fn apply_batch<M, C>(
        &mut self,
        leg_changes: Vec<FusedLegChange<R>>,
        measure_bytes: M,
        within_ceilings: C,
    ) -> FusedTopKStep<R>
    where
        M: Fn(&RankedRowKey, &F64, &R) -> u64,
        C: Fn(&TableName, &R) -> Result<bool, RefillReason>,
    {
        if self.poisoned.is_some() {
            return FusedTopKStep::NeedsRefill(RefillReason::Poisoned);
        }
        if leg_changes.len() != self.legs.len() {
            self.invalidate_with(RefillReason::InvalidSeed);
            return FusedTopKStep::NeedsRefill(RefillReason::InvalidSeed);
        }

        let mut any_leg_changed = false;
        let mut any_ceiling_batch = false;
        for (leg, changes) in self.legs.iter_mut().zip(leg_changes) {
            match (&mut leg.kind, changes) {
                (FusedLegKind::Vector(vec_op), FusedLegChange::Vector(batch)) => {
                    if leg.has_vector_ceiling && !batch.is_empty() {
                        any_ceiling_batch = true;
                    }
                    match vec_op.apply_batch(batch, &measure_bytes) {
                        ExactVectorStep::Quiet => {}
                        ExactVectorStep::Changed { .. } => any_leg_changed = true,
                        ExactVectorStep::NeedsRefill(reason) => {
                            self.invalidate_with(reason);
                            return FusedTopKStep::NeedsRefill(reason);
                        }
                    }
                }
                (FusedLegKind::Text(text_op), FusedLegChange::Text(batch)) => {
                    match text_op.apply_batch(batch, &measure_bytes) {
                        ExactTextStep::Quiet => {}
                        ExactTextStep::Changed { .. } => any_leg_changed = true,
                        ExactTextStep::NeedsRefill(reason) => {
                            self.invalidate_with(reason);
                            return FusedTopKStep::NeedsRefill(reason);
                        }
                    }
                }
                _ => {
                    self.invalidate_with(RefillReason::InvalidSeed);
                    return FusedTopKStep::NeedsRefill(RefillReason::InvalidSeed);
                }
            }
        }

        if !any_leg_changed && !any_ceiling_batch {
            return FusedTopKStep::Quiet;
        }

        let (next_window, next_top, next_truncated, next_leg_truncated, next_leg_served) =
            match recompute_fused(self.limit, self.require_all, &self.legs, &within_ceilings) {
                Ok(result) => result,
                Err(reason) => {
                    self.invalidate_with(reason);
                    return FusedTopKStep::NeedsRefill(reason);
                }
            };

        self.current_window = next_window;
        if next_top == self.current_top
            && next_truncated == self.current_truncated
            && next_leg_truncated == self.current_leg_truncated
            && next_leg_served == self.current_leg_served
        {
            return FusedTopKStep::Quiet;
        }

        self.current_top = next_top.clone();
        self.current_truncated = next_truncated;
        self.current_leg_truncated = next_leg_truncated.clone();
        self.current_leg_served = next_leg_served.clone();
        FusedTopKStep::Changed {
            top: next_top,
            truncated: next_truncated,
            leg_truncated: next_leg_truncated,
            leg_served: next_leg_served,
        }
    }
}

impl<T: Clone + PartialEq> MaintainedExactFusedTopK<Arc<T>> {
    /// Checked total retained bytes across all component legs plus `current_window` and
    /// `current_top`, charging each shared `Arc<T>` payload at most once by pointer identity
    /// while still accounting for every leg's index/rank overhead and window metadata.
    pub fn retained_bytes_dedup_checked<F>(&self, payload_bytes: F) -> Result<u64, RefillReason>
    where
        F: Fn(&T) -> u64,
    {
        if self.poisoned.is_some() {
            return Ok(0);
        }
        let mut seen_ptrs: BTreeSet<usize> = BTreeSet::new();
        let mut total = 0u64;
        for leg in &self.legs {
            let index = match &leg.kind {
                FusedLegKind::Vector(v) => ranked_index_bytes(v.resident_entries(), v.cutoff())?,
                FusedLegKind::Text(t) => ranked_index_bytes(t.resident_entries(), t.cutoff())?
                    .checked_add(std::mem::size_of_val(t.statistics().frequencies.as_slice()) as u64)
                    .ok_or(RefillReason::MemoryBound)?,
            };
            total = total.checked_add(index).ok_or(RefillReason::MemoryBound)?;
            let mut leg_dup_payload = 0u64;
            let mut leg_arc_blocks = 0u64;
            match &leg.kind {
                FusedLegKind::Vector(v) => {
                    for (_, _, arc) in v.resident_entries() {
                        let ptr = Arc::as_ptr(arc) as usize;
                        if seen_ptrs.insert(ptr) {
                            leg_arc_blocks = leg_arc_blocks
                                .checked_add(16)
                                .ok_or(RefillReason::MemoryBound)?;
                        } else {
                            leg_dup_payload = leg_dup_payload
                                .checked_add(payload_bytes(arc.as_ref()))
                                .ok_or(RefillReason::MemoryBound)?;
                        }
                    }
                }
                FusedLegKind::Text(t) => {
                    for (_, _, arc) in t.resident_entries() {
                        let ptr = Arc::as_ptr(arc) as usize;
                        if seen_ptrs.insert(ptr) {
                            leg_arc_blocks = leg_arc_blocks
                                .checked_add(16)
                                .ok_or(RefillReason::MemoryBound)?;
                        } else {
                            leg_dup_payload = leg_dup_payload
                                .checked_add(payload_bytes(arc.as_ref()))
                                .ok_or(RefillReason::MemoryBound)?;
                        }
                    }
                }
            }
            let leg_net = leg.kind.retained_bytes().saturating_sub(leg_dup_payload);
            total = total
                .checked_add(leg_net)
                .and_then(|n| n.checked_add(leg_arc_blocks))
                .ok_or(RefillReason::MemoryBound)?;
        }
        for entries in [&self.current_window, &self.current_top] {
            for entry in entries {
                let meta_bytes = u64::try_from(
                    std::mem::size_of::<FusedTopEntry<Arc<T>>>()
                        .checked_add(entry.table.schema.len())
                        .and_then(|n| n.checked_add(entry.table.name.len()))
                        .and_then(|n| n.checked_add(entry.id.len()))
                        .and_then(|n| n.checked_add(entry.place.len()))
                        .and_then(|n| {
                            n.checked_add(
                                entry
                                    .ranks
                                    .len()
                                    .checked_mul(std::mem::size_of::<Option<u32>>())?,
                            )
                        })
                        .ok_or(RefillReason::MemoryBound)?,
                )
                .map_err(|_| RefillReason::MemoryBound)?;
                total = total.checked_add(meta_bytes).ok_or(RefillReason::MemoryBound)?;
                let ptr = Arc::as_ptr(&entry.row) as usize;
                if seen_ptrs.insert(ptr) {
                    let p = payload_bytes(entry.row.as_ref());
                    total = total
                        .checked_add(16)
                        .and_then(|n| n.checked_add(p))
                        .ok_or(RefillReason::MemoryBound)?;
                }
            }
        }
        Ok(total)
    }
}

fn entries_bytes_checked<R, F>(
    entries: &[FusedTopEntry<R>],
    measure_bytes: &F,
) -> Result<u64, RefillReason>
where
    F: Fn(&RankedRowKey, &F64, &R) -> u64,
{
    let mut total = 0u64;
    for entry in entries {
        let key = (entry.id.clone(), entry.place.clone());
        let row_bytes = measure_bytes(&key, &entry.score, &entry.row);
        let meta_bytes = u64::try_from(
            std::mem::size_of::<FusedTopEntry<R>>()
                .checked_add(entry.table.schema.len())
                .and_then(|n| n.checked_add(entry.table.name.len()))
                .and_then(|n| n.checked_add(entry.ranks.len().checked_mul(std::mem::size_of::<Option<u32>>())?))
                .ok_or(RefillReason::MemoryBound)?,
        )
        .map_err(|_| RefillReason::MemoryBound)?;
        total = total
            .checked_add(meta_bytes)
            .and_then(|n| n.checked_add(row_bytes))
            .ok_or(RefillReason::MemoryBound)?;
    }
    Ok(total)
}

type FusedSnapshot<R> = (
    Vec<FusedTopEntry<R>>,
    Vec<FusedTopEntry<R>>,
    bool,
    Vec<bool>,
    Vec<Option<ExactVectorCounter>>,
);

fn recompute_fused<R: Clone + PartialEq>(
    limit: usize,
    require_all: bool,
    legs: &[FusedLeg<R>],
    within_ceilings: &impl Fn(&TableName, &R) -> Result<bool, RefillReason>,
) -> Result<FusedSnapshot<R>, RefillReason> {
    let mut leg_truncated = Vec::with_capacity(legs.len());
    let mut leg_served = Vec::with_capacity(legs.len());
    let mut candidates: BTreeMap<(TableName, Vec<u8>, Vec<u8>), (R, ComponentRanks)> = BTreeMap::new();

    for (leg_index, leg) in legs.iter().enumerate() {
        leg_truncated.push(leg.kind.truncated());
        leg_served.push(leg.kind.served());
        for (position, ((id, place), _, row)) in leg.kind.snapshot().into_iter().enumerate() {
            let key = (leg.table.clone(), place, id);
            let (_, ranks) = match candidates.entry(key) {
                std::collections::btree_map::Entry::Vacant(slot) => {
                    slot.insert((row, vec![None; legs.len()]))
                }
                std::collections::btree_map::Entry::Occupied(slot) => {
                    if slot.get().0 != row {
                        return Err(RefillReason::FusedRankShift);
                    }
                    slot.into_mut()
                }
            };
            if leg.weight.0 > 0.0 {
                let rank = u32::try_from(position + 1).map_err(|_| RefillReason::FusedRankShift)?;
                ranks[leg_index] = Some(rank);
            }
        }
    }

    let mut ranked = Vec::with_capacity(candidates.len());
    for ((table, place, id), (row, ranks)) in candidates {
        if !within_ceilings(&table, &row)? {
            continue;
        }
        let Some(score) = fusion_score(
            legs.iter()
                .zip(&ranks)
                .map(|(leg, rank)| (leg.weight, *rank)),
        ) else {
            continue;
        };
        ranked.push(FusedTopEntry { table, place, id, score, ranks, row });
    }

    // Match RTDB RankOrder::Fused: score descending, then (table, place, id) ascending.
    ranked.sort_by(|left, right| {
        right
            .score
            .cmp(&left.score)
            .then_with(|| (&left.table, &left.place, &left.id).cmp(&(&right.table, &right.place, &right.id)))
    });
    // Truncate to `limit` BEFORE applying `require_all`, matching RTDB `fuse_rank` +
    // Bijection `engine.rs` (`if require_all && ranks.iter().any(Option::is_none)`).
    let pre_require_all_truncated = ranked.len() > limit;
    ranked.truncate(limit);
    let visible = if require_all {
        ranked
            .iter()
            .filter(|entry| !entry.ranks.iter().any(Option::is_none))
            .cloned()
            .collect()
    } else {
        ranked.clone()
    };
    Ok((ranked, visible, pre_require_all_truncated, leg_truncated, leg_served))
}

/// One partner-table row change delivered to [`MaintainedRankedJoinGuard`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JoinedPartnerChange {
    /// Partner row inserted or updated with its pre- and post-commit right-filter-admitted join key.
    /// `None` inside `PriorRowState::Known(None)` or `after: None` means the partner row did NOT
    /// pass the right filter (or had a null join key) in that state.
    Upsert {
        before: PriorRowState<Option<Value>>,
        after: Option<Value>,
    },
    /// Partner row deleted with its pre-commit right-filter-admitted join key.
    Delete {
        before: PriorRowState<Option<Value>>,
    },
}

/// Outcome of stepping [`MaintainedRankedJoinGuard`] on partner-table mutations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartnerGuardStep {
    /// Partner mutations touched no key reachable by any left candidate (`left_complete == true`).
    Quiet,
    /// A partner mutation may admit an unseen left hit or disqualify/alter a resident hit;
    /// caller MUST rebaseline natively.
    Rebaseline(RefillReason),
}

/// Soundness guard for `Ranked::Joined` watches (`C06-2`).
///
/// Tracks the right partner table's index version and the set of join keys held by left ranked
/// candidates. Any partner mutation when `!left_complete`, with missing prior image, or touching
/// any resident left key immediately poisons and returns [`PartnerGuardStep::Rebaseline`].
pub struct MaintainedRankedJoinGuard {
    right_table: TableName,
    right_version: RankedIndexVersion,
    left_complete: bool,
    left_keys: BTreeSet<Value>,
    poisoned: Option<RefillReason>,
}

impl MaintainedRankedJoinGuard {
    pub fn new(
        right_table: TableName,
        right_version: RankedIndexVersion,
        left_complete: bool,
        left_keys: BTreeSet<Value>,
    ) -> Self {
        Self {
            right_table,
            right_version,
            left_complete,
            left_keys,
            poisoned: None,
        }
    }

    pub fn right_table(&self) -> &TableName { &self.right_table }

    pub fn right_version(&self) -> &RankedIndexVersion { &self.right_version }

    pub fn is_left_complete(&self) -> bool { self.left_complete }

    pub fn is_poisoned(&self) -> bool { self.poisoned.is_some() }

    /// Checked retained bytes for the guard's resident join-key set (0 when poisoned).
    pub fn retained_bytes_checked(&self) -> Result<u64, RefillReason> {
        if self.poisoned.is_some() {
            return Ok(0);
        }
        let mut total = 0u64;
        for value in &self.left_keys {
            let entry = u64::try_from(value.held_bytes()).map_err(|_| RefillReason::MemoryBound)?;
            total = total.checked_add(entry).ok_or(RefillReason::MemoryBound)?;
        }
        Ok(total)
    }

    pub fn update_left_keys(&mut self, left_complete: bool, left_keys: BTreeSet<Value>) {
        if self.poisoned.is_none() {
            self.left_complete = left_complete;
            self.left_keys = left_keys;
        }
    }

    pub fn check_right_version(&mut self, current: &RankedIndexVersion) -> Result<(), RefillReason> {
        if self.poisoned.is_some() {
            return Err(RefillReason::Poisoned);
        }
        if *current != self.right_version {
            self.invalidate_with(RefillReason::IndexVersionChanged);
            return Err(RefillReason::IndexVersionChanged);
        }
        Ok(())
    }

    pub fn invalidate_with(&mut self, reason: RefillReason) {
        self.left_keys.clear();
        self.left_complete = false;
        self.poisoned = Some(reason);
    }

    /// Evaluate partner-table changes from a `ChangePage` (including partner-only pages where
    /// the left ranked table had zero writes).
    pub fn step_partner_changes(
        &mut self,
        changes: impl IntoIterator<Item = JoinedPartnerChange>,
    ) -> PartnerGuardStep {
        if self.poisoned.is_some() {
            return PartnerGuardStep::Rebaseline(RefillReason::Poisoned);
        }

        for change in changes {
            if !self.left_complete {
                self.invalidate_with(RefillReason::PartnerMutation);
                return PartnerGuardStep::Rebaseline(RefillReason::PartnerMutation);
            }
            match change {
                JoinedPartnerChange::Upsert { before, after } => {
                    match before {
                        PriorRowState::Unknown => {
                            self.invalidate_with(RefillReason::MissingPriorImage);
                            return PartnerGuardStep::Rebaseline(RefillReason::MissingPriorImage);
                        }
                        PriorRowState::Known(Some(old_key)) if self.left_keys.contains(&old_key) => {
                            self.invalidate_with(RefillReason::PartnerMutation);
                            return PartnerGuardStep::Rebaseline(RefillReason::PartnerMutation);
                        }
                        PriorRowState::Absent | PriorRowState::Known(_) => {}
                    }
                    if let Some(new_key) = after
                        && self.left_keys.contains(&new_key)
                    {
                        self.invalidate_with(RefillReason::PartnerMutation);
                        return PartnerGuardStep::Rebaseline(RefillReason::PartnerMutation);
                    }
                }
                JoinedPartnerChange::Delete { before } => match before {
                    PriorRowState::Unknown => {
                        self.invalidate_with(RefillReason::MissingPriorImage);
                        return PartnerGuardStep::Rebaseline(RefillReason::MissingPriorImage);
                    }
                    PriorRowState::Known(Some(old_key)) if self.left_keys.contains(&old_key) => {
                        self.invalidate_with(RefillReason::PartnerMutation);
                        return PartnerGuardStep::Rebaseline(RefillReason::PartnerMutation);
                    }
                    PriorRowState::Absent | PriorRowState::Known(_) => {}
                },
            }
        }

        PartnerGuardStep::Quiet
    }
}

/// Default upper bound on cached partner rows per resident left join key.
pub const DEFAULT_MAX_PARTNER_FANOUT_PER_KEY: usize = 64;
/// Default upper bound on total cached partner rows across all resident left join keys.
pub const DEFAULT_MAX_TOTAL_PARTNER_ROWS: usize = 512;

/// Equality-join mode supported by bounded maintained ranked joins.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum JoinedMode {
    Inner,
    Left,
    Semi,
    Anti,
}

/// Stored representation of one admitted partner row inside [`MaintainedRankedJoinState`].
/// `Inner` and `Left` retain the partner row payload; `Semi` and `Anti` retain only a
/// zero-payload marker because `pair["right"]` is always null.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PartnerStored<R> {
    Row(R),
    Marker,
}

/// One partner-table row mutation with full before/after evidence at the same admitted cut.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JoinedPartnerRowChange<R> {
    Upsert {
        key: RankedRowKey,
        before: PriorRowState<Option<Value>>,
        after: Option<(Value, Keyset, PartnerStored<R>)>,
    },
    Delete {
        key: RankedRowKey,
        before: PriorRowState<Option<Value>>,
    },
}

/// Outcome of stepping [`MaintainedRankedJoinState`] over partner-table mutations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartnerRepairStep {
    /// Partner mutations touched no cached left key.
    Quiet,
    /// Bounded local partner index updated in place; caller must recompute joined output.
    Repaired,
    /// Local repair cannot certify the joined output; caller must rebaseline natively.
    Rebaseline(RefillReason),
}

/// Complete computed joined output over a complete, untruncated left ranking and bounded partner index.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ComputedJoinOutput<R> {
    pub pairs: Vec<(usize, Option<R>)>,
    pub omitted: u64,
    pub has_more: bool,
}

pub(crate) fn keyset_held_bytes(keyset: &Keyset) -> Result<u64, RefillReason> {
    let mut total =
        u64::try_from(std::mem::size_of::<Keyset>()).map_err(|_| RefillReason::MemoryBound)?;
    for value in &keyset.0 {
        let bytes = u64::try_from(value.held_bytes()).map_err(|_| RefillReason::MemoryBound)?;
        total = total.checked_add(bytes).ok_or(RefillReason::MemoryBound)?;
    }
    Ok(total)
}

/// Bounded partner index and local repair state machine for `Ranked::Joined`.
///
/// * When `partner_complete == true` (complete untruncated left ranking plus bounded partner
///   index seeded within `max_partner_fanout_per_key` and `max_total_partner_rows`), applies
///   partner mutations locally in exact right-index `Keyset` order and preserves multi-place
///   row identity `(id, place)`.
/// * When `partner_complete == false`, degrades cleanly to guard-only soundness semantics
///   identical to [`MaintainedRankedJoinGuard`].
pub struct MaintainedRankedJoinState<R> {
    right_table: TableName,
    right_version: RankedIndexVersion,
    mode: JoinedMode,
    pair_limit: usize,
    max_partner_fanout_per_key: usize,
    max_total_partner_rows: usize,
    left_complete: bool,
    partner_complete: bool,
    left_keys: BTreeSet<Value>,
    partners_by_key: BTreeMap<Value, BTreeMap<Keyset, PartnerStored<R>>>,
    by_row: BTreeMap<RankedRowKey, (Value, Keyset)>,
    current_output: Option<ComputedJoinOutput<R>>,
    poisoned: Option<RefillReason>,
}

impl<R: Clone + PartialEq> MaintainedRankedJoinState<R> {
    #[allow(clippy::too_many_arguments)]
    pub fn new_guard_only(
        right_table: TableName,
        right_version: RankedIndexVersion,
        mode: JoinedMode,
        pair_limit: usize,
        max_partner_fanout_per_key: usize,
        max_total_partner_rows: usize,
        left_complete: bool,
        left_keys: BTreeSet<Value>,
    ) -> Self {
        Self {
            right_table,
            right_version,
            mode,
            pair_limit,
            max_partner_fanout_per_key,
            max_total_partner_rows,
            left_complete,
            partner_complete: false,
            left_keys,
            partners_by_key: BTreeMap::new(),
            by_row: BTreeMap::new(),
            current_output: None,
            poisoned: None,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_repaired(
        right_table: TableName,
        right_version: RankedIndexVersion,
        mode: JoinedMode,
        pair_limit: usize,
        max_partner_fanout_per_key: usize,
        max_total_partner_rows: usize,
        left_visible_keys: &[Option<Value>],
        left_keys: BTreeSet<Value>,
        partners_by_key: BTreeMap<Value, BTreeMap<Keyset, PartnerStored<R>>>,
        by_row: BTreeMap<RankedRowKey, (Value, Keyset)>,
    ) -> Result<Self, RefillReason> {
        if pair_limit == 0
            || max_partner_fanout_per_key == 0
            || max_total_partner_rows == 0
            || by_row.len() > max_total_partner_rows
        {
            return Err(RefillReason::InvalidSeed);
        }
        let mut bucket_total = 0usize;
        for (k, bucket) in &partners_by_key {
            if !left_keys.contains(k) || bucket.len() > max_partner_fanout_per_key {
                return Err(RefillReason::InvalidSeed);
            }
            bucket_total = bucket_total
                .checked_add(bucket.len())
                .ok_or(RefillReason::InvalidSeed)?;
        }
        if bucket_total != by_row.len() {
            return Err(RefillReason::InvalidSeed);
        }
        let output = compute_joined_pairs(mode, pair_limit, left_visible_keys, &partners_by_key)?;
        Ok(Self {
            right_table,
            right_version,
            mode,
            pair_limit,
            max_partner_fanout_per_key,
            max_total_partner_rows,
            left_complete: true,
            partner_complete: true,
            left_keys,
            partners_by_key,
            by_row,
            current_output: Some(output),
            poisoned: None,
        })
    }

    pub fn right_table(&self) -> &TableName { &self.right_table }

    pub fn right_version(&self) -> &RankedIndexVersion { &self.right_version }

    pub fn mode(&self) -> JoinedMode { self.mode }

    pub fn is_left_complete(&self) -> bool { self.left_complete }

    pub fn is_partner_complete(&self) -> bool { self.poisoned.is_none() && self.partner_complete }

    pub fn is_poisoned(&self) -> bool { self.poisoned.is_some() }

    pub fn left_keys(&self) -> &BTreeSet<Value> { &self.left_keys }

    pub fn partner_row_count(&self) -> usize { self.by_row.len() }

    pub fn current_output(&self) -> Option<&ComputedJoinOutput<R>> {
        if self.poisoned.is_some() {
            None
        } else {
            self.current_output.as_ref()
        }
    }

    pub fn check_right_version(&mut self, current: &RankedIndexVersion) -> Result<(), RefillReason> {
        if self.poisoned.is_some() {
            return Err(RefillReason::Poisoned);
        }
        if *current != self.right_version {
            self.invalidate_with(RefillReason::IndexVersionChanged);
            return Err(RefillReason::IndexVersionChanged);
        }
        Ok(())
    }

    pub fn invalidate_with(&mut self, reason: RefillReason) {
        self.left_keys.clear();
        self.partners_by_key.clear();
        self.by_row.clear();
        self.current_output = None;
        self.left_complete = false;
        self.partner_complete = false;
        self.poisoned = Some(reason);
    }

    pub fn update_guard_left_keys(&mut self, left_complete: bool, left_keys: BTreeSet<Value>) {
        if self.poisoned.is_none() && !self.partner_complete {
            self.left_complete = left_complete;
            self.left_keys = left_keys;
        }
    }

    /// Drop cached keys and partner rows that are no longer referenced by any left hit.
    pub fn prune_unused_left_keys(&mut self, active_keys: &BTreeSet<Value>) {
        if self.poisoned.is_some() || !self.partner_complete {
            return;
        }
        let mut removed_any = false;
        self.left_keys.retain(|k| {
            let keep = active_keys.contains(k);
            if !keep {
                self.partners_by_key.remove(k);
                removed_any = true;
            }
            keep
        });
        if removed_any {
            self.by_row.retain(|_, (k, _)| self.left_keys.contains(k));
        }
    }

    /// Recompute `(pairs, omitted, has_more)` from the current left visible keys and cached partner index.
    /// Returns `Ok(true)` iff the observable joined output changed, `Ok(false)` if proven unchanged.
    pub fn recompute_output(&mut self, left_visible_keys: &[Option<Value>]) -> Result<bool, RefillReason> {
        if self.poisoned.is_some() {
            return Err(RefillReason::Poisoned);
        }
        if !self.left_complete || !self.partner_complete {
            return Err(RefillReason::PartnerMutation);
        }
        let next =
            compute_joined_pairs(self.mode, self.pair_limit, left_visible_keys, &self.partners_by_key)?;
        let changed = self.current_output.as_ref() != Some(&next);
        self.current_output = Some(next);
        Ok(changed)
    }

    /// Apply partner-table changes from one commit group using full before/after evidence.
    pub fn step_partner_changes(
        &mut self,
        changes: impl IntoIterator<Item = JoinedPartnerRowChange<R>>,
    ) -> PartnerRepairStep {
        if self.poisoned.is_some() {
            return PartnerRepairStep::Rebaseline(RefillReason::Poisoned);
        }

        // Consolidate per-(id, place) changes within the commit group, preserving the earliest
        // before-image and latest after-image so intra-commit insert+delete cancels cleanly.
        let mut consolidated: BTreeMap<
            RankedRowKey,
            (PriorRowState<Option<Value>>, Option<(Value, Keyset, PartnerStored<R>)>),
        > = BTreeMap::new();
        for change in changes {
            match change {
                JoinedPartnerRowChange::Upsert { key, before, after } => {
                    match consolidated.get_mut(&key) {
                        Some((_, final_after)) => *final_after = after,
                        None => {
                            consolidated.insert(key, (before, after));
                        }
                    }
                }
                JoinedPartnerRowChange::Delete { key, before } => match consolidated.get_mut(&key) {
                    Some((_, final_after)) => *final_after = None,
                    None => {
                        consolidated.insert(key, (before, None));
                    }
                },
            }
        }
        if consolidated.is_empty() {
            return PartnerRepairStep::Quiet;
        }

        if !self.left_complete {
            self.invalidate_with(RefillReason::PartnerMutation);
            return PartnerRepairStep::Rebaseline(RefillReason::PartnerMutation);
        }

        if !self.partner_complete {
            for (_, (before, after)) in consolidated {
                match before {
                    PriorRowState::Unknown => {
                        self.invalidate_with(RefillReason::MissingPriorImage);
                        return PartnerRepairStep::Rebaseline(RefillReason::MissingPriorImage);
                    }
                    PriorRowState::Known(Some(old_k)) if self.left_keys.contains(&old_k) => {
                        self.invalidate_with(RefillReason::PartnerMutation);
                        return PartnerRepairStep::Rebaseline(RefillReason::PartnerMutation);
                    }
                    PriorRowState::Absent | PriorRowState::Known(_) => {}
                }
                if let Some((new_k, _, _)) = after
                    && self.left_keys.contains(&new_k)
                {
                    self.invalidate_with(RefillReason::PartnerMutation);
                    return PartnerRepairStep::Rebaseline(RefillReason::PartnerMutation);
                }
            }
            return PartnerRepairStep::Quiet;
        }

        // Phase 0: verify complete prior-image consistency before mutating any state.
        for (row_key, (before, _)) in &consolidated {
            match before {
                PriorRowState::Unknown => {
                    self.invalidate_with(RefillReason::MissingPriorImage);
                    return PartnerRepairStep::Rebaseline(RefillReason::MissingPriorImage);
                }
                PriorRowState::Absent => {
                    if self.by_row.contains_key(row_key) {
                        self.invalidate_with(RefillReason::MissingPriorImage);
                        return PartnerRepairStep::Rebaseline(RefillReason::MissingPriorImage);
                    }
                }
                PriorRowState::Known(Some(old_k)) if self.left_keys.contains(old_k) => {
                    match self.by_row.get(row_key) {
                        Some((stored_k, _)) if stored_k == old_k => {}
                        _ => {
                            self.invalidate_with(RefillReason::MissingPriorImage);
                            return PartnerRepairStep::Rebaseline(RefillReason::MissingPriorImage);
                        }
                    }
                }
                PriorRowState::Known(_) => {
                    if self.by_row.contains_key(row_key) {
                        self.invalidate_with(RefillReason::MissingPriorImage);
                        return PartnerRepairStep::Rebaseline(RefillReason::MissingPriorImage);
                    }
                }
            }
        }

        // Phase 1: remove all retracted/replaced cached partner rows first so in-commit
        // replacements at the fanout/total ceiling free their slots before Phase 2.
        let mut touched_cached = false;
        for row_key in consolidated.keys() {
            if let Some((old_k, old_ks)) = self.by_row.remove(row_key) {
                touched_cached = true;
                if let Some(bucket) = self.partners_by_key.get_mut(&old_k) {
                    bucket.remove(&old_ks);
                    if bucket.is_empty() {
                        self.partners_by_key.remove(&old_k);
                    }
                }
            }
        }

        // Phase 2: insert all post-commit matching partner rows within bounded fanout & total caps.
        for (row_key, (_, after)) in consolidated {
            let Some((new_k, new_ks, stored)) = after else {
                continue;
            };
            if !self.left_keys.contains(&new_k) {
                continue;
            }
            touched_cached = true;
            if self.by_row.len() >= self.max_total_partner_rows {
                self.invalidate_with(RefillReason::PartnerMutation);
                return PartnerRepairStep::Rebaseline(RefillReason::PartnerMutation);
            }
            let current_fanout = self.partners_by_key.get(&new_k).map_or(0, BTreeMap::len);
            if current_fanout >= self.max_partner_fanout_per_key {
                self.invalidate_with(RefillReason::PartnerMutation);
                return PartnerRepairStep::Rebaseline(RefillReason::PartnerMutation);
            }
            let bucket = self.partners_by_key.entry(new_k.clone()).or_default();
            if bucket.insert(new_ks.clone(), stored).is_some() {
                self.invalidate_with(RefillReason::InvalidSeed);
                return PartnerRepairStep::Rebaseline(RefillReason::InvalidSeed);
            }
            self.by_row.insert(row_key, (new_k, new_ks));
        }

        if touched_cached {
            PartnerRepairStep::Repaired
        } else {
            PartnerRepairStep::Quiet
        }
    }

    pub fn retained_bytes_checked<F>(&self, row_bytes: F) -> Result<u64, RefillReason>
    where
        F: Fn(&R) -> u64,
    {
        if self.poisoned.is_some() {
            return Ok(0);
        }
        let mut total = 0u64;
        for value in &self.left_keys {
            let entry = u64::try_from(value.held_bytes())
                .ok()
                .and_then(|n| n.checked_add(32))
                .ok_or(RefillReason::MemoryBound)?;
            total = total.checked_add(entry).ok_or(RefillReason::MemoryBound)?;
        }
        for (k, bucket) in &self.partners_by_key {
            let k_bytes = u64::try_from(k.held_bytes())
                .ok()
                .and_then(|n| n.checked_add(64))
                .ok_or(RefillReason::MemoryBound)?;
            total = total.checked_add(k_bytes).ok_or(RefillReason::MemoryBound)?;
            for (ks, stored) in bucket {
                let ks_bytes = keyset_held_bytes(ks)?;
                let payload = match stored {
                    PartnerStored::Row(r) => row_bytes(r),
                    PartnerStored::Marker => 0,
                };
                total = total
                    .checked_add(ks_bytes)
                    .and_then(|n| n.checked_add(64))
                    .and_then(|n| n.checked_add(payload))
                    .ok_or(RefillReason::MemoryBound)?;
            }
        }
        for ((id, place), (k, ks)) in &self.by_row {
            let entry = u64::try_from(id.len())
                .ok()
                .and_then(|n| n.checked_add(u64::try_from(place.len()).ok()?))
                .and_then(|n| n.checked_add(u64::try_from(k.held_bytes()).ok()?))
                .and_then(|n| n.checked_add(keyset_held_bytes(ks).ok()?))
                .and_then(|n| n.checked_add(64))
                .ok_or(RefillReason::MemoryBound)?;
            total = total.checked_add(entry).ok_or(RefillReason::MemoryBound)?;
        }
        if let Some(output) = &self.current_output {
            let slot_size = u64::try_from(std::mem::size_of::<(usize, Option<R>)>())
                .map_err(|_| RefillReason::MemoryBound)?;
            for (_, right_opt) in &output.pairs {
                let payload = right_opt.as_ref().map_or(0, &row_bytes);
                total = total
                    .checked_add(slot_size)
                    .and_then(|n| n.checked_add(payload))
                    .ok_or(RefillReason::MemoryBound)?;
            }
        }
        Ok(total)
    }
}

impl<T: Clone + PartialEq> MaintainedRankedJoinState<Arc<T>> {
    /// Checked retained bytes charging each shared `Arc<T>` partner row payload at most once
    /// across `partners_by_key` and `current_output` (even under many-to-one fan-in).
    pub fn retained_bytes_dedup_checked<F>(&self, payload_bytes: F) -> Result<u64, RefillReason>
    where
        F: Fn(&T) -> u64,
    {
        if self.poisoned.is_some() {
            return Ok(0);
        }
        let mut seen_ptrs: BTreeSet<usize> = BTreeSet::new();
        let mut total = 0u64;
        for value in &self.left_keys {
            let entry = u64::try_from(value.held_bytes())
                .ok()
                .and_then(|n| n.checked_add(32))
                .ok_or(RefillReason::MemoryBound)?;
            total = total.checked_add(entry).ok_or(RefillReason::MemoryBound)?;
        }
        for (k, bucket) in &self.partners_by_key {
            let k_bytes = u64::try_from(k.held_bytes())
                .ok()
                .and_then(|n| n.checked_add(64))
                .ok_or(RefillReason::MemoryBound)?;
            total = total.checked_add(k_bytes).ok_or(RefillReason::MemoryBound)?;
            for (ks, stored) in bucket {
                let ks_bytes = keyset_held_bytes(ks)?;
                total = total
                    .checked_add(ks_bytes)
                    .and_then(|n| n.checked_add(64))
                    .ok_or(RefillReason::MemoryBound)?;
                if let PartnerStored::Row(arc) = stored {
                    let ptr = Arc::as_ptr(arc) as usize;
                    if seen_ptrs.insert(ptr) {
                        total = total
                            .checked_add(16)
                            .and_then(|n| n.checked_add(payload_bytes(arc.as_ref())))
                            .ok_or(RefillReason::MemoryBound)?;
                    }
                }
            }
        }
        for ((id, place), (k, ks)) in &self.by_row {
            let entry = u64::try_from(id.len())
                .ok()
                .and_then(|n| n.checked_add(u64::try_from(place.len()).ok()?))
                .and_then(|n| n.checked_add(u64::try_from(k.held_bytes()).ok()?))
                .and_then(|n| n.checked_add(keyset_held_bytes(ks).ok()?))
                .and_then(|n| n.checked_add(64))
                .ok_or(RefillReason::MemoryBound)?;
            total = total.checked_add(entry).ok_or(RefillReason::MemoryBound)?;
        }
        if let Some(output) = &self.current_output {
            let slot_size = u64::try_from(std::mem::size_of::<(usize, Option<Arc<T>>)>())
                .map_err(|_| RefillReason::MemoryBound)?;
            for (_, right_opt) in &output.pairs {
                total = total.checked_add(slot_size).ok_or(RefillReason::MemoryBound)?;
                if let Some(arc) = right_opt {
                    let ptr = Arc::as_ptr(arc) as usize;
                    if seen_ptrs.insert(ptr) {
                        total = total
                            .checked_add(16)
                            .and_then(|n| n.checked_add(payload_bytes(arc.as_ref())))
                            .ok_or(RefillReason::MemoryBound)?;
                    }
                }
            }
        }
        Ok(total)
    }
}

/// Deterministic joined output calculation matching `rtdb_typed::query::equijoin::page`
/// and Bijection `ranked_join.rs` (`Inner`, `Left`, `Semi`, `Anti`, `omitted`, `has_more`).
pub fn compute_joined_pairs<R: Clone>(
    mode: JoinedMode,
    pair_limit: usize,
    left_visible_keys: &[Option<Value>],
    partners_by_key: &BTreeMap<Value, BTreeMap<Keyset, PartnerStored<R>>>,
) -> Result<ComputedJoinOutput<R>, RefillReason> {
    if pair_limit == 0 {
        return Err(RefillReason::InvalidSeed);
    }
    let mut pairs: Vec<(usize, Option<R>)> = Vec::new();
    let mut omitted: u64 = 0;
    let mut has_more = false;

    for (left_ordinal, key_opt) in left_visible_keys.iter().enumerate() {
        let matches = key_opt.as_ref().and_then(|k| partners_by_key.get(k));
        let has_matches = matches.is_some_and(|m| !m.is_empty());
        match mode {
            JoinedMode::Inner => {
                if let Some(bucket) = matches
                    && !bucket.is_empty()
                {
                    for stored in bucket.values() {
                        if pairs.len() == pair_limit {
                            has_more = true;
                            break;
                        }
                        let PartnerStored::Row(row) = stored else {
                            return Err(RefillReason::InvalidSeed);
                        };
                        pairs.push((left_ordinal, Some(row.clone())));
                    }
                    if has_more {
                        break;
                    }
                } else {
                    omitted = omitted.saturating_add(1);
                }
            }
            JoinedMode::Left => {
                if let Some(bucket) = matches
                    && !bucket.is_empty()
                {
                    for stored in bucket.values() {
                        if pairs.len() == pair_limit {
                            has_more = true;
                            break;
                        }
                        let PartnerStored::Row(row) = stored else {
                            return Err(RefillReason::InvalidSeed);
                        };
                        pairs.push((left_ordinal, Some(row.clone())));
                    }
                    if has_more {
                        break;
                    }
                } else {
                    if pairs.len() == pair_limit {
                        has_more = true;
                        break;
                    }
                    pairs.push((left_ordinal, None));
                }
            }
            JoinedMode::Semi => {
                if has_matches {
                    if pairs.len() == pair_limit {
                        has_more = true;
                        break;
                    }
                    pairs.push((left_ordinal, None));
                } else {
                    omitted = omitted.saturating_add(1);
                }
            }
            JoinedMode::Anti => {
                if !has_matches {
                    if pairs.len() == pair_limit {
                        has_more = true;
                        break;
                    }
                    pairs.push((left_ordinal, None));
                } else {
                    omitted = omitted.saturating_add(1);
                }
            }
        }
    }

    Ok(ComputedJoinOutput { pairs, omitted, has_more })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::maintained::text_top_k::{
        TextCorpusMode, TextTermSpec, analyze_text_row,
    };
    use crate::maintained::vector_top_k::{VectorRowState, exact_cosine_distance};
    use crate::model::{F32, Row, ValidTime};
    use rtdb_text::{Analyzer, query::Query, score::stability::TextStatistics};

    fn version(generation: u64, tag: u8) -> RankedIndexVersion {
        RankedIndexVersion {
            table_generation: generation,
            projection_identity: [tag; 32],
            router_generation: None,
        }
    }

    fn docs_table() -> TableName {
        TableName::new("app", "docs").unwrap()
    }

    fn row_bytes(_: &RankedRowKey, _: &F64, row: &Row) -> u64 {
        (row.id.len() + row.place.len() + row.columns.len() * 32) as u64
    }

    fn mk_doc(id: &str, place: &str, body: &str, vec: Option<&[f32]>) -> Row {
        let mut columns = BTreeMap::from([("body".to_owned(), Value::Utf8(body.to_owned()))]);
        if let Some(v) = vec {
            columns.insert("emb".to_owned(), Value::Vector(v.iter().copied().map(F32).collect()));
        }
        Row {
            id: id.as_bytes().to_vec(),
            place: place.as_bytes().to_vec(),
            units: BTreeSet::new(),
            valid: ValidTime::ALWAYS,
            expires: None,
            columns,
        }
    }

    #[test]
    fn fused_exact_recomputes_rrf_on_rank_shift_and_enforces_vector_within_ceiling() {
        let query_vec = vec![1.0f32, 0.0];
        let within = Some(F64(0.5));
        let query_text = Query::analyzed(Analyzer::Simple, "fox").unwrap();
        let terms = TextTermSpec::from_query(&query_text).unwrap();

        let a = mk_doc("a", "p1", "fox fox", Some(&[1.0, 0.0])); // vec dist 0.0, text rank 1
        let b = mk_doc("b", "p1", "fox", Some(&[1.0, 0.5])); // vec dist ~0.1056 <= 0.5, text rank 2
        let no_vec = mk_doc("novec", "p1", "fox fox fox", None); // ranked by text, excluded by vector within ceiling!

        let vec_items = vec![
            ((a.id.clone(), a.place.clone()), F64(0.0), a.clone()),
            (
                (b.id.clone(), b.place.clone()),
                exact_cosine_distance(&[F32(1.0), F32(0.5)], &query_vec).unwrap(),
                b.clone(),
            ),
        ];
        let vec_leg = MaintainedExactVectorTopK::seed(
            version(1, 1),
            query_vec.clone(),
            within,
            true,
            ExactVectorCounter::new(2, 0, within),
            MAX_FUSE_WINDOW as usize,
            16,
            1 << 20,
            vec_items,
            true,
            None,
            row_bytes,
        )
        .unwrap();

        let text_rows = [a.clone(), b.clone(), no_vec.clone()];
        let mut stats = TextStatistics { documents: 0, length: 0, frequencies: vec![0] };
        let mut text_items = Vec::new();
        for r in &text_rows {
            let analysis = analyze_text_row(&query_text, &terms, "body", r, |_| true);
            stats.documents += 1;
            stats.length += i128::from(analysis.length);
            if !analysis.term_frequencies.is_empty() {
                stats.frequencies[0] += 1;
            }
            text_items.push(((r.id.clone(), r.place.clone()), analysis.into_candidate(&terms), r.clone()));
        }
        let text_leg = MaintainedExactTextTopK::seed(
            version(1, 2),
            TextCorpusMode::Exact,
            terms.clone(),
            stats,
            MAX_FUSE_WINDOW as usize,
            16,
            1 << 20,
            text_items,
            true,
            None,
            row_bytes,
        )
        .unwrap();

        let ceiling_check = |_table: &TableName, row: &Row| -> Result<bool, RefillReason> {
            let Some(Value::Vector(stored)) = row.columns.get("emb") else {
                return Ok(false);
            };
            Ok(exact_cosine_distance(stored, &query_vec).is_some_and(|d| d <= F64(0.5)))
        };

        let mut fused = MaintainedExactFusedTopK::new(
            2,
            false,
            vec![
                FusedLeg {
                    table: docs_table(),
                    weight: F64(1.0),
                    has_vector_ceiling: true,
                    kind: FusedLegKind::Vector(vec_leg),
                },
                FusedLeg {
                    table: docs_table(),
                    weight: F64(1.0),
                    has_vector_ceiling: false,
                    kind: FusedLegKind::Text(text_leg),
                },
            ],
            ceiling_check,
        )
        .unwrap();

        // "novec" has no vector so vector ceiling excludes it even though it was text rank 1!
        let snap = fused.snapshot();
        assert_eq!(snap.len(), 2);
        assert_eq!(snap[0].id, b"a");
        assert_eq!(snap[1].id, b"b");
        assert_eq!(snap[0].ranks, vec![Some(1), Some(2)]);
        assert_eq!(snap[1].ranks, vec![Some(2), Some(3)]);
        assert_eq!(
            snap[0].score,
            fusion_score([(F64(1.0), Some(1)), (F64(1.0), Some(2))]).unwrap()
        );

        // Insert "c" with perfect vector [1.0, 0.0] and id "aa" < "a" (wait: "0" < "a"), shifting
        // "a" from vector rank 1 -> 2 and "b" from 2 -> 3! All lower-ranked RRF scores must recompute!
        let c = mk_doc("0", "p1", "unrelated", Some(&[1.0, 0.0]));
        let c_text = analyze_text_row(&query_text, &terms, "body", &c, |_| true);
        let step = fused.apply_batch(
            vec![
                FusedLegChange::Vector(vec![ExactVectorChange::Upsert {
                    id: c.id.clone(),
                    place: c.place.clone(),
                    before: PriorRowState::Absent,
                    after: VectorRowState::Candidate(F64(0.0)),
                    row: c.clone(),
                }]),
                FusedLegChange::Text(vec![ExactTextChange::Upsert {
                    id: c.id.clone(),
                    place: c.place.clone(),
                    before: PriorRowState::Absent,
                    after: c_text,
                    row: c.clone(),
                }]),
            ],
            row_bytes,
            ceiling_check,
        );
        match step {
            FusedTopKStep::Changed { top, truncated, .. } => {
                assert!(truncated); // 3 eligible rows ("a", "b", "0") > limit 2
                // "a" now has vec rank 2, text rank 2 -> 1/62 + 1/62; "0" has vec rank 1 -> 1/61.
                assert_eq!(top[0].id, b"a");
                assert_eq!(top[0].ranks, vec![Some(2), Some(2)]);
                assert_eq!(
                    top[0].score,
                    fusion_score([(F64(1.0), Some(2)), (F64(1.0), Some(2))]).unwrap()
                );
                assert_eq!(top[1].id, b"b");
                assert_eq!(top[1].ranks, vec![Some(3), Some(3)]);
            }
            other => panic!("expected Changed recomputing RRF ranks, got {other:?}"),
        }
    }

    #[test]
    fn ranked_join_guard_catches_partner_only_mutations_soundly() {
        let partner = TableName::new("app", "heads").unwrap();
        // Incomplete left ranking: ANY partner mutation forces PartnerMutation rebaseline!
        let mut incomplete = MaintainedRankedJoinGuard::new(
            partner.clone(),
            version(2, 9),
            false,
            BTreeSet::from([Value::Utf8("k1".into())]),
        );
        assert_eq!(
            incomplete.step_partner_changes([JoinedPartnerChange::Upsert {
                before: PriorRowState::Absent,
                after: Some(Value::Utf8("unrelated".into())),
            }]),
            PartnerGuardStep::Rebaseline(RefillReason::PartnerMutation),
        );
        assert!(incomplete.is_poisoned());

        // Complete left ranking: unrelated partner key stays Quiet; matching key triggers PartnerMutation!
        let mut complete = MaintainedRankedJoinGuard::new(
            partner,
            version(2, 9),
            true,
            BTreeSet::from([Value::Utf8("k1".into())]),
        );
        assert_eq!(
            complete.step_partner_changes([JoinedPartnerChange::Upsert {
                before: PriorRowState::Absent,
                after: Some(Value::Utf8("k999".into())),
            }]),
            PartnerGuardStep::Quiet,
        );
        assert_eq!(
            complete.step_partner_changes([JoinedPartnerChange::Delete {
                before: PriorRowState::Known(Some(Value::Utf8("k1".into()))),
            }]),
            PartnerGuardStep::Rebaseline(RefillReason::PartnerMutation),
        );
        assert!(complete.is_poisoned());
    }

    #[test]
    fn fused_require_all_truncates_before_filtering_and_respects_zero_weight_none_ranks() {
        let query_vec = vec![1.0f32, 0.0];
        let query_text = Query::analyzed(Analyzer::Simple, "fox").unwrap();
        let terms = TextTermSpec::from_query(&query_text).unwrap();

        // "a" is only in leg 0 (higher weight -> top pre-require_all score),
        // "b" is in BOTH legs (lower score than "a" due to leg 0 rank 2 vs rank 1 with weight 10 vs 0.1).
        let a = mk_doc("a", "p1", "unrelated", Some(&[1.0, 0.0]));
        let b = mk_doc("b", "p1", "fox", Some(&[0.0, 1.0]));

        let mk_legs = |weight1: f64| {
            let vec_leg = MaintainedExactVectorTopK::seed(
                version(1, 1),
                query_vec.clone(),
                None,
                true,
                ExactVectorCounter::new(2, 0, None),
                MAX_FUSE_WINDOW as usize,
                4,
                1 << 20,
                vec![
                    ((a.id.clone(), a.place.clone()), F64(0.0), a.clone()),
                    ((b.id.clone(), b.place.clone()), F64(1.0), b.clone()),
                ],
                true,
                None,
                row_bytes,
            )
            .unwrap();
            let b_text = analyze_text_row(&query_text, &terms, "body", &b, |_| true);
            let stats = TextStatistics { documents: 2, length: 2, frequencies: vec![1] };
            let text_leg = MaintainedExactTextTopK::seed(
                version(1, 2),
                TextCorpusMode::Exact,
                terms.clone(),
                stats,
                MAX_FUSE_WINDOW as usize,
                4,
                1 << 20,
                vec![((b.id.clone(), b.place.clone()), b_text.into_candidate(&terms), b.clone())],
                true,
                None,
                row_bytes,
            )
            .unwrap();
            vec![
                FusedLeg {
                    table: docs_table(),
                    weight: F64(10.0),
                    has_vector_ceiling: false,
                    kind: FusedLegKind::Vector(vec_leg),
                },
                FusedLeg {
                    table: docs_table(),
                    weight: F64(weight1),
                    has_vector_ceiling: false,
                    kind: FusedLegKind::Text(text_leg),
                },
            ]
        };

        // limit=1, require_all=true: "a" beats "b" pre-truncation (10/61 > 10/62 + 0.1/61),
        // so truncating to limit=1 keeps only ["a"], then require_all drops "a" -> empty snapshot,
        // while pre_require_all_truncated == true (matching RTDB fuse_rank + Bijection engine.rs)!
        let fused = MaintainedExactFusedTopK::new(1, true, mk_legs(0.1), |_, _| Ok(true)).unwrap();
        assert!(fused.snapshot().is_empty());
        assert_eq!(fused.pre_require_all_window().len(), 1);
        assert_eq!(fused.pre_require_all_window()[0].id, b"a");
        assert!(fused.pre_require_all_truncated());
        assert!(fused.all_legs_complete());

        // Zero-weight leg produces `ranks[1] == None`; under `require_all == true` all rows drop
        // (`ranks.iter().any(Option::is_none)`), matching `engine.rs:523`, while pre_require_all_window
        // preserves the pre-filter candidates for `observe_fact_content` parity (`F06-01`).
        let zero_w = MaintainedExactFusedTopK::new(2, true, mk_legs(0.0), |_, _| Ok(true)).unwrap();
        assert!(zero_w.snapshot().is_empty());
        assert_eq!(zero_w.pre_require_all_window().len(), 2);
        assert!(!zero_w.pre_require_all_truncated());

        // `F10-03`: `retained_bytes_checked` accounts for both `current_window` and `current_top`
        // beyond leg-only `retained_bytes()`, and returns 0 once poisoned.
        let mut open = MaintainedExactFusedTopK::new(2, false, mk_legs(0.5), |_, _| Ok(true)).unwrap();
        let leg_only = open.retained_bytes();
        let snap_bytes = open.snapshot_bytes_checked(row_bytes).unwrap();
        assert!(snap_bytes > 0);
        assert_eq!(
            open.retained_bytes_checked(row_bytes).unwrap(),
            leg_only + snap_bytes + snap_bytes,
        );
        open.invalidate_with(RefillReason::MemoryBound);
        assert_eq!(open.retained_bytes_checked(row_bytes).unwrap(), 0);

        let mut guard = MaintainedRankedJoinGuard::new(
            docs_table(),
            version(1, 1),
            true,
            BTreeSet::from([Value::Utf8("wide-join-key".into())]),
        );
        assert!(guard.retained_bytes_checked().unwrap() >= "wide-join-key".len() as u64);
        guard.invalidate_with(RefillReason::MemoryBound);
        assert_eq!(guard.retained_bytes_checked().unwrap(), 0);
    }

    #[test]
    fn fused_shared_arc_dedup_bytes_charges_payload_once_across_legs_and_snapshots() {
        let query_vec = vec![1.0f32, 0.0];
        let query_text = Query::analyzed(Analyzer::Simple, "fox").unwrap();
        let terms = TextTermSpec::from_query(&query_text).unwrap();

        let mut wide_doc = mk_doc("a", "p1", "fox fox", Some(&[1.0, 0.0]));
        wide_doc.columns.insert("payload".into(), Value::Utf8("P".repeat(4096)));
        let shared_arc = Arc::new(wide_doc);
        let payload_measure = |row: &Row| row.held_bytes() as u64;
        let arc_row_bytes = |key: &RankedRowKey, _: &F64, row: &Arc<Row>| {
            (key.0.len() + key.1.len()) as u64 + payload_measure(row.as_ref())
        };

        let vec_leg = MaintainedExactVectorTopK::seed(
            version(1, 1),
            query_vec,
            None,
            true,
            ExactVectorCounter::new(1, 0, None),
            MAX_FUSE_WINDOW as usize,
            4,
            1 << 20,
            vec![((shared_arc.id.clone(), shared_arc.place.clone()), F64(0.0), Arc::clone(&shared_arc))],
            true,
            None,
            arc_row_bytes,
        )
        .unwrap();
        let analysis = analyze_text_row(&query_text, &terms, "body", &shared_arc, |_| true);
        let stats = TextStatistics { documents: 1, length: 2, frequencies: vec![1] };
        let text_leg = MaintainedExactTextTopK::seed(
            version(1, 2),
            TextCorpusMode::Exact,
            terms,
            stats,
            MAX_FUSE_WINDOW as usize,
            4,
            1 << 20,
            vec![(
                (shared_arc.id.clone(), shared_arc.place.clone()),
                analysis.into_candidate(&TextTermSpec::from_query(&query_text).unwrap()),
                Arc::clone(&shared_arc),
            )],
            true,
            None,
            arc_row_bytes,
        )
        .unwrap();

        let fused = MaintainedExactFusedTopK::new(
            2,
            false,
            vec![
                FusedLeg {
                    table: docs_table(),
                    weight: F64(1.0),
                    has_vector_ceiling: false,
                    kind: FusedLegKind::Vector(vec_leg),
                },
                FusedLeg {
                    table: docs_table(),
                    weight: F64(1.0),
                    has_vector_ceiling: false,
                    kind: FusedLegKind::Text(text_leg),
                },
            ],
            |_, _| Ok(true),
        )
        .unwrap();

        let naive = fused.retained_bytes_checked(arc_row_bytes).unwrap();
        let dedup = fused.retained_bytes_dedup_checked(payload_measure).unwrap();
        let one_payload = payload_measure(shared_arc.as_ref());
        // Naive counts the 4 KiB payload 4 times (leg 0 + leg 1 + current_window + current_top);
        // deduplicated charges the shared Arc payload strictly once!
        assert!(dedup >= one_payload);
        assert!(dedup < one_payload * 2, "dedup={dedup}, one_payload={one_payload}");
        assert!(naive >= one_payload * 4, "naive={naive}, one_payload={one_payload}");
    }

    #[test]
    fn partner_limits_are_inclusive_and_deletion_promotes_the_next_tied_place() {
        use crate::filter::{Column, OrderKey};
        let order = [OrderKey { column: Column::Field("body".into()), descending: false }];
        for (limit, keys) in [(64usize, 1usize), (512, 9)] {
            let visible: Vec<_> = (0..keys).map(|k| Some(Value::Utf8(k.to_string()))).collect();
            let mut state = MaintainedRankedJoinState::new_repaired(
                docs_table(), version(1, 1), JoinedMode::Inner, 1,
                DEFAULT_MAX_PARTNER_FANOUT_PER_KEY, DEFAULT_MAX_TOTAL_PARTNER_ROWS,
                &visible, visible.iter().flatten().cloned().collect(),
                BTreeMap::new(), BTreeMap::new(),
            ).unwrap();
            let insert = |n: usize| {
                let key = (n % keys).to_string();
                let row = mk_doc("same", &format!("p{n:04}"), &key, None);
                let keyset = Keyset::of_page(&order, &row, true, false);
                JoinedPartnerRowChange::Upsert {
                    key: (row.id.clone(), row.place.clone()),
                    before: PriorRowState::Absent,
                    after: Some((Value::Utf8(key), keyset, PartnerStored::Row(Arc::new(row)))),
                }
            };
            for n in 0..limit {
                assert_eq!(state.step_partner_changes([insert(n)]), PartnerRepairStep::Repaired);
                assert_eq!(state.partner_row_count(), n + 1);
            }
            assert!(state.recompute_output(&visible).unwrap());
            assert!(state.current_output().unwrap().has_more);
            assert_eq!(state.step_partner_changes([JoinedPartnerRowChange::Delete {
                key: (b"same".to_vec(), b"p0000".to_vec()),
                before: PriorRowState::Known(visible[0].clone()),
            }]), PartnerRepairStep::Repaired);
            assert!(state.recompute_output(&visible).unwrap());
            let next = state.current_output().unwrap().pairs[0].1.as_ref().unwrap();
            assert_eq!(next.place, format!("p{keys:04}").as_bytes());
            assert_eq!(state.step_partner_changes([insert(0)]), PartnerRepairStep::Repaired);
            assert_eq!(state.step_partner_changes([insert(limit)]),
                PartnerRepairStep::Rebaseline(RefillReason::PartnerMutation));
            assert!(state.current_output().is_none());
        }
    }

    #[test]
    fn bounded_join_state_local_repair_modes_tie_shift_multi_place_and_fanout() {
        use crate::filter::{Column, OrderKey};

        let partner_table = TableName::new("app", "partners").unwrap();
        let order = vec![
            OrderKey { column: Column::Field("k".into()), descending: false },
            OrderKey { column: Column::Field("rank".into()), descending: false },
        ];
        let mk_partner = |id: &str, place: &str, k: &str, rank: i64| {
            Row {
                id: id.as_bytes().to_vec(),
                place: place.as_bytes().to_vec(),
                units: BTreeSet::new(),
                valid: ValidTime::ALWAYS,
                expires: None,
                columns: BTreeMap::from([
                    ("k".into(), Value::Utf8(k.into())),
                    ("rank".into(), Value::Int64(rank)),
                ]),
            }
        };

        // 1. Inner join with pair_limit=2, fanout cap=2, multi-place duplicate IDs ("dup", "p1") & ("dup", "p2").
        let r1 = mk_partner("dup", "p1", "k1", 20);
        let r2 = mk_partner("dup", "p2", "k1", 10);
        let ks1 = Keyset::of_page(&order, &r1, true, false);
        let ks2 = Keyset::of_page(&order, &r2, true, false);
        let k1 = Value::Utf8("k1".into());
        let k2 = Value::Utf8("k2".into());
        let left_visible = vec![Some(k1.clone()), Some(k2.clone())];
        let left_keys = BTreeSet::from([k1.clone(), k2.clone()]);

        let mut by_key: BTreeMap<Value, BTreeMap<Keyset, PartnerStored<Arc<Row>>>> = BTreeMap::new();
        by_key.entry(k1.clone()).or_default().insert(ks1.clone(), PartnerStored::Row(Arc::new(r1.clone())));
        by_key.entry(k1.clone()).or_default().insert(ks2.clone(), PartnerStored::Row(Arc::new(r2.clone())));
        let by_row = BTreeMap::from([
            ((b"dup".to_vec(), b"p1".to_vec()), (k1.clone(), ks1.clone())),
            ((b"dup".to_vec(), b"p2".to_vec()), (k1.clone(), ks2.clone())),
        ]);

        let mut inner = MaintainedRankedJoinState::new_repaired(
            partner_table.clone(),
            version(1, 7),
            JoinedMode::Inner,
            2,
            2,
            8,
            &left_visible,
            left_keys.clone(),
            by_key,
            by_row,
        )
        .unwrap();
        let out = inner.current_output().unwrap();
        assert_eq!(out.pairs.len(), 2);
        // Ascending rank order: r2 (rank=10, p2) precedes r1 (rank=20, p1); ordinal 1 (k2) has 0 matches -> omitted=1, has_more=false.
        assert_eq!(out.pairs[0].1.as_ref().unwrap().place, b"p2");
        assert_eq!(out.pairs[1].1.as_ref().unwrap().place, b"p1");
        assert_eq!(out.omitted, 1);
        assert!(!out.has_more);

        // Unrelated partner key stays Quiet.
        let r_unrel = mk_partner("u1", "p1", "k999", 1);
        let ks_unrel = Keyset::of_page(&order, &r_unrel, true, false);
        assert_eq!(
            inner.step_partner_changes([JoinedPartnerRowChange::Upsert {
                key: (b"u1".to_vec(), b"p1".to_vec()),
                before: PriorRowState::Absent,
                after: Some((Value::Utf8("k999".into()), ks_unrel, PartnerStored::Row(Arc::new(r_unrel)))),
            }]),
            PartnerRepairStep::Quiet,
        );

        // Secondary sort column update on ("dup", "p1") from rank=20 -> rank=5 flips pair order cleanly!
        let r1_fast = mk_partner("dup", "p1", "k1", 5);
        let ks1_fast = Keyset::of_page(&order, &r1_fast, true, false);
        assert_eq!(
            inner.step_partner_changes([JoinedPartnerRowChange::Upsert {
                key: (b"dup".to_vec(), b"p1".to_vec()),
                before: PriorRowState::Known(Some(k1.clone())),
                after: Some((k1.clone(), ks1_fast, PartnerStored::Row(Arc::new(r1_fast)))),
            }]),
            PartnerRepairStep::Repaired,
        );
        assert!(inner.recompute_output(&left_visible).unwrap());
        assert_eq!(inner.current_output().unwrap().pairs[0].1.as_ref().unwrap().place, b"p1");
        assert_eq!(inner.current_output().unwrap().pairs[1].1.as_ref().unwrap().place, b"p2");

        // In-commit replacement at exact fanout cap (delete p2 + insert p3 on k1) succeeds cleanly!
        let r3 = mk_partner("r3", "p1", "k1", 15);
        let ks3 = Keyset::of_page(&order, &r3, true, false);
        assert_eq!(
            inner.step_partner_changes([
                JoinedPartnerRowChange::Delete {
                    key: (b"dup".to_vec(), b"p2".to_vec()),
                    before: PriorRowState::Known(Some(k1.clone())),
                },
                JoinedPartnerRowChange::Upsert {
                    key: (b"r3".to_vec(), b"p1".to_vec()),
                    before: PriorRowState::Absent,
                    after: Some((k1.clone(), ks3, PartnerStored::Row(Arc::new(r3)))),
                },
            ]),
            PartnerRepairStep::Repaired,
        );
        assert!(inner.recompute_output(&left_visible).unwrap());
        assert_eq!(inner.current_output().unwrap().pairs[1].1.as_ref().unwrap().id, b"r3");

        // Adding a 3rd row on k1 exceeds fanout cap=2 -> fails closed with PartnerMutation & zeroes state!
        let r4 = mk_partner("r4", "p1", "k1", 30);
        let ks4 = Keyset::of_page(&order, &r4, true, false);
        assert_eq!(
            inner.step_partner_changes([JoinedPartnerRowChange::Upsert {
                key: (b"r4".to_vec(), b"p1".to_vec()),
                before: PriorRowState::Absent,
                after: Some((k1.clone(), ks4, PartnerStored::Row(Arc::new(r4)))),
            }]),
            PartnerRepairStep::Rebaseline(RefillReason::PartnerMutation),
        );
        assert!(inner.is_poisoned());
        assert_eq!(inner.retained_bytes_dedup_checked(|r| r.held_bytes() as u64).unwrap(), 0);

        // 2. Semi & Anti modes with zero-payload PartnerStored::Marker:
        //    2 -> 1 stays Quiet; 1 -> 0 changes Semi (retracts) and Anti (revives)!
        let mut semi_by_key: BTreeMap<Value, BTreeMap<Keyset, PartnerStored<Arc<Row>>>> = BTreeMap::new();
        semi_by_key.entry(k1.clone()).or_default().insert(ks1.clone(), PartnerStored::Marker);
        semi_by_key.entry(k1.clone()).or_default().insert(ks2.clone(), PartnerStored::Marker);
        let semi_by_row = BTreeMap::from([
            ((b"dup".to_vec(), b"p1".to_vec()), (k1.clone(), ks1.clone())),
            ((b"dup".to_vec(), b"p2".to_vec()), (k1.clone(), ks2.clone())),
        ]);
        let mut semi = MaintainedRankedJoinState::new_repaired(
            partner_table.clone(),
            version(1, 7),
            JoinedMode::Semi,
            4,
            8,
            32,
            &left_visible,
            left_keys.clone(),
            semi_by_key.clone(),
            semi_by_row.clone(),
        )
        .unwrap();
        let mut anti = MaintainedRankedJoinState::new_repaired(
            partner_table,
            version(1, 7),
            JoinedMode::Anti,
            4,
            8,
            32,
            &left_visible,
            left_keys,
            semi_by_key,
            semi_by_row,
        )
        .unwrap();
        assert_eq!(semi.current_output().unwrap().pairs, vec![(0, None)]);
        assert_eq!(semi.current_output().unwrap().omitted, 1);
        assert_eq!(anti.current_output().unwrap().pairs, vec![(1, None)]);
        assert_eq!(anti.current_output().unwrap().omitted, 1);

        // Delete 1 of 2 partners for k1: count 2 -> 1 => BOTH Semi and Anti output unchanged (Quiet)!
        assert_eq!(
            semi.step_partner_changes([JoinedPartnerRowChange::Delete {
                key: (b"dup".to_vec(), b"p1".to_vec()),
                before: PriorRowState::Known(Some(k1.clone())),
            }]),
            PartnerRepairStep::Repaired,
        );
        assert!(!semi.recompute_output(&left_visible).unwrap());
        assert_eq!(
            anti.step_partner_changes([JoinedPartnerRowChange::Delete {
                key: (b"dup".to_vec(), b"p1".to_vec()),
                before: PriorRowState::Known(Some(k1.clone())),
            }]),
            PartnerRepairStep::Repaired,
        );
        assert!(!anti.recompute_output(&left_visible).unwrap());

        // Delete 2nd of 2 partners for k1: count 1 -> 0 => Semi retracts ordinal 0, Anti revives ordinal 0!
        assert_eq!(
            semi.step_partner_changes([JoinedPartnerRowChange::Delete {
                key: (b"dup".to_vec(), b"p2".to_vec()),
                before: PriorRowState::Known(Some(k1.clone())),
            }]),
            PartnerRepairStep::Repaired,
        );
        assert!(semi.recompute_output(&left_visible).unwrap());
        assert!(semi.current_output().unwrap().pairs.is_empty());
        assert_eq!(semi.current_output().unwrap().omitted, 2);

        assert_eq!(
            anti.step_partner_changes([JoinedPartnerRowChange::Delete {
                key: (b"dup".to_vec(), b"p2".to_vec()),
                before: PriorRowState::Known(Some(k1)),
            }]),
            PartnerRepairStep::Repaired,
        );
        assert!(anti.recompute_output(&left_visible).unwrap());
        assert_eq!(anti.current_output().unwrap().pairs, vec![(0, None), (1, None)]);
        assert_eq!(anti.current_output().unwrap().omitted, 0);
    }
}
