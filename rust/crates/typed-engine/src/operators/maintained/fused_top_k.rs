//! Exact multi-component fused (RRF) incremental maintenance and partner-aware
//! ranked-join guard.
//!
//! * [`MaintainedExactFusedTopK`] composes `2..=MAX_FUSE_COMPONENTS` exact vector, text or spatial distance
//!   leg maintainers, each tracking its certified top-`MAX_FUSE_WINDOW` (`128`) window
//!   with lookahead. Approximate or router-dependent legs are excluded by
//!   [`super::top_k::classify_ranked_maintenance`] (`RecomputeOnly` / `WakeOnlyWitness`).
//! * Whenever any leg changes its top-128 window, exact weighted reciprocal-rank scores
//!   ([`rtdb_typed_model::query::fusion_score`]), `require_all`, cross-component vector
//!   `within` ceilings, and `RankOrder::Fused` tie-breaking (`score desc, table asc,
//!   place asc, id asc`) are recomputed over the certified legs — never applying stale
//!   per-row RRF deltas when a rank shift moves lower-ranked rows (`C06-2`).
//! * If ANY leg requires refill (`LookaheadExhausted`, `CorpusStatsDrifted`,
//!   `IndexVersionChanged`, `ErasureInvalidated`, `MissingPriorImage`, `MemoryBound`,
//!   etc.) or components disagree on a row image, the entire fused operator zeroes all
//!   retained state, poisons, and returns [`FusedTopKStep::NeedsRefill`].
//! * [`MaintainedRankedJoinState`] keeps the partners of a `Ranked::Joined` watch, or, where they do not fit, only the join
//!   keys of the left candidates: then a partner change that may touch the answer asks for a refill (`C06-2`).

use rtdb_typed_model::{
    filter::Keyset, maintained::top_k::RankedIndexVersion, model::{F64, TableName, Value},
    query::{
        equijoin::Mode, fuse::valid_weights, fusion_score, ranked::fused_order, ComponentRanks, MAX_FUSE_COMPONENTS,
        MAX_FUSE_WINDOW, Rank,
    },
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use rtdb_typed_model::operators::query::tuple_expr::WrittenValue;

pub use super::joined_page::PartnerStored;
use super::{
    byte_sums::{sum_bytes, times}, fused_top_k_step, joined_buckets::bucket_page, joined_page::JoinedPage,
    text_top_k::{MaintainedExactTextTopK, TextRowAnalysis},
    top_k::{
        ranked_index_bytes, ExactVectorCounter, MaintainedTopK, PriorRowState, RankedRowChange, RankedRowKey,
        RefillReason, TopKChange,
    },
    vector_top_k::{MaintainedExactVectorTopK, VectorRowState},
};

/// One exact ranked window inside [`MaintainedExactFusedTopK`].
pub enum FusedLegKind<R> {
    Vector(MaintainedExactVectorTopK<R>),
    Text(MaintainedExactTextTopK<R>),
    Spatial {
        index_version: RankedIndexVersion,
        operator: MaintainedTopK<Rank, RankedRowKey, R>,
    },
}

impl<R: Clone + PartialEq> FusedLegKind<R> {
    pub fn limit(&self) -> usize {
        match self {
            Self::Vector(v) => v.limit(),
            Self::Text(t) => t.limit(),
            Self::Spatial { operator, .. } => operator.limit(),
        }
    }

    pub fn retained_bytes(&self) -> u64 {
        match self {
            Self::Vector(v) => v.retained_bytes(),
            Self::Text(t) => t.retained_bytes(),
            Self::Spatial { operator, .. } => operator.retained_bytes(),
        }
    }

    pub fn is_complete(&self) -> bool {
        match self {
            Self::Vector(v) => v.is_complete(),
            Self::Text(t) => t.is_complete(),
            Self::Spatial { operator, .. } => operator.is_complete(),
        }
    }

    pub fn is_poisoned(&self) -> bool {
        match self {
            Self::Vector(v) => v.is_poisoned(),
            Self::Text(t) => t.is_poisoned(),
            Self::Spatial { operator, .. } => operator.is_poisoned(),
        }
    }

    pub fn truncated(&self) -> bool {
        match self {
            Self::Vector(v) => v.truncated(),
            Self::Text(t) => t.truncated(),
            Self::Spatial { operator, .. } => operator.truncated(),
        }
    }

    pub fn served(&self) -> Option<ExactVectorCounter> {
        match self {
            Self::Vector(v) => Some(v.counter()),
            Self::Text(_) | Self::Spatial { .. } => None,
        }
    }

    pub fn snapshot(&self) -> Vec<(RankedRowKey, F64, R)> {
        match self {
            Self::Vector(v) => v.snapshot(),
            Self::Text(t) => t.snapshot(),
            Self::Spatial { operator, .. } => operator.top_entries()
                .map(|(key, rank, row)| (key.clone(), rank.score, row.clone())).collect(),
        }
    }

    pub fn check_index_version(&mut self, current: &RankedIndexVersion) -> Result<(), RefillReason> {
        match self {
            Self::Vector(v) => v.check_index_version(current),
            Self::Text(t) => t.check_index_version(current),
            Self::Spatial { index_version, operator } =>
                super::ranked_state::check_spatial_versions(operator, index_version, std::slice::from_ref(current)),
        }
    }

    pub fn invalidate_with(&mut self, reason: RefillReason) {
        match self {
            Self::Vector(v) => v.invalidate_with(reason),
            Self::Text(t) => t.invalidate_with(reason),
            Self::Spatial { operator, .. } => operator.invalidate_with(reason),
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
    Vector(Vec<RankedRowChange<VectorRowState, R>>),
    Text(Vec<RankedRowChange<TextRowAnalysis, R>>),
    Spatial(Vec<TopKChange<Rank, RankedRowKey, R>>),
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
    /// The fused window before and after `require_all`, overall `truncated`, and all per-leg `truncated`/`served` are unchanged.
    Quiet,
    /// The fused window before or after `require_all`, `truncated`, or any component's `truncated`/`served` changed.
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
    /// Post-`require_all` visible fused hits.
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
        if !fused_top_k_step::fused_seed_bounds_valid(
            legs.len(), limit, MAX_FUSE_COMPONENTS, MAX_FUSE_WINDOW as usize,
        ) {
            return Err(RefillReason::InvalidSeed);
        }
        if !valid_weights(legs.iter().map(|leg| leg.weight))
            || legs.iter().any(|leg| !fused_top_k_step::fused_leg_seed_valid(
                leg.kind.limit(), MAX_FUSE_WINDOW as usize, leg.kind.is_poisoned(),
            ))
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

    pub fn all_legs_complete(&self) -> bool {
        fused_top_k_step::fused_all_legs_complete_flag(
            self.poisoned.is_some(),
            self.legs.iter().all(|leg| leg.kind.is_complete()),
        )
    }

    pub fn is_poisoned(&self) -> bool { self.poisoned.is_some() }

    pub fn retained_bytes(&self) -> u64 {
        self.legs.iter().fold(0u64, |acc, leg| acc.saturating_add(leg.kind.retained_bytes()))
    }

    /// Checked total retained bytes across all component legs plus both materialized fused
    /// snapshots (`current_window` and `current_top`) without cloning rows (`F10-03`).
    #[cfg(test)]
    pub fn retained_bytes_checked<F>(&self, measure_bytes: F) -> Result<u64, RefillReason>
    where
        F: Fn(&RankedRowKey, &F64, &R) -> u64,
    {
        if self.poisoned.is_some() {
            return Ok(0);
        }
        let held = |entry: &FusedTopEntry<R>| measure_bytes(&(entry.id.clone(), entry.place.clone()), &entry.score, &entry.row);
        let mut total = sum_bytes(&[
            entries_bytes(&self.current_window, |entry| Ok(held(entry)))?,
            entries_bytes(&self.current_top, |entry| Ok(held(entry)))?,
        ])?;
        for leg in &self.legs { total = sum_bytes(&[total, leg.kind.retained_bytes()])?; }
        Ok(total)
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
        entries_bytes(&self.current_window, |entry| {
            Ok(measure_bytes(&(entry.id.clone(), entry.place.clone()), &entry.score, &entry.row))
        })
    }

    /// True iff pre-`require_all` fused candidates exceeded `limit`.
    pub fn pre_require_all_truncated(&self) -> bool {
        fused_top_k_step::fused_truncated_flag(self.poisoned.is_some(), self.current_truncated)
    }

    pub fn truncated(&self) -> bool {
        self.pre_require_all_truncated()
    }

    pub fn leg_truncated(&self) -> &[bool] { &self.current_leg_truncated }

    pub fn leg_served(&self) -> &[Option<ExactVectorCounter>] { &self.current_leg_served }

    /// The spatial window checks prior row presence before a batch changes any leg.
    pub(super) fn spatial_window(&self, slot: usize) -> Result<&MaintainedTopK<Rank, RankedRowKey, R>, RefillReason> {
        match self.legs.get(slot).map(|leg| &leg.kind) {
            Some(FusedLegKind::Spatial { operator, .. }) => Ok(operator),
            _ => Err(RefillReason::InvalidSeed),
        }
    }

    /// Visit every resident row across all legs without cloning.
    pub fn visit_resident_rows(&self, mut visit: impl FnMut(&TableName, &R)) {
        if self.is_poisoned() {
            return;
        }
        for leg in &self.legs {
            let mut emit = |row: &R| visit(&leg.table, row);
            match &leg.kind {
                FusedLegKind::Vector(v) => v.resident_entries().for_each(|(_, _, row)| emit(row)),
                FusedLegKind::Spatial { operator, .. } => operator.resident_entries().for_each(|(_, _, row)| emit(row)),
                FusedLegKind::Text(t) => t.resident_entries().for_each(|(_, _, row)| emit(row)),
            }
        }
    }

    pub fn check_leg_versions(&mut self, versions: &[RankedIndexVersion]) -> Result<(), RefillReason> {
        if self.poisoned.is_some() {
            return Err(RefillReason::Poisoned);
        }
        if !fused_top_k_step::fused_leg_count_matches(versions.len(), self.legs.len()) {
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
        if !fused_top_k_step::fused_leg_count_matches(leg_changes.len(), self.legs.len()) {
            self.invalidate_with(RefillReason::InvalidSeed);
            return FusedTopKStep::NeedsRefill(RefillReason::InvalidSeed);
        }
        let needs_recompute = match step_all_fused_legs(&mut self.legs, leg_changes, &measure_bytes) {
            Ok(flag) => flag,
            Err(reason) => {
                self.invalidate_with(reason);
                return FusedTopKStep::NeedsRefill(reason);
            }
        };
        if !needs_recompute {
            return FusedTopKStep::Quiet;
        }
        self.finish_fused_recompute(&within_ceilings)
    }

    fn finish_fused_recompute<C>(&mut self, within_ceilings: &C) -> FusedTopKStep<R>
    where
        C: Fn(&TableName, &R) -> Result<bool, RefillReason>,
    {
        let next = match recompute_fused(self.limit, self.require_all, &self.legs, within_ceilings) {
            Ok(result) => result,
            Err(reason) => {
                self.invalidate_with(reason);
                return FusedTopKStep::NeedsRefill(reason);
            }
        };
        if self.fused_snapshot_unchanged(&next) {
            return FusedTopKStep::Quiet;
        }
        let (next_window, next_top, next_truncated, next_leg_truncated, next_leg_served) = next;
        self.current_window = next_window;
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

    fn fused_snapshot_unchanged(&self, next: &FusedSnapshot<R>) -> bool {
        next.0 == self.current_window
            && next.1 == self.current_top
            && next.2 == self.current_truncated
            && next.3 == self.current_leg_truncated
            && next.4 == self.current_leg_served
    }
}

fn step_all_fused_legs<R: Clone + PartialEq, M: Fn(&RankedRowKey, &F64, &R) -> u64>(
    legs: &mut [FusedLeg<R>],
    leg_changes: Vec<FusedLegChange<R>>,
    measure_bytes: &M,
) -> Result<bool, RefillReason> {
    let mut any_leg_changed = false;
    let mut any_ceiling_batch = false;
    for (leg, changes) in legs.iter_mut().zip(leg_changes) {
        let (changed, ceiling) = step_one_fused_leg(leg, changes, measure_bytes)?;
        any_leg_changed |= changed;
        any_ceiling_batch |= ceiling;
    }
    Ok(fused_top_k_step::fused_batch_needs_recompute(any_leg_changed, any_ceiling_batch))
}

fn step_one_fused_leg<R: Clone + PartialEq, M: Fn(&RankedRowKey, &F64, &R) -> u64>(
    leg: &mut FusedLeg<R>,
    changes: FusedLegChange<R>,
    measure_bytes: &M,
) -> Result<(bool, bool), RefillReason> {
    match (&mut leg.kind, changes) {
        (FusedLegKind::Vector(vec_op), FusedLegChange::Vector(batch)) => {
            let ceiling = fused_top_k_step::ceiling_batch(leg.has_vector_ceiling, batch.len());
            Ok((vec_op.apply_batch(batch, measure_bytes).into_changed()?, ceiling))
        }
        (FusedLegKind::Spatial { operator, .. }, FusedLegChange::Spatial(batch)) => {
            let step = operator.apply_batch(batch, |key, rank, row| measure_bytes(key, &rank.score, row));
            Ok((step.into_changed()?, false))
        }
        (FusedLegKind::Text(text_op), FusedLegChange::Text(batch)) => {
            Ok((text_op.apply_batch(batch, measure_bytes).into_changed()?, false))
        }
        _ => Err(RefillReason::InvalidSeed),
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
        let mut shared = SharedPayloads::default();
        let mut total = 0;
        for leg in &self.legs {
            let (index, sharing) = match &leg.kind {
                FusedLegKind::Vector(v) => (
                    ranked_index_bytes(v.resident_entries(), v.cutoff())?,
                    shared.of_leg(v.resident_entries().map(|(_, _, row)| row), &payload_bytes)?,
                ),
                FusedLegKind::Spatial { operator, .. } => (
                    ranked_index_bytes(operator.resident_entries(), operator.cutoff())?,
                    shared.of_leg(operator.resident_entries().map(|(_, _, row)| row), &payload_bytes)?,
                ),
                FusedLegKind::Text(t) => (
                    sum_bytes(&[
                        ranked_index_bytes(t.resident_entries(), t.cutoff())?,
                        std::mem::size_of_val(t.statistics().frequencies.as_slice()) as u64,
                    ])?,
                    shared.of_leg(t.resident_entries().map(|(_, _, row)| row), &payload_bytes)?,
                ),
            };
            let own = fused_top_k_step::fused_leg_own_bytes(leg.kind.retained_bytes(), sharing.repeated);
            total = sum_bytes(&[total, index, own, sharing.blocks])?;
        }
        for entries in [&self.current_window, &self.current_top] {
            let bytes = entries_bytes(entries, |entry| {
                sum_bytes(&[entry.id.len() as u64, entry.place.len() as u64, shared.charge(&entry.row, &payload_bytes)?])
            })?;
            total = sum_bytes(&[total, bytes])?;
        }
        Ok(total)
    }
}

/// The two reference counts of an `Arc` allocation.
const ARC_BLOCK_BYTES: u64 = 16;

/// The payloads that a count has already charged, by the address of their allocation.
#[derive(Default)]
struct SharedPayloads(BTreeSet<usize>);

/// What sharing changes in the count of one leg, which charges every payload in full.
struct LegSharing {
    /// The payloads that an earlier part of the count has charged.
    repeated: u64,
    /// The allocation blocks of the payloads that this leg charges first.
    blocks: u64,
}

impl SharedPayloads {
    fn is_first<T>(&mut self, row: &Arc<T>) -> bool { self.0.insert(Arc::as_ptr(row) as usize) }

    /// The payload and its block where the count meets it first, and nothing after that.
    fn charge<T>(&mut self, row: &Arc<T>, payload_bytes: impl Fn(&T) -> u64) -> Result<u64, RefillReason> {
        if self.is_first(row) { sum_bytes(&[ARC_BLOCK_BYTES, payload_bytes(row.as_ref())]) } else { Ok(0) }
    }

    fn of_leg<'a, T: 'a>(
        &mut self, rows: impl Iterator<Item = &'a Arc<T>>, payload_bytes: impl Fn(&T) -> u64,
    ) -> Result<LegSharing, RefillReason> {
        let mut sharing = LegSharing { repeated: 0, blocks: 0 };
        for row in rows {
            if self.is_first(row) {
                sharing.blocks = sum_bytes(&[sharing.blocks, ARC_BLOCK_BYTES])?;
            } else {
                sharing.repeated = sum_bytes(&[sharing.repeated, payload_bytes(row.as_ref())])?;
            }
        }
        Ok(sharing)
    }
}

/// The slots, table names and ranks of `entries`, with what `row` says that each row holds.
fn entries_bytes<R>(
    entries: &[FusedTopEntry<R>], mut row: impl FnMut(&FusedTopEntry<R>) -> Result<u64, RefillReason>,
) -> Result<u64, RefillReason> {
    let slot = std::mem::size_of::<FusedTopEntry<R>>() as u64;
    let rank = std::mem::size_of::<Option<u32>>() as u64;
    let mut total = 0;
    for entry in entries {
        total = sum_bytes(&[
            total, slot, entry.table.schema.len() as u64, entry.table.name.len() as u64,
            times(entry.ranks.len() as u64, rank)?, row(entry)?,
        ])?;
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

type FusedCandidates<R> = BTreeMap<(TableName, Vec<u8>, Vec<u8>), (R, ComponentRanks)>;

fn recompute_fused<R: Clone + PartialEq>(
    limit: usize,
    require_all: bool,
    legs: &[FusedLeg<R>],
    within_ceilings: &impl Fn(&TableName, &R) -> Result<bool, RefillReason>,
) -> Result<FusedSnapshot<R>, RefillReason> {
    let (candidates, leg_truncated, leg_served) = collect_fused_candidates(legs)?;
    let mut ranked = score_fused_candidates(candidates, legs, within_ceilings)?;
    ranked.sort_by(|left, right| {
        fused_order(left.score, Some(&left.table), &left.place, &left.id)
            .cmp(&fused_order(right.score, Some(&right.table), &right.place, &right.id))
    });
    // Truncate to `limit` BEFORE applying `require_all`, matching `fuse_rank`.
    let pre_require_all_truncated = fused_top_k_step::fused_window_truncated(ranked.len(), limit);
    ranked.truncate(limit);
    let visible = filter_visible_fused_entries(&ranked, require_all);
    Ok((ranked, visible, pre_require_all_truncated, leg_truncated, leg_served))
}

fn collect_fused_candidates<R: Clone + PartialEq>(
    legs: &[FusedLeg<R>],
) -> Result<(FusedCandidates<R>, Vec<bool>, Vec<Option<ExactVectorCounter>>), RefillReason> {
    let mut leg_truncated = Vec::with_capacity(legs.len());
    let mut leg_served = Vec::with_capacity(legs.len());
    let mut candidates: FusedCandidates<R> = BTreeMap::new();
    for (leg_index, leg) in legs.iter().enumerate() {
        leg_truncated.push(leg.kind.truncated());
        leg_served.push(leg.kind.served());
        record_leg_candidates(leg, leg_index, legs.len(), &mut candidates)?;
    }
    Ok((candidates, leg_truncated, leg_served))
}

fn record_leg_candidates<R: Clone + PartialEq>(
    leg: &FusedLeg<R>,
    leg_index: usize,
    leg_count: usize,
    candidates: &mut FusedCandidates<R>,
) -> Result<(), RefillReason> {
    for (position, ((id, place), _, row)) in leg.kind.snapshot().into_iter().enumerate() {
        let key = (leg.table.clone(), place, id);
        let (_, ranks) = match candidates.entry(key) {
            std::collections::btree_map::Entry::Vacant(slot) => slot.insert((row, vec![None; leg_count])),
            std::collections::btree_map::Entry::Occupied(slot) => {
                if slot.get().0 != row { return Err(RefillReason::FusedRankShift); }
                slot.into_mut()
            }
        };
        if leg.weight.0 > 0.0 {
            let rank = fused_top_k_step::fused_leg_position_rank(position).ok_or(RefillReason::FusedRankShift)?;
            *ranks.get_mut(leg_index).ok_or(RefillReason::FusedRankShift)? = Some(rank);
        }
    }
    Ok(())
}

fn score_fused_candidates<R: Clone + PartialEq>(
    candidates: FusedCandidates<R>,
    legs: &[FusedLeg<R>],
    within_ceilings: &impl Fn(&TableName, &R) -> Result<bool, RefillReason>,
) -> Result<Vec<FusedTopEntry<R>>, RefillReason> {
    let mut ranked = Vec::with_capacity(candidates.len());
    for ((table, place, id), (row, ranks)) in candidates {
        if !within_ceilings(&table, &row)? { continue; }
        let Some(score) = fusion_score(legs.iter().zip(&ranks).map(|(leg, rank)| (leg.weight, *rank))) else {
            continue;
        };
        ranked.push(FusedTopEntry { table, place, id, score, ranks, row });
    }
    Ok(ranked)
}

fn filter_visible_fused_entries<R: Clone>(ranked: &[FusedTopEntry<R>], require_all: bool) -> Vec<FusedTopEntry<R>> {
    if require_all {
        ranked.iter().filter(|entry| !entry.ranks.iter().any(Option::is_none)).cloned().collect()
    } else {
        ranked.to_vec()
    }
}

/// Default upper bound on cached partner rows per resident left join key.
pub const DEFAULT_MAX_PARTNER_FANOUT_PER_KEY: usize = 64;
/// Default upper bound on total cached partner rows across all resident left join keys.
pub const DEFAULT_MAX_TOTAL_PARTNER_ROWS: usize = 512;

/// One partner-table row mutation with full before/after evidence at the same admitted cut.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JoinedPartnerRowChange<R> {
    Upsert {
        key: RankedRowKey,
        before: PriorRowState<Option<WrittenValue>>,
        after: Option<(WrittenValue, PartnerPlace, PartnerStored<R>)>,
    },
    Delete {
        key: RankedRowKey,
        before: PriorRowState<Option<WrittenValue>>,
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

/// Where a partner stands among those of its join key: the values of its position, compared in turn. A view caches partners
/// only where each key of their order ascends, so this is that order.
pub type PartnerPlace = Vec<WrittenValue>;

/// Refuses a position that holds a value without an order. No partner order names such a column.
pub(crate) fn partner_place(position: Keyset) -> Result<PartnerPlace, RefillReason> {
    position.0.into_iter().map(|value| WrittenValue::of(value).map_err(|_| RefillReason::InvalidSeed)).collect()
}

pub(crate) fn keyset_held_bytes(keyset: &Keyset) -> Result<u64, RefillReason> { position_bytes(keyset.0.iter()) }

fn position_bytes<'a>(values: impl Iterator<Item = &'a Value>) -> Result<u64, RefillReason> {
    let mut total = std::mem::size_of::<Vec<Value>>() as u64;
    for value in values { total = sum_bytes(&[total, value.held_bytes() as u64])?; }
    Ok(total)
}

/// Bounded partner index and local repair state machine for `Ranked::Joined`.
///
/// * When `partner_complete == true` (complete untruncated left ranking plus bounded partner
///   index seeded within `max_partner_fanout_per_key` and `max_total_partner_rows`), applies
///   partner mutations locally in exact right-index order and preserves multi-place
///   row identity `(id, place)`.
/// * When `partner_complete == false`, it holds no partner. A partner change whose key, before or after, is that of a left
///   candidate asks for a refill, and so does every change while the left ranking is not complete.
pub struct MaintainedRankedJoinState<R> {
    right_table: TableName,
    right_version: RankedIndexVersion,
    mode: Mode,
    pair_limit: usize,
    max_partner_fanout_per_key: usize,
    max_total_partner_rows: usize,
    left_complete: bool,
    partner_complete: bool,
    left_keys: BTreeSet<WrittenValue>,
    partners_by_key: BTreeMap<WrittenValue, BTreeMap<PartnerPlace, PartnerStored<R>>>,
    by_row: BTreeMap<RankedRowKey, (WrittenValue, PartnerPlace)>,
    current_output: Option<ComputedJoinOutput<R>>,
    poisoned: Option<RefillReason>,
}

impl<R: Clone + PartialEq> MaintainedRankedJoinState<R> {
    #[allow(clippy::too_many_arguments)]
    pub fn new_guard_only(
        right_table: TableName,
        right_version: RankedIndexVersion,
        mode: Mode,
        pair_limit: usize,
        max_partner_fanout_per_key: usize,
        max_total_partner_rows: usize,
        left_complete: bool,
        left_keys: BTreeSet<WrittenValue>,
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
        mode: Mode,
        pair_limit: usize,
        max_partner_fanout_per_key: usize,
        max_total_partner_rows: usize,
        left_visible_keys: &[Option<WrittenValue>],
        left_keys: BTreeSet<WrittenValue>,
        partners_by_key: BTreeMap<WrittenValue, BTreeMap<PartnerPlace, PartnerStored<R>>>,
        by_row: BTreeMap<RankedRowKey, (WrittenValue, PartnerPlace)>,
    ) -> Result<Self, RefillReason> {
        if !fused_top_k_step::partner_seed_bounds_valid(
            pair_limit, max_partner_fanout_per_key, max_total_partner_rows, by_row.len(),
        ) {
            return Err(RefillReason::InvalidSeed);
        }
        validate_partner_buckets(&left_keys, &partners_by_key, max_partner_fanout_per_key, by_row.len())?;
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

    pub fn mode(&self) -> Mode { self.mode }

    pub fn is_left_complete(&self) -> bool { self.left_complete }

    pub fn is_partner_complete(&self) -> bool { self.poisoned.is_none() && self.partner_complete }

    pub fn is_poisoned(&self) -> bool { self.poisoned.is_some() }

    pub fn left_keys(&self) -> &BTreeSet<WrittenValue> { &self.left_keys }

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

    pub fn update_guard_left_keys(&mut self, left_complete: bool, left_keys: BTreeSet<WrittenValue>) {
        if fused_top_k_step::partner_guard_can_update(self.poisoned.is_some(), self.partner_complete) {
            self.left_complete = left_complete;
            self.left_keys = left_keys;
        }
    }

    /// Drop cached keys and partner rows that are no longer referenced by any left hit.
    pub fn prune_unused_left_keys(&mut self, active_keys: &BTreeSet<WrittenValue>) {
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
    pub fn recompute_output(&mut self, left_visible_keys: &[Option<WrittenValue>]) -> Result<bool, RefillReason> {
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
        let consolidated = consolidate_partner_changes(changes);
        if consolidated.is_empty() {
            return PartnerRepairStep::Quiet;
        }
        if !self.left_complete {
            self.invalidate_with(RefillReason::PartnerMutation);
            return PartnerRepairStep::Rebaseline(RefillReason::PartnerMutation);
        }
        if !self.partner_complete {
            return self.step_guard_only_partner_changes(consolidated);
        }
        self.step_repaired_partner_changes(consolidated)
    }

    fn step_guard_only_partner_changes(&mut self, consolidated: ConsolidatedPartnerMap<R>) -> PartnerRepairStep {
        for (_, (before, after)) in consolidated {
            if let Some(reason) = guard_partner_change_refill(&self.left_keys, before, after.as_ref().map(|(k, _, _)| k)) {
                self.invalidate_with(reason);
                return PartnerRepairStep::Rebaseline(reason);
            }
        }
        PartnerRepairStep::Quiet
    }

    fn step_repaired_partner_changes(&mut self, consolidated: ConsolidatedPartnerMap<R>) -> PartnerRepairStep {
        // Phase 0: verify complete prior-image consistency before mutating any state.
        if let Err(reason) = verify_partner_prior_images(&self.left_keys, &self.by_row, &consolidated) {
            self.invalidate_with(reason);
            return PartnerRepairStep::Rebaseline(reason);
        }
        // Phase 1: remove all retracted/replaced cached partner rows first so in-commit
        // replacements at the fanout/total ceiling free their slots before Phase 2.
        let mut touched_cached = self.retract_cached_partners(consolidated.keys());
        // Phase 2: insert all post-commit matching partner rows within bounded fanout & total caps.
        match self.insert_cached_partners(consolidated) {
            Ok(inserted) => {
                touched_cached |= inserted;
                if touched_cached { PartnerRepairStep::Repaired } else { PartnerRepairStep::Quiet }
            }
            Err(reason) => {
                self.invalidate_with(reason);
                PartnerRepairStep::Rebaseline(reason)
            }
        }
    }

    fn retract_cached_partners<'a>(&mut self, keys: impl Iterator<Item = &'a RankedRowKey>) -> bool {
        let mut touched = false;
        for row_key in keys {
            if let Some((old_k, old_ks)) = self.by_row.remove(row_key) {
                touched = true;
                remove_partner_from_bucket(&mut self.partners_by_key, &old_k, &old_ks);
            }
        }
        touched
    }

    fn insert_cached_partners(&mut self, consolidated: ConsolidatedPartnerMap<R>) -> Result<bool, RefillReason> {
        let mut touched = false;
        for (row_key, (_, after)) in consolidated {
            let Some((new_k, new_ks, stored)) = after else { continue; };
            if !self.left_keys.contains(&new_k) { continue; }
            touched = true;
            let current_fanout = self.partners_by_key.get(&new_k).map_or(0, BTreeMap::len);
            if !fused_top_k_step::partner_can_insert_row(
                self.by_row.len(), self.max_total_partner_rows, current_fanout, self.max_partner_fanout_per_key,
            ) {
                return Err(RefillReason::PartnerMutation);
            }
            let bucket = self.partners_by_key.entry(new_k.clone()).or_default();
            if bucket.insert(new_ks.clone(), stored).is_some() {
                return Err(RefillReason::InvalidSeed);
            }
            self.by_row.insert(row_key, (new_k, new_ks));
        }
        Ok(touched)
    }
}

type ConsolidatedPartnerMap<R> = BTreeMap<
    RankedRowKey,
    (PriorRowState<Option<WrittenValue>>, Option<(WrittenValue, PartnerPlace, PartnerStored<R>)>),
>;

fn validate_partner_buckets<R>(
    left_keys: &BTreeSet<WrittenValue>,
    partners_by_key: &BTreeMap<WrittenValue, BTreeMap<PartnerPlace, PartnerStored<R>>>,
    max_partner_fanout_per_key: usize,
    expected_rows: usize,
) -> Result<(), RefillReason> {
    let mut bucket_total = 0usize;
    for (k, bucket) in partners_by_key {
        if !fused_top_k_step::partner_bucket_seed_valid(
            left_keys.contains(k), bucket.len(), max_partner_fanout_per_key,
        ) {
            return Err(RefillReason::InvalidSeed);
        }
        bucket_total = fused_top_k_step::partner_bucket_total_next(bucket_total, bucket.len())
            .ok_or(RefillReason::InvalidSeed)?;
    }
    if bucket_total != expected_rows {
        return Err(RefillReason::InvalidSeed);
    }
    Ok(())
}

fn consolidate_partner_changes<R>(
    changes: impl IntoIterator<Item = JoinedPartnerRowChange<R>>,
) -> ConsolidatedPartnerMap<R> {
    let mut consolidated: ConsolidatedPartnerMap<R> = BTreeMap::new();
    for change in changes {
        let (key, before, after) = match change {
            JoinedPartnerRowChange::Upsert { key, before, after } => (key, before, after),
            JoinedPartnerRowChange::Delete { key, before } => (key, before, None),
        };
        match consolidated.get_mut(&key) {
            Some((_, final_after)) => *final_after = after,
            None => { consolidated.insert(key, (before, after)); }
        }
    }
    consolidated
}

fn guard_partner_change_refill(
    left_keys: &BTreeSet<WrittenValue>,
    before: PriorRowState<Option<WrittenValue>>,
    after_key: Option<&WrittenValue>,
) -> Option<RefillReason> {
    match before {
        PriorRowState::Unknown => return Some(RefillReason::MissingPriorImage),
        PriorRowState::Known(Some(old_k)) if left_keys.contains(&old_k) => {
            return Some(RefillReason::PartnerMutation);
        }
        PriorRowState::Absent | PriorRowState::Known(_) => {}
    }
    if after_key.is_some_and(|new_k| left_keys.contains(new_k)) {
        return Some(RefillReason::PartnerMutation);
    }
    None
}

fn verify_partner_prior_images<R>(
    left_keys: &BTreeSet<WrittenValue>,
    by_row: &BTreeMap<RankedRowKey, (WrittenValue, PartnerPlace)>,
    consolidated: &ConsolidatedPartnerMap<R>,
) -> Result<(), RefillReason> {
    for (row_key, (before, _)) in consolidated {
        verify_one_partner_prior(left_keys, by_row, row_key, before)?;
    }
    Ok(())
}

fn verify_one_partner_prior(
    left_keys: &BTreeSet<WrittenValue>,
    by_row: &BTreeMap<RankedRowKey, (WrittenValue, PartnerPlace)>,
    row_key: &RankedRowKey,
    before: &PriorRowState<Option<WrittenValue>>,
) -> Result<(), RefillReason> {
    match before {
        PriorRowState::Unknown => Err(RefillReason::MissingPriorImage),
        PriorRowState::Known(Some(old_k)) if left_keys.contains(old_k) => {
            match by_row.get(row_key) {
                Some((stored_k, _)) if stored_k == old_k => Ok(()),
                _ => Err(RefillReason::MissingPriorImage),
            }
        }
        PriorRowState::Absent | PriorRowState::Known(_) => {
            if by_row.contains_key(row_key) { Err(RefillReason::MissingPriorImage) } else { Ok(()) }
        }
    }
}

fn remove_partner_from_bucket<R>(
    partners_by_key: &mut BTreeMap<WrittenValue, BTreeMap<PartnerPlace, PartnerStored<R>>>,
    old_k: &WrittenValue,
    old_ks: &PartnerPlace,
) {
    if let Some(bucket) = partners_by_key.get_mut(old_k) {
        bucket.remove(old_ks);
        if bucket.is_empty() {
            partners_by_key.remove(old_k);
        }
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
        let mut shared = SharedPayloads::default();
        let left_bytes = left_keys_bytes(&self.left_keys)?;
        let partners_bytes = partners_buckets_bytes(&self.partners_by_key, &mut shared, &payload_bytes)?;
        let by_row_bytes = partner_by_row_bytes(&self.by_row)?;
        let output_bytes = joined_output_bytes(self.current_output.as_ref(), &mut shared, &payload_bytes)?;
        sum_bytes(&[left_bytes, partners_bytes, by_row_bytes, output_bytes])
    }
}

fn left_keys_bytes(left_keys: &BTreeSet<WrittenValue>) -> Result<u64, RefillReason> {
    let mut total = 0;
    for value in left_keys {
        total = sum_bytes(&[total, value.as_value().held_bytes() as u64, 32])?;
    }
    Ok(total)
}

fn partners_buckets_bytes<T>(
    partners_by_key: &BTreeMap<WrittenValue, BTreeMap<PartnerPlace, PartnerStored<Arc<T>>>>,
    shared: &mut SharedPayloads,
    payload_bytes: &impl Fn(&T) -> u64,
) -> Result<u64, RefillReason> {
    let mut total = 0;
    for (key, bucket) in partners_by_key {
        total = sum_bytes(&[total, key.as_value().held_bytes() as u64, 64])?;
        for (order, stored) in bucket {
            let payload = match stored {
                PartnerStored::Row(row) => shared.charge(row, payload_bytes)?,
                PartnerStored::Marker => 0,
            };
            total = sum_bytes(&[total, position_bytes(order.iter().map(WrittenValue::as_value))?, 64, payload])?;
        }
    }
    Ok(total)
}

fn partner_by_row_bytes(
    by_row: &BTreeMap<RankedRowKey, (WrittenValue, PartnerPlace)>,
) -> Result<u64, RefillReason> {
    let mut total = 0;
    for ((id, place), (key, order)) in by_row {
        total = sum_bytes(&[
            total, id.len() as u64, place.len() as u64, key.as_value().held_bytes() as u64,
            position_bytes(order.iter().map(WrittenValue::as_value))?, 64,
        ])?;
    }
    Ok(total)
}

fn joined_output_bytes<T>(
    output: Option<&ComputedJoinOutput<Arc<T>>>,
    shared: &mut SharedPayloads,
    payload_bytes: &impl Fn(&T) -> u64,
) -> Result<u64, RefillReason> {
    let Some(output) = output else { return Ok(0); };
    let slot = std::mem::size_of::<(usize, Option<Arc<T>>)>() as u64;
    let mut total = 0;
    for (_, right) in &output.pairs {
        let payload = match right {
            Some(row) => shared.charge(row, payload_bytes)?,
            None => 0,
        };
        total = sum_bytes(&[total, slot, payload])?;
    }
    Ok(total)
}

/// Deterministic joined output calculation by [`bucket_page`], matching `rtdb_typed_model::operators::query::equijoin::page` (`Inner`, `Left`, `Semi`, `Anti`, `omitted`, `has_more`).
pub fn compute_joined_pairs<R: Clone>(
    mode: Mode,
    pair_limit: usize,
    left_visible_keys: &[Option<WrittenValue>],
    partners_by_key: &BTreeMap<WrittenValue, BTreeMap<PartnerPlace, PartnerStored<R>>>,
) -> Result<ComputedJoinOutput<R>, RefillReason> {
    // A left row without a join key has no partners.
    let buckets: Vec<_> = left_visible_keys.iter().map(|key| partners_by_key.get(key.as_ref()?)).collect();
    let JoinedPage { pairs, omitted, has_more } =
        bucket_page(mode, pair_limit, &buckets).ok_or(RefillReason::InvalidSeed)?;
    let pairs = pairs.into_iter().map(|(left, right)| (left, right.cloned())).collect();
    Ok(ComputedJoinOutput { pairs, omitted, has_more })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_typed_model::{maintained::text_top_k::TextCorpusMode, model::{F32, Row, ValidTime}};
    use crate::operators::maintained::text_top_k::{analyze_text_row, TextTermSpec};
    use crate::operators::maintained::vector_top_k::exact_cosine_distance;
    use rtdb_text::{Analyzer, query::Query, score::stability::TextStatistics};

    fn text_key(text: &str) -> WrittenValue { WrittenValue::of(Value::Utf8(text.to_owned())).unwrap() }

    fn place_of(order: &[rtdb_typed_model::filter::OrderKey], row: &Row) -> PartnerPlace {
        partner_place(Keyset::of_page(order, row, true, false)).unwrap()
    }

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
        (row.key.suffix.len() + row.key.prefix.len() + row.columns.len() * 32) as u64
    }

    fn mk_doc(id: &str, place: &str, body: &str, vec: Option<&[f32]>) -> Row {
        let mut columns = BTreeMap::from([("body".to_owned(), Value::Utf8(body.to_owned()))]);
        if let Some(v) = vec {
            columns.insert("emb".to_owned(), Value::Vector(v.iter().copied().map(F32).collect()));
        }
        Row {
            key: rtdb_typed_model::model::PrimaryKey { prefix: place.as_bytes().to_vec(), suffix: id.as_bytes().to_vec() },
            units: BTreeSet::new(),
            valid: ValidTime::ALWAYS,
            expires: None,
            columns,
        }
    }

    #[test]
    fn a_single_vector_edit_can_require_recomputing_a_quiet_window() {
        use fused_top_k_step::{ceiling_batch, fused_batch_needs_recompute};

        assert!(fused_batch_needs_recompute(false, ceiling_batch(true, 1)));
        assert!(!fused_batch_needs_recompute(false, ceiling_batch(true, 0)));
        assert!(!fused_batch_needs_recompute(false, ceiling_batch(false, 1)));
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
            ((a.key.suffix.clone(), a.key.prefix.clone()), F64(0.0), a.clone()),
            (
                (b.key.suffix.clone(), b.key.prefix.clone()),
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
            text_items.push(((r.key.suffix.clone(), r.key.prefix.clone()), analysis.into_candidate(&terms), r.clone()));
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

        let mut residents = Vec::new();
        fused.visit_resident_rows(|table, row| {
            assert_eq!(table, &docs_table());
            residents.push(row.key.suffix.clone());
        });
        residents.sort();
        assert_eq!(residents, [a.key.suffix.clone(), a.key.suffix.clone(), b.key.suffix.clone(), b.key.suffix.clone(), no_vec.key.suffix.clone()]);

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
                FusedLegChange::Vector(vec![RankedRowChange::Upsert {
                    id: c.key.suffix.clone(),
                    place: c.key.prefix.clone(),
                    before: PriorRowState::Absent,
                    after: VectorRowState::Candidate(F64(0.0)),
                    row: c.clone(),
                }]),
                FusedLegChange::Text(vec![RankedRowChange::Upsert {
                    id: c.key.suffix.clone(),
                    place: c.key.prefix.clone(),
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
                    ((a.key.suffix.clone(), a.key.prefix.clone()), F64(0.0), a.clone()),
                    ((b.key.suffix.clone(), b.key.prefix.clone()), F64(1.0), b.clone()),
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
                vec![((b.key.suffix.clone(), b.key.prefix.clone()), b_text.into_candidate(&terms), b.clone())],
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
        // while pre_require_all_truncated == true.
        let mut fused = MaintainedExactFusedTopK::new(1, true, mk_legs(0.1), |_, _| Ok(true)).unwrap();
        assert!(fused.snapshot().is_empty());
        assert_eq!(fused.pre_require_all_window().len(), 1);
        assert_eq!(fused.pre_require_all_window()[0].id, b"a");
        assert!(fused.pre_require_all_truncated());
        assert!(fused.all_legs_complete());

        // The window shows the dropped "a", so a change of its row is told although no visible hit changes.
        let edited = mk_doc("a", "p1", "edited", Some(&[1.0, 0.0]));
        let step = fused.apply_batch(
            vec![
                FusedLegChange::Vector(vec![RankedRowChange::Upsert {
                    id: a.key.suffix.clone(),
                    place: a.key.prefix.clone(),
                    before: PriorRowState::Known(VectorRowState::Candidate(F64(0.0))),
                    after: VectorRowState::Candidate(F64(0.0)),
                    row: edited.clone(),
                }]),
                FusedLegChange::Text(Vec::new()),
            ],
            row_bytes,
            |_, _| Ok(true),
        );
        assert!(matches!(step, FusedTopKStep::Changed { top, .. } if top.is_empty()));
        assert_eq!(fused.pre_require_all_window()[0].row, edited);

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
            vec![((shared_arc.key.suffix.clone(), shared_arc.key.prefix.clone()), F64(0.0), Arc::clone(&shared_arc))],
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
                (shared_arc.key.suffix.clone(), shared_arc.key.prefix.clone()),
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
        use rtdb_typed_model::filter::{Column, OrderKey};
        let order = [OrderKey { column: Column::Field("body".into()), descending: false }];
        for (limit, keys) in [(64usize, 1usize), (512, 9)] {
            let visible: Vec<_> = (0..keys).map(|k| Some(text_key(&k.to_string()))).collect();
            let mut state = MaintainedRankedJoinState::new_repaired(
                docs_table(), version(1, 1), Mode::Inner, 1,
                DEFAULT_MAX_PARTNER_FANOUT_PER_KEY, DEFAULT_MAX_TOTAL_PARTNER_ROWS,
                &visible, visible.iter().flatten().cloned().collect(),
                BTreeMap::new(), BTreeMap::new(),
            ).unwrap();
            let insert = |n: usize| {
                let key = (n % keys).to_string();
                let row = mk_doc("same", &format!("p{n:04}"), &key, None);
                let keyset = place_of(&order, &row);
                JoinedPartnerRowChange::Upsert {
                    key: (row.key.suffix.clone(), row.key.prefix.clone()),
                    before: PriorRowState::Absent,
                    after: Some((text_key(&key), keyset, PartnerStored::Row(Arc::new(row)))),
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
            assert_eq!(next.key.prefix, format!("p{keys:04}").as_bytes());
            assert_eq!(state.step_partner_changes([insert(0)]), PartnerRepairStep::Repaired);
            assert_eq!(state.step_partner_changes([insert(limit)]),
                PartnerRepairStep::Rebaseline(RefillReason::PartnerMutation));
            assert!(state.current_output().is_none());
        }
    }

    #[test]
    fn bounded_join_state_local_repair_modes_tie_shift_multi_place_and_fanout() {
        use rtdb_typed_model::filter::{Column, OrderKey};

        let partner_table = TableName::new("app", "partners").unwrap();
        let order = vec![
            OrderKey { column: Column::Field("k".into()), descending: false },
            OrderKey { column: Column::Field("rank".into()), descending: false },
        ];
        let mk_partner = |id: &str, place: &str, k: &str, rank: i64| {
            Row {
                key: rtdb_typed_model::model::PrimaryKey { prefix: place.as_bytes().to_vec(), suffix: id.as_bytes().to_vec() },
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
        let ks1 = place_of(&order, &r1);
        let ks2 = place_of(&order, &r2);
        let k1 = text_key("k1");
        let k2 = text_key("k2");
        let left_visible = vec![Some(k1.clone()), Some(k2.clone())];
        let left_keys = BTreeSet::from([k1.clone(), k2.clone()]);

        let mut by_key: BTreeMap<WrittenValue, BTreeMap<PartnerPlace, PartnerStored<Arc<Row>>>> = BTreeMap::new();
        by_key.entry(k1.clone()).or_default().insert(ks1.clone(), PartnerStored::Row(Arc::new(r1.clone())));
        by_key.entry(k1.clone()).or_default().insert(ks2.clone(), PartnerStored::Row(Arc::new(r2.clone())));
        let by_row = BTreeMap::from([
            ((b"dup".to_vec(), b"p1".to_vec()), (k1.clone(), ks1.clone())),
            ((b"dup".to_vec(), b"p2".to_vec()), (k1.clone(), ks2.clone())),
        ]);

        let mut inner = MaintainedRankedJoinState::new_repaired(
            partner_table.clone(),
            version(1, 7),
            Mode::Inner,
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
        assert_eq!(out.pairs[0].1.as_ref().unwrap().key.prefix, b"p2");
        assert_eq!(out.pairs[1].1.as_ref().unwrap().key.prefix, b"p1");
        assert_eq!(out.omitted, 1);
        assert!(!out.has_more);

        // Unrelated partner key stays Quiet.
        let r_unrel = mk_partner("u1", "p1", "k999", 1);
        let ks_unrel = place_of(&order, &r_unrel);
        assert_eq!(
            inner.step_partner_changes([JoinedPartnerRowChange::Upsert {
                key: (b"u1".to_vec(), b"p1".to_vec()),
                before: PriorRowState::Absent,
                after: Some((text_key("k999"), ks_unrel, PartnerStored::Row(Arc::new(r_unrel)))),
            }]),
            PartnerRepairStep::Quiet,
        );

        // Secondary sort column update on ("dup", "p1") from rank=20 -> rank=5 flips pair order cleanly!
        let r1_fast = mk_partner("dup", "p1", "k1", 5);
        let ks1_fast = place_of(&order, &r1_fast);
        assert_eq!(
            inner.step_partner_changes([JoinedPartnerRowChange::Upsert {
                key: (b"dup".to_vec(), b"p1".to_vec()),
                before: PriorRowState::Known(Some(k1.clone())),
                after: Some((k1.clone(), ks1_fast, PartnerStored::Row(Arc::new(r1_fast)))),
            }]),
            PartnerRepairStep::Repaired,
        );
        assert!(inner.recompute_output(&left_visible).unwrap());
        assert_eq!(inner.current_output().unwrap().pairs[0].1.as_ref().unwrap().key.prefix, b"p1");
        assert_eq!(inner.current_output().unwrap().pairs[1].1.as_ref().unwrap().key.prefix, b"p2");

        // In-commit replacement at exact fanout cap (delete p2 + insert p3 on k1) succeeds cleanly!
        let r3 = mk_partner("r3", "p1", "k1", 15);
        let ks3 = place_of(&order, &r3);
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
        assert_eq!(inner.current_output().unwrap().pairs[1].1.as_ref().unwrap().key.suffix, b"r3");

        // Adding a 3rd row on k1 exceeds fanout cap=2 -> fails closed with PartnerMutation & zeroes state!
        let r4 = mk_partner("r4", "p1", "k1", 30);
        let ks4 = place_of(&order, &r4);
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
        let mut semi_by_key: BTreeMap<WrittenValue, BTreeMap<PartnerPlace, PartnerStored<Arc<Row>>>> = BTreeMap::new();
        semi_by_key.entry(k1.clone()).or_default().insert(ks1.clone(), PartnerStored::Marker);
        semi_by_key.entry(k1.clone()).or_default().insert(ks2.clone(), PartnerStored::Marker);
        let semi_by_row = BTreeMap::from([
            ((b"dup".to_vec(), b"p1".to_vec()), (k1.clone(), ks1.clone())),
            ((b"dup".to_vec(), b"p2".to_vec()), (k1.clone(), ks2.clone())),
        ]);
        let mut semi = MaintainedRankedJoinState::new_repaired(
            partner_table.clone(),
            version(1, 7),
            Mode::Semi,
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
            Mode::Anti,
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
