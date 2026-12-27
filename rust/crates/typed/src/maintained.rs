//! Passive operators for a single admitted, ordered full-image stream.
//! Apply consolidated changes under exclusive access. Discard the whole
//! circuit on error, including any output already produced in this step.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod maintained_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod bags;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod byte_sums;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod counts;
pub mod coverage;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decimal_sum;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod failed_pairs;
pub mod fused_top_k;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fused_top_k_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod join_change;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod keyed_bags;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod joined_buckets;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod joined_page;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod number_sum;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod prior;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod publication;
mod ranked_answer;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod ranked_key;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ranked_plan;
pub mod ranked_state;
pub mod relational;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod shown;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod seed_tranche;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod signed384;
pub mod text_top_k;
pub mod top_k;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod window;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod window_key;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod window_maps;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod window_step;
pub mod vector_top_k;

use std::collections::BTreeMap;

use rtdb_value::exact_sum::decimal_mean;

pub use counts::Refusal;
pub use join_change::{Join, Side};
pub(crate) use decimal_sum::DecimalAccumulator;
pub use fused_top_k::{
    ComputedJoinOutput, DEFAULT_MAX_PARTNER_FANOUT_PER_KEY, DEFAULT_MAX_TOTAL_PARTNER_ROWS,
    FusedLeg, FusedLegChange, FusedLegKind, FusedTopEntry, FusedTopKStep,
    JoinedPartnerRowChange, MaintainedExactFusedTopK,
    MaintainedRankedJoinState, PartnerPlace, PartnerRepairStep, PartnerStored, compute_joined_pairs,
};
pub use publication::{BatchAnswer, Published};
pub use ranked_state::{
    FusedLegSpec, FusedLegSpecKind, JoinKeyColumn, JoinedPartnerSpec, MAX_SEED_PAGES,
    MaintainedRankedState, RankedAnswerFingerprint, RankedChangeEvent, RankedChangePage, RankedColumns,
    RankedCommitGroup, RankedEntry, RankedProjection, RankedSeedPage, RankedSeedReadKind, RankedSeedSession,
    RankedSeedStep, RankedSnapshot, RankedSourceRequirements, RankedStateSpec, RankedStateStep,
    SpatialLegSpec, TextLegSpec,
    VectorLegSpec, partner_table_identity,
};
pub use relational::{
    IntermediateSpec, JoinKeyMode, JoinKeyPair, JoinStepSpec, MAX_MAINTAINED_DISTINCT_VALUES,
    MAX_MAINTAINED_INTERMEDIATE_DEPTH, MAX_MAINTAINED_UNION_BRANCHES, MaintainedRelation,
    MaintainedTree, PartnerScope, RelationBatch, RelationInputSpec, RelationMeasure,
    RelationNodeSpec, RelationSpec, SourceTypes, Undefined,
};
pub use text_top_k::{
    ExactTextStep, MaintainedExactTextTopK, TextAnalyzerKind, TextCandidate,
    TextCorpusMode, TextQuery, TextRowAnalysis, TextStatistics, TextTermSpec, analyze_text_row,
    analyze_text_str,
};
pub use top_k::{
    ExactVectorCounter, MAX_MAINTAINED_TOP_K, MaintainedTopK, PriorRowState, RankedIndexVersion,
    RankedKey, RankedMaintenance, RankedPlanEligibility, RankedPlanKind, RankedRowChange, RankedRowKey,
    RefillReason, TopKChange, TopKDelta, TopKOrder, TopKStep, classify_ranked_maintenance,
};
pub use vector_top_k::{
    ExactVectorStep, MaintainedExactVectorTopK, VectorRowState,
    exact_cosine_distance, exact_vector_state, exact_vector_state_from_stored,
};

use bags::{MapMutation, adjust, consolidate_entry, foreseen};
use counts::{advance, checked_add_u64, checked_mul_u64, counted, next_count};
use failed_pairs::FailedPairs;
use keyed_bags::{KeyedBags, Taken, take};
use number_sum::{NumberKind, NumberSum};
use publication::{Move, Standing, Update, changes, staged};

use crate::model::{F64, MAX_DECIMAL_PRECISION, Value};
use crate::shown_sum::{self, Exact, Shown};

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Maintained read refused: {self:?}")
    }
}

impl std::error::Error for Refusal {}

type Index<K, R> = KeyedBags<K, R>;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
pub struct DeltaJoin<K, R> {
    kind: Join,
    left: Index<K, R>,
    right: Index<K, R>,
    /// Per-left-tuple matched right multiplicity maintained when a cross-side
    /// `on_predicate` is evaluated via [`Self::apply_batch_where`].
    left_matched: Index<K, R>,
    unkeyed: [BTreeMap<R, i64>; 2],
}

impl<K: Ord + Clone, R: Ord + Clone> DeltaJoin<K, R> {
    pub fn new(kind: Join) -> Self {
        Self {
            kind,
            left: BTreeMap::new(),
            right: BTreeMap::new(),
            left_matched: BTreeMap::new(),
            unkeyed: [BTreeMap::new(), BTreeMap::new()],
        }
    }

    pub fn indexes(&self) -> [&Index<K, R>; 2] {
        [&self.left, &self.right]
    }

    /// Rows with a non-matching (`None`) key tracked per side for exact multiplicity
    /// validation and retained-byte accounting.
    pub fn unkeyed(&self) -> [&BTreeMap<R, i64>; 2] {
        [&self.unkeyed[0], &self.unkeyed[1]]
    }

    fn unkeyed_mut(&mut self, side: Side) -> &mut BTreeMap<R, i64> {
        let [left, right] = &mut self.unkeyed;
        match side {
            Side::Left => left,
            Side::Right => right,
        }
    }

    /// Reverse-lookup rows indexed on `side` under `key`.
    pub fn matches(&self, side: Side, key: &K) -> Option<&BTreeMap<R, i64>> {
        match side {
            Side::Left => self.left.get(key),
            Side::Right => self.right.get(key),
        }
    }

    pub fn key_count(&self, side: Side) -> usize {
        match side {
            Side::Left => self.left.len(),
            Side::Right => self.right.len(),
        }
    }

    pub fn retained_bytes(&self, key_bytes: impl Fn(&K) -> u64, row_bytes: impl Fn(&R) -> u64) -> u64 {
        let mut bytes = std::mem::size_of_val(self) as u64;
        for index in [&self.left, &self.right, &self.left_matched] {
            for (key, rows) in index {
                bytes = maintained_step::retained_entry(bytes, 64, key_bytes(key));
                for row in rows.keys() {
                    bytes = maintained_step::retained_entry(bytes, 72, row_bytes(row));
                }
            }
        }
        for bag in &self.unkeyed {
            for row in bag.keys() {
                bytes = maintained_step::retained_entry(bytes, 72, row_bytes(row));
            }
        }
        bytes
    }

    pub fn checked_retained_bytes(
        &self,
        key_bytes: impl Fn(&K) -> Result<u64, Refusal>,
        row_bytes: impl Fn(&R) -> Result<u64, Refusal>,
    ) -> Result<u64, Refusal> {
        let mut bytes = u64::try_from(std::mem::size_of_val(self)).map_err(|_| Refusal::MemoryBound)?;
        for index in [&self.left, &self.right, &self.left_matched] {
            for (key, rows) in index {
                bytes = checked_add_u64(bytes, 64)?;
                bytes = checked_add_u64(bytes, key_bytes(key)?)?;
                for row in rows.keys() {
                    bytes = checked_add_u64(bytes, 72)?;
                    bytes = checked_add_u64(bytes, row_bytes(row)?)?;
                }
            }
        }
        for bag in &self.unkeyed {
            for row in bag.keys() {
                bytes = checked_add_u64(bytes, 72)?;
                bytes = checked_add_u64(bytes, row_bytes(row)?)?;
            }
        }
        Ok(bytes)
    }

    fn consolidated_side(
        changes: impl IntoIterator<Item = (Option<K>, R, i64)>,
    ) -> Result<BTreeMap<(Option<K>, R), i128>, Refusal> {
        let mut net = BTreeMap::new();
        for (key, row, delta) in changes {
            if delta == 0 { continue; }
            let identity = (key, row);
            let count = maintained_step::consolidate(net.get(&identity).copied().unwrap_or(0i128), delta).ok_or(Refusal::Overflow)?;
            if count == 0 {
                net.remove(&identity);
            } else {
                net.insert(identity, count);
            }
        }
        Ok(net)
    }

    // Admit the complete signed side against the same seed before any
    // callbacks. A cancellation may cross i64 bounds in delivery order.
    fn admit_side(
        &self,
        side: Side,
        changes: impl IntoIterator<Item = (Option<K>, R, i64)>,
    ) -> Result<Vec<(Option<K>, R, i64)>, Refusal> {
        let net = Self::consolidated_side(changes)?;
        let [left, right] = self.unkeyed();
        let unkeyed = match side {
            Side::Left => left,
            Side::Right => right,
        };
        let mut admitted = Vec::with_capacity(net.len());
        for ((key, row), delta) in net {
            let prior = match &key {
                Some(key) => self.matches(side, key).and_then(|rows| rows.get(&row)),
                None => unkeyed.get(&row),
            };
            next_count(prior.copied().unwrap_or_default(), delta)?;
            admitted.push((key, row, i64::try_from(delta).map_err(|_| Refusal::Overflow)?));
        }
        Ok(admitted)
    }

    /// Consolidate both sides of a batch (dropping net-zero terms) and apply left
    /// changes before right changes so the cross term occurs exactly once.
    pub fn apply_batch(
        &mut self,
        left: impl IntoIterator<Item = (Option<K>, R, i64)>,
        right: impl IntoIterator<Item = (Option<K>, R, i64)>,
        mut emit: impl FnMut(Option<&R>, Option<&R>, i64) -> Result<(), Refusal>,
    ) -> Result<(), Refusal> {
        let left = self.admit_side(Side::Left, left)?;
        let right = self.admit_side(Side::Right, right)?;
        for (key, row, delta) in left {
            self.change(Side::Left, key, &row, delta, &mut emit)?;
        }
        for (key, row, delta) in right {
            self.change(Side::Right, key, &row, delta, &mut emit)?;
        }
        Ok(())
    }

    /// Consolidate both sides of a batch and apply left changes before right changes
    /// while testing a cross-side `matches_pair(left, right)` predicate BEFORE
    /// deciding `Inner`/`Left`/`Semi`/`Anti` matching. A pair for which the predicate fails refuses the batch only where it
    /// stands after both sides are applied.
    pub fn apply_batch_where(
        &mut self,
        left: impl IntoIterator<Item = (Option<K>, R, i64)>,
        right: impl IntoIterator<Item = (Option<K>, R, i64)>,
        mut matches_pair: impl FnMut(&R, &R) -> Result<bool, Refusal>,
        mut emit: impl FnMut(Option<&R>, Option<&R>, i64) -> Result<(), Refusal>,
    ) -> Result<(), Refusal> {
        if !self.kind.never_right_alone() {
            return Err(Refusal::InvalidPlan);
        }
        let left = self.admit_side(Side::Left, left)?;
        let right = self.admit_side(Side::Right, right)?;
        let mut failed = FailedPairs::none();
        for (key, row, delta) in left {
            self.change_where(Side::Left, key, &row, delta, &mut matches_pair, &mut failed, &mut emit)?;
        }
        for (key, row, delta) in right {
            self.change_where(Side::Right, key, &row, delta, &mut matches_pair, &mut failed, &mut emit)?;
        }
        failed.settled()
    }

    #[allow(clippy::too_many_arguments)]
    fn change_where(
        &mut self,
        side: Side,
        key: Option<K>,
        row: &R,
        delta: i64,
        matches_pair: &mut impl FnMut(&R, &R) -> Result<bool, Refusal>,
        failed: &mut FailedPairs,
        emit: &mut impl FnMut(Option<&R>, Option<&R>, i64) -> Result<(), Refusal>,
    ) -> Result<(), Refusal> {
        if delta == 0 {
            return Ok(());
        }
        let Some(key) = key else {
            return self.change_unkeyed(side, row, delta, emit);
        };
        match side {
            Side::Left => self.change_left(key, row, delta, matches_pair, failed, emit),
            Side::Right => self.change_right(key, row, delta, matches_pair, failed, emit),
        }
    }

    fn emit_single(
        side: Side, row: &R, delta: i64,
        emit: &mut impl FnMut(Option<&R>, Option<&R>, i64) -> Result<(), Refusal>,
    ) -> Result<(), Refusal> {
        match side {
            Side::Left => emit(Some(row), None, delta),
            Side::Right => emit(None, Some(row), delta),
        }
    }

    fn change_unkeyed(
        &mut self, side: Side, row: &R, delta: i64,
        emit: &mut impl FnMut(Option<&R>, Option<&R>, i64) -> Result<(), Refusal>,
    ) -> Result<(), Refusal> {
        let kind = self.kind;
        adjust(self.unkeyed_mut(side), row.clone(), delta)?;
        if kind.single(side, false) {
            Self::emit_single(side, row, delta, emit)?;
        }
        Ok(())
    }

    fn change_left(
        &mut self, key: K, row: &R, delta: i64,
        matches_pair: &mut impl FnMut(&R, &R) -> Result<bool, Refusal>,
        failed: &mut FailedPairs,
        emit: &mut impl FnMut(Option<&R>, Option<&R>, i64) -> Result<(), Refusal>,
    ) -> Result<(), Refusal> {
        let kind = self.kind;
        let Taken { row: (was_present, is_present), .. } = take(&mut self.left, key.clone(), row.clone(), delta)?;

        // The matches of a row that was there are counted. Only a join that shows pairs asks for them again.
        let counts = kind.counts_matches();
        let matched = self.match_left(&key, row, delta, (was_present, is_present), matches_pair, failed, emit)?;
        if counts {
            let count = self.record_matches(key, row, was_present, is_present, matched)?;
            if kind.single(Side::Left, count > 0) {
                emit(Some(row), None, delta)?;
            }
        }
        Ok(())
    }

    fn match_left(
        &self, key: &K, row: &R, delta: i64, (was_present, is_present): (bool, bool),
        matches_pair: &mut impl FnMut(&R, &R) -> Result<bool, Refusal>,
        failed: &mut FailedPairs,
        emit: &mut impl FnMut(Option<&R>, Option<&R>, i64) -> Result<(), Refusal>,
    ) -> Result<i64, Refusal> {
        let kind = self.kind;
        let counts = kind.counts_matches();
        let mut matched: i64 = 0;
        if maintained_step::visit_peers(kind.pairs(), was_present) && let Some(matches) = self.right.get(key) {
            for (peer, &count) in matches {
                if !failed.judge(matches_pair(row, peer), count, delta)? {
                    continue;
                }
                if maintained_step::seed_matches(counts, was_present) {
                    matched = matched.checked_add(count).ok_or(Refusal::Overflow)?;
                }
                // No right row is shown alone here, so only the pair moves.
                if let Some(weight) = kind.peer_moves(Side::Right, count, delta, was_present, is_present)?.pair {
                    emit(Some(row), Some(peer), weight)?;
                }
            }
        }
        Ok(matched)
    }

    fn record_matches(&mut self, key: K, row: &R, was_present: bool, is_present: bool, matched: i64) -> Result<i64, Refusal> {
        let matched_count = if !was_present {
            if is_present {
                self.left_matched.entry(key).or_default().insert(row.clone(), matched);
            }
            matched
        } else if !is_present {
            let bucket = self.left_matched.get_mut(&key).ok_or(Refusal::InvalidMultiplicity)?;
            let removed = bucket.remove(row).ok_or(Refusal::InvalidMultiplicity)?;
            if bucket.is_empty() {
                self.left_matched.remove(&key);
            }
            removed
        } else {
            self.left_matched
                .get(&key)
                .and_then(|bucket| bucket.get(row))
                .copied()
                .ok_or(Refusal::InvalidMultiplicity)?
        };
        Ok(matched_count)
    }

    fn change_right(
        &mut self, key: K, row: &R, delta: i64,
        matches_pair: &mut impl FnMut(&R, &R) -> Result<bool, Refusal>,
        failed: &mut FailedPairs,
        emit: &mut impl FnMut(Option<&R>, Option<&R>, i64) -> Result<(), Refusal>,
    ) -> Result<(), Refusal> {
        let kind = self.kind;
        take(&mut self.right, key.clone(), row.clone(), delta)?;

        if let Some(left_rows) = self.left.get(&key) {
            let counts = kind.counts_matches();
            let mut matched_bucket = self.left_matched.get_mut(&key);
            for (peer, &l_count) in left_rows {
                if !failed.judge(matches_pair(peer, row), l_count, delta)? {
                    continue;
                }
                let (before, after) = Self::advance_matches(counts, matched_bucket.as_deref_mut(), peer, delta)?;
                let told = kind.peer_moves(Side::Left, l_count, delta, before, after)?;
                if let Some(weight) = told.pair {
                    emit(Some(peer), Some(row), weight)?;
                }
                if let Some(weight) = told.alone {
                    emit(Some(peer), None, weight)?;
                }
            }
        }
        Ok(())
    }

    fn advance_matches(counts: bool, bucket: Option<&mut BTreeMap<R, i64>>, peer: &R, delta: i64) -> Result<(bool, bool), Refusal> {
        if !counts { return Ok((false, false)); }
        let count = bucket.and_then(|rows| rows.get_mut(peer)).ok_or(Refusal::InvalidMultiplicity)?;
        let before = *count > 0;
        advance(count, delta)?;
        Ok((before, *count > 0))
    }

    /// Apply left changes before right changes so the cross term occurs once.
    /// None denotes a non-matching key, including any null component.
    pub fn change(
        &mut self,
        side: Side,
        key: Option<K>,
        row: &R,
        delta: i64,
        mut emit: impl FnMut(Option<&R>, Option<&R>, i64) -> Result<(), Refusal>,
    ) -> Result<(), Refusal> {
        if delta == 0 {
            return Ok(());
        }
        let kind = self.kind;
        let Some(key) = key else {
            return self.change_unkeyed(side, row, delta, &mut emit);
        };
        let (own, opposite, other) = match side {
            Side::Left => (&mut self.left, &self.right, Side::Right),
            Side::Right => (&mut self.right, &self.left, Side::Left),
        };
        let matches = opposite.get(&key);
        let Taken { key: (before, after), .. } = take(own, key, row.clone(), delta)?;
        if kind.single(side, matches.is_some()) {
            Self::emit_single(side, row, delta, &mut emit)?;
        }
        if let Some(matches) = matches.filter(|_| kind.reaches_peers(other, before, after)) {
            Self::emit_peers(kind, matches, side, other, row, delta, (before, after), &mut emit)?;
        }
        Ok(())
    }

    fn emit_peers(
        kind: Join, matches: &BTreeMap<R, i64>, side: Side, other: Side, row: &R,
        delta: i64, (before, after): (bool, bool),
        emit: &mut impl FnMut(Option<&R>, Option<&R>, i64) -> Result<(), Refusal>,
    ) -> Result<(), Refusal> {
        for (peer, &count) in matches {
            let told = kind.peer_moves(other, count, delta, before, after)?;
            if let Some(weight) = told.pair {
                match side {
                    Side::Left => emit(Some(row), Some(peer), weight)?,
                    Side::Right => emit(Some(peer), Some(row), weight)?,
                }
            }
            if let Some(weight) = told.alone {
                match other {
                    Side::Left => emit(Some(peer), None, weight)?,
                    Side::Right => emit(None, Some(peer), weight)?,
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reduction {
    Count,
    CountDistinct,
    Sum,
    DecimalSum(u8),
    Average,
    Min,
    Max,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Cell<V> {
    Null,
    Integer(i64),
    Float(F64),
    Decimal { scale: u8, unscaled: i128 },
    Ordered(V),
}

impl DecimalAccumulator {
    /// The total where a decimal of 38 digits holds it. A fresh read and a live query both ask here.
    fn shown(&self) -> Option<(i128, Value)> {
        let unscaled = self.total().to_i128()?;
        Some((unscaled, Value::decimal(unscaled, u32::from(self.scale()))?))
    }

    pub(crate) fn answer<V>(&self) -> Result<Cell<V>, Refusal> {
        if self.contributors() == 0 {
            return Ok(Cell::Null);
        }
        let (unscaled, _) = self.shown().ok_or(Refusal::Overflow)?;
        Ok(Cell::Decimal { scale: self.scale(), unscaled })
    }

    /// Snapshot narrowing: `Value::Null` when empty or outside 38-digit decimal range.
    pub(crate) fn answer_value(&self) -> Value {
        if self.contributors() == 0 {
            return Value::Null;
        }
        self.shown().map_or(Value::Null, |(_, value)| value)
    }

    /// The mean of the exact sum, rounded once as `rtdb_value::exact_sum` rounds every average.
    pub(crate) fn average<V>(&self) -> Result<Cell<V>, Refusal> {
        let count = u64::try_from(self.contributors()).map_err(|_| Refusal::InvalidMultiplicity)?;
        live_cell(exact_mean(decimal_mean(self.total().limbs, self.scale(), count)))
    }
}

fn exact_mean(mean: Option<f64>) -> Exact { mean.map_or(Exact::Empty, |mean| Exact::Double(mean.to_bits())) }

/// A sum or a mean as a live query publishes it: what a fresh read shows, or a refusal, since a maintained answer cannot
/// present overflow as an all-null group.
fn live_cell<V>(sum: Exact) -> Result<Cell<V>, Refusal> {
    Ok(match shown_sum::live(sum).ok_or(Refusal::Overflow)? {
        Shown::Null => Cell::Null,
        Shown::Integer(sum) => Cell::Integer(sum),
        Shown::Double(bits) => Cell::Float(F64(f64::from_bits(bits))),
    })
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
enum Accumulator<V> {
    Count(i64),
    Distinct(BTreeMap<V, i64>),
    /// The exact sum of integers and doubles, or of decimals of any scale.
    Numeric(NumberSum),
    /// Fixed-scale decimal sum (`Reduction::DecimalSum`).
    Decimal(DecimalAccumulator),
    /// The same sum, shown as its mean.
    Average(NumberSum),
    Extreme(BTreeMap<V, i64>),
}

impl<V: Ord + Clone> Accumulator<V> {
    fn new(reduction: Reduction) -> Self {
        match reduction {
            Reduction::Count => Self::Count(0),
            Reduction::CountDistinct => Self::Distinct(BTreeMap::new()),
            Reduction::Sum => Self::Numeric(NumberSum::Empty),
            Reduction::DecimalSum(scale) => Self::Decimal(DecimalAccumulator::new(scale)),
            Reduction::Average => Self::Average(NumberSum::Empty),
            Reduction::Min | Reduction::Max => Self::Extreme(BTreeMap::new()),
        }
    }

    fn change(&mut self, value: Cell<V>, delta: i64) -> Result<Option<MapMutation>, Refusal> {
        match (self, value) {
            (_, Cell::Null) => Ok(None),
            (Self::Count(count), _) => {
                advance(count, delta)?;
                Ok(None)
            },
            // Signed intermediate sums stay exact; only a negative multiplicity refuses.
            (Self::Numeric(sum) | Self::Average(sum), value) => Self::change_number(sum, value, delta),
            (Self::Decimal(dec), Cell::Decimal { scale, unscaled }) => {
                dec.change(scale, unscaled, delta)?;
                Ok(None)
            },
            (Self::Distinct(values) | Self::Extreme(values), Cell::Ordered(value)) => {
                adjust(values, value, delta).map(Some)
            },
            _ => Err(Refusal::InvalidMeasure),
        }
    }

    fn change_number(sum: &mut NumberSum, value: Cell<V>, delta: i64) -> Result<Option<MapMutation>, Refusal> {
        match value {
            Cell::Integer(n) => sum.take_integer(n, delta)?,
            Cell::Float(n) => sum.take_double(n.0.to_bits(), delta)?,
            Cell::Decimal { scale, unscaled } => sum.take_decimal(scale, unscaled, delta)?,
            Cell::Null | Cell::Ordered(_) => return Err(Refusal::InvalidMeasure),
        }
        Ok(None)
    }

    fn answer(&self, reduction: Reduction) -> Result<Cell<V>, Refusal> {
        match self {
            Self::Count(count) => Ok(Cell::Integer(*count)),
            Self::Distinct(values) => {
                i64::try_from(values.len()).map(Cell::Integer).map_err(|_| Refusal::Overflow)
            },
            Self::Extreme(values) => {
                let bound = Self::extreme(values, reduction);
                Ok(bound.map_or(Cell::Null, |(v, _)| Cell::Ordered(v.clone())))
            },
            // The read subsystem's narrowing point, with the maintained
            // presentation: seed, replay and a fresh read agree in any order.
            Self::Numeric(sum) => Self::number_answer(sum),
            Self::Decimal(dec) => dec.answer(),
            Self::Average(sum) => Self::mean_answer(sum),
        }
    }

    fn extreme(values: &BTreeMap<V, i64>, reduction: Reduction) -> Option<(&V, &i64)> {
        if matches!(reduction, Reduction::Min) { values.first_key_value() } else { values.last_key_value() }
    }

    fn number_answer(sum: &NumberSum) -> Result<Cell<V>, Refusal> {
        match sum {
            NumberSum::Empty => Ok(Cell::Null),
            NumberSum::Linear(sum) => live_cell(crate::query::exact_sum(sum.total())),
            NumberSum::Decimal(dec) => dec.answer(),
        }
    }

    fn mean_answer(sum: &NumberSum) -> Result<Cell<V>, Refusal> {
        match sum {
            NumberSum::Empty => Ok(Cell::Null),
            NumberSum::Linear(sum) => live_cell(exact_mean(sum.average())),
            NumberSum::Decimal(dec) => dec.average(),
        }
    }

    // A single cell mutation can affect only its own posting. Measure the
    // stored representative, which may differ from an equal incoming value.
    fn changed_heap_bytes(
        &self, cell: &Cell<V>, value_bytes: &impl Fn(&V) -> Result<u64, Refusal>,
    ) -> Result<u64, Refusal> {
        match self {
            Self::Distinct(values) | Self::Extreme(values) => {
                let Cell::Ordered(value) = cell else { return Ok(0); };
                let Some((stored, _)) = values.get_key_value(value) else { return Ok(0); };
                checked_add_u64(72, value_bytes(stored)?)
            }
            _ => self.checked_heap_bytes(value_bytes),
        }
    }

    fn checked_heap_bytes(&self, value_bytes: &impl Fn(&V) -> Result<u64, Refusal>) -> Result<u64, Refusal> {
        match self {
            Self::Count(_) => Ok(0),
            Self::Decimal(dec) => Ok(dec.extra_bytes()),
            Self::Numeric(sum) | Self::Average(sum) => Ok(sum.extra_bytes()),
            Self::Distinct(values) | Self::Extreme(values) => {
                let mut bytes = 0u64;
                for v in values.keys() {
                    bytes = checked_add_u64(bytes, 72)?;
                    bytes = checked_add_u64(bytes, value_bytes(v)?)?;
                }
                Ok(bytes)
            },
        }
    }
}

fn checked_published_bytes<V>(
    cells: &[Cell<V>],
    value_bytes: &impl Fn(&V) -> Result<u64, Refusal>,
) -> Result<u64, Refusal> {
    let cell_size = u64::try_from(std::mem::size_of::<Cell<V>>()).map_err(|_| Refusal::Overflow)?;
    let mut bytes = 0u64;
    for cell in cells {
        bytes = checked_add_u64(bytes, cell_size)?;
        if let Cell::Ordered(v) = cell {
            bytes = checked_add_u64(bytes, value_bytes(v)?)?;
        }
    }
    Ok(bytes)
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
struct Group<V> {
    rows: i64,
    measures: Vec<Accumulator<V>>,
    published: Option<Vec<Cell<V>>>,
}

/// The empty global key is supplied only for plans emitting a zero row.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
pub struct Groups<K, V> {
    reductions: Vec<Reduction>,
    groups: BTreeMap<K, Group<V>>,
    touched: std::collections::BTreeSet<K>,
    limit: Option<usize>,
    distinct_limit: Option<usize>,
    distinct_entries: usize,
    standing: Standing,
}

impl<K: Ord + Clone, V: Ord + Clone + PartialEq> Groups<K, V> {
    pub fn new(reductions: Vec<Reduction>) -> Self {
        Self {
            reductions,
            groups: BTreeMap::new(),
            touched: Default::default(),
            limit: None,
            distinct_limit: None,
            distinct_entries: 0,
            standing: Standing::default(),
        }
    }

    fn valid_limits(reductions: &[Reduction], limit: usize, distinct: Option<usize>) -> bool {
        let invalid = reductions.iter().any(|r| matches!(r, Reduction::DecimalSum(scale) if *scale > MAX_DECIMAL_PRECISION));
        maintained_step::plan_admitted(limit, distinct, invalid)
    }

    pub fn with_limit(reductions: Vec<Reduction>, limit: usize) -> Result<Self, Refusal> {
        if !Self::valid_limits(&reductions, limit, None) {
            return Err(Refusal::InvalidPlan);
        }
        Ok(Self {
            reductions,
            groups: BTreeMap::new(),
            touched: Default::default(),
            limit: Some(limit),
            distinct_limit: None,
            distinct_entries: 0,
            standing: Standing::default(),
        })
    }

    /// Construct bounded groups enforcing both `limit` (maximum live groups)
    /// and `distinct_limit` (maximum distinct value entries across all
    /// `Reduction::CountDistinct` accumulators in this view).
    pub fn with_bounds(
        reductions: Vec<Reduction>,
        limit: usize,
        distinct_limit: usize,
    ) -> Result<Self, Refusal> {
        if !Self::valid_limits(&reductions, limit, Some(distinct_limit)) {
            return Err(Refusal::InvalidPlan);
        }
        Ok(Self {
            reductions,
            groups: BTreeMap::new(),
            touched: Default::default(),
            limit: Some(limit),
            distinct_limit: Some(distinct_limit),
            distinct_entries: 0,
            standing: Standing::default(),
        })
    }

    pub fn len(&self) -> usize {
        self.groups.len()
    }

    pub fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }

    /// Total live distinct value entries currently held across all `CountDistinct` accumulators.
    pub fn distinct_entries(&self) -> usize {
        self.distinct_entries
    }

    /// Whether [`Self::finish`] answered [`Published::Held`] and no later one published an answer.
    #[cfg(test)]
    fn is_withheld(&self) -> bool {
        self.standing.withheld()
    }

    /// Currently published live groups in the order of `K`, which for a [`crate::query::tuple_expr::GroupKey`] is the one of
    /// its bytes. An owner that lists them by value sorts them. Refuses [`Refusal::Overflow`] whenever
    /// an uncommitted overflow is pending so stale pre-overflow groups are never served.
    pub fn live_groups_checked(&self) -> Result<impl Iterator<Item = (&K, &[Cell<V>])>, Refusal> {
        if self.standing.withheld() {
            return Err(Refusal::Overflow);
        }
        Ok(self.groups.iter().filter_map(|(key, group)| group.published.as_deref().map(|cells| (key, cells))))
    }

    /// One key of the published answer, subject to the same whole-answer hold as a scan.
    pub fn published_group_checked(&self, key: &K) -> Result<Option<&[Cell<V>]>, Refusal> {
        if self.standing.withheld() {
            return Err(Refusal::Overflow);
        }
        Ok(self.groups.get(key).and_then(|group| group.published.as_deref()))
    }

    fn touch(&mut self, key: K) -> &mut Group<V> {
        self.touched.insert(key.clone());
        self.groups.entry(key).or_insert_with(|| Group {
            rows: 0,
            measures: self.reductions.iter().copied().map(Accumulator::new).collect(),
            published: None,
        })
    }

    pub fn change(&mut self, key: K, values: &[Cell<V>], delta: i64) -> Result<(), Refusal> {
        self.change_checked(key, values, delta, None::<(&mut u64, u64, fn(&K) -> Result<u64, Refusal>, fn(&V) -> Result<u64, Refusal>)>)
    }

    /// Apply one signed group change while enforcing `distinct_limit` and checking
    /// `used_bytes + added_bytes <= max_bytes` BEFORE allocating a new group,
    /// distinct entry, extremum entry, or `ExactSum` state.
    pub fn change_with_budget<FK, FV>(
        &mut self,
        key: K,
        values: &[Cell<V>],
        delta: i64,
        used_bytes: &mut u64,
        max_bytes: u64,
        key_bytes: FK,
        value_bytes: FV,
    ) -> Result<(), Refusal>
    where
        FK: Fn(&K) -> Result<u64, Refusal>,
        FV: Fn(&V) -> Result<u64, Refusal>,
    {
        self.change_checked(key, values, delta, Some((used_bytes, max_bytes, key_bytes, value_bytes)))
    }

    fn check_count(acc: Option<&Accumulator<V>>, delta: i64) -> Result<(), Refusal> {
        let count = match acc {
            Some(Accumulator::Count(count)) => *count,
            None => 0,
            _ => return Err(Refusal::InvalidMeasure),
        };
        counted(count, delta)?;
        Ok(())
    }

    fn ordered_values<'a>(
        acc: Option<&'a Accumulator<V>>, distinct: bool, empty: &'a BTreeMap<V, i64>,
    ) -> Result<&'a BTreeMap<V, i64>, Refusal> {
        match acc {
            Some(Accumulator::Distinct(held)) if distinct => Ok(held),
            Some(Accumulator::Extreme(held)) if !distinct => Ok(held),
            None => Ok(empty),
            _ => Err(Refusal::InvalidMeasure),
        }
    }

    fn check_ordered(
        acc: Option<&Accumulator<V>>, distinct: bool, v: &V, delta: i64,
        value_bytes: Option<&impl Fn(&V) -> Result<u64, Refusal>>,
        added_distinct: &mut usize, added_bytes: &mut u64,
    ) -> Result<(), Refusal> {
        let no_values = BTreeMap::new();
        let held = Self::ordered_values(acc, distinct, &no_values)?;
        if matches!(foreseen(held, v, delta)?, MapMutation::Inserted) {
            if distinct {
                *added_distinct = added_distinct.checked_add(1).ok_or(Refusal::DistinctBound)?;
            }
            if let Some(vb) = value_bytes {
                *added_bytes = checked_add_u64(*added_bytes, checked_add_u64(72, vb(v)?)?)?;
            }
        }
        Ok(())
    }

    fn check_number(acc: Option<&Accumulator<V>>, value: &Cell<V>, delta: i64) -> Result<u64, Refusal> {
        let no_numbers = NumberSum::Empty;
        let kind = match value {
            Cell::Integer(_) => NumberKind::Integer,
            Cell::Float(_) => NumberKind::Double,
            Cell::Decimal { scale, .. } => NumberKind::Decimal(*scale),
            Cell::Null | Cell::Ordered(_) => return Err(Refusal::InvalidMeasure),
        };
        let held = match acc {
            Some(Accumulator::Numeric(held) | Accumulator::Average(held)) => held,
            None => &no_numbers,
            _ => return Err(Refusal::InvalidMeasure),
        };
        held.room_for(kind, delta)
    }

    fn check_measure(
        reduction: Reduction, value: &Cell<V>, acc: Option<&Accumulator<V>>, delta: i64,
        value_bytes: Option<&impl Fn(&V) -> Result<u64, Refusal>>,
        added_distinct: &mut usize, added_bytes: &mut u64,
    ) -> Result<(), Refusal> {
        match (reduction, value) {
            (Reduction::Count, _) => Self::check_count(acc, delta)?,
            (Reduction::CountDistinct | Reduction::Min | Reduction::Max, Cell::Ordered(v)) => {
                let distinct = matches!(reduction, Reduction::CountDistinct);
                Self::check_ordered(acc, distinct, v, delta, value_bytes, added_distinct, added_bytes)?;
            }
            (Reduction::Sum | Reduction::Average, _) => {
                let room = Self::check_number(acc, value, delta)?;
                if value_bytes.is_some() {
                    *added_bytes = checked_add_u64(*added_bytes, room)?;
                }
            }
            (Reduction::DecimalSum(fixed), Cell::Decimal { scale, .. })
                if maintained_step::scale_fits(*scale, fixed, MAX_DECIMAL_PRECISION) => {}
            _ => return Err(Refusal::InvalidMeasure),
        }
        Ok(())
    }

    fn check_distinct(&self, added: usize) -> Result<(), Refusal> {
        if let Some(limit) = self.distinct_limit
            && !maintained_step::distinct_fits(self.distinct_entries, added, limit)
        {
            return Err(Refusal::DistinctBound);
        }
        Ok(())
    }

    fn group_bytes(&self, key: &K, kb: &impl Fn(&K) -> Result<u64, Refusal>) -> Result<u64, Refusal> {
        let acc_size = u64::try_from(std::mem::size_of::<Accumulator<V>>()).map_err(|_| Refusal::Overflow)?;
        let red_len = u64::try_from(self.reductions.len()).map_err(|_| Refusal::Overflow)?;
        let group_shell = checked_add_u64(
            checked_add_u64(128, kb(key)?)?,
            checked_mul_u64(acc_size, red_len)?,
        )?;
        Ok(group_shell)
    }

    fn changed_bytes(group: &Group<V>, values: &[Cell<V>], vb: &impl Fn(&V) -> Result<u64, Refusal>) -> Result<u64, Refusal> {
        group.measures.iter().zip(values).try_fold(0, |total, (m, cell)| {
            checked_add_u64(total, m.changed_heap_bytes(cell, vb)?)
        })
    }

    fn change_measures(&mut self, key: K, values: &[Cell<V>], delta: i64) -> Result<(), Refusal> {
        let group = self.touch(key);
        advance(&mut group.rows, delta)?;
        let mut distinct_added = 0usize;
        let mut distinct_removed = 0usize;
        for (measure, value) in group.measures.iter_mut().zip(values) {
            let is_distinct = matches!(measure, Accumulator::Distinct(_));
            if let Some(mutation) = measure.change(value.clone(), delta)?
                && is_distinct
            {
                match mutation {
                    MapMutation::Inserted => distinct_added += 1,
                    MapMutation::Removed => distinct_removed += 1,
                    MapMutation::Unchanged => {},
                }
            }
        }
        self.distinct_entries = maintained_step::distinct_after(self.distinct_entries, distinct_added, distinct_removed);
        Ok(())
    }

    fn check_growth(
        &self, existing: Option<&Group<V>>, values: &[Cell<V>], delta: i64, mut added_bytes: u64,
        vb: Option<&impl Fn(&V) -> Result<u64, Refusal>>,
    ) -> Result<u64, Refusal> {
        let mut added_distinct = 0;
        for (idx, (&reduction, value)) in self.reductions.iter().zip(values).enumerate() {
            if matches!(value, Cell::Null) {
                continue;
            }
            let acc = existing.map(|g| g.measures.get(idx).ok_or(Refusal::InvalidMeasure)).transpose()?;
            Self::check_measure(reduction, value, acc, delta, vb, &mut added_distinct, &mut added_bytes)?;
        }
        self.check_distinct(added_distinct)?;
        Ok(added_bytes)
    }

    fn settle_change(
        &self, key: &K, values: &[Cell<V>], absent: bool, before: u64, used: &mut u64,
        kb: &impl Fn(&K) -> Result<u64, Refusal>, vb: &impl Fn(&V) -> Result<u64, Refusal>,
    ) -> Result<(), Refusal> {
        let group = self.groups.get(key).ok_or(Refusal::InvalidPlan)?;
        let after = Self::changed_bytes(group, values, vb)?;
        if absent {
            *used = checked_add_u64(*used, self.group_bytes(key, kb)?)?;
        }
        if after >= before {
            *used = checked_add_u64(*used, after - before)?;
        } else {
            *used = maintained_step::after_free(*used, before - after);
        }
        Ok(())
    }

    fn admit_change<FK, FV>(
        &self, key: &K, values: &[Cell<V>], delta: i64, existing: Option<&Group<V>>,
        budget: Option<&(&mut u64, u64, FK, FV)>,
    ) -> Result<u64, Refusal>
    where
        FK: Fn(&K) -> Result<u64, Refusal>,
        FV: Fn(&V) -> Result<u64, Refusal>,
    {
        let shell = match budget {
            Some((_, _, kb, _)) if existing.is_none() => self.group_bytes(key, kb)?,
            _ => 0,
        };
        let vb = budget.map(|(_, _, _, vb)| vb);
        let added = self.check_growth(existing, values, delta, shell, vb)?;
        if let Some((used, max, _, _)) = budget {
            Self::check_bytes(**used, added, *max)?;
        }
        let before = match (existing, vb) {
            (Some(group), Some(vb)) => Self::changed_bytes(group, values, vb)?,
            _ => 0,
        };
        Ok(before)
    }

    fn change_checked<FK, FV>(
        &mut self,
        key: K,
        values: &[Cell<V>],
        delta: i64,
        budget: Option<(&mut u64, u64, FK, FV)>,
    ) -> Result<(), Refusal>
    where
        FK: Fn(&K) -> Result<u64, Refusal>,
        FV: Fn(&V) -> Result<u64, Refusal>,
    {
        if values.len() != self.reductions.len() {
            return Err(Refusal::InvalidMeasure);
        }
        if delta == 0 {
            return Ok(());
        }

        let existing = self.groups.get(&key);
        let cur_rows = existing.map_or(0, |g| g.rows);
        counted(cur_rows, delta)?;

        let absent = existing.is_none();
        let before = self.admit_change(&key, values, delta, existing, budget.as_ref())?;
        self.change_measures(key.clone(), values, delta)?;
        if let Some((used, _, kb, vb)) = budget {
            self.settle_change(&key, values, absent, before, used, &kb, &vb)?;
        }
        Ok(())
    }

    /// Publishes the touched groups. The publication carries what `tell` makes of each group that leaves the answer (`-1`)
    /// or enters it (`1`), and nothing where every published group stays equal. Where a group has no representable answer
    /// it is [`Published::Held`].
    pub fn finish<T>(
        &mut self,
        global: Option<K>,
        tell: impl FnMut(&K, &[Cell<V>], i64) -> T,
    ) -> Result<Published<Vec<T>>, Refusal> {
        self.finish_checked(
            global,
            None::<(&mut u64, u64, fn(&K) -> Result<u64, Refusal>, fn(&V) -> Result<u64, Refusal>)>,
            tell,
        )
    }

    /// Publish all touched groups while checking `max_bytes` before allocating
    /// the staging vectors or storing new published answers, preserving `touched`
    /// on [`Published::Held`] so a later retraction recovers atomically without
    /// dropping sibling groups.
    pub fn finish_with_budget<FK, FV, T>(
        &mut self,
        global: Option<K>,
        used_bytes: &mut u64,
        max_bytes: u64,
        key_bytes: FK,
        value_bytes: FV,
        tell: impl FnMut(&K, &[Cell<V>], i64) -> T,
    ) -> Result<Published<Vec<T>>, Refusal>
    where
        FK: Fn(&K) -> Result<u64, Refusal>,
        FV: Fn(&V) -> Result<u64, Refusal>,
    {
        self.finish_checked(global, Some((used_bytes, max_bytes, key_bytes, value_bytes)), tell)
    }

    fn check_bytes(used: u64, added: u64, max: u64) -> Result<u64, Refusal> {
        let projected = checked_add_u64(used, added)?;
        if projected > max { return Err(Refusal::MemoryBound); }
        Ok(projected)
    }

    fn check_group_limit(&self, global: Option<&K>) -> Result<(), Refusal> {
        let mut removals = 0usize;
        for key in &self.touched {
            let group = self.groups.get(key).ok_or(Refusal::InvalidPlan)?;
            if maintained_step::remove_group(group.rows, global == Some(key)) {
                removals += 1;
            }
        }
        if let Some(limit) = self.limit
            && !maintained_step::groups_fit(self.groups.len(), removals, limit)
        {
            return Err(Refusal::GroupBound);
        }
        Ok(())
    }

    fn check_staging(&self, used: u64, max_bytes: u64) -> Result<(), Refusal> {
        let slot_size = std::mem::size_of::<&K>()
            + std::mem::size_of::<Update<'_, K, Vec<Cell<V>>>>()
            + std::mem::size_of::<Move<'_, K, Vec<Cell<V>>>>();
        let slot_size = u64::try_from(slot_size).map_err(|_| Refusal::MemoryBound)?;
        let staging_slots = u64::try_from(self.touched.len())
            .ok()
            .and_then(|count| count.checked_mul(slot_size))
            .ok_or(Refusal::MemoryBound)?;
        if !maintained_step::staging_fits(used, staging_slots, max_bytes) {
            return Err(Refusal::MemoryBound);
        }
        Ok(())
    }

    fn publication_bytes(
        &self, updates: &[Update<'_, K, Vec<Cell<V>>>], used: u64, max_bytes: u64,
        kb: &impl Fn(&K) -> Result<u64, Refusal>, vb: &impl Fn(&V) -> Result<u64, Refusal>,
    ) -> Result<u64, Refusal> {
        let acc_size = u64::try_from(std::mem::size_of::<Accumulator<V>>()).map_err(|_| Refusal::Overflow)?;
        let red_len = u64::try_from(self.reductions.len()).map_err(|_| Refusal::Overflow)?;
        let acc_vec_bytes = checked_mul_u64(acc_size, red_len)?;
        let mut freed = 0u64;
        let mut added = 0u64;
        for Update { key, next, remove } in updates {
            let group = self.groups.get(key).ok_or(Refusal::InvalidPlan)?;
            if group.published != *next {
                if let Some(old) = &group.published {
                    freed = checked_add_u64(freed, checked_published_bytes(old, vb)?)?;
                }
                if let Some(new_cells) = next {
                    added = checked_add_u64(added, checked_published_bytes(new_cells, vb)?)?;
                }
            }
            if *remove {
                let shell = checked_add_u64(checked_add_u64(128, kb(key)?)?, acc_vec_bytes)?;
                freed = checked_add_u64(freed, shell)?;
                for m in &group.measures {
                    freed = checked_add_u64(freed, m.checked_heap_bytes(vb)?)?;
                }
            }
        }
        Self::check_bytes(maintained_step::after_free(used, freed), added, max_bytes)
    }

    fn install_updates(
        groups: &mut BTreeMap<K, Group<V>>, distinct_entries: &mut usize,
        updates: Vec<Update<'_, K, Vec<Cell<V>>>>,
    ) -> Result<(), Refusal> {
        for Update { key, next, remove } in updates {
            let group = groups.get_mut(key).ok_or(Refusal::InvalidPlan)?;
            if group.published != next {
                group.published = next;
            }
            if remove && let Some(removed) = groups.remove(key) {
                for m in &removed.measures {
                    if let Accumulator::Distinct(values) = m {
                        *distinct_entries = distinct_entries.saturating_sub(values.len());
                    }
                }
            }
        }
        Ok(())
    }

    fn prepare_finish<FK, FV>(
        &mut self, global: Option<&K>, mut budget: Option<&mut (&mut u64, u64, FK, FV)>,
    ) -> Result<(), Refusal>
    where
        FK: Fn(&K) -> Result<u64, Refusal>,
    {
        if let Some(key) = global {
            let absent = !self.groups.contains_key(key);
            if absent
                && let Some((used, max_bytes, kb, _)) = budget.as_deref_mut()
            {
                **used = Self::check_bytes(**used, self.group_bytes(key, kb)?, *max_bytes)?;
            }
            self.touch(key.clone());
        }

        // Check `self.limit` and staging-vector budget BEFORE allocating the staging vectors
        // or clearing `self.touched` (`F12-10`, `CH-10`).
        self.check_group_limit(global)?;
        if let Some((used, max_bytes, _, _)) = budget {
            self.check_staging(**used, *max_bytes)?;
        }
        Ok(())
    }

    fn stage_group(&self, key: &K, global: Option<&K>) -> Result<(Option<Vec<Cell<V>>>, bool), Refusal> {
        let group = self.groups.get(key).ok_or(Refusal::InvalidPlan)?;
        if maintained_step::remove_group(group.rows, global == Some(key)) {
            return Ok((None, true));
        }
        let answers = group.measures.iter().zip(&self.reductions).map(|(state, op)| state.answer(*op));
        Ok((Some(answers.collect::<Result<Vec<_>, _>>()?), false))
    }

    fn finish_checked<FK, FV, T>(
        &mut self,
        global: Option<K>,
        mut budget: Option<(&mut u64, u64, FK, FV)>,
        mut tell: impl FnMut(&K, &[Cell<V>], i64) -> T,
    ) -> Result<Published<Vec<T>>, Refusal>
    where
        FK: Fn(&K) -> Result<u64, Refusal>,
        FV: Fn(&V) -> Result<u64, Refusal>,
    {
        self.prepare_finish(global.as_ref(), budget.as_mut())?;

        let touched: Vec<&K> = self.touched.iter().collect();
        // Only an answer that cannot be represented refuses `Overflow` here.
        let updates = match staged(&touched, |key| {
            self.stage_group(key, global.as_ref())
        }) {
            Ok(updates) => updates,
            Err(Refusal::Overflow) => return Ok(self.standing.withhold()),
            Err(refusal) => return Err(refusal),
        };

        let next_used_bytes = if let Some((ref used, max_bytes, ref kb, ref vb)) = budget {
            Some(self.publication_bytes(&updates, **used, max_bytes, kb, vb)?)
        } else {
            None
        };

        let shown = |key: &K| self.groups.get(key).map(|group| group.published.as_ref()).ok_or(Refusal::InvalidPlan);
        let told = changes(&updates, shown, |before, after| before == after)?
            .into_iter().map(|delta| tell(delta.key, delta.shown, delta.weight)).collect();
        let publication = self.standing.publish(told);
        Self::install_updates(&mut self.groups, &mut self.distinct_entries, updates)?;
        self.touched.clear();
        if let (Some((used, _, _, _)), Some(final_bytes)) = (budget, next_used_bytes) {
            *used = final_bytes;
        }
        Ok(publication)
    }

    pub fn retained_bytes(&self, key_bytes: impl Fn(&K) -> u64, value_bytes: impl Fn(&V) -> u64) -> u64 {
        let mut bytes = std::mem::size_of_val(self) as u64 + self.reductions.len() as u64;
        for (key, group) in &self.groups {
            bytes = maintained_step::retained_entry(bytes, 128, key_bytes(key));
            for state in &group.measures {
                bytes = Self::measure_bytes(bytes, state, &value_bytes);
            }
            if let Some(values) = &group.published {
                for cell in values {
                    bytes = bytes.saturating_add(std::mem::size_of_val(cell) as u64);
                    if let Cell::Ordered(v) = cell {
                        bytes = bytes.saturating_add(value_bytes(v));
                    }
                }
            }
        }
        bytes
    }

    fn measure_bytes(mut bytes: u64, state: &Accumulator<V>, value_bytes: &impl Fn(&V) -> u64) -> u64 {
        bytes = bytes.saturating_add(std::mem::size_of_val(state) as u64);
        match state {
            Accumulator::Count(_) => {},
            Accumulator::Decimal(dec) => bytes = bytes.saturating_add(dec.extra_bytes()),
            Accumulator::Numeric(sum) | Accumulator::Average(sum) => bytes = bytes.saturating_add(sum.extra_bytes()),
            Accumulator::Distinct(values) | Accumulator::Extreme(values) => {
                for v in values.keys() {
                    bytes = maintained_step::retained_entry(bytes, 72, value_bytes(v));
                }
            },
        }
        bytes
    }

    /// Checked total retained bytes across all groups, accumulators, and published answers.
    pub fn checked_retained_bytes(
        &self,
        key_bytes: impl Fn(&K) -> Result<u64, Refusal>,
        value_bytes: impl Fn(&V) -> Result<u64, Refusal>,
    ) -> Result<u64, Refusal> {
        let mut bytes = checked_add_u64(
            u64::try_from(std::mem::size_of_val(self)).map_err(|_| Refusal::Overflow)?,
            u64::try_from(self.reductions.len()).map_err(|_| Refusal::Overflow)?,
        )?;
        let acc_size = u64::try_from(std::mem::size_of::<Accumulator<V>>()).map_err(|_| Refusal::Overflow)?;
        for (key, group) in &self.groups {
            bytes = checked_add_u64(bytes, 128)?;
            bytes = checked_add_u64(bytes, key_bytes(key)?)?;
            for state in &group.measures {
                bytes = checked_add_u64(bytes, acc_size)?;
                bytes = checked_add_u64(bytes, state.checked_heap_bytes(&value_bytes)?)?;
            }
            if let Some(values) = &group.published {
                bytes = checked_add_u64(bytes, checked_published_bytes(values, &value_bytes)?)?;
            }
        }
        Ok(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::{Cell, DeltaJoin, F64, Groups, Join, Published, Reduction, Refusal, Side};

    #[test]
    fn discarded_staging_cannot_change_published_groups_or_join_indexes() {
        let mut join = DeltaJoin::new(Join::Inner);
        join.apply_batch([(Some(1), 'a', 1)], [], |_, _, _| Ok(())).unwrap();
        let mut stage = join.clone();
        stage.apply_batch([], [(Some(1), 'b', 1)], |_, _, _| Ok(())).unwrap();
        assert_eq!(join.key_count(Side::Right), 0);
        assert_eq!(stage.key_count(Side::Right), 1);

        let mut groups = Groups::<u8, i64>::new(vec![Reduction::Sum]);
        groups.change(1, &[Cell::Integer(i64::MAX)], 1).unwrap();
        assert!(matches!(groups.finish(None, |_, _, _| ()).unwrap(), Published::Continued(_)));
        let mut stage = groups.clone();
        stage.change(1, &[Cell::Integer(1)], 1).unwrap();
        assert_eq!(stage.finish(None, |_, _, _| ()).unwrap(), Published::Held);
        assert_eq!(stage.published_group_checked(&2), Err(Refusal::Overflow));
        assert_eq!(groups.published_group_checked(&1).unwrap(), Some([Cell::Integer(i64::MAX)].as_slice()));
        assert_eq!(groups.published_group_checked(&2).unwrap(), None);
    }

    #[test]
    fn both_sides_are_admitted_before_predicates_or_output() {
        for key in [None, Some(1)] {
            let mut join = DeltaJoin::new(Join::Left);
            join.apply_batch([], [(Some(1), 'b', 1)], |_, _, _| Ok(())).unwrap();
            let left = [(Some(1), 'a', 1)];
            let right = [(key, 'b', -2)];
            assert_eq!(join.apply_batch(left, right, |_, _, _| panic!()), Err(Refusal::InvalidMultiplicity));
            assert_eq!(join.apply_batch_where(left, right, |_, _| panic!(), |_, _, _| panic!()),
                Err(Refusal::InvalidMultiplicity));
            assert_eq!(join.key_count(Side::Left), 0);
            assert_eq!(join.matches(Side::Right, &1).unwrap()[&'b'], 1);
            assert!(join.unkeyed().iter().all(|rows| rows.is_empty()));
        }
    }

    #[test]
    fn join_consolidates_wide_before_admitting_the_final_count() {
        for weights in [[i64::MAX, 1, -1], [-1, 1, i64::MAX]] {
            let mut join = DeltaJoin::new(Join::Inner);
            let mut out = Vec::new();
            join.apply_batch(weights.map(|w| (Some(1), 'a', w)), [(Some(1), 'b', 1)],
                |l, r, w| { out.push((l.copied(), r.copied(), w)); Ok(()) }).unwrap();
            assert_eq!(out, [(Some('a'), Some('b'), i64::MAX)]);
            assert_eq!(join.apply_batch([(Some(1), 'a', 1)], [], |_, _, _| panic!()), Err(Refusal::Overflow));
            assert_eq!(join.matches(Side::Left, &1).unwrap()[&'a'], i64::MAX);
        }
    }

    #[test]
    fn only_first_and_last_peer_change_left_presence() {
        for kind in [Join::Left, Join::Semi, Join::Anti] {
            let mut join = DeltaJoin::new(kind);
            let mut singles = Vec::new();
            for (side, key, row, delta) in [
                (Side::Left, Some(1), 'a', 2),
                (Side::Right, None, 'x', 1),
                (Side::Right, Some(1), 'b', 1),
                (Side::Right, Some(1), 'c', 1),
                (Side::Right, Some(1), 'b', -1),
                (Side::Right, Some(1), 'c', -1),
            ] {
                join.change(side, key, &row, delta, |left, right, weight| {
                    if right.is_none() {
                        assert_eq!(left, Some(&'a'));
                        singles.push(weight);
                    }
                    Ok(())
                }).unwrap();
            }
            assert_eq!(singles, if kind == Join::Semi { vec![2, -2] } else { vec![2, -2, 2] });
            assert!(join.indexes()[1].is_empty());
        }
    }

    type Told<K, V> = Vec<(K, Vec<Cell<V>>, i64)>;

    fn told<K: Ord + Clone, V: Ord + Clone>(groups: &mut Groups<K, V>) -> Told<K, V> {
        groups.finish(None, |key, cells, weight| (key.clone(), cells.to_vec(), weight)).unwrap().readable().unwrap()
    }

    /// The last answer that enters.
    fn entered<K: Ord + Clone, V: Ord + Clone>(groups: &mut Groups<K, V>) -> Option<Vec<Cell<V>>> {
        told(groups).into_iter().rev().find(|(_, _, weight)| *weight > 0).map(|(_, cells, _)| cells)
    }

    #[test]
    fn retract_last_non_null_and_keep_null_group_until_last_row() {
        let mut groups = Groups::<u8, i32>::new(vec![Reduction::Sum, Reduction::Min]);
        let row = [Cell::Integer(7), Cell::Ordered(7)];
        let null = [Cell::Null, Cell::Null];
        groups.change(1, &row, 2).unwrap();
        groups.change(1, &null, 1).unwrap();
        assert_eq!(told(&mut groups), vec![(1, vec![Cell::Integer(14), Cell::Ordered(7)], 1)]);
        groups.change(1, &row, -2).unwrap();
        assert_eq!(told(&mut groups), vec![(1, vec![Cell::Integer(14), Cell::Ordered(7)], -1), (1, null.to_vec(), 1)]);
        groups.change(1, &null, -1).unwrap();
        assert_eq!(told(&mut groups), vec![(1, null.to_vec(), -1)]);
        assert!(groups.groups.is_empty());
    }

    #[test]
    fn retracted_floats_match_the_ordered_seed_and_nonfinite_totals_refuse() {
        use crate::model::F64;

        let mut replay = Groups::<(), ()>::new(vec![Reduction::Sum, Reduction::Average]);
        let mut seed = Groups::<(), ()>::new(vec![Reduction::Sum, Reduction::Average]);
        let cells = |n| [Cell::Float(F64(n)), Cell::Float(F64(n))];
        for n in [1.0, 1e20, 2.0] {
            replay.change((), &cells(n), 1).unwrap();
        }
        told(&mut replay);
        replay.change((), &cells(1e20), -1).unwrap();
        for n in [2.0, 1.0] {
            seed.change((), &cells(n), 1).unwrap();
        }
        for groups in [&mut seed, &mut replay] {
            assert_eq!(entered(groups), Some(vec![Cell::Float(F64(3.0)), Cell::Float(F64(1.5))]));
            groups.change((), &cells(f64::MAX), 2).unwrap();
            assert_eq!(groups.finish(None, |_, _, _| ()), Ok(Published::Held));
        }
    }

    #[test]
    fn float_sums_follow_the_exact_rule_under_cancellation_and_retraction() {
        use rtdb_value::exact_sum::ExactSum;
        use crate::model::F64;

        for order in [[1e16, 1.0, -1e16], [-1e16, 1e16, 1.0], [1.0, -1e16, 1e16]] {
            let mut groups = Groups::<(), ()>::new(vec![Reduction::Sum]);
            groups.change((), &[Cell::Float(F64(0.1))], 3).unwrap();
            groups.change((), &[Cell::Float(F64(7.5))], 1).unwrap();
            for n in order { groups.change((), &[Cell::Float(F64(n))], 1).unwrap(); }
            groups.change((), &[Cell::Integer(4)], 1).unwrap();
            groups.change((), &[Cell::Float(F64(7.5))], -1).unwrap();
            let mut exact = ExactSum::default();
            exact.add_float(0.1, 3);
            exact.add_float(1.0, 1);
            exact.add_integer(4);
            assert_eq!(entered(&mut groups), Some(vec![Cell::Float(F64(exact.value()))]));
            for n in order { groups.change((), &[Cell::Float(F64(n))], -1).unwrap(); }
            groups.change((), &[Cell::Float(F64(0.1))], -3).unwrap();
            // Without float contributors the integer type returns.
            assert_eq!(entered(&mut groups), Some(vec![Cell::Integer(4)]));
        }
    }

    #[test]
    fn final_integer_overflow_refuses_after_within_batch_cancellation() {
        let mut groups = Groups::<(), ()>::new(vec![Reduction::Sum]);
        for n in [i64::MAX, 1, -1] {
            groups.change((), &[Cell::Integer(n)], 1).unwrap();
        }
        assert_eq!(entered(&mut groups), Some(vec![Cell::Integer(i64::MAX)]));
        groups.change((), &[Cell::Integer(-1)], -1).unwrap();
        assert_eq!(groups.finish(None, |_, _, _| ()), Ok(Published::Held));
    }

    #[test]
    fn unkeyed_rows_enforce_multiplicity_and_batch_consolidates_cross_terms() {
        let mut join = DeltaJoin::<i32, char>::new(Join::Left);
        assert_eq!(
            join.change(Side::Left, None, &'a', -1, |_, _, _| panic!("invalid retraction must not emit")),
            Err(Refusal::InvalidMultiplicity),
        );
        let mut emitted = Vec::new();
        join.apply_batch(
            [(None, 'a', 1), (Some(1), 'b', 1), (Some(1), 'b', -1), (Some(2), 'c', 1)],
            [(Some(2), 'x', 1)],
            |left, right, weight| {
                emitted.push((left.copied(), right.copied(), weight));
                Ok(())
            },
        ).unwrap();
        let mut net = std::collections::BTreeMap::new();
        for (l, r, w) in emitted {
            *net.entry((l, r)).or_insert(0) += w;
        }
        net.retain(|_, w| *w != 0);
        assert_eq!(net, std::collections::BTreeMap::from([((Some('a'), None), 1), ((Some('c'), Some('x')), 1)]));
        assert_eq!(join.matches(Side::Left, &2).and_then(|m| m.get(&'c')), Some(&1));
        assert_eq!(join.matches(Side::Right, &2).and_then(|m| m.get(&'x')), Some(&1));
        assert_eq!(join.unkeyed()[0].get(&'a'), Some(&1));
        assert!(join.retained_bytes(|_| 4, |_| 1) > 0);
    }

    #[test]
    fn bounded_groups_allow_replacement_at_limit_and_refuse_above_it() {
        let mut groups = Groups::<u8, i32>::with_limit(vec![Reduction::Count], 2).unwrap();
        groups.change(1, &[Cell::Integer(1)], 1).unwrap();
        groups.change(2, &[Cell::Integer(1)], 1).unwrap();
        told(&mut groups);
        assert_eq!(groups.len(), 2);

        // Replacing group 1 with group 3 stays within the limit of 2 live groups.
        groups.change(1, &[Cell::Integer(1)], -1).unwrap();
        groups.change(3, &[Cell::Integer(1)], 1).unwrap();
        told(&mut groups);
        assert_eq!(groups.len(), 2);
        let live: Vec<u8> = groups.live_groups_checked().unwrap().map(|(k, _)| *k).collect();
        assert_eq!(live, vec![2, 3]);

        // Adding a third live group refuses atomically before emitting.
        groups.change(4, &[Cell::Integer(1)], 1).unwrap();
        assert_eq!(groups.finish(None, |_, _, _| ()), Err(Refusal::GroupBound));
    }

    #[test]
    fn decimal_sums_handle_exact_retractions_within_batch_cancellations_and_38_digit_overflow() {
        let max_dec = 10_i128.pow(38) - 1;
        let mut groups = Groups::<u8, ()>::with_limit(vec![Reduction::DecimalSum(2)], 8).unwrap();
        groups.change(1, &[Cell::Decimal { scale: 2, unscaled: max_dec }], 1).unwrap();
        groups.change(1, &[Cell::Decimal { scale: 2, unscaled: 100 }], 1).unwrap();
        groups.change(1, &[Cell::Decimal { scale: 2, unscaled: -100 }], 1).unwrap();
        let published = told(&mut groups);
        assert_eq!(published, vec![(1, vec![Cell::Decimal { scale: 2, unscaled: max_dec }], 1)]);

        // Retracting -100 pushes total past 38 digits -> atomic Overflow refusal.
        groups.change(1, &[Cell::Decimal { scale: 2, unscaled: -100 }], -1).unwrap();
        assert_eq!(groups.finish(None, |_, _, _| ()), Ok(Published::Held));

        // Retracting max_dec in a subsequent step restores exact valid sum 100 (no sticky overflow).
        groups.change(1, &[Cell::Decimal { scale: 2, unscaled: max_dec }], -1).unwrap();
        let recovered = told(&mut groups);
        assert_eq!(recovered, vec![
            (1, vec![Cell::Decimal { scale: 2, unscaled: max_dec }], -1),
            (1, vec![Cell::Decimal { scale: 2, unscaled: 100 }], 1),
        ]);

        // Retracting all decimal contributors returns Cell::Null.
        let mut g2 = Groups::<u8, ()>::with_limit(vec![Reduction::Sum], 8).unwrap();
        g2.change(1, &[Cell::Decimal { scale: 2, unscaled: 250 }], 2).unwrap();
        g2.change(1, &[Cell::Null], 1).unwrap();
        assert_eq!(entered(&mut g2), Some(vec![Cell::Decimal { scale: 2, unscaled: 500 }]));
        g2.change(1, &[Cell::Decimal { scale: 2, unscaled: 250 }], -2).unwrap();
        let out = told(&mut g2);
        assert_eq!(out, vec![(1, vec![Cell::Decimal { scale: 2, unscaled: 500 }], -1), (1, vec![Cell::Null], 1)]);
    }

    #[test]
    fn float_sums_retract_extreme_magnitudes_nan_and_infinities_cleanly() {
        let mut groups = Groups::<u8, ()>::with_limit(vec![Reduction::Sum], 8).unwrap();
        groups.change(1, &[Cell::Float(F64(1e308))], 1).unwrap();
        groups.change(1, &[Cell::Float(F64(1.0))], 1).unwrap();
        told(&mut groups);
        groups.change(1, &[Cell::Float(F64(1e308))], -1).unwrap();
        let after_extreme = entered(&mut groups);
        assert_eq!(after_extreme, Some(vec![Cell::Float(F64(1.0))]));

        // Inserting NaN or infinity refuses Overflow at publication, and retracting restores exact 1.0.
        for special in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            groups.change(1, &[Cell::Float(F64(special))], 1).unwrap();
            assert_eq!(groups.finish(None, |_, _, _| ()), Ok(Published::Held));
            groups.change(1, &[Cell::Float(F64(special))], -1).unwrap();
            let restored = told(&mut groups);
            assert!(restored.is_empty());
            assert_eq!(groups.live_groups_checked().unwrap().next().unwrap().1, &[Cell::Float(F64(1.0))]);
        }
    }

    #[test]
    fn posting_budget_visits_only_the_changed_distinct_and_extreme_values() {
        let mut groups = Groups::<u8, i32>::new(vec![Reduction::Min, Reduction::Max, Reduction::CountDistinct]);
        for n in 0..1024 {
            groups.change(1, &vec![Cell::Ordered(n); 3], 1).unwrap();
        }
        let full = |g: &Groups<u8, i32>| g.checked_retained_bytes(|_| Ok(1), |_| Ok(4)).unwrap();
        let mut used = full(&groups);
        for (n, delta) in [(0, -1), (1023, -1), (512, 1), (512, -1), (2000, 1)] {
            let visits = std::cell::Cell::new(0);
            groups.change_with_budget(1, &vec![Cell::Ordered(n); 3], delta, &mut used, u64::MAX,
                |_| Ok(1), |value| {
                    assert_eq!(*value, n);
                    visits.set(visits.get() + 1);
                    Ok(4)
                }).unwrap();
            assert!(visits.get() <= 6);
            assert_eq!(used, full(&groups));
        }
    }

    #[test]
    fn count_distinct_bounds_decimal_widening_average_and_atomic_overflow_recovery() {
        // 1. Reduction::CountDistinct with duplicates, retractions, nulls, and DistinctBound.
        let mut g = Groups::<u8, i32>::with_bounds(vec![Reduction::Count, Reduction::CountDistinct], 8, 2).unwrap();
        g.change(1, &[Cell::Integer(1), Cell::Ordered(10)], 2).unwrap();
        g.change(1, &[Cell::Null, Cell::Null], 1).unwrap();
        g.change(1, &[Cell::Integer(1), Cell::Ordered(20)], 1).unwrap();
        assert_eq!(g.distinct_entries(), 2);
        let out = told(&mut g);
        assert_eq!(out, vec![(1, vec![Cell::Integer(3), Cell::Integer(2)], 1)]);

        // Third distinct entry refuses DistinctBound atomically before mutating.
        assert_eq!(g.change(1, &[Cell::Integer(1), Cell::Ordered(30)], 1), Err(Refusal::DistinctBound));
        assert_eq!(g.distinct_entries(), 2);

        // Retract 1 of 2 copies of 10: distinct stays 2; retract last copy: distinct -> 1, freeing a slot.
        g.change(1, &[Cell::Integer(1), Cell::Ordered(10)], -1).unwrap();
        assert_eq!(g.distinct_entries(), 2);
        g.change(1, &[Cell::Integer(1), Cell::Ordered(10)], -1).unwrap();
        assert_eq!(g.distinct_entries(), 1);
        g.change(1, &[Cell::Integer(1), Cell::Ordered(30)], 1).unwrap();
        assert_eq!(g.distinct_entries(), 2);

        // 2. Dynamic decimal scale widening & contraction in Reduction::Sum and Reduction::Average.
        let mut dec_g = Groups::<u8, ()>::with_bounds(vec![Reduction::Sum, Reduction::Average], 8, 8).unwrap();
        dec_g.change(1, &[Cell::Decimal { scale: 1, unscaled: 15 }, Cell::Decimal { scale: 1, unscaled: 15 }], 1).unwrap();
        dec_g.change(1, &[Cell::Decimal { scale: 3, unscaled: 500 }, Cell::Decimal { scale: 3, unscaled: 500 }], 1).unwrap();
        let ans = entered(&mut dec_g);
        assert_eq!(ans, Some(vec![Cell::Decimal { scale: 3, unscaled: 2000 }, Cell::Float(F64(1.0))]));
        dec_g.change(1, &[Cell::Decimal { scale: 3, unscaled: 500 }, Cell::Decimal { scale: 3, unscaled: 500 }], -1).unwrap();
        let ans = entered(&mut dec_g);
        assert_eq!(ans, Some(vec![Cell::Decimal { scale: 1, unscaled: 15 }, Cell::Float(F64(1.5))]));

        // The mean of the exact sum is rounded once. Rounding the sum, the power of ten or the quotient first misses it.
        let mut means = Groups::<u8, ()>::with_bounds(vec![Reduction::Average], 8, 8).unwrap();
        means.change(1, &[Cell::Decimal { scale: 1, unscaled: 3 }], 3).unwrap();
        means.change(2, &[Cell::Decimal { scale: 0, unscaled: (1 << 53) + 1 }], 3).unwrap();
        means.change(3, &[Cell::Decimal { scale: 38, unscaled: -(10_i128.pow(37)) }], 7).unwrap();
        let rounded: Vec<_> = told(&mut means).into_iter().map(|(key, cells, _)| (key, cells)).collect();
        assert_eq!(rounded, vec![
            (1, vec![Cell::Float(F64(0.3))]),
            (2, vec![Cell::Float(F64((1_i64 << 53) as f64))]),
            (3, vec![Cell::Float(F64(-0.1))]),
        ]);

        // 2b. F12-17 counterexamples #1 & #2: transient scale-38 row over 12.5 (scale 1)
        // and over 6 * (10^38 - 1) (scale 0, which exceeded 256 bits) must overflow only
        // while present and recover cleanly to exact pre-widening scale upon retraction.
        let mut f12_17 = Groups::<u8, ()>::with_bounds(vec![Reduction::Sum], 8, 8).unwrap();
        let max_dec = 10_i128.pow(38) - 1;
        f12_17.change(1, &[Cell::Decimal { scale: 1, unscaled: 125 }], 1).unwrap();
        f12_17.change(1, &[Cell::Decimal { scale: 38, unscaled: 1 }], 1).unwrap();
        assert_eq!(f12_17.finish(None, |_, _, _| ()), Ok(Published::Held));
        f12_17.change(1, &[Cell::Decimal { scale: 38, unscaled: 1 }], -1).unwrap();
        let recovered_12_5 = entered(&mut f12_17);
        assert_eq!(recovered_12_5, Some(vec![Cell::Decimal { scale: 1, unscaled: 125 }]));

        // The scale goes back to the finest one that is left, and the order of the rows does not show.
        let rows = [(3, 500), (1, 15), (2, 25), (0, 4)];
        for order in [[0, 1, 2, 3], [3, 2, 1, 0], [1, 3, 0, 2]] {
            let mut mixed = Groups::<u8, ()>::with_bounds(vec![Reduction::Sum], 8, 8).unwrap();
            for row in order {
                mixed.change(1, &[Cell::Decimal { scale: rows[row].0, unscaled: rows[row].1 }], 2).unwrap();
            }
            assert_eq!(entered(&mut mixed), Some(vec![Cell::Decimal { scale: 3, unscaled: 12_500 }]));
            mixed.change(1, &[Cell::Decimal { scale: 3, unscaled: 500 }], -2).unwrap();
            assert_eq!(entered(&mut mixed), Some(vec![Cell::Decimal { scale: 2, unscaled: 1150 }]));
            mixed.change(1, &[Cell::Decimal { scale: 1, unscaled: 15 }], -2).unwrap();
            mixed.change(1, &[Cell::Decimal { scale: 2, unscaled: 25 }], -2).unwrap();
            assert_eq!(entered(&mut mixed), Some(vec![Cell::Decimal { scale: 0, unscaled: 8 }]));
        }

        // Counterexample #2: 6 rows of (10^38 - 1) at scale 0 + transient 10^-38 at scale 38
        // stays exact in Signed384 and recovers to exact max_dec once 5 big rows & scale-38 row retract.
        let mut f12_17_big = Groups::<u8, ()>::with_bounds(vec![Reduction::Sum], 8, 8).unwrap();
        f12_17_big.change(1, &[Cell::Decimal { scale: 0, unscaled: max_dec }], 6).unwrap();
        f12_17_big.change(1, &[Cell::Decimal { scale: 38, unscaled: 1 }], 1).unwrap();
        assert_eq!(f12_17_big.finish(None, |_, _, _| ()), Ok(Published::Held));
        f12_17_big.change(1, &[Cell::Decimal { scale: 38, unscaled: 1 }], -1).unwrap();
        f12_17_big.change(1, &[Cell::Decimal { scale: 0, unscaled: max_dec }], -5).unwrap();
        let recovered_big = entered(&mut f12_17_big);
        assert_eq!(recovered_big, Some(vec![Cell::Decimal { scale: 0, unscaled: max_dec }]));

        // 3. Overflow on group 1 MUST NOT clear touched for sibling group 2; recovery publishes both.
        let mut ov = Groups::<u8, ()>::with_bounds(vec![Reduction::Sum], 8, 8).unwrap();
        ov.change(1, &[Cell::Integer(i64::MAX)], 1).unwrap();
        told(&mut ov);
        ov.change(1, &[Cell::Integer(1)], 1).unwrap();
        ov.change(2, &[Cell::Integer(42)], 1).unwrap();
        assert_eq!(ov.finish(None, |_, _, _| ()), Ok(Published::Held));
        assert!(ov.is_withheld());
        assert!(ov.live_groups_checked().is_err());

        ov.change(1, &[Cell::Integer(1)], -1).unwrap();
        let publication = ov.finish(None, |k, cells, w| (*k, cells.to_vec(), w)).unwrap();
        assert_eq!(publication, Published::Restored(vec![(2, vec![Cell::Integer(42)], 1)]));
        assert!(!ov.is_withheld());
        assert_eq!(ov.live_groups_checked().unwrap().count(), 2);
    }

    #[test]
    fn a_pair_that_fails_refuses_only_where_it_stands_after_the_commit() {
        // The predicate fails for a pair whose sum is ten.
        let truth = |l: &i32, r: &i32| if l + r == 10 { Err(Refusal::ByZero) } else { Ok(l + r > 0) };
        for kind in [Join::Inner, Join::Left, Join::Semi, Join::Anti] {
            let mut join = DeltaJoin::<i32, i32>::new(kind);
            join.apply_batch_where([(Some(1), 1, 1)], [(Some(1), 5, 2)], truth, |_, _, _| Ok(())).unwrap();
            // The new left row and the old right one never stand together.
            let left = [(Some(1), 1, -1), (Some(1), 5, 1)];
            join.apply_batch_where(left, [(Some(1), 5, -2), (Some(1), 6, 1)], truth, |_, _, _| Ok(())).unwrap();
            // A failure counts beside a match too, whichever side brings it.
            assert_eq!(join.apply_batch_where([], [(Some(1), 5, 1)], truth, |_, _, _| Ok(())), Err(Refusal::ByZero));
        }
    }

    #[test]
    fn delta_join_apply_batch_where_matches_cross_term_once_and_tracks_left_matched_counts() {
        for kind in [Join::Inner, Join::Left, Join::Semi, Join::Anti] {
            let mut join = DeltaJoin::<i32, i32>::new(kind);
            let mut net: std::collections::BTreeMap<(Option<i32>, Option<i32>), i64> = Default::default();
            // Simultaneous insert of left=5 and right=3 (fails right >= left) + right=7 (passes).
            join.apply_batch_where(
                [(Some(1), 5, 1)],
                [(Some(1), 3, 1), (Some(1), 7, 1)],
                |l, r| Ok(*r >= *l),
                |l, r, w| {
                    *net.entry((l.copied(), r.copied())).or_insert(0) += w;
                    Ok(())
                },
            )
            .unwrap();
            net.retain(|_, w| *w != 0);
            match kind {
                Join::Inner | Join::Left => {
                    assert_eq!(net, std::collections::BTreeMap::from([((Some(5), Some(7)), 1)]));
                },
                Join::Semi => {
                    assert_eq!(net, std::collections::BTreeMap::from([((Some(5), None), 1)]));
                },
                Join::Anti => {
                    assert!(net.is_empty());
                },
                Join::Right | Join::Full => unreachable!("the loop iterates Inner, Left, Semi and Anti only"),
            }
            // Simultaneous retraction of left=5 and right=7 returns net to empty.
            join.apply_batch_where(
                [(Some(1), 5, -1)],
                [(Some(1), 7, -1)],
                |l, r| Ok(*r >= *l),
                |l, r, w| {
                    *net.entry((l.copied(), r.copied())).or_insert(0) += w;
                    Ok(())
                },
            )
            .unwrap();
            net.retain(|_, w| *w != 0);
            assert!(net.is_empty());
        }
    }
}
