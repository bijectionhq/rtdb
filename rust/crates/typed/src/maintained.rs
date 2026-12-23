//! Passive operators for a single admitted, ordered full-image stream.
//! Apply consolidated changes under exclusive access. Discard the whole
//! circuit on error, including any output already produced in this step.

mod byte_sums;
pub mod coverage;
pub mod fused_top_k;
pub mod ranked_state;
pub mod relational;
pub mod text_top_k;
pub mod top_k;
mod window;
mod window_maps;
mod window_step;
pub mod vector_top_k;

use std::collections::BTreeMap;

use rtdb_value::exact_sum::{ExactSum, LinearSum, Total, decimal_mean};

pub use fused_top_k::{
    ComputedJoinOutput, DEFAULT_MAX_PARTNER_FANOUT_PER_KEY, DEFAULT_MAX_TOTAL_PARTNER_ROWS,
    FusedLeg, FusedLegChange, FusedLegKind, FusedTopEntry, FusedTopKStep, JoinedMode,
    JoinedPartnerChange, JoinedPartnerRowChange, MaintainedExactFusedTopK,
    MaintainedRankedJoinGuard, MaintainedRankedJoinState, PartnerGuardStep, PartnerRepairStep,
    PartnerStored, compute_joined_pairs,
};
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
    RelationNodeSpec, RelationSpec,
};
pub use text_top_k::{
    ExactTextChange, ExactTextStep, MaintainedExactTextTopK, TextAnalyzerKind, TextCandidate,
    TextCorpusMode, TextQuery, TextRowAnalysis, TextStatistics, TextTermSpec, analyze_text_row,
    analyze_text_str,
};
pub use top_k::{
    ExactVectorCounter, MAX_MAINTAINED_TOP_K, MaintainedTopK, PriorRowState, RankedIndexVersion,
    RankedKey, RankedMaintenance, RankedPlanEligibility, RankedPlanKind, RankedRowKey,
    RefillReason, TopKChange, TopKDelta, TopKOrder, TopKStep, classify_ranked_maintenance,
};
pub use vector_top_k::{
    ExactVectorChange, ExactVectorStep, MaintainedExactVectorTopK, VectorRowState,
    exact_cosine_distance, exact_vector_state, exact_vector_state_from_stored,
};

use crate::model::{F64, MAX_DECIMAL_PRECISION, Value};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    InvalidMultiplicity,
    Overflow,
    ScalarInexact,
    ByZero,
    InvalidMeasure,
    Fanout,
    GroupBound,
    DistinctBound,
    RowBound,
    MemoryBound,
    KeyOutOfScope,
    InvalidPlan,
    Poisoned,
}

pub(crate) fn checked_add_u64(a: u64, b: u64) -> Result<u64, Refusal> {
    a.checked_add(b).ok_or(Refusal::MemoryBound)
}

pub(crate) fn checked_mul_u64(a: u64, b: u64) -> Result<u64, Refusal> {
    a.checked_mul(b).ok_or(Refusal::MemoryBound)
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Maintained read refused: {self:?}")
    }
}

impl std::error::Error for Refusal {}

fn advance(count: &mut i64, delta: i64) -> Result<(), Refusal> {
    let next = count.checked_add(delta).ok_or(Refusal::Overflow)?;
    if next < 0 {
        return Err(Refusal::InvalidMultiplicity);
    }
    *count = next;
    Ok(())
}

enum MapMutation {
    Unchanged,
    Inserted,
    Removed,
}

fn adjust_map<V: Ord>(bag: &mut BTreeMap<V, i64>, value: V, delta: i64) -> Result<MapMutation, Refusal> {
    if let Some(count) = bag.get_mut(&value) {
        advance(count, delta)?;
        if *count == 0 {
            let _ = bag.remove_entry(&value);
            return Ok(MapMutation::Removed);
        }
        return Ok(MapMutation::Unchanged);
    }
    let mut count = 0i64;
    advance(&mut count, delta)?;
    if count == 0 {
        return Ok(MapMutation::Unchanged);
    }
    bag.insert(value, count);
    Ok(MapMutation::Inserted)
}

fn adjust<T: Ord>(bag: &mut BTreeMap<T, i64>, value: T, delta: i64) -> Result<(), Refusal> {
    let mut count = bag.get(&value).copied().unwrap_or_default();
    advance(&mut count, delta)?;
    if count == 0 {
        bag.remove(&value);
    } else {
        bag.insert(value, count);
    }
    Ok(())
}

fn consolidate_entry<T: Ord>(bag: &mut BTreeMap<T, i64>, value: T, delta: i64) -> Result<(), Refusal> {
    if delta == 0 {
        return Ok(());
    }
    let next = bag.get(&value).copied().unwrap_or(0).checked_add(delta).ok_or(Refusal::Overflow)?;
    if next == 0 {
        bag.remove(&value);
    } else {
        bag.insert(value, next);
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Join {
    Inner,
    Left,
    Right,
    Full,
    Semi,
    Anti,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Side {
    Left,
    Right,
}

impl Side {
    fn index(self) -> usize {
        match self {
            Self::Left => 0,
            Self::Right => 1,
        }
    }
}

impl Join {
    fn single(self, side: Side, matched: bool) -> bool {
        match self {
            Self::Inner => false,
            Self::Left | Self::Anti => side == Side::Left && !matched,
            Self::Right => side == Side::Right && !matched,
            Self::Full => !matched,
            Self::Semi => side == Side::Left && matched,
        }
    }
}

type Index<K, R> = BTreeMap<K, BTreeMap<R, i64>>;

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
                bytes = bytes.saturating_add(64).saturating_add(key_bytes(key));
                for row in rows.keys() {
                    bytes = bytes.saturating_add(72).saturating_add(row_bytes(row));
                }
            }
        }
        for bag in &self.unkeyed {
            for row in bag.keys() {
                bytes = bytes.saturating_add(72).saturating_add(row_bytes(row));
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

    // Admit the complete signed side against the same seed before any
    // callbacks. A cancellation may cross i64 bounds in delivery order.
    fn admit_side(
        &self,
        side: Side,
        changes: impl IntoIterator<Item = (Option<K>, R, i64)>,
    ) -> Result<Vec<(Option<K>, R, i64)>, Refusal> {
        let mut net = BTreeMap::new();
        for (key, row, delta) in changes {
            if delta == 0 { continue; }
            let identity = (key, row);
            let count = net.get(&identity).copied().unwrap_or(0i128)
                .checked_add(i128::from(delta)).ok_or(Refusal::Overflow)?;
            if count == 0 {
                net.remove(&identity);
            } else {
                net.insert(identity, count);
            }
        }
        let mut admitted = Vec::with_capacity(net.len());
        for ((key, row), delta) in net {
            let prior = match &key {
                Some(key) => self.matches(side, key).and_then(|rows| rows.get(&row)),
                None => self.unkeyed[side.index()].get(&row),
            };
            coverage::next_count(prior.copied().unwrap_or_default(), delta)?;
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
    /// deciding `Inner`/`Left`/`Semi`/`Anti` matching.
    pub fn apply_batch_where(
        &mut self,
        left: impl IntoIterator<Item = (Option<K>, R, i64)>,
        right: impl IntoIterator<Item = (Option<K>, R, i64)>,
        mut matches_pair: impl FnMut(&R, &R) -> Result<bool, Refusal>,
        mut emit: impl FnMut(Option<&R>, Option<&R>, i64) -> Result<(), Refusal>,
    ) -> Result<(), Refusal> {
        if !matches!(self.kind, Join::Inner | Join::Left | Join::Semi | Join::Anti) {
            return Err(Refusal::InvalidPlan);
        }
        let left = self.admit_side(Side::Left, left)?;
        let right = self.admit_side(Side::Right, right)?;
        for (key, row, delta) in left {
            self.change_where(Side::Left, key, &row, delta, &mut matches_pair, &mut emit)?;
        }
        for (key, row, delta) in right {
            self.change_where(Side::Right, key, &row, delta, &mut matches_pair, &mut emit)?;
        }
        Ok(())
    }

    fn change_where(
        &mut self,
        side: Side,
        key: Option<K>,
        row: &R,
        delta: i64,
        matches_pair: &mut impl FnMut(&R, &R) -> Result<bool, Refusal>,
        emit: &mut impl FnMut(Option<&R>, Option<&R>, i64) -> Result<(), Refusal>,
    ) -> Result<(), Refusal> {
        if delta == 0 {
            return Ok(());
        }
        let kind = self.kind;
        let Some(key) = key else {
            adjust(&mut self.unkeyed[side.index()], row.clone(), delta)?;
            if kind.single(side, false) {
                match side {
                    Side::Left => emit(Some(row), None, delta)?,
                    Side::Right => emit(None, Some(row), delta)?,
                }
            }
            return Ok(());
        };
        match side {
            Side::Left => {
                let was_present = self.left.get(&key).is_some_and(|rows| rows.contains_key(row));
                let rows = self.left.entry(key.clone()).or_default();
                let adjusted = adjust(rows, row.clone(), delta);
                let is_present = rows.contains_key(row);
                if rows.is_empty() {
                    self.left.remove(&key);
                }
                adjusted?;

                if kind == Join::Inner {
                    if let Some(matches) = self.right.get(&key) {
                        for (peer, &count) in matches {
                            if matches_pair(row, peer)? {
                                let weight = count.checked_mul(delta).ok_or(Refusal::Overflow)?;
                                emit(Some(row), Some(peer), weight)?;
                            }
                        }
                    }
                    return Ok(());
                }

                let matched_count = if !was_present {
                    let mut matched: i64 = 0;
                    if let Some(matches) = self.right.get(&key) {
                        for (peer, &count) in matches {
                            if matches_pair(row, peer)? {
                                matched = matched.checked_add(count).ok_or(Refusal::Overflow)?;
                                if kind == Join::Left {
                                    let weight = count.checked_mul(delta).ok_or(Refusal::Overflow)?;
                                    emit(Some(row), Some(peer), weight)?;
                                }
                            }
                        }
                    }
                    if is_present {
                        self.left_matched.entry(key).or_default().insert(row.clone(), matched);
                    }
                    matched
                } else if !is_present {
                    let matched = if let Some(bucket) = self.left_matched.get_mut(&key) {
                        let removed = bucket.remove(row).ok_or(Refusal::InvalidMultiplicity)?;
                        if bucket.is_empty() {
                            self.left_matched.remove(&key);
                        }
                        removed
                    } else {
                        return Err(Refusal::InvalidMultiplicity);
                    };
                    if kind == Join::Left && let Some(matches) = self.right.get(&key) {
                        for (peer, &count) in matches {
                            if matches_pair(row, peer)? {
                                let weight = count.checked_mul(delta).ok_or(Refusal::Overflow)?;
                                emit(Some(row), Some(peer), weight)?;
                            }
                        }
                    }
                    matched
                } else {
                    let matched = self
                        .left_matched
                        .get(&key)
                        .and_then(|bucket| bucket.get(row))
                        .copied()
                        .ok_or(Refusal::InvalidMultiplicity)?;
                    if kind == Join::Left && let Some(matches) = self.right.get(&key) {
                        for (peer, &count) in matches {
                            if matches_pair(row, peer)? {
                                let weight = count.checked_mul(delta).ok_or(Refusal::Overflow)?;
                                emit(Some(row), Some(peer), weight)?;
                            }
                        }
                    }
                    matched
                };
                if kind.single(Side::Left, matched_count > 0) {
                    emit(Some(row), None, delta)?;
                }
                Ok(())
            },
            Side::Right => {
                let rows = self.right.entry(key.clone()).or_default();
                let adjusted = adjust(rows, row.clone(), delta);
                if rows.is_empty() {
                    self.right.remove(&key);
                }
                adjusted?;

                if let Some(left_rows) = self.left.get(&key) {
                    let track_matched = matches!(kind, Join::Left | Join::Semi | Join::Anti);
                    let mut matched_bucket = if track_matched {
                        self.left_matched.get_mut(&key)
                    } else {
                        None
                    };
                    for (peer, &l_count) in left_rows {
                        if !matches_pair(peer, row)? {
                            continue;
                        }
                        if matches!(kind, Join::Inner | Join::Left) {
                            let weight = l_count.checked_mul(delta).ok_or(Refusal::Overflow)?;
                            emit(Some(peer), Some(row), weight)?;
                        }
                        if track_matched {
                            let m = matched_bucket
                                .as_mut()
                                .and_then(|bucket| bucket.get_mut(peer))
                                .ok_or(Refusal::InvalidMultiplicity)?;
                            let before = *m > 0;
                            advance(m, delta)?;
                            let after = *m > 0;
                            let transition = i64::from(kind.single(Side::Left, after))
                                - i64::from(kind.single(Side::Left, before));
                            if transition != 0 {
                                let weight = transition.checked_mul(l_count).ok_or(Refusal::Overflow)?;
                                emit(Some(peer), None, weight)?;
                            }
                        }
                    }
                }
                Ok(())
            },
        }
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
            adjust(&mut self.unkeyed[side.index()], row.clone(), delta)?;
            if kind.single(side, false) {
                match side {
                    Side::Left => emit(Some(row), None, delta)?,
                    Side::Right => emit(None, Some(row), delta)?,
                }
            }
            return Ok(());
        };
        let (own, opposite, other) = match side {
            Side::Left => (&mut self.left, &self.right, Side::Right),
            Side::Right => (&mut self.right, &self.left, Side::Left),
        };
        let before = own.contains_key(&key);
        let rows = own.entry(key.clone()).or_default();
        let adjusted = adjust(rows, row.clone(), delta);
        let after = !rows.is_empty();
        if !after {
            own.remove(&key);
        }
        adjusted?;
        let matches = opposite.get(&key);
        if kind.single(side, matches.is_some()) {
            match side {
                Side::Left => emit(Some(row), None, delta)?,
                Side::Right => emit(None, Some(row), delta)?,
            }
        }
        let transition = i64::from(kind.single(other, after)) - i64::from(kind.single(other, before));
        let pairs = !matches!(kind, Join::Semi | Join::Anti);
        if let Some(matches) = matches.filter(|_| pairs || transition != 0) {
            for (peer, &count) in matches {
                if pairs {
                    let weight = count.checked_mul(delta).ok_or(Refusal::Overflow)?;
                    match side {
                        Side::Left => emit(Some(row), Some(peer), weight)?,
                        Side::Right => emit(Some(peer), Some(row), weight)?,
                    }
                }
                if transition != 0 {
                    let weight = transition.checked_mul(count).ok_or(Refusal::Overflow)?;
                    match other {
                        Side::Left => emit(Some(peer), None, weight)?,
                        Side::Right => emit(None, Some(peer), weight)?,
                    }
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

fn mul_u128_wide(x: u128, y: u128) -> (u128, u128) {
    let x0 = x & u128::from(u64::MAX);
    let x1 = x >> 64;
    let y0 = y & u128::from(u64::MAX);
    let y1 = y >> 64;

    let p00 = x0 * y0;
    let p01 = x0 * y1;
    let p10 = x1 * y0;
    let p11 = x1 * y1;

    let (mid, mid_carry) = p01.overflowing_add(p10);
    let (lo, lo_carry) = p00.overflowing_add(mid << 64);
    let hi = p11
        + (mid >> 64)
        + (u128::from(mid_carry) << 64)
        + u128::from(lo_carry);
    (hi, lo)
}

/// Exact signed 384-bit little-endian two's-complement integer for exact
/// decimal sums across arbitrary inserts, retractions, mixed scales (`0..=38`),
/// and within-batch cancellations.
///
/// Any admitted 38-digit decimal (`|unscaled| < 10^38 < 2^127`) aligned to max
/// scale 38 (`* 10^38 < 2^253`) and summed over up to `2^63` rows (`< 2^379`)
/// stays strictly within `Signed384` (`< 2^383`), eliminating mid-accumulation
/// overflow under transient high-scale rows (`F12-17`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Signed384 {
    limbs: [u64; 6],
}

impl Signed384 {
    const ZERO: Self = Self { limbs: [0; 6] };
    const MIN_LIMBS: [u64; 6] = [0, 0, 0, 0, 0, 1_u64 << 63];

    fn is_negative(self) -> bool {
        (self.limbs[5] >> 63) != 0
    }

    fn negated(self) -> Option<Self> {
        if self.limbs == Self::MIN_LIMBS {
            return None;
        }
        let mut out = [0u64; 6];
        let mut carry = 1u64;
        for i in 0..6 {
            let (v, c) = (!self.limbs[i]).overflowing_add(carry);
            out[i] = v;
            carry = u64::from(c);
        }
        Some(Self { limbs: out })
    }

    fn unsigned_abs(self) -> Option<[u64; 6]> {
        if self.is_negative() {
            self.negated().map(|pos| pos.limbs)
        } else {
            Some(self.limbs)
        }
    }

    fn checked_add(self, rhs: Self) -> Option<Self> {
        let mut out = [0u64; 6];
        let mut carry = false;
        for i in 0..6 {
            let (s1, c1) = self.limbs[i].overflowing_add(rhs.limbs[i]);
            let (s2, c2) = s1.overflowing_add(u64::from(carry));
            out[i] = s2;
            carry = c1 || c2;
        }
        let result = Self { limbs: out };
        if self.is_negative() == rhs.is_negative() && result.is_negative() != self.is_negative() {
            None
        } else {
            Some(result)
        }
    }

    fn mul_i128_i64(a: i128, b: i64) -> Self {
        if a == 0 || b == 0 {
            return Self::ZERO;
        }
        let negative = (a < 0) ^ (b < 0);
        let (hi_u, lo_u) = mul_u128_wide(a.unsigned_abs(), u128::from(b.unsigned_abs()));
        let pos = Self {
            limbs: [
                lo_u as u64,
                (lo_u >> 64) as u64,
                hi_u as u64,
                (hi_u >> 64) as u64,
                0,
                0,
            ],
        };
        if negative {
            pos.negated().expect("190-bit magnitude fits in Signed384")
        } else {
            pos
        }
    }

    fn checked_mul_pow10(self, exp: u8) -> Option<Self> {
        if exp == 0 || self == Self::ZERO {
            return Some(self);
        }
        let negative = self.is_negative();
        let mut limbs = self.unsigned_abs()?;
        let mut remaining = u32::from(exp);
        while remaining > 0 {
            let step = remaining.min(18);
            let factor = 10_u128.pow(step);
            let mut carry: u128 = 0;
            for limb in &mut limbs {
                let prod = u128::from(*limb) * factor + carry;
                *limb = prod as u64;
                carry = prod >> 64;
            }
            if carry != 0 {
                return None;
            }
            remaining -= step;
        }
        if negative {
            if limbs == Self::MIN_LIMBS {
                return Some(Self { limbs });
            }
            if (limbs[5] >> 63) != 0 {
                return None;
            }
            Self { limbs }.negated()
        } else {
            if (limbs[5] >> 63) != 0 {
                return None;
            }
            Some(Self { limbs })
        }
    }

    fn div_exact_pow10(self, exp: u8) -> Option<Self> {
        if exp == 0 || self == Self::ZERO {
            return Some(self);
        }
        let negative = self.is_negative();
        let mut limbs = self.unsigned_abs()?;
        let mut remaining = u32::from(exp);
        while remaining > 0 {
            let step = remaining.min(18);
            let div = 10_u128.pow(step);
            let mut rem: u128 = 0;
            for i in (0..6).rev() {
                let cur = (rem << 64) | u128::from(limbs[i]);
                limbs[i] = (cur / div) as u64;
                rem = cur % div;
            }
            if rem != 0 {
                return None;
            }
            remaining -= step;
        }
        if (limbs[5] >> 63) != 0 {
            return None;
        }
        let pos = Self { limbs };
        if negative { pos.negated() } else { Some(pos) }
    }

    fn to_i128(self) -> Option<i128> {
        let lo = u128::from(self.limbs[0]) | (u128::from(self.limbs[1]) << 64);
        let val = lo as i128;
        let fill = if val < 0 { u64::MAX } else { 0 };
        (self.limbs[2] == fill
            && self.limbs[3] == fill
            && self.limbs[4] == fill
            && self.limbs[5] == fill)
            .then_some(val)
    }
}

/// Exact incremental decimal sum with signed retractions.
///
/// Used in fixed-scale mode by `Reduction::DecimalSum` and `MeasureFold::DecimalSum`
/// (via [`Self::change`]), and in dynamically widening/contracting scale mode by
/// `Reduction::Sum` / `Reduction::Average` (via [`Self::change_widening`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DecimalAccumulator {
    scale: u8,
    contributors: i64,
    total: Signed384,
    scale_counts: Option<BTreeMap<u8, i64>>,
}

impl DecimalAccumulator {
    pub(crate) fn new(scale: u8) -> Self {
        Self { scale, contributors: 0, total: Signed384::ZERO, scale_counts: None }
    }

    pub(crate) fn contributors(&self) -> i64 {
        self.contributors
    }

    fn extra_bytes(&self) -> u64 {
        self.scale_counts.as_ref().map_or(0, |counts| (counts.len() as u64).saturating_mul(48))
    }

    pub(crate) fn change(&mut self, scale: u8, unscaled: i128, delta: i64) -> Result<(), Refusal> {
        if delta == 0 {
            return Ok(());
        }
        if scale > self.scale || self.scale > MAX_DECIMAL_PRECISION {
            return Err(Refusal::InvalidMeasure);
        }
        let next_contributors = self.contributors.checked_add(delta).ok_or(Refusal::Overflow)?;
        if next_contributors < 0 {
            return Err(Refusal::InvalidMultiplicity);
        }
        let term = Signed384::mul_i128_i64(unscaled, delta)
            .checked_mul_pow10(self.scale - scale)
            .ok_or(Refusal::Overflow)?;
        let next_total = self.total.checked_add(term).ok_or(Refusal::Overflow)?;
        self.contributors = next_contributors;
        self.total = next_total;
        Ok(())
    }

    pub(crate) fn change_widening(&mut self, scale: u8, unscaled: i128, delta: i64) -> Result<(), Refusal> {
        if delta == 0 {
            return Ok(());
        }
        if scale > MAX_DECIMAL_PRECISION {
            return Err(Refusal::InvalidMeasure);
        }
        let next_contributors = self.contributors.checked_add(delta).ok_or(Refusal::Overflow)?;
        if next_contributors < 0 {
            return Err(Refusal::InvalidMultiplicity);
        }
        if self.scale_counts.is_none() && scale == self.scale {
            let term = Signed384::mul_i128_i64(unscaled, delta);
            let next_total = self.total.checked_add(term).ok_or(Refusal::Overflow)?;
            self.contributors = next_contributors;
            self.total = next_total;
            return Ok(());
        }
        if self.scale_counts.is_none() {
            if delta < 0 {
                return Err(Refusal::InvalidMultiplicity);
            }
            if self.contributors == 0 {
                self.scale = scale;
                self.contributors = next_contributors;
                self.total = Signed384::mul_i128_i64(unscaled, delta);
                return Ok(());
            }
            let target_scale = self.scale.max(scale);
            let base_total = self
                .total
                .checked_mul_pow10(target_scale - self.scale)
                .ok_or(Refusal::Overflow)?;
            let term = Signed384::mul_i128_i64(unscaled, delta)
                .checked_mul_pow10(target_scale - scale)
                .ok_or(Refusal::Overflow)?;
            let next_total = base_total.checked_add(term).ok_or(Refusal::Overflow)?;
            let mut counts = BTreeMap::new();
            counts.insert(self.scale, self.contributors);
            counts.insert(scale, delta);
            self.scale = target_scale;
            self.contributors = next_contributors;
            self.total = next_total;
            self.scale_counts = Some(counts);
            return Ok(());
        }

        let counts = self.scale_counts.as_ref().expect("checked is_some above");
        let cur_for_scale = counts.get(&scale).copied().unwrap_or(0);
        let next_for_scale = cur_for_scale.checked_add(delta).ok_or(Refusal::Overflow)?;
        if next_for_scale < 0 {
            return Err(Refusal::InvalidMultiplicity);
        }
        let work_scale = self.scale.max(scale);
        let base_total = self
            .total
            .checked_mul_pow10(work_scale - self.scale)
            .ok_or(Refusal::Overflow)?;
        let term = Signed384::mul_i128_i64(unscaled, delta)
            .checked_mul_pow10(work_scale - scale)
            .ok_or(Refusal::Overflow)?;
        let mut next_total = base_total.checked_add(term).ok_or(Refusal::Overflow)?;
        let final_scale = if next_contributors == 0 {
            0
        } else if next_for_scale > 0 {
            counts.keys().next_back().copied().unwrap_or(scale).max(scale)
        } else {
            counts.keys().rev().copied().find(|&s| s != scale).unwrap_or(0)
        };
        if next_contributors == 0 {
            self.scale = 0;
            self.contributors = 0;
            self.total = Signed384::ZERO;
            self.scale_counts = None;
            return Ok(());
        }
        if final_scale < work_scale {
            next_total = next_total
                .div_exact_pow10(work_scale - final_scale)
                .ok_or(Refusal::Overflow)?;
        }
        let counts_mut = self.scale_counts.as_mut().expect("checked is_some above");
        if next_for_scale == 0 {
            counts_mut.remove(&scale);
        } else {
            counts_mut.insert(scale, next_for_scale);
        }
        if counts_mut.len() <= 1 {
            self.scale_counts = None;
        }
        self.scale = final_scale;
        self.contributors = next_contributors;
        self.total = next_total;
        Ok(())
    }

    pub(crate) fn answer<V>(&self) -> Result<Cell<V>, Refusal> {
        if self.contributors == 0 {
            return Ok(Cell::Null);
        }
        let unscaled = self.total.to_i128().ok_or(Refusal::Overflow)?;
        if Value::decimal(unscaled, u32::from(self.scale)).is_none() {
            return Err(Refusal::Overflow);
        }
        Ok(Cell::Decimal { scale: self.scale, unscaled })
    }

    /// Snapshot narrowing: `Value::Null` when empty or outside 38-digit decimal range.
    pub(crate) fn answer_value(&self) -> Value {
        if self.contributors == 0 {
            return Value::Null;
        }
        let Some(unscaled) = self.total.to_i128() else {
            return Value::Null;
        };
        Value::decimal(unscaled, u32::from(self.scale)).unwrap_or(Value::Null)
    }

    /// The mean of the exact sum, rounded once as `rtdb_value::exact_sum` rounds every average.
    pub(crate) fn average<V>(&self) -> Result<Cell<V>, Refusal> {
        let count = u64::try_from(self.contributors).map_err(|_| Refusal::InvalidMultiplicity)?;
        match decimal_mean(self.total.limbs, self.scale, count) {
            None => Ok(Cell::Null),
            Some(average) if average.is_finite() => Ok(Cell::Float(F64(average))),
            Some(_) => Err(Refusal::Overflow),
        }
    }
}

enum NumericSum {
    Empty,
    Linear(LinearSum),
    Decimal(DecimalAccumulator),
}

enum AverageAccumulator {
    Empty,
    Linear(LinearSum),
    Decimal(DecimalAccumulator),
}

enum Accumulator<V> {
    Count(i64),
    Distinct(BTreeMap<V, i64>),
    /// Exact numeric sum: Int64/Float64 via `LinearSum`, or exact widening Decimal.
    Numeric(NumericSum),
    /// Fixed-scale decimal sum (`Reduction::DecimalSum`).
    Decimal(DecimalAccumulator),
    /// Average over Int64/Float64 (`LinearSum`) or exact widening Decimal.
    Average(AverageAccumulator),
    Extreme(BTreeMap<V, i64>),
}

impl<V: Ord + Clone> Accumulator<V> {
    fn new(reduction: Reduction) -> Self {
        match reduction {
            Reduction::Count => Self::Count(0),
            Reduction::CountDistinct => Self::Distinct(BTreeMap::new()),
            Reduction::Sum => Self::Numeric(NumericSum::Empty),
            Reduction::DecimalSum(scale) => Self::Decimal(DecimalAccumulator::new(scale)),
            Reduction::Average => Self::Average(AverageAccumulator::Empty),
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
            (Self::Distinct(values), Cell::Ordered(value)) => {
                adjust_map(values, value, delta).map(Some)
            },
            // Signed intermediate sums stay exact; only a negative multiplicity refuses.
            (Self::Numeric(sum), Cell::Integer(n)) => {
                let linear = match sum {
                    NumericSum::Empty => {
                        *sum = NumericSum::Linear(LinearSum::default());
                        let NumericSum::Linear(linear) = sum else { unreachable!() };
                        linear
                    },
                    NumericSum::Linear(linear) => linear,
                    NumericSum::Decimal(_) => return Err(Refusal::InvalidMeasure),
                };
                linear.add_integer(n, delta);
                if !linear.is_multiset() {
                    return Err(Refusal::InvalidMultiplicity);
                }
                if linear.contributors() == 0 {
                    *sum = NumericSum::Empty;
                }
                Ok(None)
            },
            (Self::Numeric(sum), Cell::Float(n)) => {
                let linear = match sum {
                    NumericSum::Empty => {
                        *sum = NumericSum::Linear(LinearSum::default());
                        let NumericSum::Linear(linear) = sum else { unreachable!() };
                        linear
                    },
                    NumericSum::Linear(linear) => linear,
                    NumericSum::Decimal(_) => return Err(Refusal::InvalidMeasure),
                };
                linear.add_float(n.0, delta);
                if !linear.is_multiset() {
                    return Err(Refusal::InvalidMultiplicity);
                }
                if linear.contributors() == 0 {
                    *sum = NumericSum::Empty;
                }
                Ok(None)
            },
            (Self::Numeric(sum), Cell::Decimal { scale, unscaled }) => {
                let dec = match sum {
                    NumericSum::Empty => {
                        if scale > MAX_DECIMAL_PRECISION {
                            return Err(Refusal::InvalidMeasure);
                        }
                        *sum = NumericSum::Decimal(DecimalAccumulator::new(scale));
                        let NumericSum::Decimal(dec) = sum else { unreachable!() };
                        dec
                    },
                    NumericSum::Decimal(dec) => dec,
                    NumericSum::Linear(_) => return Err(Refusal::InvalidMeasure),
                };
                dec.change_widening(scale, unscaled, delta)?;
                if dec.contributors() == 0 {
                    *sum = NumericSum::Empty;
                }
                Ok(None)
            },
            (Self::Decimal(dec), Cell::Decimal { scale, unscaled }) => {
                dec.change(scale, unscaled, delta)?;
                Ok(None)
            },
            (Self::Average(avg), Cell::Integer(n)) => {
                let linear = match avg {
                    AverageAccumulator::Empty => {
                        *avg = AverageAccumulator::Linear(LinearSum::default());
                        let AverageAccumulator::Linear(linear) = avg else { unreachable!() };
                        linear
                    },
                    AverageAccumulator::Linear(linear) => linear,
                    AverageAccumulator::Decimal(_) => return Err(Refusal::InvalidMeasure),
                };
                linear.add_integer(n, delta);
                if !linear.is_multiset() {
                    return Err(Refusal::InvalidMultiplicity);
                }
                if linear.contributors() == 0 {
                    *avg = AverageAccumulator::Empty;
                }
                Ok(None)
            },
            (Self::Average(avg), Cell::Float(n)) => {
                let linear = match avg {
                    AverageAccumulator::Empty => {
                        *avg = AverageAccumulator::Linear(LinearSum::default());
                        let AverageAccumulator::Linear(linear) = avg else { unreachable!() };
                        linear
                    },
                    AverageAccumulator::Linear(linear) => linear,
                    AverageAccumulator::Decimal(_) => return Err(Refusal::InvalidMeasure),
                };
                linear.add_float(n.0, delta);
                if !linear.is_multiset() {
                    return Err(Refusal::InvalidMultiplicity);
                }
                if linear.contributors() == 0 {
                    *avg = AverageAccumulator::Empty;
                }
                Ok(None)
            },
            (Self::Average(avg), Cell::Decimal { scale, unscaled }) => {
                let dec = match avg {
                    AverageAccumulator::Empty => {
                        if scale > MAX_DECIMAL_PRECISION {
                            return Err(Refusal::InvalidMeasure);
                        }
                        *avg = AverageAccumulator::Decimal(DecimalAccumulator::new(scale));
                        let AverageAccumulator::Decimal(dec) = avg else { unreachable!() };
                        dec
                    },
                    AverageAccumulator::Decimal(dec) => dec,
                    AverageAccumulator::Linear(_) => return Err(Refusal::InvalidMeasure),
                };
                dec.change_widening(scale, unscaled, delta)?;
                if dec.contributors() == 0 {
                    *avg = AverageAccumulator::Empty;
                }
                Ok(None)
            },
            (Self::Extreme(values), Cell::Ordered(value)) => {
                adjust_map(values, value, delta).map(Some)
            },
            _ => Err(Refusal::InvalidMeasure),
        }
    }

    fn answer(&self, reduction: Reduction) -> Result<Cell<V>, Refusal> {
        match self {
            Self::Count(count) => Ok(Cell::Integer(*count)),
            Self::Distinct(values) => {
                i64::try_from(values.len()).map(Cell::Integer).map_err(|_| Refusal::Overflow)
            },
            Self::Extreme(values) => {
                let bound = if matches!(reduction, Reduction::Min) {
                    values.first_key_value()
                } else {
                    values.last_key_value()
                };
                Ok(bound.map_or(Cell::Null, |(v, _)| Cell::Ordered(v.clone())))
            },
            // The read subsystem's narrowing point, with the maintained
            // presentation: seed, replay and a fresh read agree in any order.
            Self::Numeric(NumericSum::Empty) => Ok(Cell::Null),
            Self::Numeric(NumericSum::Linear(sum)) => match sum.total() {
                Total::Empty => Ok(Cell::Null),
                // A maintained answer cannot present overflow as an all-null group.
                Total::Integer(total) => i64::try_from(total).map(Cell::Integer).map_err(|_| Refusal::Overflow),
                Total::Float(total) => {
                    if !total.is_finite() { return Err(Refusal::Overflow); }
                    Ok(Cell::Float(F64(total)))
                },
            },
            Self::Numeric(NumericSum::Decimal(dec)) | Self::Decimal(dec) => dec.answer(),
            Self::Average(AverageAccumulator::Empty) => Ok(Cell::Null),
            Self::Average(AverageAccumulator::Linear(sum)) => match sum.average() {
                None => Ok(Cell::Null),
                Some(average) => {
                    if !average.is_finite() { return Err(Refusal::Overflow); }
                    Ok(Cell::Float(F64(average)))
                },
            },
            Self::Average(AverageAccumulator::Decimal(dec)) => dec.average(),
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
            Self::Count(_)
            | Self::Numeric(NumericSum::Empty)
            | Self::Average(AverageAccumulator::Empty) => Ok(0),
            Self::Numeric(NumericSum::Decimal(dec))
            | Self::Decimal(dec)
            | Self::Average(AverageAccumulator::Decimal(dec)) => Ok(dec.extra_bytes()),
            Self::Numeric(NumericSum::Linear(sum))
            | Self::Average(AverageAccumulator::Linear(sum)) => {
                u64::try_from(sum.retained_bytes()).map_err(|_| Refusal::Overflow)
            },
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

struct Group<V> {
    rows: i64,
    measures: Vec<Accumulator<V>>,
    published: Option<Vec<Cell<V>>>,
}

/// The empty global key is supplied only for plans emitting a zero row.
pub struct Groups<K, V> {
    reductions: Vec<Reduction>,
    groups: BTreeMap<K, Group<V>>,
    touched: std::collections::BTreeSet<K>,
    limit: Option<usize>,
    distinct_limit: Option<usize>,
    distinct_entries: usize,
    overflow_pending: bool,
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
            overflow_pending: false,
        }
    }

    pub fn with_limit(reductions: Vec<Reduction>, limit: usize) -> Result<Self, Refusal> {
        if limit == 0
            || reductions.iter().any(|r| matches!(r, Reduction::DecimalSum(scale) if *scale > MAX_DECIMAL_PRECISION))
        {
            return Err(Refusal::InvalidPlan);
        }
        Ok(Self {
            reductions,
            groups: BTreeMap::new(),
            touched: Default::default(),
            limit: Some(limit),
            distinct_limit: None,
            distinct_entries: 0,
            overflow_pending: false,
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
        if limit == 0
            || distinct_limit == 0
            || reductions.iter().any(|r| matches!(r, Reduction::DecimalSum(scale) if *scale > MAX_DECIMAL_PRECISION))
        {
            return Err(Refusal::InvalidPlan);
        }
        Ok(Self {
            reductions,
            groups: BTreeMap::new(),
            touched: Default::default(),
            limit: Some(limit),
            distinct_limit: Some(distinct_limit),
            distinct_entries: 0,
            overflow_pending: false,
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

    /// True while the most recent [`Self::finish`] refused [`Refusal::Overflow`]
    /// and a subsequent retraction has not yet restored a representable answer.
    pub fn is_overflow_pending(&self) -> bool {
        self.overflow_pending
    }

    /// Currently published live groups in key order, ready for snapshot or page rendering.
    pub fn live_groups(&self) -> impl Iterator<Item = (&K, &[Cell<V>])> {
        self.groups.iter().filter_map(|(key, group)| {
            group.published.as_deref().map(|cells| (key, cells))
        })
    }

    /// Currently published live groups, refusing [`Refusal::Overflow`] whenever
    /// an uncommitted overflow is pending so stale pre-overflow groups are never served.
    pub fn live_groups_checked(&self) -> Result<impl Iterator<Item = (&K, &[Cell<V>])>, Refusal> {
        if self.overflow_pending {
            return Err(Refusal::Overflow);
        }
        Ok(self.live_groups())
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

    fn change_checked<FK, FV>(
        &mut self,
        key: K,
        values: &[Cell<V>],
        delta: i64,
        mut budget: Option<(&mut u64, u64, FK, FV)>,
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
        let next_rows = cur_rows.checked_add(delta).ok_or(Refusal::Overflow)?;
        if next_rows < 0 {
            return Err(Refusal::InvalidMultiplicity);
        }

        let mut added_distinct: usize = 0;
        let mut added_bytes: u64 = 0;

        if existing.is_none()
            && let Some((_, _, ref kb, _)) = budget
        {
            let acc_size = u64::try_from(std::mem::size_of::<Accumulator<V>>()).map_err(|_| Refusal::Overflow)?;
            let red_len = u64::try_from(self.reductions.len()).map_err(|_| Refusal::Overflow)?;
            let group_shell = checked_add_u64(
                checked_add_u64(128, kb(&key)?)?,
                checked_mul_u64(acc_size, red_len)?,
            )?;
            added_bytes = checked_add_u64(added_bytes, group_shell)?;
        }

        let exact_sum_size = u64::try_from(std::mem::size_of::<ExactSum>())
            .map_err(|_| Refusal::MemoryBound)?;

        for (idx, (&reduction, value)) in self.reductions.iter().zip(values).enumerate() {
            if matches!(value, Cell::Null) {
                continue;
            }
            let acc = existing.map(|g| &g.measures[idx]);
            match (reduction, value) {
                (Reduction::Count, _) => {
                    let cur = match acc {
                        Some(Accumulator::Count(c)) => *c,
                        None => 0,
                        _ => return Err(Refusal::InvalidMeasure),
                    };
                    let next = cur.checked_add(delta).ok_or(Refusal::Overflow)?;
                    if next < 0 {
                        return Err(Refusal::InvalidMultiplicity);
                    }
                },
                (Reduction::CountDistinct, Cell::Ordered(v)) => {
                    let existing_entry = match acc {
                        Some(Accumulator::Distinct(map)) => map.get_key_value(v),
                        None => None,
                        _ => return Err(Refusal::InvalidMeasure),
                    };
                    match existing_entry {
                        Some((_, &cur)) => {
                            let next = cur.checked_add(delta).ok_or(Refusal::Overflow)?;
                            if next < 0 {
                                return Err(Refusal::InvalidMultiplicity);
                            }
                        },
                        None => {
                            if delta < 0 {
                                return Err(Refusal::InvalidMultiplicity);
                            }
                            added_distinct = added_distinct.checked_add(1).ok_or(Refusal::DistinctBound)?;
                            if let Some((_, _, _, ref vb)) = budget {
                                added_bytes = checked_add_u64(added_bytes, checked_add_u64(72, vb(v)?)?)?;
                            }
                        },
                    }
                },
                (Reduction::Min | Reduction::Max, Cell::Ordered(v)) => {
                    let existing_entry = match acc {
                        Some(Accumulator::Extreme(map)) => map.get_key_value(v),
                        None => None,
                        _ => return Err(Refusal::InvalidMeasure),
                    };
                    match existing_entry {
                        Some((_, &cur)) => {
                            let next = cur.checked_add(delta).ok_or(Refusal::Overflow)?;
                            if next < 0 {
                                return Err(Refusal::InvalidMultiplicity);
                            }
                        },
                        None => {
                            if delta < 0 {
                                return Err(Refusal::InvalidMultiplicity);
                            }
                            if let Some((_, _, _, ref vb)) = budget {
                                added_bytes = checked_add_u64(added_bytes, checked_add_u64(72, vb(v)?)?)?;
                            }
                        },
                    }
                },
                (Reduction::Sum, Cell::Integer(_)) => {
                    if matches!(acc, Some(Accumulator::Numeric(NumericSum::Decimal(_)))) {
                        return Err(Refusal::InvalidMeasure);
                    }
                },
                (Reduction::Sum, Cell::Float(_)) => match acc {
                    Some(Accumulator::Numeric(NumericSum::Decimal(_))) => return Err(Refusal::InvalidMeasure),
                    Some(Accumulator::Numeric(NumericSum::Linear(linear))) if linear.retained_bytes() > 0 => {},
                    _ => {
                        if delta < 0 {
                            return Err(Refusal::InvalidMultiplicity);
                        }
                        if budget.is_some() {
                            added_bytes = checked_add_u64(added_bytes, exact_sum_size)?;
                        }
                    },
                },
                (Reduction::Sum, Cell::Decimal { scale, .. }) => {
                    if *scale > MAX_DECIMAL_PRECISION {
                        return Err(Refusal::InvalidMeasure);
                    }
                    match acc {
                        Some(Accumulator::Numeric(NumericSum::Linear(_))) => return Err(Refusal::InvalidMeasure),
                        Some(Accumulator::Numeric(NumericSum::Decimal(dec))) => {
                            if budget.is_some() && delta > 0 {
                                if dec.scale_counts.is_none() && *scale != dec.scale && dec.contributors > 0 {
                                    added_bytes = checked_add_u64(added_bytes, 96)?;
                                } else if let Some(counts) = &dec.scale_counts
                                    && !counts.contains_key(scale)
                                {
                                    added_bytes = checked_add_u64(added_bytes, 48)?;
                                }
                            }
                        },
                        _ => {
                            if delta < 0 {
                                return Err(Refusal::InvalidMultiplicity);
                            }
                        },
                    }
                },
                (Reduction::DecimalSum(fixed_scale), Cell::Decimal { scale, .. }) => {
                    if *scale > fixed_scale || fixed_scale > MAX_DECIMAL_PRECISION {
                        return Err(Refusal::InvalidMeasure);
                    }
                },
                (Reduction::Average, Cell::Integer(_)) => {
                    if matches!(acc, Some(Accumulator::Average(AverageAccumulator::Decimal(_)))) {
                        return Err(Refusal::InvalidMeasure);
                    }
                },
                (Reduction::Average, Cell::Float(_)) => match acc {
                    Some(Accumulator::Average(AverageAccumulator::Decimal(_))) => {
                        return Err(Refusal::InvalidMeasure);
                    },
                    Some(Accumulator::Average(AverageAccumulator::Linear(linear)))
                        if linear.retained_bytes() > 0 => {},
                    _ => {
                        if delta < 0 {
                            return Err(Refusal::InvalidMultiplicity);
                        }
                        if budget.is_some() {
                            added_bytes = checked_add_u64(added_bytes, exact_sum_size)?;
                        }
                    },
                },
                (Reduction::Average, Cell::Decimal { scale, .. }) => {
                    if *scale > MAX_DECIMAL_PRECISION {
                        return Err(Refusal::InvalidMeasure);
                    }
                    match acc {
                        Some(Accumulator::Average(AverageAccumulator::Linear(_))) => {
                            return Err(Refusal::InvalidMeasure);
                        },
                        Some(Accumulator::Average(AverageAccumulator::Decimal(dec))) => {
                            if budget.is_some() && delta > 0 {
                                if dec.scale_counts.is_none() && *scale != dec.scale && dec.contributors > 0 {
                                    added_bytes = checked_add_u64(added_bytes, 96)?;
                                } else if let Some(counts) = &dec.scale_counts
                                    && !counts.contains_key(scale)
                                {
                                    added_bytes = checked_add_u64(added_bytes, 48)?;
                                }
                            }
                        },
                        _ => {
                            if delta < 0 {
                                return Err(Refusal::InvalidMultiplicity);
                            }
                        },
                    }
                },
                _ => return Err(Refusal::InvalidMeasure),
            }
        }

        if added_distinct > 0
            && let Some(limit) = self.distinct_limit
        {
            let next_distinct = self
                .distinct_entries
                .checked_add(added_distinct)
                .ok_or(Refusal::DistinctBound)?;
            if next_distinct > limit {
                return Err(Refusal::DistinctBound);
            }
        }

        if let Some((ref used, max_bytes, _, _)) = budget {
            let projected = checked_add_u64(**used, added_bytes)?;
            if projected > max_bytes {
                return Err(Refusal::MemoryBound);
            }
        }

        let group_was_absent = existing.is_none();
        let before_measure_bytes = if let Some((_, _, _, ref vb)) = budget {
            if let Some(group) = self.groups.get(&key) {
                let mut total = 0u64;
                for (m, cell) in group.measures.iter().zip(values) {
                    total = checked_add_u64(total, m.changed_heap_bytes(cell, vb)?)?;
                }
                total
            } else {
                0
            }
        } else {
            0
        };

        let group = self.touch(key.clone());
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
        self.distinct_entries = self
            .distinct_entries
            .saturating_add(distinct_added)
            .saturating_sub(distinct_removed);

        if let Some((used, _, ref kb, ref vb)) = budget {
            let mut after_measure_bytes = 0u64;
            let group = self.groups.get(&key).expect("Touched group exists");
            for (m, cell) in group.measures.iter().zip(values) {
                after_measure_bytes = checked_add_u64(after_measure_bytes, m.changed_heap_bytes(cell, vb)?)?;
            }
            if group_was_absent {
                let acc_size = u64::try_from(std::mem::size_of::<Accumulator<V>>()).map_err(|_| Refusal::Overflow)?;
                let red_len = u64::try_from(self.reductions.len()).map_err(|_| Refusal::Overflow)?;
                let group_shell = checked_add_u64(
                    checked_add_u64(128, kb(&key)?)?,
                    checked_mul_u64(acc_size, red_len)?,
                )?;
                *used = checked_add_u64(*used, group_shell)?;
            }
            if after_measure_bytes >= before_measure_bytes {
                *used = checked_add_u64(*used, after_measure_bytes - before_measure_bytes)?;
            } else {
                *used = used.saturating_sub(before_measure_bytes - after_measure_bytes);
            }
        }
        Ok(())
    }

    pub fn finish(
        &mut self,
        global: Option<K>,
        emit: impl FnMut(&K, &[Cell<V>], i64),
    ) -> Result<(), Refusal> {
        self.finish_checked(
            global,
            None::<(&mut u64, u64, fn(&K) -> Result<u64, Refusal>, fn(&V) -> Result<u64, Refusal>)>,
            emit,
        )
    }

    /// Finalize touched groups while enforcing `max_bytes` BEFORE allocating the
    /// update staging vector or committing newly published values (`CH-10`).
    pub fn finish_within_budget(
        &mut self,
        global: Option<K>,
        max_bytes: u64,
        base_retained_bytes: u64,
        key_bytes: impl Fn(&K) -> u64,
        value_bytes: impl Fn(&V) -> u64,
        emit: impl FnMut(&K, &[Cell<V>], i64),
    ) -> Result<(), Refusal> {
        let mut used = base_retained_bytes;
        self.finish_with_budget(
            global,
            &mut used,
            max_bytes,
            |k| Ok(key_bytes(k)),
            |v| Ok(value_bytes(v)),
            emit,
        )
    }

    /// Publish all touched groups while checking `max_bytes` before allocating
    /// the staging vector or storing new published answers, preserving `touched`
    /// on [`Refusal::Overflow`] so a later retraction recovers atomically without
    /// dropping sibling groups.
    pub fn finish_with_budget<FK, FV>(
        &mut self,
        global: Option<K>,
        used_bytes: &mut u64,
        max_bytes: u64,
        key_bytes: FK,
        value_bytes: FV,
        emit: impl FnMut(&K, &[Cell<V>], i64),
    ) -> Result<(), Refusal>
    where
        FK: Fn(&K) -> Result<u64, Refusal>,
        FV: Fn(&V) -> Result<u64, Refusal>,
    {
        self.finish_checked(global, Some((used_bytes, max_bytes, key_bytes, value_bytes)), emit)
    }

    fn finish_checked<FK, FV>(
        &mut self,
        global: Option<K>,
        mut budget: Option<(&mut u64, u64, FK, FV)>,
        mut emit: impl FnMut(&K, &[Cell<V>], i64),
    ) -> Result<(), Refusal>
    where
        FK: Fn(&K) -> Result<u64, Refusal>,
        FV: Fn(&V) -> Result<u64, Refusal>,
    {
        if let Some(key) = &global {
            let absent = !self.groups.contains_key(key);
            if absent
                && let Some((ref mut used, max_bytes, ref kb, _)) = budget
            {
                let acc_size = u64::try_from(std::mem::size_of::<Accumulator<V>>()).map_err(|_| Refusal::Overflow)?;
                let red_len = u64::try_from(self.reductions.len()).map_err(|_| Refusal::Overflow)?;
                let group_shell = checked_add_u64(
                    checked_add_u64(128, kb(key)?)?,
                    checked_mul_u64(acc_size, red_len)?,
                )?;
                let projected = checked_add_u64(**used, group_shell)?;
                if projected > max_bytes {
                    return Err(Refusal::MemoryBound);
                }
                **used = projected;
            }
            self.touch(key.clone());
        }

        // Check `self.limit` and staging-vector budget BEFORE allocating `updates`
        // or clearing `self.touched` (`F12-10`, `CH-10`).
        let mut removals = 0usize;
        for key in &self.touched {
            let group = self.groups.get(key).expect("Touched group exists");
            if group.rows == 0 && global.as_ref() != Some(key) {
                removals += 1;
            }
        }
        if let Some(limit) = self.limit
            && self.groups.len().saturating_sub(removals) > limit
        {
            return Err(Refusal::GroupBound);
        }
        if let Some((ref used, max_bytes, _, _)) = budget {
            let slot_size = u64::try_from(std::mem::size_of::<(K, Option<Vec<Cell<V>>>, bool)>())
                .map_err(|_| Refusal::MemoryBound)?;
            let staging_slots = u64::try_from(self.touched.len())
                .ok()
                .and_then(|count| count.checked_mul(slot_size))
                .ok_or(Refusal::MemoryBound)?;
            let room = max_bytes.checked_sub(**used).ok_or(Refusal::MemoryBound)?;
            if staging_slots > room {
                return Err(Refusal::MemoryBound);
            }
        }

        let mut updates: Vec<(K, Option<Vec<Cell<V>>>, bool)> = Vec::with_capacity(self.touched.len());
        for key in &self.touched {
            let group = self.groups.get(key).expect("Touched group exists");
            let remove = group.rows == 0 && global.as_ref() != Some(key);
            let next = if remove {
                None
            } else {
                let mut answers = Vec::with_capacity(self.reductions.len());
                for (state, op) in group.measures.iter().zip(&self.reductions) {
                    match state.answer(*op) {
                        Ok(cell) => answers.push(cell),
                        Err(Refusal::Overflow) => {
                            self.overflow_pending = true;
                            return Err(Refusal::Overflow);
                        },
                        Err(other) => return Err(other),
                    }
                }
                Some(answers)
            };
            updates.push((key.clone(), next, remove));
        }

        let next_used_bytes = if let Some((ref used, max_bytes, ref kb, ref vb)) = budget {
            let acc_size = u64::try_from(std::mem::size_of::<Accumulator<V>>()).map_err(|_| Refusal::Overflow)?;
            let red_len = u64::try_from(self.reductions.len()).map_err(|_| Refusal::Overflow)?;
            let acc_vec_bytes = checked_mul_u64(acc_size, red_len)?;
            let mut freed = 0u64;
            let mut added = 0u64;
            for (key, next, remove) in &updates {
                let group = self.groups.get(key).expect("Touched group exists");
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
            let after_free = (**used).saturating_sub(freed);
            let final_bytes = checked_add_u64(after_free, added)?;
            if final_bytes > max_bytes {
                return Err(Refusal::MemoryBound);
            }
            Some(final_bytes)
        } else {
            None
        };

        self.overflow_pending = false;
        self.touched.clear();
        for (key, next, remove) in updates {
            let group = self.groups.get_mut(&key).expect("Touched group exists");
            if group.published != next {
                if let Some(old) = &group.published {
                    emit(&key, old, -1);
                }
                if let Some(new) = &next {
                    emit(&key, new, 1);
                }
                group.published = next;
            }
            if remove && let Some(removed) = self.groups.remove(&key) {
                for m in &removed.measures {
                    if let Accumulator::Distinct(values) = m {
                        self.distinct_entries = self.distinct_entries.saturating_sub(values.len());
                    }
                }
            }
        }
        if let (Some((used, _, _, _)), Some(final_bytes)) = (budget, next_used_bytes) {
            *used = final_bytes;
        }
        Ok(())
    }

    pub fn retained_bytes(&self, key_bytes: impl Fn(&K) -> u64, value_bytes: impl Fn(&V) -> u64) -> u64 {
        let mut bytes = std::mem::size_of_val(self) as u64 + self.reductions.len() as u64;
        for (key, group) in &self.groups {
            bytes = bytes.saturating_add(128).saturating_add(key_bytes(key));
            for state in &group.measures {
                bytes = bytes.saturating_add(std::mem::size_of_val(state) as u64);
                match state {
                    Accumulator::Count(_)
                    | Accumulator::Numeric(NumericSum::Empty)
                    | Accumulator::Average(AverageAccumulator::Empty) => {},
                    Accumulator::Numeric(NumericSum::Decimal(dec))
                    | Accumulator::Decimal(dec)
                    | Accumulator::Average(AverageAccumulator::Decimal(dec)) => {
                        bytes = bytes.saturating_add(dec.extra_bytes());
                    },
                    Accumulator::Numeric(NumericSum::Linear(sum))
                    | Accumulator::Average(AverageAccumulator::Linear(sum)) => {
                        bytes = bytes.saturating_add(sum.retained_bytes() as u64);
                    },
                    Accumulator::Distinct(values) | Accumulator::Extreme(values) => {
                        for v in values.keys() {
                            bytes = bytes.saturating_add(72).saturating_add(value_bytes(v));
                        }
                    },
                }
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
    use super::{Cell, DeltaJoin, F64, Groups, Join, Reduction, Refusal, Side};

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

    #[test]
    fn retract_last_non_null_and_keep_null_group_until_last_row() {
        let mut groups = Groups::<u8, i32>::new(vec![Reduction::Sum, Reduction::Min]);
        let row = [Cell::Integer(7), Cell::Ordered(7)];
        let null = [Cell::Null, Cell::Null];
        groups.change(1, &row, 2).unwrap();
        groups.change(1, &null, 1).unwrap();
        groups.finish(None, |_, cells, weight| {
            assert_eq!(cells, &[Cell::Integer(14), Cell::Ordered(7)]);
            assert_eq!(weight, 1);
        }).unwrap();
        groups.change(1, &row, -2).unwrap();
        let mut output = Vec::new();
        groups.finish(None, |_, cells, w| output.push((cells.to_vec(), w))).unwrap();
        assert_eq!(output, vec![(vec![Cell::Integer(14), Cell::Ordered(7)], -1), (null.to_vec(), 1)]);
        groups.change(1, &null, -1).unwrap();
        groups.finish(None, |_, _, w| assert_eq!(w, -1)).unwrap();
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
        replay.finish(None, |_, _, _| {}).unwrap();
        replay.change((), &cells(1e20), -1).unwrap();
        for n in [2.0, 1.0] {
            seed.change((), &cells(n), 1).unwrap();
        }
        for groups in [&mut seed, &mut replay] {
            let mut answer = None;
            groups.finish(None, |_, values, w| {
                if w > 0 { answer = Some(values.to_vec()); }
            }).unwrap();
            assert_eq!(answer, Some(vec![Cell::Float(F64(3.0)), Cell::Float(F64(1.5))]));
            groups.change((), &cells(f64::MAX), 2).unwrap();
            assert_eq!(groups.finish(None, |_, _, _| panic!()), Err(Refusal::Overflow));
        }
    }

    #[test]
    fn float_sums_follow_the_exact_rule_under_cancellation_and_retraction() {
        use rtdb_value::exact_sum::ExactSum;
        use crate::model::F64;

        let answer = |groups: &mut Groups<(), ()>| {
            let mut answer = None;
            groups.finish(None, |_, values, w| if w > 0 { answer = Some(values.to_vec()); }).unwrap();
            answer
        };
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
            assert_eq!(answer(&mut groups), Some(vec![Cell::Float(F64(exact.value()))]));
            for n in order { groups.change((), &[Cell::Float(F64(n))], -1).unwrap(); }
            groups.change((), &[Cell::Float(F64(0.1))], -3).unwrap();
            // Without float contributors the integer type returns.
            assert_eq!(answer(&mut groups), Some(vec![Cell::Integer(4)]));
        }
    }

    #[test]
    fn final_integer_overflow_refuses_after_within_batch_cancellation() {
        let mut groups = Groups::<(), ()>::new(vec![Reduction::Sum]);
        for n in [i64::MAX, 1, -1] {
            groups.change((), &[Cell::Integer(n)], 1).unwrap();
        }
        groups.finish(None, |_, cells, _| assert_eq!(cells, &[Cell::Integer(i64::MAX)])).unwrap();
        groups.change((), &[Cell::Integer(-1)], -1).unwrap();
        assert_eq!(groups.finish(None, |_, _, _| panic!()), Err(Refusal::Overflow));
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
        groups.finish(None, |_, _, _| {}).unwrap();
        assert_eq!(groups.len(), 2);

        // Replacing group 1 with group 3 stays within the limit of 2 live groups.
        groups.change(1, &[Cell::Integer(1)], -1).unwrap();
        groups.change(3, &[Cell::Integer(1)], 1).unwrap();
        groups.finish(None, |_, _, _| {}).unwrap();
        assert_eq!(groups.len(), 2);
        let live: Vec<u8> = groups.live_groups().map(|(k, _)| *k).collect();
        assert_eq!(live, vec![2, 3]);

        // Adding a third live group refuses atomically before emitting.
        groups.change(4, &[Cell::Integer(1)], 1).unwrap();
        assert_eq!(groups.finish(None, |_, _, _| panic!("over-bound must not emit")), Err(Refusal::GroupBound));
    }

    #[test]
    fn decimal_sums_handle_exact_retractions_within_batch_cancellations_and_38_digit_overflow() {
        let max_dec = 10_i128.pow(38) - 1;
        let mut groups = Groups::<u8, ()>::with_limit(vec![Reduction::DecimalSum(2)], 8).unwrap();
        groups.change(1, &[Cell::Decimal { scale: 2, unscaled: max_dec }], 1).unwrap();
        groups.change(1, &[Cell::Decimal { scale: 2, unscaled: 100 }], 1).unwrap();
        groups.change(1, &[Cell::Decimal { scale: 2, unscaled: -100 }], 1).unwrap();
        let mut published = Vec::new();
        groups.finish(None, |_, cells, w| published.push((cells.to_vec(), w))).unwrap();
        assert_eq!(published, vec![(vec![Cell::Decimal { scale: 2, unscaled: max_dec }], 1)]);

        // Retracting -100 pushes total past 38 digits -> atomic Overflow refusal.
        groups.change(1, &[Cell::Decimal { scale: 2, unscaled: -100 }], -1).unwrap();
        assert_eq!(groups.finish(None, |_, _, _| panic!("overflow must not emit")), Err(Refusal::Overflow));

        // Retracting max_dec in a subsequent step restores exact valid sum 100 (no sticky overflow).
        groups.change(1, &[Cell::Decimal { scale: 2, unscaled: max_dec }], -1).unwrap();
        let mut recovered = Vec::new();
        groups.finish(None, |_, cells, w| recovered.push((cells.to_vec(), w))).unwrap();
        assert_eq!(recovered, vec![
            (vec![Cell::Decimal { scale: 2, unscaled: max_dec }], -1),
            (vec![Cell::Decimal { scale: 2, unscaled: 100 }], 1),
        ]);

        // Retracting all decimal contributors returns Cell::Null.
        let mut g2 = Groups::<u8, ()>::with_limit(vec![Reduction::Sum], 8).unwrap();
        g2.change(1, &[Cell::Decimal { scale: 2, unscaled: 250 }], 2).unwrap();
        g2.change(1, &[Cell::Null], 1).unwrap();
        g2.finish(None, |_, cells, _| assert_eq!(cells, &[Cell::Decimal { scale: 2, unscaled: 500 }])).unwrap();
        g2.change(1, &[Cell::Decimal { scale: 2, unscaled: 250 }], -2).unwrap();
        let mut out = Vec::new();
        g2.finish(None, |_, cells, w| out.push((cells.to_vec(), w))).unwrap();
        assert_eq!(out, vec![(vec![Cell::Decimal { scale: 2, unscaled: 500 }], -1), (vec![Cell::Null], 1)]);
    }

    #[test]
    fn float_sums_retract_extreme_magnitudes_nan_and_infinities_cleanly() {
        let mut groups = Groups::<u8, ()>::with_limit(vec![Reduction::Sum], 8).unwrap();
        groups.change(1, &[Cell::Float(F64(1e308))], 1).unwrap();
        groups.change(1, &[Cell::Float(F64(1.0))], 1).unwrap();
        groups.finish(None, |_, _, _| {}).unwrap();
        groups.change(1, &[Cell::Float(F64(1e308))], -1).unwrap();
        let mut after_extreme = None;
        groups.finish(None, |_, cells, w| if w > 0 { after_extreme = Some(cells.to_vec()); }).unwrap();
        assert_eq!(after_extreme, Some(vec![Cell::Float(F64(1.0))]));

        // Inserting NaN or infinity refuses Overflow at publication, and retracting restores exact 1.0.
        for special in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            groups.change(1, &[Cell::Float(F64(special))], 1).unwrap();
            assert_eq!(groups.finish(None, |_, _, _| panic!("non-finite must refuse")), Err(Refusal::Overflow));
            groups.change(1, &[Cell::Float(F64(special))], -1).unwrap();
            let mut restored = Vec::new();
            groups.finish(None, |_, cells, w| restored.push((cells.to_vec(), w))).unwrap();
            assert!(restored.is_empty());
            assert_eq!(groups.live_groups().next().unwrap().1, &[Cell::Float(F64(1.0))]);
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
        let mut out = Vec::new();
        g.finish(None, |_, cells, w| out.push((cells.to_vec(), w))).unwrap();
        assert_eq!(out, vec![(vec![Cell::Integer(3), Cell::Integer(2)], 1)]);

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
        let mut ans = Vec::new();
        dec_g.finish(None, |_, cells, w| if w > 0 { ans = cells.to_vec(); }).unwrap();
        assert_eq!(ans, vec![Cell::Decimal { scale: 3, unscaled: 2000 }, Cell::Float(F64(1.0))]);
        dec_g.change(1, &[Cell::Decimal { scale: 3, unscaled: 500 }, Cell::Decimal { scale: 3, unscaled: 500 }], -1).unwrap();
        dec_g.finish(None, |_, cells, w| if w > 0 { ans = cells.to_vec(); }).unwrap();
        assert_eq!(ans, vec![Cell::Decimal { scale: 1, unscaled: 15 }, Cell::Float(F64(1.5))]);

        // The mean of the exact sum is rounded once. Rounding the sum, the power of ten or the quotient first misses it.
        let mut means = Groups::<u8, ()>::with_bounds(vec![Reduction::Average], 8, 8).unwrap();
        means.change(1, &[Cell::Decimal { scale: 1, unscaled: 3 }], 3).unwrap();
        means.change(2, &[Cell::Decimal { scale: 0, unscaled: (1 << 53) + 1 }], 3).unwrap();
        means.change(3, &[Cell::Decimal { scale: 38, unscaled: -(10_i128.pow(37)) }], 7).unwrap();
        let mut rounded = Vec::new();
        means.finish(None, |key, cells, _| rounded.push((*key, cells.to_vec()))).unwrap();
        rounded.sort_by_key(|(key, _)| *key);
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
        assert_eq!(f12_17.finish(None, |_, _, _| panic!("40-digit sum must overflow")), Err(Refusal::Overflow));
        f12_17.change(1, &[Cell::Decimal { scale: 38, unscaled: 1 }], -1).unwrap();
        let mut recovered_12_5 = Vec::new();
        f12_17.finish(None, |_, cells, w| if w > 0 { recovered_12_5 = cells.to_vec(); }).unwrap();
        assert_eq!(recovered_12_5, vec![Cell::Decimal { scale: 1, unscaled: 125 }]);

        // Counterexample #2: 6 rows of (10^38 - 1) at scale 0 + transient 10^-38 at scale 38
        // stays exact in Signed384 and recovers to exact max_dec once 5 big rows & scale-38 row retract.
        let mut f12_17_big = Groups::<u8, ()>::with_bounds(vec![Reduction::Sum], 8, 8).unwrap();
        f12_17_big.change(1, &[Cell::Decimal { scale: 0, unscaled: max_dec }], 6).unwrap();
        f12_17_big.change(1, &[Cell::Decimal { scale: 38, unscaled: 1 }], 1).unwrap();
        assert_eq!(f12_17_big.finish(None, |_, _, _| panic!("must overflow at publish")), Err(Refusal::Overflow));
        f12_17_big.change(1, &[Cell::Decimal { scale: 38, unscaled: 1 }], -1).unwrap();
        f12_17_big.change(1, &[Cell::Decimal { scale: 0, unscaled: max_dec }], -5).unwrap();
        let mut recovered_big = Vec::new();
        f12_17_big.finish(None, |_, cells, w| if w > 0 { recovered_big = cells.to_vec(); }).unwrap();
        assert_eq!(recovered_big, vec![Cell::Decimal { scale: 0, unscaled: max_dec }]);

        // 3. Overflow on group 1 MUST NOT clear touched for sibling group 2; recovery publishes both.
        let mut ov = Groups::<u8, ()>::with_bounds(vec![Reduction::Sum], 8, 8).unwrap();
        ov.change(1, &[Cell::Integer(i64::MAX)], 1).unwrap();
        ov.finish(None, |_, _, _| {}).unwrap();
        ov.change(1, &[Cell::Integer(1)], 1).unwrap();
        ov.change(2, &[Cell::Integer(42)], 1).unwrap();
        assert_eq!(ov.finish(None, |_, _, _| panic!("overflow must not emit")), Err(Refusal::Overflow));
        assert!(ov.is_overflow_pending());
        assert!(ov.live_groups_checked().is_err());

        ov.change(1, &[Cell::Integer(1)], -1).unwrap();
        let mut rec = Vec::new();
        ov.finish(None, |k, cells, w| rec.push((*k, cells.to_vec(), w))).unwrap();
        assert!(!ov.is_overflow_pending());
        assert_eq!(rec, vec![(2, vec![Cell::Integer(42)], 1)]);
        assert_eq!(ov.live_groups_checked().unwrap().count(), 2);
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
