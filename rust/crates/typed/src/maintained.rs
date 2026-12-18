//! Passive operators for a single admitted, ordered full-image stream.
//! Apply consolidated changes under exclusive access. Discard the whole
//! circuit on error, including any output already produced in this step.

pub mod fused_top_k;
pub mod ranked_state;
pub mod relational;
pub mod text_top_k;
pub mod top_k;
pub mod vector_top_k;

use std::collections::BTreeMap;

use rtdb_value::exact_sum::{LinearSum, Total};

pub use fused_top_k::{
    FusedLeg, FusedLegChange, FusedLegKind, FusedTopEntry, FusedTopKStep,
    JoinedPartnerChange, MaintainedExactFusedTopK, MaintainedRankedJoinGuard, PartnerGuardStep,
};
pub use ranked_state::{
    FusedLegSpec, FusedLegSpecKind, JoinKeyColumn, JoinedPartnerSpec, MAX_SEED_PAGES,
    MaintainedRankedState, RankedAnswerFingerprint, RankedChangeEvent, RankedChangePage,
    RankedCommitGroup, RankedEntry, RankedProjection, RankedSeedReadKind, RankedSeedSession,
    RankedSeedStep, RankedSnapshot, RankedStateSpec, RankedStateStep, SpatialLegSpec, TextLegSpec,
    VectorLegSpec, partner_table_identity,
};
pub use relational::{
    IntermediateSpec, JoinKeyMode, JoinKeyPair, JoinStepSpec, MAX_MAINTAINED_INTERMEDIATE_DEPTH,
    MAX_MAINTAINED_UNION_BRANCHES, MaintainedRelation, MaintainedTree, PartnerScope, RelationBatch,
    RelationInputSpec, RelationMeasure, RelationNodeSpec, RelationSpec,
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
    InvalidMeasure,
    Fanout,
    GroupBound,
    RowBound,
    MemoryBound,
    KeyOutOfScope,
    InvalidPlan,
    Poisoned,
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
    unkeyed: [BTreeMap<R, i64>; 2],
}

impl<K: Ord + Clone, R: Ord + Clone> DeltaJoin<K, R> {
    pub fn new(kind: Join) -> Self {
        Self { kind, left: BTreeMap::new(), right: BTreeMap::new(), unkeyed: [BTreeMap::new(), BTreeMap::new()] }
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
        for index in [&self.left, &self.right] {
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

    /// Consolidate both sides of a batch (dropping net-zero terms) and apply left
    /// changes before right changes so the cross term occurs exactly once.
    pub fn apply_batch(
        &mut self,
        left: impl IntoIterator<Item = (Option<K>, R, i64)>,
        right: impl IntoIterator<Item = (Option<K>, R, i64)>,
        mut emit: impl FnMut(Option<&R>, Option<&R>, i64) -> Result<(), Refusal>,
    ) -> Result<(), Refusal> {
        let mut left_consolidated: BTreeMap<(Option<K>, R), i64> = BTreeMap::new();
        for (key, row, delta) in left {
            consolidate_entry(&mut left_consolidated, (key, row), delta)?;
        }
        let mut right_consolidated: BTreeMap<(Option<K>, R), i64> = BTreeMap::new();
        for (key, row, delta) in right {
            consolidate_entry(&mut right_consolidated, (key, row), delta)?;
        }
        for ((key, row), delta) in left_consolidated {
            self.change(Side::Left, key, &row, delta, &mut emit)?;
        }
        for ((key, row), delta) in right_consolidated {
            self.change(Side::Right, key, &row, delta, &mut emit)?;
        }
        Ok(())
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

/// Exact signed 256-bit two's-complement integer for exact decimal sums with
/// arbitrary inserts, retractions, and within-batch cancellations.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Signed256 {
    lo: u128,
    hi: i128,
}

impl Signed256 {
    const ZERO: Self = Self { lo: 0, hi: 0 };

    fn checked_add(self, rhs: Self) -> Option<Self> {
        let (lo, carry) = self.lo.overflowing_add(rhs.lo);
        let hi = self.hi.checked_add(rhs.hi)?.checked_add(i128::from(carry))?;
        Some(Self { lo, hi })
    }

    fn mul_i128_i64(a: i128, b: i64) -> Self {
        if a == 0 || b == 0 {
            return Self::ZERO;
        }
        let negative = (a < 0) ^ (b < 0);
        let mag_a = a.unsigned_abs();
        let mag_b = u128::from(b.unsigned_abs());
        let a_lo = mag_a & u128::from(u64::MAX);
        let a_hi = mag_a >> 64;
        let p0 = a_lo * mag_b;
        let p1 = a_hi * mag_b;
        let (lo, carry) = p0.overflowing_add(p1 << 64);
        let hi = ((p1 >> 64) + u128::from(carry)) as i128;
        if negative {
            let (nlo, ncarry) = (!lo).overflowing_add(1);
            let nhi = (!hi).wrapping_add(i128::from(ncarry));
            Self { lo: nlo, hi: nhi }
        } else {
            Self { lo, hi }
        }
    }

    fn to_i128(self) -> Option<i128> {
        let val = self.lo as i128;
        let expected_hi = if val < 0 { -1 } else { 0 };
        (self.hi == expected_hi).then_some(val)
    }
}

/// Exact incremental decimal sum at one uniform scale with signed retractions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct DecimalAccumulator {
    scale: u8,
    contributors: i64,
    total: Signed256,
}

impl DecimalAccumulator {
    fn new(scale: u8) -> Self {
        Self { scale, contributors: 0, total: Signed256::ZERO }
    }

    fn change(&mut self, scale: u8, unscaled: i128, delta: i64) -> Result<(), Refusal> {
        if scale > self.scale || self.scale > MAX_DECIMAL_PRECISION {
            return Err(Refusal::InvalidMeasure);
        }
        let scaled = if scale == self.scale {
            unscaled
        } else {
            let factor = 10_i128
                .checked_pow(u32::from(self.scale - scale))
                .ok_or(Refusal::Overflow)?;
            unscaled.checked_mul(factor).ok_or(Refusal::Overflow)?
        };
        advance(&mut self.contributors, delta)?;
        let term = Signed256::mul_i128_i64(scaled, delta);
        self.total = self.total.checked_add(term).ok_or(Refusal::Overflow)?;
        Ok(())
    }

    fn answer<V>(&self) -> Result<Cell<V>, Refusal> {
        if self.contributors == 0 {
            return Ok(Cell::Null);
        }
        let unscaled = self.total.to_i128().ok_or(Refusal::Overflow)?;
        if Value::decimal(unscaled, u32::from(self.scale)).is_none() {
            return Err(Refusal::Overflow);
        }
        Ok(Cell::Decimal { scale: self.scale, unscaled })
    }
}

enum NumericSum {
    Empty,
    Linear(LinearSum),
    Decimal(DecimalAccumulator),
}

enum Accumulator<V> {
    Count(i64),
    /// Exact numeric sum: Int64/Float64 via `LinearSum`, or uniform-scale Decimal.
    Numeric(NumericSum),
    /// Fixed-scale decimal sum (`Reduction::DecimalSum`).
    Decimal(DecimalAccumulator),
    /// Average over Int64/Float64 via `LinearSum`.
    Average(LinearSum),
    Extreme(BTreeMap<V, i64>),
}

impl<V: Ord + Clone> Accumulator<V> {
    fn new(reduction: Reduction) -> Self {
        match reduction {
            Reduction::Count => Self::Count(0),
            Reduction::Sum => Self::Numeric(NumericSum::Empty),
            Reduction::DecimalSum(scale) => Self::Decimal(DecimalAccumulator::new(scale)),
            Reduction::Average => Self::Average(LinearSum::default()),
            Reduction::Min | Reduction::Max => Self::Extreme(BTreeMap::new()),
        }
    }

    fn change(&mut self, value: Cell<V>, delta: i64) -> Result<(), Refusal> {
        match (self, value) {
            (_, Cell::Null) => Ok(()),
            (Self::Count(count), _) => advance(count, delta),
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
                if linear.is_multiset() { Ok(()) } else { Err(Refusal::InvalidMultiplicity) }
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
                if linear.is_multiset() { Ok(()) } else { Err(Refusal::InvalidMultiplicity) }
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
                dec.change(scale, unscaled, delta)
            },
            (Self::Decimal(dec), Cell::Decimal { scale, unscaled }) => dec.change(scale, unscaled, delta),
            (Self::Average(sum), Cell::Integer(n)) => {
                sum.add_integer(n, delta);
                if sum.is_multiset() { Ok(()) } else { Err(Refusal::InvalidMultiplicity) }
            },
            (Self::Average(sum), Cell::Float(n)) => {
                sum.add_float(n.0, delta);
                if sum.is_multiset() { Ok(()) } else { Err(Refusal::InvalidMultiplicity) }
            },
            (Self::Extreme(values), Cell::Ordered(value)) => adjust(values, value, delta),
            _ => Err(Refusal::InvalidMeasure),
        }
    }

    fn answer(&self, reduction: Reduction) -> Result<Cell<V>, Refusal> {
        match self {
            Self::Count(count) => Ok(Cell::Integer(*count)),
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
            Self::Average(sum) => match sum.average() {
                None => Ok(Cell::Null),
                Some(average) => {
                    if !average.is_finite() { return Err(Refusal::Overflow); }
                    Ok(Cell::Float(F64(average)))
                },
            },
        }
    }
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
}

impl<K: Ord + Clone, V: Ord + Clone + PartialEq> Groups<K, V> {
    pub fn new(reductions: Vec<Reduction>) -> Self {
        Self { reductions, groups: BTreeMap::new(), touched: Default::default(), limit: None }
    }

    pub fn with_limit(reductions: Vec<Reduction>, limit: usize) -> Result<Self, Refusal> {
        if limit == 0
            || reductions.iter().any(|r| matches!(r, Reduction::DecimalSum(scale) if *scale > MAX_DECIMAL_PRECISION))
        {
            return Err(Refusal::InvalidPlan);
        }
        Ok(Self { reductions, groups: BTreeMap::new(), touched: Default::default(), limit: Some(limit) })
    }

    pub fn len(&self) -> usize {
        self.groups.len()
    }

    pub fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }

    /// Currently published live groups in key order, ready for snapshot or page rendering.
    pub fn live_groups(&self) -> impl Iterator<Item = (&K, &[Cell<V>])> {
        self.groups.iter().filter_map(|(key, group)| {
            group.published.as_deref().map(|cells| (key, cells))
        })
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
        if values.len() != self.reductions.len() { return Err(Refusal::InvalidMeasure); }
        if delta == 0 { return Ok(()); }
        let group = self.touch(key);
        advance(&mut group.rows, delta)?;
        for (measure, value) in group.measures.iter_mut().zip(values) {
            measure.change(value.clone(), delta)?;
        }
        Ok(())
    }

    pub fn finish(
        &mut self,
        global: Option<K>,
        emit: impl FnMut(&K, &[Cell<V>], i64),
    ) -> Result<(), Refusal> {
        self.finish_inner(global, None, emit)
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
        self.finish_inner(global, Some((max_bytes, base_retained_bytes, &key_bytes, &value_bytes)), emit)
    }

    fn finish_inner(
        &mut self,
        global: Option<K>,
        budget: Option<(u64, u64, &dyn Fn(&K) -> u64, &dyn Fn(&V) -> u64)>,
        mut emit: impl FnMut(&K, &[Cell<V>], i64),
    ) -> Result<(), Refusal> {
        if let Some(key) = &global { self.touch(key.clone()); }
        // Check `self.limit` and `budget` BEFORE clearing `self.touched` or allocating
        // staging buffers so an over-bound batch leaves `self.touched` intact (`F12-10`, `CH-10`).
        if let Some(limit) = self.limit {
            let removals = self
                .touched
                .iter()
                .filter(|key| {
                    self.groups
                        .get(*key)
                        .is_some_and(|group| group.rows == 0 && global.as_ref() != Some(*key))
                })
                .count();
            if self.groups.len().saturating_sub(removals) > limit {
                return Err(Refusal::GroupBound);
            }
        }
        let mut remaining_budget = match budget {
            Some((max_bytes, base_retained_bytes, _, _)) => {
                let slot_size = u64::try_from(std::mem::size_of::<(K, Option<Vec<Cell<V>>>, bool)>())
                    .map_err(|_| Refusal::MemoryBound)?;
                let staging_slots = u64::try_from(self.touched.len())
                    .ok()
                    .and_then(|count| count.checked_mul(slot_size))
                    .ok_or(Refusal::MemoryBound)?;
                let room = max_bytes.checked_sub(base_retained_bytes).ok_or(Refusal::MemoryBound)?;
                Some(room.checked_sub(staging_slots).ok_or(Refusal::MemoryBound)?)
            },
            None => None,
        };
        let mut updates: Vec<(K, Option<Vec<Cell<V>>>, bool)> = Vec::with_capacity(self.touched.len());
        for key in &self.touched {
            let group = self.groups.get(key).expect("Touched group exists");
            let remove = group.rows == 0 && global.as_ref() != Some(key);
            let next = if remove {
                None
            } else {
                let cells = group
                    .measures
                    .iter()
                    .zip(&self.reductions)
                    .map(|(state, op)| state.answer(*op))
                    .collect::<Result<Vec<_>, _>>()?;
                if let (Some(room), Some((_, _, key_bytes, value_bytes))) = (remaining_budget.as_mut(), budget) {
                    let mut entry_cost = key_bytes(key);
                    for cell in &cells {
                        let cell_size = u64::try_from(std::mem::size_of_val(cell)).map_err(|_| Refusal::MemoryBound)?;
                        entry_cost = entry_cost.checked_add(cell_size).ok_or(Refusal::MemoryBound)?;
                        if let Cell::Ordered(v) = cell {
                            entry_cost = entry_cost.checked_add(value_bytes(v)).ok_or(Refusal::MemoryBound)?;
                        }
                    }
                    *room = room.checked_sub(entry_cost).ok_or(Refusal::MemoryBound)?;
                }
                Some(cells)
            };
            updates.push((key.clone(), next, remove));
        }
        self.touched.clear();
        for (key, next, remove) in updates {
            let group = self.groups.get_mut(&key).expect("Touched group exists");
            if group.published != next {
                if let Some(old) = &group.published { emit(&key, old, -1); }
                if let Some(new) = &next { emit(&key, new, 1); }
                group.published = next;
            }
            if remove { self.groups.remove(&key); }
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
                    Accumulator::Count(_) | Accumulator::Decimal(_) | Accumulator::Numeric(NumericSum::Empty | NumericSum::Decimal(_)) => {}
                    Accumulator::Numeric(NumericSum::Linear(sum)) | Accumulator::Average(sum) => {
                        bytes = bytes.saturating_add(sum.retained_bytes() as u64);
                    }
                    Accumulator::Extreme(values) => for v in values.keys() {
                        bytes = bytes.saturating_add(72).saturating_add(value_bytes(v));
                    },
                }
            }
            if let Some(values) = &group.published {
                for cell in values {
                    bytes = bytes.saturating_add(std::mem::size_of_val(cell) as u64);
                    if let Cell::Ordered(v) = cell { bytes = bytes.saturating_add(value_bytes(v)); }
                }
            }
        }
        bytes
    }
}

#[cfg(test)]
mod tests {
    use super::{Cell, DeltaJoin, F64, Groups, Join, Reduction, Refusal, Side};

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
}
