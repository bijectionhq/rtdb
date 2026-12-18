//! Passive operators for a single admitted, ordered full-image stream.
//! Apply consolidated changes under exclusive access. Discard the whole
//! circuit on error, including any output already produced in this step.

pub mod fused_top_k;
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
pub use relational::{
    JoinKeyMode, JoinKeyPair, JoinStepSpec, MaintainedRelation, PartnerScope, RelationBatch,
    RelationMeasure, RelationSpec,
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

use crate::model::F64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    InvalidMultiplicity,
    Overflow,
    InvalidMeasure,
    Fanout,
    GroupBound,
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
    Average,
    Min,
    Max,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Cell<V> {
    Null,
    Integer(i64),
    Float(F64),
    Ordered(V),
}

enum Accumulator<V> {
    Count(i64),
    /// The read subsystem's exact linear measure; its contributors are the multiplicity.
    Numeric(LinearSum),
    Extreme(BTreeMap<V, i64>),
}

impl<V: Ord + Clone> Accumulator<V> {
    fn new(reduction: Reduction) -> Self {
        match reduction {
            Reduction::Count => Self::Count(0),
            Reduction::Sum | Reduction::Average => Self::Numeric(LinearSum::default()),
            Reduction::Min | Reduction::Max => Self::Extreme(BTreeMap::new()),
        }
    }

    fn change(&mut self, value: Cell<V>, delta: i64) -> Result<(), Refusal> {
        match (self, value) {
            (_, Cell::Null) => Ok(()),
            (Self::Count(count), _) => advance(count, delta),
            // Signed intermediate sums stay exact; only a negative multiplicity refuses.
            (Self::Numeric(sum), Cell::Integer(n)) => {
                sum.add_integer(n, delta);
                if sum.is_multiset() { Ok(()) } else { Err(Refusal::InvalidMultiplicity) }
            }
            (Self::Numeric(sum), Cell::Float(n)) => {
                sum.add_float(n.0, delta);
                if sum.is_multiset() { Ok(()) } else { Err(Refusal::InvalidMultiplicity) }
            }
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
            }
            // The read subsystem's narrowing point, with the maintained
            // presentation: seed, replay and a fresh read agree in any order.
            Self::Numeric(sum) => {
                let total = if matches!(reduction, Reduction::Average) {
                    match sum.average() {
                        None => return Ok(Cell::Null),
                        Some(average) => average,
                    }
                } else {
                    match sum.total() {
                        Total::Empty => return Ok(Cell::Null),
                        // A maintained answer cannot present overflow as an all-null group.
                        Total::Integer(total) => return i64::try_from(total).map(Cell::Integer).map_err(|_| Refusal::Overflow),
                        Total::Float(total) => total,
                    }
                };
                if !total.is_finite() { return Err(Refusal::Overflow); }
                Ok(Cell::Float(F64(total)))
            }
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
        if limit == 0 {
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
        mut emit: impl FnMut(&K, &[Cell<V>], i64),
    ) -> Result<(), Refusal> {
        if let Some(key) = &global { self.touch(key.clone()); }
        let touched = std::mem::take(&mut self.touched);
        let mut updates: Vec<(K, Option<Vec<Cell<V>>>, bool)> = Vec::with_capacity(touched.len());
        let mut removals = 0usize;
        for key in touched {
            let group = self.groups.get(&key).expect("Touched group exists");
            let remove = group.rows == 0 && global.as_ref() != Some(&key);
            if remove {
                removals += 1;
            }
            let next = if remove {
                None
            } else {
                Some(
                    group
                        .measures
                        .iter()
                        .zip(&self.reductions)
                        .map(|(state, op)| state.answer(*op))
                        .collect::<Result<Vec<_>, _>>()?,
                )
            };
            updates.push((key, next, remove));
        }
        if let Some(limit) = self.limit && self.groups.len().saturating_sub(removals) > limit {
            return Err(Refusal::GroupBound);
        }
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
                    Accumulator::Count(_) => {}
                    Accumulator::Numeric(sum) => bytes = bytes.saturating_add(sum.retained_bytes() as u64),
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
    use super::{Cell, DeltaJoin, Groups, Join, Reduction, Refusal, Side};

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
}
