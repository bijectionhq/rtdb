//! Passive operators for a single admitted, ordered full-image stream.
//! Apply consolidated changes under exclusive access. Discard the whole
//! circuit on error, including any output already produced in this step.

use std::collections::BTreeMap;

use rtdb_value::exact_sum::ExactSum;

use crate::model::F64;

#[derive(Debug, PartialEq, Eq)]
pub enum Refusal {
    InvalidMultiplicity,
    Overflow,
    InvalidMeasure,
    Fanout,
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

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Join {
    Inner,
    Left,
    Right,
    Full,
    Semi,
    Anti,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Left,
    Right,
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
}

impl<K: Ord + Clone, R: Ord + Clone> DeltaJoin<K, R> {
    pub fn new(kind: Join) -> Self {
        Self { kind, left: BTreeMap::new(), right: BTreeMap::new() }
    }

    pub fn indexes(&self) -> [&Index<K, R>; 2] {
        [&self.left, &self.right]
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
        let kind = self.kind;
        let (own, opposite, other) = match side {
            Side::Left => (&mut self.left, &self.right, Side::Right),
            Side::Right => (&mut self.right, &self.left, Side::Left),
        };
        let matches = key.as_ref().and_then(|k| opposite.get(k));
        if kind.single(side, matches.is_some()) {
            match side {
                Side::Left => emit(Some(row), None, delta)?,
                Side::Right => emit(None, Some(row), delta)?,
            }
        }
        let Some(key) = key else { return Ok(()) };
        let rows = own.entry(key.clone()).or_default();
        let before = !rows.is_empty();
        adjust(rows, row.clone(), delta)?;
        let after = !rows.is_empty();
        if !after { own.remove(&key); }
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
                    match other {
                        Side::Left => emit(Some(peer), None, transition * count)?,
                        Side::Right => emit(None, Some(peer), transition * count)?,
                    }
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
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
    /// `floats` counts float contributors; their exact sum is `fractional`.
    Numeric { integers: i128, floats: i64, fractional: Box<ExactSum>, count: i64 },
    Extreme(BTreeMap<V, i64>),
}

impl<V: Ord + Clone> Accumulator<V> {
    fn new(reduction: Reduction) -> Self {
        match reduction {
            Reduction::Count => Self::Count(0),
            Reduction::Sum | Reduction::Average => Self::Numeric {
                integers: 0, floats: 0, fractional: Default::default(), count: 0,
            },
            Reduction::Min | Reduction::Max => Self::Extreme(BTreeMap::new()),
        }
    }

    fn change(&mut self, value: Cell<V>, delta: i64) -> Result<(), Refusal> {
        match (self, value) {
            (_, Cell::Null) => Ok(()),
            (Self::Count(count), _) => advance(count, delta),
            (Self::Numeric { integers, count, .. }, Cell::Integer(n)) => {
                advance(count, delta)?;
                *integers = integers.checked_add(i128::from(n) * i128::from(delta)).ok_or(Refusal::Overflow)?;
                Ok(())
            }
            (Self::Numeric { floats, fractional, count, .. }, Cell::Float(n)) => {
                advance(count, delta)?;
                advance(floats, delta)?;
                fractional.add_float(n.0, delta);
                Ok(())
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
            Self::Numeric { integers, floats, fractional, count } => {
                if *count == 0 { return Ok(Cell::Null); }
                let average = matches!(reduction, Reduction::Average);
                if !average && *floats == 0 {
                    // A maintained answer cannot present overflow as an all-null group.
                    return i64::try_from(*integers).map(Cell::Integer).map_err(|_| Refusal::Overflow);
                }
                // The canonical floating sum: the exact multiset total rounded
                // once, so seed, replay and a fresh read agree in any order.
                let mut exact = (**fractional).clone();
                exact.add_integer(*integers);
                let total = exact.value();
                if !total.is_finite() { return Err(Refusal::Overflow); }
                Ok(Cell::Float(F64(if average { total / *count as f64 } else { total })))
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
}

impl<K: Ord + Clone, V: Ord + Clone + PartialEq> Groups<K, V> {
    pub fn new(reductions: Vec<Reduction>) -> Self {
        Self { reductions, groups: BTreeMap::new(), touched: Default::default() }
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
        for key in std::mem::take(&mut self.touched) {
            let group = self.groups.get_mut(&key).expect("Touched group exists");
            let remove = group.rows == 0 && global.as_ref() != Some(&key);
            let next = if remove {
                None
            } else {
                Some(group.measures.iter().zip(&self.reductions)
                    .map(|(state, op)| state.answer(*op)).collect::<Result<Vec<_>, _>>()?)
            };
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
                    Accumulator::Numeric { .. } => bytes = bytes.saturating_add(std::mem::size_of::<ExactSum>() as u64),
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
}
