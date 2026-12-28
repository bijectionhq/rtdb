//! The sum of a maintained group's numbers, whose kind the first row gives.
//!
//! Integers and doubles share one exact state, decimals have their own, and the two never meet in one sum. A sum that its last
//! row leaves is empty, whatever kind it had, so the next row may give it another. `SUM` and `AVG` keep the same state and
//! differ in what they show. [`NumberSum::room_for`] tells a budget the bytes of a change before the change is made.

#![allow(unexpected_cfgs)]

#[path = "number_sum_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod number_sum_step;
use rtdb_typed_model::{maintained::{decimal_sum::DecimalGroup, Refusal}, model::MAX_DECIMAL_PRECISION};
use number_sum_step as step;

use rtdb_storage_encoding::exact_sum::{ExactSum, LinearSum};
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::exact_sum::{Tally, a_state_counts_its_rows};
#[cfg(verus_keep_ghost)]
use vstd::{layout::size_of, prelude::*};

#[cfg(verus_keep_ghost)]
use rtdb_typed_model::maintained::decimal_sum::in_finest;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
pub(super) enum NumberSum {
    Empty,
    Linear(LinearSum),
    Decimal(DecimalGroup),
}

/// The kind of a number, as far as the state of its sum depends on it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum NumberKind {
    Integer,
    Double,
    /// With this scale.
    Decimal(u8),
}

#[cfg(verus_keep_ghost)]
verus! {
impl NumberSum {
    /// The sum holds these integers and doubles, and no decimal.
    pub(super) closed spec fn tells(self, tally: Tally) -> bool {
        match self {
            NumberSum::Empty => tally == Tally::none(),
            NumberSum::Linear(linear) => linear.stands(tally),
            NumberSum::Decimal(_) => false,
        }
    }

    /// The decimals that the sum holds.
    pub(super) closed spec fn decimals(self) -> int {
        match self { NumberSum::Decimal(sum) => sum.held(), _ => 0 }
    }

    pub(super) closed spec fn decimals_at(self, scale: int) -> int {
        match self { NumberSum::Decimal(sum) => sum.rows_at(scale), _ => 0 }
    }

    pub(super) closed spec fn decimal_sum(self) -> int {
        match self { NumberSum::Decimal(sum) => sum.sum(), _ => 0 }
    }

    /// A number of this kind may join the sum.
    pub(super) open spec fn takes(self, kind: NumberKind) -> bool {
        match kind {
            NumberKind::Decimal(scale) => !(self is Linear) && scale <= MAX_DECIMAL_PRECISION,
            _ => !(self is Decimal),
        }
    }

    /// The bytes that the sum holds beside itself.
    pub(super) closed spec fn extra(self) -> int {
        match self {
            NumberSum::Empty => 0,
            NumberSum::Linear(linear) => if linear.split() { size_of::<ExactSum>() as int } else { 0 },
            NumberSum::Decimal(sum) => sum.extra(),
        }
    }

    /// The most bytes beside itself after a change of this kind.
    pub(super) closed spec fn reach(self, kind: NumberKind, delta: i64) -> int {
        match kind {
            NumberKind::Integer => self.extra(),
            NumberKind::Double => size_of::<ExactSum>() as int,
            NumberKind::Decimal(scale) => match self {
                NumberSum::Decimal(sum) => if delta > 0 { sum.room(scale) } else { sum.extra() },
                _ => self.extra(),
            },
        }
    }

    /// The sum names no kind that no row gave it.
    pub(super) closed spec fn is_led(self) -> bool { self is Decimal ==> self.decimals() != 0 }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl NumberSum {
    /// The bytes that the sum holds beside itself.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.extra()))]
    pub(super) fn extra_bytes(&self) -> u64 {
        match self {
            NumberSum::Empty => 0,
            NumberSum::Linear(linear) => linear.retained_bytes() as u64,
            NumberSum::Decimal(sum) => sum.extra_bytes(),
        }
    }

    /// The bytes that a change can add. It refuses a number of another kind, and one that leaves where none like it came.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out matches Ok(room) ==> self.extra() + room == self.reach(kind, delta),
            (out == Err::<u64, Refusal>(Refusal::InvalidMeasure)) == !self.takes(kind),
            delta >= 0 && self.takes(kind) ==> out is Ok,
    ))]
    pub(super) fn room_for(&self, kind: NumberKind, delta: i64) -> Result<u64, Refusal> {
        match (kind, self) {
            (NumberKind::Integer, NumberSum::Empty | NumberSum::Linear(_)) => Ok(0),
            (NumberKind::Double, NumberSum::Empty | NumberSum::Linear(_)) => {
                let held = self.extra_bytes();
                if !step::double_allowed(held, delta) { return Err(Refusal::InvalidMultiplicity); }
                if step::has_fraction(held) {
                    return Ok(step::double_growth(held, std::mem::size_of::<ExactSum>() as u64));
                }
                Ok(std::mem::size_of::<ExactSum>() as u64)
            },
            (NumberKind::Decimal(scale), NumberSum::Decimal(sum)) => {
                let widen = step::decimal_request(scale, MAX_DECIMAL_PRECISION, delta, Refusal::InvalidMeasure)?;
                if widen { Ok(sum.growth(scale)) } else { Ok(0) }
            },
            (NumberKind::Decimal(scale), NumberSum::Empty) => step::first_decimal(
                scale, MAX_DECIMAL_PRECISION, delta, Refusal::InvalidMeasure, Refusal::InvalidMultiplicity,
            ),
            _ => Err(Refusal::InvalidMeasure),
        }
    }

    /// Takes `delta` times an integer. Where it refuses, the state has to be built again.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            !old(self).takes(NumberKind::Integer) ==> out is Err,
            forall|tally: Tally| #[trigger] old(self).tells(tally) ==> ({
                let next = tally.plus(Tally::of_integer(number as int, delta as int));
                next.fits() ==> {
                    &&& out is Ok == next.is_multiset()
                    &&& out is Ok ==> if next.contributors == 0 { *final(self) is Empty } else { final(self).tells(next) }
                }
            }),
            out is Ok ==> final(self).extra() <= old(self).reach(NumberKind::Integer, delta),
    ))]
    pub(super) fn take_integer(&mut self, number: i64, delta: i64) -> Result<(), Refusal> {
        let mut linear = self.linear()?;
        linear.add_integer(number, delta);
        self.settle(linear)
    }

    /// Takes `delta` times the double with these bits. Where it refuses, the state has to be built again.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            !old(self).takes(NumberKind::Double) ==> out is Err,
            forall|tally: Tally| #[trigger] old(self).tells(tally) ==> ({
                let next = tally.plus(Tally::of_float(bits, delta as int));
                next.fits() ==> {
                    &&& out is Ok == next.is_multiset()
                    &&& out is Ok ==> if next.contributors == 0 { *final(self) is Empty } else { final(self).tells(next) }
                }
            }),
            out is Ok ==> final(self).extra() <= old(self).reach(NumberKind::Double, delta),
    ))]
    pub(super) fn take_double(&mut self, bits: u64, delta: i64) -> Result<(), Refusal> {
        let mut linear = self.linear()?;
        linear.add_bits(bits, delta);
        self.settle(linear)
    }

    /// Takes `delta` times a decimal. A refused change leaves the sum as it is.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Err && old(self).is_led() ==> *final(self) == *old(self),
            old(self).is_led() ==> final(self).is_led(),
            delta != 0 && !old(self).takes(NumberKind::Decimal(scale)) ==> out is Err,
            out is Ok ==> {
                &&& final(self).decimals() == old(self).decimals() + delta
                &&& forall|at: int| #[trigger] final(self).decimals_at(at)
                    == old(self).decimals_at(at) + if at == scale { delta as int } else { 0 }
                &&& if final(self).decimals() == 0 { *final(self) is Empty }
                    else { final(self).decimal_sum() == old(self).decimal_sum() + in_finest(unscaled * delta, scale) }
            },
            out is Ok && delta != 0 ==> final(self).extra() <= old(self).reach(NumberKind::Decimal(scale), delta),
    ))]
    pub(super) fn take_decimal(&mut self, scale: u8, unscaled: i128, delta: i64) -> Result<(), Refusal> {
        let mut held = NumberSum::Empty;
        std::mem::swap(self, &mut held);
        let mut sum = match held {
            NumberSum::Decimal(sum) => sum,
            NumberSum::Empty => DecimalGroup::new(scale),
            NumberSum::Linear(linear) => {
                *self = NumberSum::Linear(linear);
                return Err(Refusal::InvalidMeasure);
            },
        };
        let taken = sum.change_widening(scale, unscaled, delta);
        // An empty sum has no state, so a first row that is refused leaves none.
        if sum.contributors() != 0 { *self = NumberSum::Decimal(sum); }
        taken
    }

    /// The state for integers and doubles, taken out of the sum.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Ok == !(*old(self) is Decimal),
            out matches Ok(linear) ==> {
                &&& forall|tally: Tally| #[trigger] old(self).tells(tally) ==> linear.stands(tally)
                &&& old(self).extra() == if linear.split() { size_of::<ExactSum>() as int } else { 0 }
            },
            out is Err ==> *final(self) == *old(self),
    ))]
    fn linear(&mut self) -> Result<LinearSum, Refusal> {
        let mut held = NumberSum::Empty;
        std::mem::swap(self, &mut held);
        match held {
            NumberSum::Empty => Ok(LinearSum::empty()),
            NumberSum::Linear(linear) => Ok(linear),
            NumberSum::Decimal(sum) => {
                *self = NumberSum::Decimal(sum);
                Err(Refusal::InvalidMeasure)
            },
        }
    }

    /// Puts the state back, unless no row is left in it. No kind of number leaves more often than it came.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            forall|tally: Tally| #[trigger] linear.stands(tally) && tally.fits() ==> {
                &&& out is Ok == tally.is_multiset()
                &&& out is Ok ==> if tally.contributors == 0 { *final(self) is Empty } else { final(self).tells(tally) }
            },
            out is Ok ==> final(self).extra() <= if linear.split() { size_of::<ExactSum>() as int } else { 0 },
    ))]
    fn settle(&mut self, linear: LinearSum) -> Result<(), Refusal> {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|tally: Tally| #[trigger] linear.stands(tally) && tally.fits() implies linear.counted() == tally.contributors by {
                a_state_counts_its_rows(linear, tally);
            }
        }
        if !linear.is_multiset() { return Err(Refusal::InvalidMultiplicity); }
        *self = if linear.contributors() == 0 { NumberSum::Empty } else { NumberSum::Linear(linear) };
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Unrun.
    #[test]
    fn a_sum_takes_the_kind_of_its_first_row_and_loses_it_with_its_last() {
        let mut sum = NumberSum::Empty;
        sum.take_integer(5, 2).unwrap();
        assert_eq!(sum.take_decimal(2, 150, 1), Err(Refusal::InvalidMeasure));
        sum.take_double(1.5_f64.to_bits(), 1).unwrap();
        assert_eq!(sum.extra_bytes(), std::mem::size_of::<ExactSum>() as u64);
        sum.take_double(1.5_f64.to_bits(), -1).unwrap();
        sum.take_integer(5, -2).unwrap();
        assert!(matches!(sum, NumberSum::Empty));
        assert_eq!(sum.take_decimal(2, 150, -1), Err(Refusal::InvalidMultiplicity));
        assert!(matches!(sum, NumberSum::Empty));
        sum.take_decimal(2, 150, 1).unwrap();
        assert_eq!(sum.take_integer(5, 1), Err(Refusal::InvalidMeasure));
        assert!(matches!(sum, NumberSum::Decimal(_)));
    }

    /// Unrun.
    #[test]
    fn a_budget_has_the_room_of_a_change_before_it_is_made() {
        let one = |kind, delta| NumberSum::Empty.room_for(kind, delta);
        assert_eq!(one(NumberKind::Integer, -1), Ok(0));
        assert_eq!(one(NumberKind::Double, 1), Ok(std::mem::size_of::<ExactSum>() as u64));
        assert_eq!(one(NumberKind::Double, -1), Err(Refusal::InvalidMultiplicity));
        assert_eq!(one(NumberKind::Decimal(MAX_DECIMAL_PRECISION + 1), 1), Err(Refusal::InvalidMeasure));
        let mut sum = NumberSum::Empty;
        sum.take_decimal(0, 7, 1).unwrap();
        let room = sum.room_for(NumberKind::Decimal(3), 1).unwrap();
        sum.take_decimal(3, 7_001, 1).unwrap();
        assert!(room > 0 && sum.extra_bytes() <= room);
    }
}
