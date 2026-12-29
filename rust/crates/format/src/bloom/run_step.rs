//! The runs of a serialized bitmap: which of its low values it holds.
//!
//! A run is four bytes, little-endian: its first value, and how many follow that one. [`Runs`] admits runs only where
//! they ascend, none touches the next, and they hold as many values as their header says. Then one bisection finds the
//! only run that can hold a value. A Bloom filter may never deny a value that it holds, so a probe answers for a value
//! exactly when a run covers it. `verification/verus/run_container` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::algebra::cut;
#[cfg(verus_keep_ghost)]
use vstd::{bytes::spec_u16_from_le_bytes, prelude::*};

/// Runs that ascend and stand apart.
pub(super) struct Runs<'a> {
    runs: &'a [[u8; 4]],
}

#[cfg(verus_keep_ghost)]
verus! {

/// The first value of a run.
pub open spec fn first(run: [u8; 4]) -> int { spec_u16_from_le_bytes(seq![run@[0], run@[1]]) as int }

/// The last value of a run.
pub open spec fn last(run: [u8; 4]) -> int { first(run) + spec_u16_from_le_bytes(seq![run@[2], run@[3]]) as int }

/// Every run ends within the low values, and a value that no run holds stands between any two.
pub open spec fn apart(runs: Seq<[u8; 4]>) -> bool {
    &&& forall|i: int| 0 <= i < runs.len() ==> last(#[trigger] runs[i]) <= 0xffff
    &&& forall|i: int, j: int| 0 <= i < j < runs.len() ==> last(#[trigger] runs[i]) + 1 < first(#[trigger] runs[j])
}

/// How many values the runs hold.
#[verifier::opaque]
pub open spec fn total(runs: Seq<[u8; 4]>) -> int
    decreases runs.len(),
{
    if runs.len() == 0 { 0 } else { total(runs.drop_last()) + last(runs.last()) - first(runs.last()) + 1 }
}

pub open spec fn covered(runs: Seq<[u8; 4]>, low: int) -> bool {
    exists|i: int| 0 <= i < runs.len() && first(#[trigger] runs[i]) <= low <= last(runs[i])
}

impl Runs<'_> {
    pub closed spec fn all(self) -> Seq<[u8; 4]> { self.runs@ }
}

}

/// The first and the last value of `run`.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == first(*run), out.1 == last(*run), out.0 <= 0xffff, out.0 <= out.1,
))]
fn bounds(run: &[u8; 4]) -> (u32, u32) {
    let start = [run[0], run[1]];
    let more = [run[2], run[3]];
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(start@ =~= seq![run@[0], run@[1]]);
        assert(more@ =~= seq![run@[2], run@[3]]);
    }
    let start = u16::from_le_bytes(start) as u32;
    (start, start + u16::from_le_bytes(more) as u32)
}

/// Whether the runs stand apart and hold `cardinality` values.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (apart(runs@) && total(runs@) == cardinality)))]
fn are_apart(runs: &[[u8; 4]], cardinality: usize) -> bool {
    let mut at = 0;
    let mut held: u32 = 0;
    // The least value that the next run may start with.
    let mut free: u32 = 0;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(runs@.take(0) =~= Seq::<[u8; 4]>::empty());
        assert(total(runs@.take(0)) == 0) by { reveal(total); }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= runs@.len(),
            apart(runs@.take(at as int)),
            total(runs@.take(at as int)) == held,
            held <= free <= 0x10001,
            at == 0 ==> free == 0,
            at > 0 ==> free == last(runs@[at - 1]) + 2,
        decreases runs@.len() - at,
    ))]
    while at < runs.len() {
        let (start, end) = bounds(&runs[at]);
        if end > 0xffff || start < free {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(last(runs@[at as int]) == end && first(runs@[at as int]) == start);
                if apart(runs@) && at > 0 { assert(last(runs@[at - 1]) + 1 < first(runs@[at as int])); }
            }
            return false;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let before = runs@.take(at as int);
            let through = runs@.take(at + 1);
            assert(through.drop_last() =~= before);
            assert(through.last() == runs@[at as int]);
            assert(total(through) == held + end - start + 1) by { reveal(total); }
            assert forall|i: int| 0 <= i < through.len() implies last(#[trigger] through[i]) <= 0xffff by {
                if i < at { assert(through[i] == before[i]); }
            }
            assert forall|i: int, j: int| 0 <= i < j < through.len() implies
                last(#[trigger] through[i]) + 1 < first(#[trigger] through[j]) by {
                assert(through[i] == before[i]);
                if j < at {
                    assert(through[j] == before[j]);
                } else if i < at - 1 {
                    assert(before[at - 1] == runs@[at - 1]);
                    assert(last(before[i]) + 1 < first(before[at - 1]));
                    assert(first(before[at - 1]) <= last(before[at - 1]));
                }
            }
        }
        held += end - start + 1;
        free = end + 2;
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(runs@.take(at as int) =~= runs@); }
    held as usize == cardinality
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> Runs<'a> {
    /// `None` where runs touch, overlap, descend, pass the last low value or do not hold `cardinality` values.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> apart(runs@) && total(runs@) == cardinality,
        out matches Some(admitted) ==> admitted.all() == runs@,
    ))]
    pub fn admit(runs: &'a [[u8; 4]], cardinality: usize) -> Option<Self> {
        if are_apart(runs, cardinality) { Some(Self { runs }) } else { None }
    }

    /// Whether a run covers `low`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires apart(self.all()),
        ensures out == covered(self.all(), low as int),
    ))]
    pub fn holds(&self, low: u16) -> bool {
        let runs = self.runs;
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost started: cut::Test<[u8; 4]> = |run: [u8; 4]| first(run) <= low; }
        let test = {
            #[cfg_attr(verus_keep_ghost, verus_spec(held => ensures held == (first(*run) <= low)))]
            |run: &[u8; 4]| -> bool { bounds(run).0 <= low as u32 }
        };
        #[cfg(verus_keep_ghost)]
        proof_with! { Ghost(started) }
        let at = cut::partition_point(runs, test);
        #[cfg(verus_keep_ghost)]
        proof! {
            let count = runs@.len() as int;
            assert forall|i: int, j: int| 0 <= i < j < count && started(#[trigger] runs@[j]) implies
                started(#[trigger] runs@[i]) by {
                assert(last(runs@[i]) + 1 < first(runs@[j]));
                assert(first(runs@[i]) <= last(runs@[i]));
            }
            assert(cut::cut(runs@, started, 0, at as int, count));
            assert forall|i: int| 0 <= i < count && first(#[trigger] runs@[i]) <= low <= last(runs@[i]) implies
                i == at - 1 by {
                assert(started(runs@[i]));
                if i < at - 1 {
                    assert(started(runs@[at - 1]));
                    assert(last(runs@[i]) + 1 < first(runs@[at - 1]));
                }
            }
        }
        if at == 0 { return false; }
        #[cfg(verus_keep_ghost)]
        proof! { assert(started(runs@[at - 1])); }
        low as u32 <= bounds(&runs[at - 1]).1
    }
}

#[cfg(test)]
mod tests {
    use super::Runs;

    fn run(first: u16, more: u16) -> [u8; 4] {
        let ([a, b], [c, d]) = (first.to_le_bytes(), more.to_le_bytes());
        [a, b, c, d]
    }

    #[test]
    fn a_value_is_held_exactly_where_a_run_covers_it() {
        let runs = [run(3, 0), run(5, 4), run(65_530, 5)];
        let admitted = Runs::admit(&runs, 12).unwrap();
        for low in 0..=u16::MAX {
            assert_eq!(admitted.holds(low), low == 3 || (5..=9).contains(&low) || low >= 65_530, "{low}");
        }
        assert!(Runs::admit(&[run(0, u16::MAX)], 65_536).unwrap().holds(u16::MAX));
    }

    #[test]
    fn runs_that_touch_overlap_descend_overflow_or_miscount_are_refused() {
        for runs in [
            vec![run(3, 1), run(5, 0)], vec![run(3, 2), run(5, 0)], vec![run(5, 0), run(3, 0)], vec![run(65_535, 1)],
            vec![run(65_535, 0), run(65_535, 0)],
        ] {
            let count = runs.iter().map(|&[_, _, lo, hi]| usize::from(u16::from_le_bytes([lo, hi])) + 1).sum();
            assert!(Runs::admit(&runs, count).is_none(), "{runs:?}");
        }
        assert!(Runs::admit(&[run(3, 1)], 3).is_none());
        assert!(Runs::admit(&[], 1).is_none());
    }
}
