//! Where the tests of a selection or of a condition go: into an input of an operator, or above it.
//!
//! A rule decides where a test may go. What it builds must then ask each test once: a test that is lost gives rows that the
//! query leaves out, and one that is asked in two places can leave out rows that the query keeps. [`parted`] deals the
//! tests out, and [`stacked`] puts selections over an input. Their contracts say which test goes where, and that a
//! selection stands over the input for each, in the order in which the tests came. The order counts where a test can fail:
//! a lower one keeps rows from it. Verus area `test_places` checks the code.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::iter::IteratorSpec};

use crate::plan_shape::{Selected, Side, TestInfo};
#[cfg(verus_keep_ghost)]
use crate::plan_shape::{all_bind_input, all_bind_side, binds_side, exprs_of};

#[cfg(verus_keep_ghost)]
verus! {

/// `plan` is `input` with a selection for each test, the first one lowest.
pub open spec fn over<P, T>(plan: Selected<P, T>, input: P, tests: Seq<T>) -> bool {
    plan.input == input && plan.tests@ == tests
}

/// The tests that go to `place`, in their order.
#[verifier::opaque]
pub open spec fn going<T>(placed: Seq<(Place, T)>, place: Place) -> Seq<T>
    decreases placed.len(),
{
    if placed.len() == 0 {
        Seq::empty()
    } else {
        let before = going(placed.drop_last(), place);
        if placed.last().0 == place { before.push(placed.last().1) } else { before }
    }
}

/// The input that the test goes to has its columns.
pub open spec fn is_bound<T>(one: (Place, TestInfo<T>)) -> bool {
    match one.0 {
        Place::Left => one.1.binds_left,
        Place::Right => one.1.binds_right,
        Place::Above => true,
    }
}

pub open spec fn bound<T>(placed: Seq<(Place, TestInfo<T>)>) -> bool {
    forall|at: int| 0 <= at < placed.len() ==> is_bound(#[trigger] placed[at])
}

/// What goes to an input reads its columns.
pub proof fn going_binds<T>(placed: Seq<(Place, TestInfo<T>)>)
    requires
        bound(placed),
    ensures
        all_bind_side(going(placed, Place::Left), Side::Left),
        all_bind_side(going(placed, Place::Right), Side::Right),
    decreases placed.len(),
{
    reveal(going);
    if placed.len() > 0 {
        let before = placed.drop_last();
        assert forall|at: int| 0 <= at < before.len() implies is_bound(#[trigger] before[at]) by {
            assert(before[at] == placed[at]);
        }
        going_binds(before);
        assert(placed.last() == placed[placed.len() - 1]);
        assert(is_bound(placed.last()));
    }
}

/// What goes anywhere reads the columns that all the tests read.
pub proof fn going_reads<T>(placed: Seq<(Place, TestInfo<T>)>, place: Place)
    requires
        forall|at: int| 0 <= at < placed.len() ==> (#[trigger] placed[at]).1.binds_input,
    ensures
        all_bind_input(going(placed, place)),
    decreases placed.len(),
{
    reveal(going);
    if placed.len() > 0 {
        let before = placed.drop_last();
        assert forall|at: int| 0 <= at < before.len() implies (#[trigger] before[at]).1.binds_input by {
            assert(before[at] == placed[at]);
        }
        going_reads(before, place);
        assert(placed.last() == placed[placed.len() - 1]);
        assert(placed.last().1.binds_input);
    }
}

} // verus!

/// Where a test goes.
#[derive(Clone, Copy)]
pub enum Place { Left, Right, Above }

/// The tests by place.
pub struct Parted<T> { pub left: Vec<T>, pub right: Vec<T>, pub above: Vec<T> }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.left@ == going(tests@, Place::Left),
        out.right@ == going(tests@, Place::Right),
        out.above@ == going(tests@, Place::Above),
))]
pub fn parted<T>(tests: Vec<(Place, T)>) -> Parted<T> {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = tests@;
        let ghost mut count: int = 0;
    }
    let mut left: Vec<T> = Vec::new();
    let mut right: Vec<T> = Vec::new();
    let mut above: Vec<T> = Vec::new();
    let mut waiting = tests.into_iter();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(all.skip(0) =~= all);
        reveal(going);
        assert(left@ =~= going(all.take(0), Place::Left));
        assert(right@ =~= going(all.take(0), Place::Right));
        assert(above@ =~= going(all.take(0), Place::Above));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 <= count <= all.len(),
            IteratorSpec::remaining(&waiting) == all.skip(count),
            left@ == going(all.take(count), Place::Left),
            right@ == going(all.take(count), Place::Right),
            above@ == going(all.take(count), Place::Above),
        ensures
            count == all.len(),
        decreases all.len() - count,
    ))]
    loop {
        let Some((place, test)) = waiting.next() else { break };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.skip(count)[0] == all[count]);
            assert((place, test) == all[count]);
            assert(all.skip(count).skip(1) =~= all.skip(count + 1));
        }
        match place {
            Place::Left => left.push(test),
            Place::Right => right.push(test),
            Place::Above => above.push(test),
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.take(count + 1).drop_last() =~= all.take(count));
            assert(all.take(count + 1).last() == all[count]);
            reveal(going);
            assert(left@ =~= going(all.take(count + 1), Place::Left));
            assert(right@ =~= going(all.take(count + 1), Place::Right));
            assert(above@ =~= going(all.take(count + 1), Place::Above));
            count = count + 1;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(all.take(all.len() as int) =~= all); }
    Parted { left, right, above }
}

/// Two inputs with the tests that went into them, and the tests that stay above.
pub struct Placed<P, T> { pub left: Selected<P, T>, pub right: Selected<P, T>, pub above: Vec<T> }

/// Puts each test where it goes. The first one stands lowest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        bound(tests@),
    ensures
        over(out.left, left, exprs_of(going(tests@, Place::Left))),
        over(out.right, right, exprs_of(going(tests@, Place::Right))),
        out.above@ == exprs_of(going(tests@, Place::Above)),
))]
pub fn placed<P, T>(left: P, right: P, tests: Vec<(Place, TestInfo<T>)>) -> Placed<P, T> {
    #[cfg(verus_keep_ghost)]
    proof! { going_binds(tests@); }
    let tests = parted(tests);
    let left = stacked(left, tests.left, Side::Left);
    let right = stacked(right, tests.right, Side::Right);
    let mut above: Vec<T> = Vec::new();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all_above = tests.above@;
        let ghost mut count: int = 0;
    }
    let mut waiting = tests.above.into_iter();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(all_above.skip(0) =~= all_above);
        assert(above@ =~= exprs_of(all_above.take(0)));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 <= count <= all_above.len(),
            IteratorSpec::remaining(&waiting) == all_above.skip(count),
            above@ == exprs_of(all_above.take(count)),
        ensures
            count == all_above.len(),
        decreases all_above.len() - count,
    ))]
    loop {
        let Some(test) = waiting.next() else { break };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all_above.skip(count)[0] == all_above[count]);
            assert(test == all_above[count]);
            assert(all_above.skip(count).skip(1) =~= all_above.skip(count + 1));
        }
        above.push(test.expr);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all_above.take(count + 1) =~= all_above.take(count).push(all_above[count]));
            assert(above@ =~= exprs_of(all_above.take(count + 1)));
            count = count + 1;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(all_above.take(all_above.len() as int) =~= all_above); }
    Placed { left, right, above }
}

/// A selection for each test, the first one lowest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        all_bind_side(tests@, side),
    ensures
        over(out, input, exprs_of(tests@)),
))]
pub fn stacked<P, T>(input: P, tests: Vec<TestInfo<T>>, side: Side) -> Selected<P, T> {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = tests@;
        let ghost mut count: int = 0;
    }
    let mut out: Vec<T> = Vec::new();
    let mut waiting = tests.into_iter();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(all.skip(0) =~= all);
        assert(out@ =~= exprs_of(all.take(0)));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 <= count <= all.len(),
            IteratorSpec::remaining(&waiting) == all.skip(count),
            all_bind_side(all, side),
            out@ == exprs_of(all.take(count)),
        ensures
            count == all.len(),
        decreases all.len() - count,
    ))]
    loop {
        let Some(test) = waiting.next() else { break };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.skip(count)[0] == all[count]);
            assert(test == all[count]);
            assert(all.skip(count).skip(1) =~= all.skip(count + 1));
            assert(binds_side(all[count], side));
        }
        out.push(test.expr);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.take(count + 1) =~= all.take(count).push(all[count]));
            assert(out@ =~= exprs_of(all.take(count + 1)));
            count = count + 1;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(all.take(all.len() as int) =~= all); }
    Selected { input, tests: out }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn info(n: u32) -> TestInfo<u32> {
        TestInfo { expr: n, total: true, is_steady: true, binds_left: true, binds_right: true, binds_input: true, cost: (1, 1) }
    }

    #[test]
    fn tests_are_dealt_out_in_their_order() {
        let dealt = placed(10u32, 20u32, vec![(Place::Left, info(1)), (Place::Above, info(2)), (Place::Right, info(3)), (Place::Left, info(4)), (Place::Above, info(5))]);
        assert_eq!(dealt.left.input, 10);
        assert_eq!(dealt.left.tests, vec![1, 4]);
        assert_eq!(dealt.right.input, 20);
        assert_eq!(dealt.right.tests, vec![3]);
        assert_eq!(dealt.above, vec![2, 5]);
    }
}
