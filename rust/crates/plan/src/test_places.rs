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

use crate::plan_shape::{Parts, Selects};
#[cfg(verus_keep_ghost)]
use crate::plan_shape::{Shape, Shaped, all_bind, binds};

#[cfg(verus_keep_ghost)]
verus! {

/// `plan` is `input` with a selection for each test, the first one lowest.
pub open spec fn over<P: Shaped>(plan: P, input: P, tests: Seq<P::Test>) -> bool
    decreases tests.len(),
{
    if tests.len() == 0 {
        plan == input
    } else {
        match plan.shape() {
            Shape::Select { test, input: below } => test == tests.last() && over(below, input, tests.drop_last()),
            _ => false,
        }
    }
}

/// The tests that go to `place`, in their order.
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
pub open spec fn is_bound<P: Shaped>(one: (Place, P::Test), left: P, right: P) -> bool {
    match one.0 {
        Place::Left => binds(left, one.1),
        Place::Right => binds(right, one.1),
        Place::Above => true,
    }
}

pub open spec fn bound<P: Shaped>(placed: Seq<(Place, P::Test)>, left: P, right: P) -> bool {
    forall|at: int| 0 <= at < placed.len() ==> is_bound(#[trigger] placed[at], left, right)
}

/// What goes to an input reads its columns.
pub proof fn going_binds<P: Shaped>(placed: Seq<(Place, P::Test)>, left: P, right: P)
    requires
        bound(placed, left, right),
    ensures
        all_bind(left, going(placed, Place::Left)),
        all_bind(right, going(placed, Place::Right)),
    decreases placed.len(),
{
    if placed.len() > 0 {
        let before = placed.drop_last();
        assert forall|at: int| 0 <= at < before.len() implies is_bound(#[trigger] before[at], left, right) by {
            assert(before[at] == placed[at]);
        }
        going_binds(before, left, right);
        assert(placed.last() == placed[placed.len() - 1]);
        assert(is_bound(placed.last(), left, right));
    }
}

/// What goes anywhere reads the columns that all the tests read.
pub proof fn going_reads<P: Shaped>(placed: Seq<(Place, P::Test)>, place: Place, plan: P)
    requires
        forall|at: int| 0 <= at < placed.len() ==> binds(plan, (#[trigger] placed[at]).1),
    ensures
        all_bind(plan, going(placed, place)),
    decreases placed.len(),
{
    if placed.len() > 0 {
        let before = placed.drop_last();
        assert forall|at: int| 0 <= at < before.len() implies binds(plan, (#[trigger] before[at]).1) by {
            assert(before[at] == placed[at]);
        }
        going_reads(before, place, plan);
        assert(placed.last() == placed[placed.len() - 1]);
        assert(binds(plan, placed.last().1));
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
pub struct Placed<P: Parts> { pub left: P, pub right: P, pub above: Vec<P::Test> }

/// Puts each test where it goes. The first one stands lowest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        bound(tests@, left, right),
    ensures
        out matches Ok(plan) ==> {
            &&& over(plan.left, left, going(tests@, Place::Left))
            &&& over(plan.right, right, going(tests@, Place::Right))
            &&& plan.above@ == going(tests@, Place::Above)
        },
))]
pub fn placed<P: Selects>(left: P, right: P, tests: Vec<(Place, P::Test)>) -> Result<Placed<P>, P::Failure> {
    #[cfg(verus_keep_ghost)]
    proof! { going_binds(tests@, left, right); }
    let tests = parted(tests);
    let left = stacked(left, tests.left)?;
    let right = stacked(right, tests.right)?;
    Ok(Placed { left, right, above: tests.above })
}

/// A selection for each test, the first one lowest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        all_bind(input, tests@),
    ensures
        out matches Ok(plan) ==> over(plan, input, tests@) && plan.columns() == input.columns(),
))]
pub fn stacked<P: Selects>(input: P, tests: Vec<P::Test>) -> Result<P, P::Failure> {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = tests@;
        let ghost first = input;
        let ghost mut count: int = 0;
    }
    let mut plan = input;
    let mut waiting = tests.into_iter();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(all.skip(0) =~= all);
        assert(over(plan, first, all.take(0)));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 <= count <= all.len(),
            IteratorSpec::remaining(&waiting) == all.skip(count),
            all_bind(first, all),
            plan.columns() == first.columns(),
            over(plan, first, all.take(count)),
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
            assert(binds(first, all[count]));
        }
        plan = plan.select(test)?;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.take(count + 1).drop_last() =~= all.take(count));
            assert(all.take(count + 1).last() == all[count]);
            assert(over(plan, first, all.take(count + 1)));
            count = count + 1;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(all.take(all.len() as int) =~= all); }
    Ok(plan)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use crate::test_stages::Written;

    #[derive(Clone, Copy, Debug, PartialEq)]
    struct Number(u32);

    impl Written for Number {
        fn beside(self, next: Self) -> Self { Self(self.0 * 10 + next.0) }

        fn behind(self, next: Self) -> Self { self.beside(next) }
    }

    #[derive(Clone, Debug, PartialEq)]
    struct Asked(Vec<u32>);

    impl Parts for Asked {
        type Test = Number;
        type Order = ();
        type Bound = ();
        type Failure = u32;
    }

    impl Selects for Asked {
        fn select(mut self, Number(test): Number) -> Result<Self, u32> {
            if test == 9 { return Err(test); }
            self.0.push(test);
            Ok(self)
        }
    }

    #[test]
    fn each_test_is_asked_in_one_place_and_the_first_one_lowest() {
        use Place::{Above, Left, Right};
        let tests = [(Left, 1), (Above, 2), (Right, 3), (Left, 4), (Above, 5)].map(|(place, test)| (place, Number(test))).into();
        let Ok(plan) = placed(Asked(vec![0]), Asked(vec![]), tests) else { panic!() };
        assert_eq!((plan.left.0, plan.right.0, plan.above), (vec![0, 1, 4], vec![3], vec![Number(2), Number(5)]));
        assert_eq!(stacked(Asked(vec![0]), vec![Number(1), Number(2)]), Ok(Asked(vec![0, 1, 2])));
        assert_eq!(stacked(Asked(vec![]), vec![Number(1), Number(9), Number(2)]), Err(9));
    }
}
