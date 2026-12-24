//! Each test of a selection or a condition goes to one place of the plan: into the left input, into the right one, or to
//! the operator above them.
//!
//! A rule decides where a test may go. What it builds must then ask each test once: a test that is lost gives rows that the
//! query leaves out, and one that is asked in two places can leave out rows that the query keeps. [`placed`] and
//! [`stacked`] build the inputs, and their contracts speak of the plan that they give: it has the columns of its input, it
//! asks what the input asked and then each test once, in the order in which the tests came, and each test reads columns that
//! its input has. The order counts where a test can fail: a lower one keeps rows from it.
//!
//! [`Selects`] says what a selection over a plan is. `rtdb_plan::Relation` keeps to it by reading: `Relation::filter`
//! passes on the columns, and refuses a predicate that reads another one. Verus area `test_places` checks the code.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::iter::IteratorSpec};

#[cfg(not(verus_keep_ghost))]
pub trait Shaped<T> {}
#[cfg(not(verus_keep_ghost))]
impl<T, P> Shaped<T> for P {}

#[cfg(verus_keep_ghost)]
verus! {

/// A plan by its columns, in order, and by the tests of the selections on top of it, the lowest first.
pub trait Shaped<T>: Sized {
    spec fn columns(&self) -> Seq<int>;

    spec fn tests(&self) -> Seq<T>;

    spec fn reads(test: T) -> Set<int>;
}

/// The plan has each column that `test` reads.
pub open spec fn binds<T, P: Shaped<T>>(plan: P, test: T) -> bool {
    forall|column: int| #[trigger] P::reads(test).contains(column) ==> plan.columns().contains(column)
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

/// The input that a test goes to has its columns.
pub open spec fn bound<T, P: Shaped<T>>(placed: Seq<(Place, T)>, left: P, right: P) -> bool {
    forall|at: int| 0 <= at < placed.len() ==> match (#[trigger] placed[at]).0 {
        Place::Left => binds(left, placed[at].1),
        Place::Right => binds(right, placed[at].1),
        Place::Above => true,
    }
}

} // verus!

/// What a rule puts over a plan.
pub trait Selects<T>: Shaped<T> + Sized {
    type Failure;

    /// The rows of the plan that pass `test`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            binds(self, test),
        ensures
            out matches Ok(plan) ==> plan.columns() == self.columns() && plan.tests() == self.tests().push(test),
    ))]
    fn select(self, test: T) -> Result<Self, Self::Failure>;
}

/// Where a test goes.
#[derive(Clone, Copy)]
pub enum Place { Left, Right, Above }

/// Two inputs with the tests that went into them, and the tests that stay above.
pub struct Placed<T, P> { pub left: P, pub right: P, pub above: Vec<T> }

/// Puts each test where it goes. The first one stands lowest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        bound(tests@, left, right),
    ensures
        out matches Ok(plan) ==> {
            &&& plan.left.columns() == left.columns()
            &&& plan.right.columns() == right.columns()
            &&& plan.left.tests() == left.tests() + going(tests@, Place::Left)
            &&& plan.right.tests() == right.tests() + going(tests@, Place::Right)
            &&& plan.above@ == going(tests@, Place::Above)
        },
))]
pub fn placed<T, P: Selects<T>>(left: P, right: P, tests: Vec<(Place, T)>) -> Result<Placed<T, P>, P::Failure> {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = tests@;
        let ghost first_left = left;
        let ghost first_right = right;
        let ghost mut count: int = 0;
    }
    let mut left = left;
    let mut right = right;
    let mut above: Vec<T> = Vec::new();
    let mut waiting = tests.into_iter();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(all.skip(0) =~= all);
        assert(left.tests() =~= first_left.tests() + going(all.take(0), Place::Left));
        assert(right.tests() =~= first_right.tests() + going(all.take(0), Place::Right));
        assert(above@ =~= going(all.take(0), Place::Above));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 <= count <= all.len(),
            IteratorSpec::remaining(&waiting) == all.skip(count),
            bound(all, first_left, first_right),
            left.columns() == first_left.columns(),
            right.columns() == first_right.columns(),
            left.tests() == first_left.tests() + going(all.take(count), Place::Left),
            right.tests() == first_right.tests() + going(all.take(count), Place::Right),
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
            Place::Left => left = left.select(test)?,
            Place::Right => right = right.select(test)?,
            Place::Above => above.push(test),
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.take(count + 1).drop_last() =~= all.take(count));
            assert(all.take(count + 1).last() == all[count]);
            assert(left.tests() =~= first_left.tests() + going(all.take(count + 1), Place::Left));
            assert(right.tests() =~= first_right.tests() + going(all.take(count + 1), Place::Right));
            assert(above@ =~= going(all.take(count + 1), Place::Above));
            count = count + 1;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(all.take(all.len() as int) =~= all); }
    Ok(Placed { left, right, above })
}

/// A selection for each test, the first one lowest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|at: int| 0 <= at < tests@.len() ==> binds(input, #[trigger] tests@[at]),
    ensures
        out matches Ok(plan) ==> plan.columns() == input.columns()
            && plan.tests() == input.tests() + tests@,
))]
pub fn stacked<T, P: Selects<T>>(input: P, tests: Vec<T>) -> Result<P, P::Failure> {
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
        assert(plan.tests() =~= first.tests() + all.take(0));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 <= count <= all.len(),
            IteratorSpec::remaining(&waiting) == all.skip(count),
            forall|at: int| 0 <= at < all.len() ==> binds(first, #[trigger] all[at]),
            plan.columns() == first.columns(),
            plan.tests() == first.tests() + all.take(count),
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
        }
        plan = plan.select(test)?;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.take(count + 1) =~= all.take(count).push(test));
            assert(plan.tests() =~= first.tests() + all.take(count + 1));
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

    #[derive(Clone, Debug, PartialEq)]
    struct Asked(Vec<u32>);

    impl Selects<u32> for Asked {
        type Failure = u32;
        fn select(mut self, test: u32) -> Result<Self, u32> {
            if test == 9 { return Err(test); }
            self.0.push(test);
            Ok(self)
        }
    }

    #[test]
    fn each_test_is_asked_in_one_place_and_the_first_one_lowest() {
        use Place::{Above, Left, Right};
        let tests = vec![(Left, 1), (Above, 2), (Right, 3), (Left, 4), (Above, 5)];
        let Ok(plan) = placed(Asked(vec![0]), Asked(vec![]), tests) else { panic!() };
        assert_eq!((plan.left.0, plan.right.0, plan.above), (vec![0, 1, 4], vec![3], vec![2, 5]));
        assert_eq!(stacked(Asked(vec![0]), vec![1, 2]), Ok(Asked(vec![0, 1, 2])));
        assert_eq!(stacked(Asked(vec![]), vec![1, 9, 2]), Err(9));
    }
}
