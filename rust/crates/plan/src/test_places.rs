//! Each test of a selection or a condition goes to one place of the plan: into the left input, into the right one, or to
//! the operator above them.
//!
//! A rule decides where a test may go. What it builds must then ask each test once: a test that is lost gives rows that the
//! query leaves out, and one that is asked in two places can leave out rows that the query keeps. [`placed`] and
//! [`stacked`] build the inputs, and their contracts speak of the plan that they give: it has the columns of its input, it
//! asks what the input asked and each test once more, and each test reads columns that its input has.
//!
//! [`Selects`] says what a selection over a plan is. `rtdb_plan::Relation` keeps to it by reading: `Relation::filter`
//! passes on the columns, and refuses a predicate that reads another one. Verus area `test_places` checks the code.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{multiset::Multiset, prelude::*, std_specs::iter::IteratorSpec};

#[cfg(not(verus_keep_ghost))]
pub trait Shaped<T> {}
#[cfg(not(verus_keep_ghost))]
impl<T, P> Shaped<T> for P {}

#[cfg(verus_keep_ghost)]
verus! {

/// A plan by its columns, in order, and by the tests that it asks anywhere, each as often as it stands there.
pub trait Shaped<T>: Sized {
    spec fn columns(&self) -> Seq<int>;

    spec fn tests(&self) -> Multiset<T>;

    spec fn reads(test: T) -> Set<int>;
}

/// The plan has each column that `test` reads.
pub open spec fn binds<T, P: Shaped<T>>(plan: P, test: T) -> bool {
    forall|column: int| #[trigger] P::reads(test).contains(column) ==> plan.columns().contains(column)
}

pub open spec fn tests_in<T>(placed: Seq<(Place, T)>) -> Seq<T> {
    placed.map_values(|test: (Place, T)| test.1)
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
            out matches Ok(plan) ==> plan.columns() == self.columns() && plan.tests() == self.tests().insert(test),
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
            &&& plan.left.tests().add(plan.right.tests()).add(plan.above@.to_multiset())
                == left.tests().add(right.tests()).add(tests_in(tests@).to_multiset())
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
        nothing_is_asked::<T>();
        assert(all.skip(0) =~= all);
        assert(tests_in(all.take(0)) =~= Seq::<T>::empty());
        assert(above@ =~= Seq::<T>::empty());
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 <= count <= all.len(),
            IteratorSpec::remaining(&waiting) == all.skip(count),
            bound(all, first_left, first_right),
            left.columns() == first_left.columns(),
            right.columns() == first_right.columns(),
            left.tests().add(right.tests()).add(above@.to_multiset())
                == first_left.tests().add(first_right.tests()).add(tests_in(all.take(count)).to_multiset()),
        ensures
            count == all.len(),
        decreases all.len() - count,
    ))]
    loop {
        let Some((place, test)) = waiting.next() else { break };
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = left.tests().add(right.tests()).add(above@.to_multiset());
            let ghost held = above@;
        }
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
            broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};
            assert(tests_in(all.take(count + 1)) =~= tests_in(all.take(count)).push(test));
            if place is Above { assert(above@ =~= held.push(test)); }
            assert(left.tests().add(right.tests()).add(above@.to_multiset()) =~= before.insert(test));
            assert(before.insert(test) =~= first_left.tests().add(first_right.tests())
                .add(tests_in(all.take(count + 1)).to_multiset()));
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
            && plan.tests() == input.tests().add(tests@.to_multiset()),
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
        nothing_is_asked::<T>();
        assert(all.skip(0) =~= all);
        assert(all.take(0) =~= Seq::<T>::empty());
        assert(plan.tests() =~= first.tests().add(all.take(0).to_multiset()));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 <= count <= all.len(),
            IteratorSpec::remaining(&waiting) == all.skip(count),
            forall|at: int| 0 <= at < all.len() ==> binds(first, #[trigger] all[at]),
            plan.columns() == first.columns(),
            plan.tests() == first.tests().add(all.take(count).to_multiset()),
        ensures
            count == all.len(),
        decreases all.len() - count,
    ))]
    loop {
        let Some(test) = waiting.next() else { break };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = plan.tests(); }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.skip(count)[0] == all[count]);
            assert(test == all[count]);
            assert(all.skip(count).skip(1) =~= all.skip(count + 1));
        }
        plan = plan.select(test)?;
        #[cfg(verus_keep_ghost)]
        proof! {
            broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};
            assert(all.take(count + 1) =~= all.take(count).push(test));
            assert(plan.tests() == before.insert(test));
            assert(plan.tests() =~= first.tests().add(all.take(count + 1).to_multiset()));
            count = count + 1;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(all.take(all.len() as int) =~= all); }
    Ok(plan)
}

#[cfg(verus_keep_ghost)]
verus! {

proof fn nothing_is_asked<T>()
    ensures
        Seq::<T>::empty().to_multiset() == Multiset::<T>::empty(),
        forall|held: Multiset<T>| #[trigger] held.add(Multiset::<T>::empty()) == held,
{
    broadcast use vstd::multiset::group_multiset_axioms;
    let none = Seq::<T>::empty();
    vstd::seq_lib::to_multiset_len(none);
    vstd::multiset::lemma_multiset_empty_len(none.to_multiset());
    assert(none.to_multiset() =~= Multiset::<T>::empty());
    assert forall|held: Multiset<T>| #[trigger] held.add(Multiset::<T>::empty()) == held by {
        assert(held.add(Multiset::<T>::empty()) =~= held);
    }
}

} // verus!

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
