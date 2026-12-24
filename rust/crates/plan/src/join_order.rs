//! A run of inner joins in another order joins the same inputs under the same tests.
//!
//! The order comes from a search over estimates that nobody has to trust. [`run_of`] takes a run apart: the joins and the
//! selections of a plan down to the inputs that are neither. [`further_tests`] compares the plan with the query. It answers
//! only where the plan joins each input as often as the query does and asks each test of the query as often, and it gives
//! the tests that the plan asks besides. The caller must know those to follow from the query's own.
//!
//! An inner join of a run of inputs is the selection of its tests over their pairs, in whichever order they stand (Lean
//! `Plan.Rule.joinComm`, `joinAssoc`, `selectIntoCondition`, `conditionIntoLeft`). Verus area `join_order` checks the code.
//! That `rtdb_plan::Relation` says what it is ([`Joins::part`]) is by reading.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{multiset::Multiset, prelude::*};

#[cfg(not(verus_keep_ghost))]
pub trait Jointed<T> {}
#[cfg(not(verus_keep_ghost))]
impl<T, P> Jointed<T> for P {}

#[cfg(verus_keep_ghost)]
verus! {

pub ghost enum Shown<T, P> {
    Join(P, P, Seq<T>),
    Select(P, Seq<T>),
    Input,
}

/// A plan as a run of joins sees it. The height falls towards the inputs.
pub trait Jointed<T>: Sized {
    spec fn shown(&self) -> Shown<T, Self>;

    spec fn height(&self) -> nat;

    proof fn falls(&self)
        ensures
            match self.shown() {
                Shown::Join(left, right, _) => left.height() < self.height() && right.height() < self.height(),
                Shown::Select(input, _) => input.height() < self.height(),
                Shown::Input => true,
            };
}

/// The inputs that the run joins, each as often as it stands there.
pub open spec fn inputs_of<T, P: Jointed<T>>(plan: P) -> Multiset<P>
    decreases plan.height(),
{
    match plan.shown() {
        Shown::Join(left, right, _) => if left.height() < plan.height() && right.height() < plan.height() {
            inputs_of::<T, P>(left).add(inputs_of::<T, P>(right))
        } else {
            Multiset::empty()
        },
        Shown::Select(input, _) => if input.height() < plan.height() { inputs_of::<T, P>(input) } else { Multiset::empty() },
        Shown::Input => Multiset::singleton(plan),
    }
}

/// The tests that the run asks, each as often as it asks it.
pub open spec fn tests_of<T, P: Jointed<T>>(plan: P) -> Multiset<T>
    decreases plan.height(),
{
    match plan.shown() {
        Shown::Join(left, right, tests) => if left.height() < plan.height() && right.height() < plan.height() {
            tests.to_multiset().add(tests_of::<T, P>(left).add(tests_of::<T, P>(right)))
        } else {
            Multiset::empty()
        },
        Shown::Select(input, tests) => if input.height() < plan.height() {
            tests.to_multiset().add(tests_of::<T, P>(input))
        } else {
            Multiset::empty()
        },
        Shown::Input => Multiset::empty(),
    }
}

pub open spec fn size_of_run<T, P: Jointed<T>>(plan: P) -> nat
    decreases plan.height(),
{
    match plan.shown() {
        Shown::Join(left, right, _) => if left.height() < plan.height() && right.height() < plan.height() {
            1 + size_of_run::<T, P>(left) + size_of_run::<T, P>(right)
        } else {
            1
        },
        Shown::Select(input, _) => if input.height() < plan.height() { 1 + size_of_run::<T, P>(input) } else { 1 },
        Shown::Input => 1,
    }
}

/// What a stack of plans still holds.
pub open spec fn held_inputs<T, P: Jointed<T>>(pending: Seq<P>) -> Multiset<P>
    decreases pending.len(),
{
    if pending.len() == 0 {
        Multiset::empty()
    } else {
        held_inputs::<T, P>(pending.drop_last()).add(inputs_of::<T, P>(pending.last()))
    }
}

pub open spec fn held_tests<T, P: Jointed<T>>(pending: Seq<P>) -> Multiset<T>
    decreases pending.len(),
{
    if pending.len() == 0 {
        Multiset::empty()
    } else {
        held_tests::<T, P>(pending.drop_last()).add(tests_of::<T, P>(pending.last()))
    }
}

pub open spec fn held_size<T, P: Jointed<T>>(pending: Seq<P>) -> nat
    decreases pending.len(),
{
    if pending.len() == 0 {
        0
    } else {
        held_size::<T, P>(pending.drop_last()) + size_of_run::<T, P>(pending.last())
    }
}

proof fn holds_one_more<T, P: Jointed<T>>(pending: Seq<P>, plan: P)
    ensures
        held_inputs::<T, P>(pending.push(plan)) == held_inputs::<T, P>(pending).add(inputs_of::<T, P>(plan)),
        held_tests::<T, P>(pending.push(plan)) == held_tests::<T, P>(pending).add(tests_of::<T, P>(plan)),
        held_size::<T, P>(pending.push(plan)) == held_size::<T, P>(pending) + size_of_run::<T, P>(plan),
{
    assert(pending.push(plan).drop_last() =~= pending);
    assert(pending.push(plan).last() == plan);
}

proof fn nothing_is_held<E>()
    ensures
        Seq::<E>::empty().to_multiset() == Multiset::<E>::empty(),
{
    broadcast use vstd::multiset::group_multiset_axioms;
    let none = Seq::<E>::empty();
    vstd::seq_lib::to_multiset_len(none);
    vstd::multiset::lemma_multiset_empty_len(none.to_multiset());
    assert(none.to_multiset() =~= Multiset::<E>::empty());
}

/// `part` is the plan, taken apart.
pub open spec fn parted<T, P: Jointed<T>>(part: Part<T, P>, plan: P) -> bool {
    match part {
        Part::Join(left, right, tests) => plan.shown() == Shown::Join(left, right, tests@),
        Part::Select(input, tests) => plan.shown() == Shown::Select(input, tests@),
        Part::Input(input) => input == plan && plan.shown() is Input,
    }
}

} // verus!

/// A plan taken apart once.
pub enum Part<T, P> {
    /// An inner join, and the tests of its condition.
    Join(P, P, Vec<T>),
    /// A selection.
    Select(P, Vec<T>),
    /// Any other plan, which is an input of the run.
    Input(P),
}

pub trait Joins<T>: Jointed<T> + Sized {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures parted::<T, Self>(out, self)))]
    fn part(self) -> Part<T, Self>;
}

/// Two things that are the same one.
pub trait Alike: Sized {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out ==> *self == *other))]
    fn alike(&self, other: &Self) -> bool;
}

/// The inputs and the tests of a run of joins.
pub struct JoinRun<T, P> { pub inputs: Vec<P>, pub tests: Vec<T> }

/// Takes a run of joins apart.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.inputs@.to_multiset() == inputs_of::<T, P>(plan),
        out.tests@.to_multiset() == tests_of::<T, P>(plan),
))]
pub fn run_of<T, P: Joins<T>>(plan: P) -> JoinRun<T, P> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost whole = plan; }
    let mut inputs: Vec<P> = Vec::new();
    let mut tests: Vec<T> = Vec::new();
    let mut pending: Vec<P> = Vec::new();
    pending.push(plan);
    #[cfg(verus_keep_ghost)]
    proof! {
        broadcast use vstd::multiset::group_multiset_axioms;
        nothing_is_held::<P>();
        nothing_is_held::<T>();
        holds_one_more::<T, P>(Seq::empty(), whole);
        assert(pending@ =~= Seq::<P>::empty().push(whole));
        assert(inputs@ =~= Seq::<P>::empty());
        assert(tests@ =~= Seq::<T>::empty());
        assert(inputs@.to_multiset().add(held_inputs::<T, P>(pending@)) =~= inputs_of::<T, P>(whole));
        assert(tests@.to_multiset().add(held_tests::<T, P>(pending@)) =~= tests_of::<T, P>(whole));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            inputs@.to_multiset().add(held_inputs::<T, P>(pending@)) == inputs_of::<T, P>(whole),
            tests@.to_multiset().add(held_tests::<T, P>(pending@)) == tests_of::<T, P>(whole),
        ensures
            pending@.len() == 0,
        decreases held_size::<T, P>(pending@),
    ))]
    loop {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = pending@;
            let ghost had_inputs = inputs@;
            let ghost had_tests = tests@;
        }
        let Some(node) = pending.pop() else { break };
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost rest = pending@;
            let ghost taken = node;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            taken.falls();
            assert(before =~= rest.push(taken));
            holds_one_more::<T, P>(rest, taken);
        }
        match node.part() {
            Part::Join(left, right, found) => {
                #[cfg(verus_keep_ghost)]
                proof_decl! {
                    let ghost asked = found@;
                    let ghost first = left;
                    let ghost second = right;
                }
                let mut found = found;
                tests.append(&mut found);
                pending.push(right);
                pending.push(left);
                #[cfg(verus_keep_ghost)]
                proof! {
                    broadcast use vstd::multiset::group_multiset_axioms;
                    holds_one_more::<T, P>(rest, second);
                    holds_one_more::<T, P>(rest.push(second), first);
                    assert(pending@ =~= rest.push(second).push(first));
                    assert(tests@ =~= had_tests + asked);
                    vstd::seq_lib::lemma_multiset_commutative(had_tests, asked);
                    assert(inputs@.to_multiset().add(held_inputs::<T, P>(pending@))
                        =~= had_inputs.to_multiset().add(held_inputs::<T, P>(before)));
                    assert(tests@.to_multiset().add(held_tests::<T, P>(pending@))
                        =~= had_tests.to_multiset().add(held_tests::<T, P>(before)));
                }
            }
            Part::Select(input, found) => {
                #[cfg(verus_keep_ghost)]
                proof_decl! {
                    let ghost asked = found@;
                    let ghost only = input;
                }
                let mut found = found;
                tests.append(&mut found);
                pending.push(input);
                #[cfg(verus_keep_ghost)]
                proof! {
                    broadcast use vstd::multiset::group_multiset_axioms;
                    holds_one_more::<T, P>(rest, only);
                    assert(pending@ =~= rest.push(only));
                    assert(tests@ =~= had_tests + asked);
                    vstd::seq_lib::lemma_multiset_commutative(had_tests, asked);
                    assert(tests@.to_multiset().add(held_tests::<T, P>(pending@))
                        =~= had_tests.to_multiset().add(held_tests::<T, P>(before)));
                }
            }
            Part::Input(input) => {
                inputs.push(input);
                #[cfg(verus_keep_ghost)]
                proof! {
                    broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};
                    assert(inputs@ =~= had_inputs.push(taken));
                    assert(inputs@.to_multiset().add(held_inputs::<T, P>(pending@))
                        =~= had_inputs.to_multiset().add(held_inputs::<T, P>(before)));
                    assert(tests@.to_multiset().add(held_tests::<T, P>(pending@))
                        =~= had_tests.to_multiset().add(held_tests::<T, P>(before)));
                }
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        broadcast use vstd::multiset::group_multiset_axioms;
        assert(inputs@.to_multiset() =~= inputs_of::<T, P>(whole));
        assert(tests@.to_multiset() =~= tests_of::<T, P>(whole));
    }
    JoinRun { inputs, tests }
}

/// The first of `items` that is `one`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(at) ==> at < items@.len() && items@[at as int] == *one,
))]
fn place_of<E: Alike>(items: &[E], one: &E) -> Option<usize> {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= items@.len(),
        decreases items@.len() - at,
    ))]
    while at < items.len() {
        if items[at].alike(one) { return Some(at); }
        at += 1;
    }
    None
}

/// What `offered` holds besides `wanted`, or none where it lacks one of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(further) ==>
            offered@.to_multiset() == wanted@.to_multiset().add(further@.to_multiset()),
))]
fn besides<E: Alike>(wanted: Vec<E>, offered: Vec<E>) -> Option<Vec<E>> {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all_wanted = wanted@.to_multiset();
        let ghost all_offered = offered@.to_multiset();
    }
    let mut wanted = wanted;
    let mut offered = offered;
    let mut further: Vec<E> = Vec::new();
    #[cfg(verus_keep_ghost)]
    proof! {
        broadcast use vstd::multiset::group_multiset_axioms;
        nothing_is_held::<E>();
        assert(further@ =~= Seq::<E>::empty());
        assert(all_offered.add(wanted@.to_multiset())
            =~= all_wanted.add(further@.to_multiset()).add(offered@.to_multiset()));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            all_offered.add(wanted@.to_multiset())
                == all_wanted.add(further@.to_multiset()).add(offered@.to_multiset()),
        ensures
            offered@.len() == 0,
        decreases offered@.len(),
    ))]
    loop {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost had_offered = offered@;
            let ghost had_wanted = wanted@;
            let ghost had_further = further@;
        }
        let Some(one) = offered.pop() else { break };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost item = one; }
        #[cfg(verus_keep_ghost)]
        proof! { assert(had_offered =~= offered@.push(item)); }
        match place_of(wanted.as_slice(), &one) {
            Some(at) => {
                let _ = wanted.remove(at);
                #[cfg(verus_keep_ghost)]
                proof! {
                    broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};
                    assert(had_wanted.contains(had_wanted[at as int]));
                    assert(had_wanted.to_multiset().count(item) > 0);
                    assert(wanted@ =~= had_wanted.remove(at as int));
                    assert(had_wanted.to_multiset() =~= wanted@.to_multiset().insert(item));
                }
            }
            None => further.push(one),
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};
            assert(had_offered.to_multiset() =~= offered@.to_multiset().insert(item));
            assert(further@ == had_further || further@ =~= had_further.push(item));
            let now = all_offered.add(wanted@.to_multiset());
            let then = all_wanted.add(further@.to_multiset()).add(offered@.to_multiset());
            assert forall|e: E| now.count(e) == then.count(e) by {
                let was = all_offered.add(had_wanted.to_multiset());
                assert(was.count(e) == all_wanted.add(had_further.to_multiset()).add(had_offered.to_multiset()).count(e));
            }
            assert(now =~= then);
        }
    }
    if wanted.len() != 0 { return None; }
    #[cfg(verus_keep_ghost)]
    proof! {
        broadcast use vstd::multiset::group_multiset_axioms;
        nothing_is_held::<E>();
        assert(wanted@ =~= Seq::<E>::empty());
        assert(offered@ =~= Seq::<E>::empty());
        assert(all_offered =~= all_offered.add(wanted@.to_multiset()));
        assert(all_offered =~= all_wanted.add(further@.to_multiset()));
    }
    Some(further)
}

/// The tests that `plan` asks besides those of the run `query`, or none where `plan` is not the same run: it joins the same
/// inputs, each as often, and asks each test of the query as often.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(further) ==> {
            &&& inputs_of::<T, P>(plan) == query.inputs@.to_multiset()
            &&& tests_of::<T, P>(plan) == query.tests@.to_multiset().add(further@.to_multiset())
        },
))]
pub fn further_tests<T: Alike, P: Joins<T> + Alike>(query: JoinRun<T, P>, plan: P) -> Option<Vec<T>> {
    let found = run_of::<T, P>(plan);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost wanted = query.inputs@; }
    let JoinRun { inputs, tests } = query;
    let Some(other_inputs) = besides(inputs, found.inputs) else { return None };
    if other_inputs.len() != 0 { return None; }
    #[cfg(verus_keep_ghost)]
    proof! {
        broadcast use vstd::multiset::group_multiset_axioms;
        nothing_is_held::<P>();
        assert(other_inputs@ =~= Seq::<P>::empty());
        assert(wanted.to_multiset().add(other_inputs@.to_multiset()) =~= wanted.to_multiset());
    }
    besides(tests, found.tests)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[derive(Clone)]
    enum Plan { Table(u32), Select(Box<Plan>, Vec<u32>), Join(Box<Plan>, Box<Plan>, Vec<u32>) }
    use Plan::{Join, Select, Table};

    impl Alike for u32 {
        fn alike(&self, other: &Self) -> bool { self == other }
    }
    impl Alike for Plan {
        fn alike(&self, other: &Self) -> bool { matches!((self, other), (Table(a), Table(b)) if a == b) }
    }
    impl Joins<u32> for Plan {
        fn part(self) -> Part<u32, Self> {
            match self {
                Join(left, right, tests) => Part::Join(*left, *right, tests),
                Select(input, tests) => Part::Select(*input, tests),
                table => Part::Input(table),
            }
        }
    }

    fn join(left: Plan, right: Plan, tests: &[u32]) -> Plan { Join(Box::new(left), Box::new(right), tests.to_vec()) }
    fn further(plan: Plan) -> Option<Vec<u32>> {
        further_tests(run_of(join(join(Table(1), Table(2), &[12]), Select(Box::new(Table(3)), vec![3]), &[23, 23])), plan)
    }

    #[test]
    fn another_order_has_the_same_inputs_and_asks_each_test_as_often() {
        assert_eq!(further(join(Table(1), join(Table(3), Table(2), &[23, 3, 23]), &[12])), Some(vec![]));
        assert_eq!(further(join(Table(1), join(Table(3), Table(2), &[23, 13, 3, 23]), &[12])), Some(vec![13]));
        assert_eq!(further(join(Table(1), join(Table(3), Table(2), &[23, 23]), &[12])), None);
        assert_eq!(further(join(Table(1), join(Table(3), Table(2), &[23, 3]), &[12])), None);
        assert_eq!(further(join(Table(1), Table(2), &[12, 3, 23, 23])), None);
        assert_eq!(further(join(join(Table(1), Table(3), &[23, 3, 23]), join(Table(2), Table(2), &[]), &[12])), None);
    }
}
