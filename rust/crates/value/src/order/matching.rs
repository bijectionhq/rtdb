//! Whether the members of two sets pair off, one with one, where the order in which they are stored says nothing.
//!
//! Two members that tie in the order can be stored either way round, so members cannot be compared place by place.
//! [`pair_off`] takes a member of the right side for each one of the left and never takes one twice. That a first choice
//! is never regretted needs `same` to be an equivalence: then the answer is that both sides hold equally many members of
//! each class.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn equivalence<T>(same: spec_fn(T, T) -> bool) -> bool {
    &&& forall|a: T| #[trigger] same(a, a)
    &&& forall|a: T, b: T| #[trigger] same(a, b) ==> same(b, a)
    &&& forall|a: T, b: T, c: T| #[trigger] same(a, b) && #[trigger] same(b, c) ==> same(a, c)
}

/// All that is the same as `member`.
pub open spec fn class<T>(same: spec_fn(T, T) -> bool, member: T) -> spec_fn(T) -> bool { |other: T| same(member, other) }

pub open spec fn classes<T>(same: spec_fn(T, T) -> bool, members: Seq<T>) -> Seq<spec_fn(T) -> bool> {
    Seq::new(members.len(), |i: int| class(same, members[i]))
}

/// The classes of the members of `members` at the places in `rest`.
pub open spec fn classes_at<T>(same: spec_fn(T, T) -> bool, members: Seq<T>, rest: Seq<usize>) -> Seq<spec_fn(T) -> bool> {
    Seq::new(rest.len(), |i: int| class(same, members[rest[i] as int]))
}

// LAW: two members are the same exactly where their classes are.
pub proof fn a_class_names_its_members<T>(same: spec_fn(T, T) -> bool, a: T, b: T)
    requires equivalence(same),
    ensures same(a, b) == (class(same, a) == class(same, b)),
{
    if same(a, b) {
        assert forall|other: T| same(a, other) == same(b, other) by {
            assert(same(b, a));
            if same(a, other) { assert(same(b, other)); }
            if same(b, other) { assert(same(a, other)); }
        }
        assert(class(same, a) =~= class(same, b));
    } else {
        assert(same(b, b));
        assert(class(same, b)(b) && !class(same, a)(b));
    }
}

/// A sequence holds what it starts with, its next member, and the rest.
proof fn counted_once_more<A>(all: Seq<A>, at: int)
    requires 0 <= at < all.len(),
    ensures
        all.take(at + 1).to_multiset() =~= all.take(at).to_multiset().insert(all[at]),
        all.to_multiset().count(all[at]) > all.take(at).to_multiset().count(all[at]),
{
    broadcast use vstd::multiset::group_multiset_axioms;
    assert(all.take(at + 1) =~= all.take(at).push(all[at]));
    vstd::seq_lib::to_multiset_build(all.take(at), all[at]);
    assert(all =~= all.take(at + 1) + all.skip(at + 1));
    vstd::seq_lib::lemma_multiset_commutative(all.take(at + 1), all.skip(at + 1));
}

} // verus!

/// How many places of `rest` there are up to the last one whose member is the same as `member`, or 0 without one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(alike): Ghost<spec_fn(T, T) -> bool>
    requires
        forall|i: int| 0 <= i < rest@.len() ==> (#[trigger] rest@[i]) < members@.len(),
        forall|a: &T, b: &T| #[trigger] call_requires(same, (a, b)),
        forall|a: &T, b: &T, said: bool| #[trigger] call_ensures(same, (a, b), said) ==> said == alike(*a, *b),
    ensures
        out <= rest@.len(),
        out > 0 ==> alike(*member, members@[rest@[out - 1] as int]),
        forall|i: int| out <= i < rest@.len() ==> !alike(*member, members@[#[trigger] rest@[i] as int]),
))]
#[allow(clippy::ptr_arg, reason = "The proof reads the vector.")]
fn last_same<T, F: Fn(&T, &T) -> bool + Copy>(member: &T, members: &[T], rest: &Vec<usize>, same: F) -> usize {
    let mut free = rest.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            free <= rest@.len(),
            forall|i: int| 0 <= i < rest@.len() ==> (#[trigger] rest@[i]) < members@.len(),
            forall|i: int| free <= i < rest@.len() ==> !alike(*member, members@[#[trigger] rest@[i] as int]),
            forall|a: &T, b: &T| #[trigger] call_requires(same, (a, b)),
            forall|a: &T, b: &T, said: bool| #[trigger] call_ensures(same, (a, b), said) ==> said == alike(*a, *b),
        decreases free,
    ))]
    while free > 0 {
        if same(member, &members[rest[free - 1]]) { return free; }
        free -= 1;
    }
    0
}

/// Whether each member of `left` has one of `right` that is the same, and no two have one member.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(alike): Ghost<spec_fn(T, T) -> bool>
    requires
        equivalence(alike),
        forall|a: &T, b: &T| #[trigger] call_requires(same, (a, b)),
        forall|a: &T, b: &T, said: bool| #[trigger] call_ensures(same, (a, b), said) ==> said == alike(*a, *b),
    ensures out == (classes(alike, left@).to_multiset() == classes(alike, right@).to_multiset()),
))]
pub(super) fn pair_off<T, F: Fn(&T, &T) -> bool + Copy>(left: &[T], right: &[T], same: F) -> bool {
    let many = left.len();
    #[cfg(verus_keep_ghost)]
    proof! {
        vstd::seq_lib::to_multiset_len(classes(alike, left@));
        vstd::seq_lib::to_multiset_len(classes(alike, right@));
    }
    if many != right.len() { return false; }
    // The places of the right side that are not taken, the first one last. Sides in one order then never search.
    let mut rest: Vec<usize> = Vec::with_capacity(many);
    let mut place = many;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            place <= many, many == right@.len(), rest@.len() == many - place,
            forall|i: int| 0 <= i < rest@.len() ==> #[trigger] rest@[i] == many - 1 - i,
        decreases place,
    ))]
    while place > 0 {
        place -= 1;
        rest.push(place);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        let all = classes(alike, right@);
        assert(classes_at(alike, right@, rest@) =~= all.reverse());
        all.lemma_reverse_to_multiset();
        assert(classes(alike, left@).take(0) =~= Seq::empty());
        vstd::seq_lib::to_multiset_len(classes(alike, left@).take(0));
        broadcast use vstd::multiset::group_multiset_axioms;
        assert(classes(alike, left@).take(0).to_multiset() =~= vstd::multiset::Multiset::empty());
        assert(classes_at(alike, right@, rest@).to_multiset().add(classes(alike, left@).take(0).to_multiset()) =~= all.to_multiset());
    }
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= many, many == left@.len() == right@.len(), rest@.len() == many - at,
            forall|i: int| 0 <= i < rest@.len() ==> (#[trigger] rest@[i]) < many,
            classes_at(alike, right@, rest@).to_multiset().add(classes(alike, left@).take(at as int).to_multiset())
                == classes(alike, right@).to_multiset(),
            equivalence(alike),
            forall|a: &T, b: &T| #[trigger] call_requires(same, (a, b)),
            forall|a: &T, b: &T, said: bool| #[trigger] call_ensures(same, (a, b), said) ==> said == alike(*a, *b),
        decreases many - at,
    ))]
    while at < many {
        #[cfg(verus_keep_ghost)]
        proof_with! { Ghost(alike) }
        let free = last_same(&left[at], right, &rest, same);
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost all = classes(alike, left@);
            let ghost held = classes_at(alike, right@, rest@);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            counted_once_more(all, at as int);
            vstd::seq_lib::to_multiset_contains(held, all[at as int]);
            assert forall|i: int| 0 <= i < rest@.len() implies
                alike(left@[at as int], right@[#[trigger] rest@[i] as int]) == (all[at as int] == held[i]) by {
                a_class_names_its_members(alike, left@[at as int], right@[rest@[i] as int]);
            }
        }
        if free == 0 {
            #[cfg(verus_keep_ghost)]
            proof! {
                broadcast use vstd::multiset::group_multiset_axioms;
                assert(!held.contains(all[at as int]));
                assert(held.to_multiset().count(all[at as int]) == 0);
                assert(classes(alike, right@).to_multiset().count(all[at as int]) == all.take(at as int).to_multiset().count(all[at as int]));
            }
            return false;
        }
        rest.remove(free - 1);
        #[cfg(verus_keep_ghost)]
        proof! {
            broadcast use vstd::multiset::group_multiset_axioms;
            assert(classes_at(alike, right@, rest@) =~= held.remove(free - 1));
            vstd::seq_lib::to_multiset_remove(held, free - 1);
            assert(held.contains(held[free - 1]));
            assert(held.to_multiset().remove(held[free - 1]).add(all.take(at as int).to_multiset().insert(held[free - 1]))
                =~= held.to_multiset().add(all.take(at as int).to_multiset()));
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        broadcast use vstd::multiset::group_multiset_axioms;
        let left_all = classes(alike, left@);
        assert(left_all.take(many as int) =~= left_all);
        let none = classes_at(alike, right@, rest@);
        vstd::seq_lib::to_multiset_len(none);
        assert(none =~= Seq::empty());
        assert(none.to_multiset() =~= vstd::multiset::Multiset::empty());
        assert(none.to_multiset().add(left_all.to_multiset()) =~= left_all.to_multiset());
    }
    true
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::pair_off;

    #[test]
    fn members_pair_off_in_any_order_and_none_twice() {
        let same = |a: &i32, b: &i32| a % 10 == b % 10;
        for (left, right, paired) in [
            (vec![], vec![], true), (vec![1, 2], vec![1, 2], true), (vec![1, 2, 11], vec![2, 1, 21], true), (vec![1, 1], vec![1, 2], false),
            (vec![1, 2, 2], vec![1, 1, 2], false), (vec![1], vec![1, 1], false),
        ] {
            assert_eq!(pair_off(&left, &right, same), paired, "{left:?} {right:?}");
            assert_eq!(pair_off(&right, &left, same), paired, "{right:?} {left:?}");
        }
    }
}
