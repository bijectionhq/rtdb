//! A value as a finite tree, and the one walk over two of them.
//!
//! A tree has a head, which is all of a value but its members, and its members: those of a list or a set, the key and the
//! value of each entry of a map, the name and the value of each field of a record. Whoever compares two values says what a
//! pair of heads decides (`step`), and the walk here does the rest: it opens the members, in their order, only where the
//! heads leave the answer to them. [`walk`] gives an order and [`agree`] a truth of three values.
//!
//! What stays outside the proof is the opening of a node ([`TreeNode`]) and the step of the caller.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use {rtdb_value::scalar_order::integers, rtdb_scalar::truth::{Order, and}};
#[cfg(verus_keep_ghost)]
use {rtdb_value::scalar_order::{int_order, reverse_order, then_order}, rtdb_scalar::truth::conjunction};

#[cfg(not(verus_keep_ghost))]
pub trait Shape {}

#[cfg(verus_keep_ghost)]
verus! {

pub ghost struct Tree<H> { pub head: H, pub members: Seq<Tree<H>> }

pub proof fn member_decreases<H>(parent: Tree<H>, at: int)
    requires 0 <= at < parent.members.len(),
    ensures is_smaller_than(parent.members[at], parent),
{}

pub trait Shape {
    type Head;

    spec fn tree(&self) -> Tree<Self::Head>;
}

/// What two heads decide. `None` leaves the answer to the members.
pub type Rule<H> = spec_fn(H, H) -> Option<Order>;

pub type TruthRule<H> = spec_fn(H, H) -> Option<Option<bool>>;

pub open spec fn orders_heads<T: TreeNode, E, F: Fn(&T, &T) -> Result<Option<Order>, E>>(
    step: F, rule: Rule<T::Head>,
) -> bool {
    forall|a: &T, b: &T, said: Result<Option<Order>, E>| #[trigger] call_ensures(step, (a, b), said) && said is Ok
        ==> said->Ok_0 == rule(a.tree().head, b.tree().head)
}

pub open spec fn agrees_heads<T: TreeNode, F: Fn(&T, &T) -> Option<Option<bool>>>(
    step: F, rule: TruthRule<T::Head>,
) -> bool {
    forall|a: &T, b: &T, said: Option<Option<bool>>| #[trigger] call_ensures(step, (a, b), said)
        ==> said == rule(a.tree().head, b.tree().head)
}

pub open spec fn order<H>(rule: Rule<H>, a: Tree<H>, b: Tree<H>) -> Order
    decreases a, 0int,
{
    match rule(a.head, b.head) {
        Some(order) => order,
        None => order_from(rule, a.members, b.members, 0),
    }
}

/// The order of two lists of members from `at` on: that of the first pair that differs, and of the lengths without one.
#[verifier::opaque]
pub open spec fn order_from<H>(rule: Rule<H>, a: Seq<Tree<H>>, b: Seq<Tree<H>>, at: int) -> Order
    decreases a, a.len() - at,
{
    if 0 <= at < a.len() && at < b.len() {
        then_order(order(rule, a[at], b[at]), order_from(rule, a, b, at + 1))
    } else {
        int_order(a.len() as int, b.len() as int)
    }
}

pub open spec fn truth<H>(rule: TruthRule<H>, a: Tree<H>, b: Tree<H>) -> Option<bool>
    decreases a, 0int,
{
    match rule(a.head, b.head) {
        Some(truth) => truth,
        None => if a.members.len() == b.members.len() { truth_from(rule, a.members, b.members, 0) } else { Some(false) },
    }
}

/// `AND` over the pairs of members from `at` on.
#[verifier::opaque]
pub open spec fn truth_from<H>(rule: TruthRule<H>, a: Seq<Tree<H>>, b: Seq<Tree<H>>, at: int) -> Option<bool>
    decreases a, a.len() - at,
{
    if 0 <= at < a.len() && at < b.len() {
        conjunction(truth(rule, a[at], b[at]), truth_from(rule, a, b, at + 1))
    } else {
        Some(true)
    }
}

// LAW: the order of two lists is that of their first difference.
pub proof fn the_first_difference_decides<H>(rule: Rule<H>, a: Seq<Tree<H>>, b: Seq<Tree<H>>, from: int, at: int)
    requires
        0 <= from <= at <= a.len(), at <= b.len(),
        forall|i: int| from <= i < at ==> order(rule, #[trigger] a[i], b[i]) == Order::Equal,
        at < a.len() && at < b.len() ==> order(rule, a[at], b[at]) != Order::Equal,
    ensures
        order_from(rule, a, b, from) == if at < a.len() && at < b.len() { order(rule, a[at], b[at]) }
            else { int_order(a.len() as int, b.len() as int) },
    decreases at - from,
{
    reveal(order_from);
    if from < at {
        assert(order(rule, a[from], b[from]) == Order::Equal);
        the_first_difference_decides(rule, a, b, from + 1, at);
    }
}

/// Two heads that leave the answer to their members are level.
pub open spec fn level<H>(rule: Rule<H>, a: H, b: H) -> Order {
    match rule(a, b) {
        Some(order) => order,
        None => Order::Equal,
    }
}

pub open spec fn exchanges<H>(rule: Rule<H>, a: H, b: H) -> bool {
    match (rule(a, b), rule(b, a)) {
        (Some(one), Some(other)) => other == reverse_order(one),
        (None, None) => true,
        _ => false,
    }
}

pub open spec fn chains<H>(rule: Rule<H>, a: H, b: H, c: H) -> bool {
    level(rule, a, b) != Order::Greater && level(rule, b, c) != Order::Greater ==> {
        &&& level(rule, a, c) != Order::Greater
        &&& level(rule, a, c) == Order::Equal ==> level(rule, a, b) == Order::Equal && level(rule, b, c) == Order::Equal
        // Heads that are level are all opened, or none of them is.
        &&& level(rule, a, c) == Order::Equal ==> (rule(a, b) is None) == (rule(b, c) is None)
            && (rule(a, b) is None) == (rule(a, c) is None)
    }
}

/// A set of heads. An order may hold among some heads alone: two local times stand in one with the instants between them
/// only where one zone placed both.
pub type Among<H> = spec_fn(H) -> bool;

/// The heads in `among` stand in one total order.
pub open spec fn lawful<H>(rule: Rule<H>, among: Among<H>) -> bool {
    &&& forall|a: H, b: H| among(a) && among(b) ==> #[trigger] exchanges(rule, a, b)
    &&& forall|a: H, b: H, c: H| among(a) && among(b) && among(c) ==> #[trigger] chains(rule, a, b, c)
}

/// Every head of the tree is in `among`.
pub open spec fn every<H>(among: Among<H>, tree: Tree<H>) -> bool
    decreases tree,
{
    among(tree.head) && forall|i: int| 0 <= i < tree.members.len() ==> every(among, #[trigger] tree.members[i])
}

pub open spec fn all<H>(among: Among<H>, members: Seq<Tree<H>>) -> bool {
    forall|i: int| 0 <= i < members.len() ==> every(among, #[trigger] members[i])
}

// LAW: the exchange of two values reverses their order.
pub proof fn an_exchange_reverses<H>(rule: Rule<H>, among: Among<H>, a: Tree<H>, b: Tree<H>)
    requires lawful(rule, among), every(among, a), every(among, b),
    ensures order(rule, b, a) == reverse_order(order(rule, a, b)),
    decreases a, 0int,
{
    reveal(every);
    reveal(order_from);
    assert(exchanges(rule, a.head, b.head));
    if rule(a.head, b.head) is None { members_reverse(rule, among, a.members, b.members, 0); }
}

proof fn members_reverse<H>(rule: Rule<H>, among: Among<H>, a: Seq<Tree<H>>, b: Seq<Tree<H>>, at: int)
    requires lawful(rule, among), all(among, a), all(among, b), 0 <= at,
    ensures order_from(rule, b, a, at) == reverse_order(order_from(rule, a, b, at)),
    decreases a, a.len() - at,
{
    reveal(order_from);
    if at < a.len() && at < b.len() {
        an_exchange_reverses(rule, among, a[at], b[at]);
        members_reverse(rule, among, a, b, at + 1);
    }
}

// LAW: a value ties with itself, so two values that are the same tie.
pub proof fn a_value_ties_with_itself<H>(rule: Rule<H>, among: Among<H>, a: Tree<H>)
    requires lawful(rule, among), every(among, a),
    ensures order(rule, a, a) == Order::Equal,
{
    an_exchange_reverses(rule, among, a, a);
}

// LAW: the order has no cycle.
pub proof fn the_order_is_transitive<H>(rule: Rule<H>, among: Among<H>, a: Tree<H>, b: Tree<H>, c: Tree<H>)
    requires
        lawful(rule, among),
        every(among, a), every(among, b), every(among, c),
        order(rule, a, b) != Order::Greater,
        order(rule, b, c) != Order::Greater,
    ensures
        order(rule, a, c) != Order::Greater,
        order(rule, a, c) == Order::Equal ==> order(rule, a, b) == Order::Equal && order(rule, b, c) == Order::Equal,
    decreases a, 0int,
{
    reveal(every);
    reveal(order_from);
    assert(chains(rule, a.head, b.head, c.head));
    if rule(a.head, b.head) is None && rule(b.head, c.head) is None && rule(a.head, c.head) is None {
        members_are_transitive(rule, among, a.members, b.members, c.members, 0);
    }
}

proof fn members_are_transitive<H>(
    rule: Rule<H>, among: Among<H>, a: Seq<Tree<H>>, b: Seq<Tree<H>>, c: Seq<Tree<H>>, at: int,
)
    requires
        lawful(rule, among),
        all(among, a), all(among, b), all(among, c),
        0 <= at <= a.len(), at <= b.len(), at <= c.len(),
        order_from(rule, a, b, at) != Order::Greater,
        order_from(rule, b, c, at) != Order::Greater,
    ensures
        order_from(rule, a, c, at) != Order::Greater,
        order_from(rule, a, c, at) == Order::Equal
            ==> order_from(rule, a, b, at) == Order::Equal && order_from(rule, b, c, at) == Order::Equal,
    decreases a, a.len() - at,
{
    reveal(order_from);
    if at < a.len() && at < b.len() && at < c.len() {
        the_order_is_transitive(rule, among, a[at], b[at], c[at]);
        if order(rule, a[at], c[at]) == Order::Equal { members_are_transitive(rule, among, a, b, c, at + 1); }
    }
}

} // verus!

/// A node of a value: what opens it.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait TreeNode: Shape + Sized {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.tree().members.len()))]
    fn count(&self) -> usize;

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires at < self.tree().members.len(),
        ensures out.tree() == self.tree().members[at as int],
    ))]
    fn member(&self, at: usize) -> Self;
}

/// The order of two values by `step`, which says of two heads what they decide, leaves the answer to the members with
/// `None`, or refuses the pair.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|a: &T, b: &T| #[trigger] call_requires(step, (a, b)),
    ensures
        forall|rule: Rule<T::Head>| #[trigger] orders_heads(step, rule) ==>
            (out matches Ok(said) ==> said == order(rule, left.tree(), right.tree())),
        out matches Err(refusal) ==> exists|a: &T, b: &T| #[trigger] call_ensures(step, (a, b), Err(refusal)),
    decreases left.tree(),
))]
pub fn walk<T: TreeNode, E, F: Fn(&T, &T) -> Result<Option<Order>, E> + Copy>(left: &T, right: &T, step: F) -> Result<Order, E> {
    match step(left, right) {
        Ok(Some(order)) => return Ok(order),
        Ok(None) => {}
        Err(refusal) => {
            let out = Err(refusal);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(out matches Err(r) && call_ensures(step, (left, right), Err::<Option<Order>, E>(r)));
            }
            return out;
        }
    }
    let (many, more) = (left.count(), right.count());
    let mut at = 0;
    #[cfg(verus_keep_ghost)]
    proof! { reveal(order_from); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            many == left.tree().members.len(), more == right.tree().members.len(),
            at <= many, at <= more,
            forall|rule: Rule<T::Head>| #[trigger] orders_heads(step, rule) ==>
                order(rule, left.tree(), right.tree()) == order_from(rule, left.tree().members, right.tree().members, at as int),
            forall|a: &T, b: &T| #[trigger] call_requires(step, (a, b)),
        decreases many - at,
    ))]
    while at < many && at < more {
        let (one, other) = (left.member(at), right.member(at));
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(order_from);
            member_decreases(left.tree(), at as int);
        }
        let said = walk(&one, &other, step);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|rule: Rule<T::Head>| #[trigger] orders_heads(step, rule) implies
                (said matches Ok(o) ==> o == order(rule, one.tree(), other.tree())) by {}
        }
        match said {
            Ok(Order::Equal) => {}
            _ => return said,
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { reveal(order_from); }
    Ok(integers(many as i128, more as i128))
}

/// Whether two values agree by `step`, which says of two heads what is true, or leaves it to the members with `None`.
/// Members of two lengths do not agree.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|a: &T, b: &T| #[trigger] call_requires(step, (a, b)),
    ensures
        forall|rule: TruthRule<T::Head>| #[trigger] agrees_heads(step, rule) ==>
            out == truth(rule, left.tree(), right.tree()),
    decreases left.tree(),
))]
pub fn agree<T: TreeNode, F: Fn(&T, &T) -> Option<Option<bool>> + Copy>(left: &T, right: &T, step: F) -> Option<bool> {
    if let Some(said) = step(left, right) { return said; }
    let many = left.count();
    if many != right.count() { return Some(false); }
    let mut all = Some(true);
    let mut at = 0;
    #[cfg(verus_keep_ghost)]
    proof! { reveal(truth_from); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            many == left.tree().members.len() == right.tree().members.len(),
            at <= many,
            forall|rule: TruthRule<T::Head>| #[trigger] agrees_heads(step, rule) ==>
                truth(rule, left.tree(), right.tree())
                    == conjunction(all, truth_from(rule, left.tree().members, right.tree().members, at as int)),
            forall|a: &T, b: &T| #[trigger] call_requires(step, (a, b)),
        decreases many - at,
    ))]
    while at < many {
        let (one, other) = (left.member(at), right.member(at));
        #[cfg(verus_keep_ghost)]
        proof! { member_decreases(left.tree(), at as int); }
        let said = agree(&one, &other, step);
        all = and(all, said);
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(truth_from);
            assert forall|rule: TruthRule<T::Head>| #[trigger] agrees_heads(step, rule) implies
                truth(rule, left.tree(), right.tree())
                    == conjunction(all, truth_from(rule, left.tree().members, right.tree().members, at as int + 1)) by {}
        }
        if let Some(false) = all { return all; }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { reveal(truth_from); }
    all
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use std::convert::Infallible;

    #[derive(Clone)]
    enum Shown { Number(i32), Unknown, List(Vec<Shown>) }

    impl Shape for Shown {}

    impl TreeNode for Shown {
        fn count(&self) -> usize { match self { Self::List(members) => members.len(), _ => 0 } }
        fn member(&self, at: usize) -> Self {
            match self { Self::List(members) => members[at].clone(), _ => unreachable!("a leaf has no member") }
        }
    }

    fn list(members: impl IntoIterator<Item = i32>) -> Shown { Shown::List(members.into_iter().map(Shown::Number).collect()) }

    fn placed(left: &Shown, right: &Shown) -> Order {
        let Ok(order) = walk(left, right, |left, right| Ok::<_, Infallible>(match (left, right) {
            (Shown::List(_), Shown::List(_)) => None,
            (Shown::Number(left), Shown::Number(right)) => Some(left.cmp(right).into()),
            (Shown::Number(_), _) => Some(Order::Less),
            (_, Shown::Number(_)) => Some(Order::Greater),
            _ => Some(Order::Equal),
        }));
        order
    }

    fn equal(left: &Shown, right: &Shown) -> Option<bool> {
        agree(left, right, |left, right| match (left, right) {
            (Shown::List(_), Shown::List(_)) => None,
            (Shown::Number(left), Shown::Number(right)) => Some(Some(left == right)),
            (Shown::Unknown, _) | (_, Shown::Unknown) => Some(None),
            _ => Some(Some(false)),
        })
    }

    #[test]
    fn the_first_difference_decides_at_any_depth() {
        assert_eq!(placed(&list([1, 9]), &list([2])), Order::Less);
        assert_eq!(placed(&list([1]), &list([1, 0])), Order::Less);
        assert_eq!(placed(&list([]), &list([])), Order::Equal);
        let nested = |last| Shown::List(vec![list([1, 2]), list([last])]);
        assert_eq!(placed(&nested(4), &nested(3)), Order::Greater);
    }

    #[test]
    fn an_unknown_member_hides_equality_and_never_a_difference() {
        let with = |last| Shown::List(vec![Shown::Unknown, Shown::Number(last)]);
        assert_eq!(equal(&with(1), &with(1)), None);
        assert_eq!(equal(&with(1), &with(2)), Some(false));
        assert_eq!(equal(&list([1]), &list([1, 1])), Some(false));
        assert_eq!(equal(&list([1, 1]), &list([1, 1])), Some(true));
    }
}
