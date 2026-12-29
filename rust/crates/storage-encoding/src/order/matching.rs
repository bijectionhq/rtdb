//! Whether two values that tie are of one kind at every depth, also where the order of the members says nothing.
//!
//! The caller says of two heads whether they are of one kind, or that their members are ([`Kinds`]). Two members of a set
//! that tie can be stored either way round, so the members of two sets cannot be read place by place. [`paired`] takes a
//! member of the right side for each one of the left and never takes one twice. That a first choice is never regretted
//! needs "tied and of one kind" ([`together`]) to be an equivalence, and that is proved here for every order without a
//! cycle: LAWs `a_value_is_with_itself`, `together_is_mutual` and `together_carries`. LAW `a_group_is_an_equivalence` says
//! the same of a coarser equality of the whole, as GROUP BY reads it.

#![allow(unexpected_cfgs)]

#[path = "matching_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod matching_step;

use crate::tree::TreeNode;
#[cfg(verus_keep_ghost)]
use {crate::tree::{Among, Rule, Shape, Tree, TruthRule, an_exchange_reverses, a_value_ties_with_itself, every, lawful, level, order,
        order_from, the_order_is_transitive, truth, truth_from}, rtdb_scalar::truth::{Order, conjunction}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What two heads say of the kinds of their values.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Kinds {
    Are(bool),
    /// The members say it, each beside the one at its place.
    InOrder,
    /// The members say it, each beside one that ties with it.
    InAnyOrder,
}

#[cfg(verus_keep_ghost)]
verus! {

pub type KindRule<H> = spec_fn(H, H) -> Kinds;

/// The two rules by which values are put together, and the heads among which they are lawful.
#[verifier::reject_recursive_types(H)]
pub ghost struct Ways<H> { pub ties: Rule<H>, pub kinds: KindRule<H>, pub among: Among<H> }

/// `to` sends each place of the left side to its own place of the right side, and `from` sends it back.
pub open spec fn pairing(to: Seq<int>, from: Seq<int>, many: int) -> bool {
    &&& to.len() == many && from.len() == many
    &&& forall|i: int| 0 <= i < many ==> 0 <= #[trigger] to[i] < many && from[to[i]] == i
    &&& forall|j: int| 0 <= j < many ==> 0 <= #[trigger] from[j] < many && to[from[j]] == j
}

pub open spec fn one_kind<H>(ways: Ways<H>, a: Tree<H>, b: Tree<H>) -> bool
    decreases a,
{
    match (ways.kinds)(a.head, b.head) {
        Kinds::Are(said) => said,
        Kinds::InOrder => {
            &&& a.members.len() == b.members.len()
            &&& forall|i: int| 0 <= i < a.members.len() ==> one_kind(ways, #[trigger] a.members[i], b.members[i])
        }
        Kinds::InAnyOrder => {
            &&& a.members.len() == b.members.len()
            &&& exists|to: Seq<int>, from: Seq<int>| #[trigger] pairing(to, from, a.members.len() as int)
                && forall|i: int| 0 <= i < a.members.len() ==>
                    order(ways.ties, #[trigger] a.members[i], b.members[to[i]]) == Order::Equal
                        && one_kind(ways, a.members[i], b.members[to[i]])
        }
    }
}

pub open spec fn together<H>(ways: Ways<H>, a: Tree<H>, b: Tree<H>) -> bool {
    order(ways.ties, a, b) == Order::Equal && one_kind(ways, a, b)
}

pub open spec fn matched<H>(ways: Ways<H>, a: Seq<Tree<H>>, b: Seq<Tree<H>>, to: Seq<int>, from: Seq<int>) -> bool {
    &&& a.len() == b.len()
    &&& pairing(to, from, a.len() as int)
    &&& forall|i: int| 0 <= i < a.len() ==> together(ways, #[trigger] a[i], b[to[i]])
}

pub open spec fn is_of_its_kind<H>(ways: Ways<H>, a: H) -> bool { (ways.kinds)(a, a) != Kinds::Are(false) }

/// Two heads that tie are of one kind either way round, and only heads whose members decide the order leave the kinds to
/// members in their order.
pub open spec fn mutual<H>(ways: Ways<H>, a: H, b: H) -> bool {
    level(ways.ties, a, b) == Order::Equal ==> {
        &&& (ways.kinds)(a, b) == (ways.kinds)(b, a)
        &&& (ways.kinds)(a, b) is InOrder ==> (ways.ties)(a, b) is None
    }
}

pub open spec fn carried<H>(ways: Ways<H>, a: H, b: H, c: H) -> bool {
    level(ways.ties, a, b) == Order::Equal && level(ways.ties, b, c) == Order::Equal
        && (ways.kinds)(a, b) != Kinds::Are(false) && (ways.kinds)(b, c) != Kinds::Are(false)
        ==> (ways.kinds)(a, b) == (ways.kinds)(b, c) && (ways.kinds)(a, b) == (ways.kinds)(a, c)
}

/// The heads tie by one total order, and their kinds follow it.
pub open spec fn stand<H>(ways: Ways<H>) -> bool {
    &&& lawful(ways.ties, ways.among)
    &&& forall|a: H| (ways.among)(a) ==> #[trigger] is_of_its_kind(ways, a)
    &&& forall|a: H, b: H| (ways.among)(a) && (ways.among)(b) ==> #[trigger] mutual(ways, a, b)
    &&& forall|a: H, b: H, c: H| (ways.among)(a) && (ways.among)(b) && (ways.among)(c) ==> #[trigger] carried(ways, a, b, c)
}

/// Where the heads leave it to members in any order, being of one kind is a matching of the members.
proof fn a_matching_is_one_kind<H>(ways: Ways<H>, a: Tree<H>, b: Tree<H>)
    requires (ways.kinds)(a.head, b.head) is InAnyOrder,
    ensures one_kind(ways, a, b) == (exists|to: Seq<int>, from: Seq<int>| #[trigger] matched(ways, a.members, b.members, to, from)),
{
    let many = a.members.len() as int;
    if one_kind(ways, a, b) {
        let (to, from) = choose|to: Seq<int>, from: Seq<int>| #[trigger] pairing(to, from, many)
            && forall|i: int| 0 <= i < many ==> order(ways.ties, #[trigger] a.members[i], b.members[to[i]]) == Order::Equal
                && one_kind(ways, a.members[i], b.members[to[i]]);
        assert(matched(ways, a.members, b.members, to, from));
    }
    if exists|to: Seq<int>, from: Seq<int>| #[trigger] matched(ways, a.members, b.members, to, from) {
        let (to, from) = choose|to: Seq<int>, from: Seq<int>| #[trigger] matched(ways, a.members, b.members, to, from);
        assert(pairing(to, from, many));
        assert forall|i: int| 0 <= i < many implies order(ways.ties, #[trigger] a.members[i], b.members[to[i]]) == Order::Equal
            && one_kind(ways, a.members[i], b.members[to[i]]) by {
            assert(together(ways, a.members[i], b.members[to[i]]));
        }
    }
}

/// Two lists tie only where each member ties with the one at its place.
pub proof fn members_that_tie<H>(ties: Rule<H>, a: Seq<Tree<H>>, b: Seq<Tree<H>>, at: int)
    requires 0 <= at <= a.len(), at <= b.len(), order_from(ties, a, b, at) == Order::Equal,
    ensures
        a.len() == b.len(),
        forall|i: int| at <= i < a.len() ==> order(ties, #[trigger] a[i], b[i]) == Order::Equal,
    decreases a.len() - at,
{
    reveal(order_from);
    if at < a.len() && at < b.len() {
        assert(order(ties, a[at], b[at]) == Order::Equal);
        members_that_tie(ties, a, b, at + 1);
    }
}

// LAW: a value ties with itself and is of its own kind.
pub proof fn a_value_is_with_itself<H>(ways: Ways<H>, a: Tree<H>)
    requires stand(ways), every(ways.among, a),
    ensures together(ways, a, a),
    decreases a,
{
    a_value_ties_with_itself(ways.ties, ways.among, a);
    assert(is_of_its_kind(ways, a.head));
    assert forall|i: int| 0 <= i < a.members.len() implies together(ways, #[trigger] a.members[i], a.members[i]) by {
        a_value_is_with_itself(ways, a.members[i]);
    }
    if (ways.kinds)(a.head, a.head) is InAnyOrder {
        let same = Seq::new(a.members.len(), |i: int| i);
        assert(pairing(same, same, a.members.len() as int));
        assert(matched(ways, a.members, a.members, same, same));
        a_matching_is_one_kind(ways, a, a);
    } else if (ways.kinds)(a.head, a.head) is InOrder {
        assert forall|i: int| 0 <= i < a.members.len() implies one_kind(ways, #[trigger] a.members[i], a.members[i]) by {
            assert(together(ways, a.members[i], a.members[i]));
        }
    }
}

// LAW: which of two values is named first says nothing of whether they are together.
pub proof fn together_is_mutual<H>(ways: Ways<H>, a: Tree<H>, b: Tree<H>)
    requires stand(ways), every(ways.among, a), every(ways.among, b), together(ways, a, b),
    ensures together(ways, b, a),
    decreases a, 1int,
{
    an_exchange_reverses(ways.ties, ways.among, a, b);
    assert(mutual(ways, a.head, b.head));
    match (ways.kinds)(a.head, b.head) {
        Kinds::Are(_) => {}
        Kinds::InOrder => {
            reveal(order_from);
            members_that_tie(ways.ties, a.members, b.members, 0);
            assert forall|i: int| 0 <= i < b.members.len() implies one_kind(ways, #[trigger] b.members[i], a.members[i]) by {
                assert(every(ways.among, a.members[i]) && every(ways.among, b.members[i]));
                together_is_mutual(ways, a.members[i], b.members[i]);
            }
        }
        Kinds::InAnyOrder => { sets_are_mutual(ways, a, b); }
    }
}

proof fn sets_are_mutual<H>(ways: Ways<H>, a: Tree<H>, b: Tree<H>)
    requires
        stand(ways), every(ways.among, a), every(ways.among, b), one_kind(ways, a, b),
        (ways.kinds)(a.head, b.head) is InAnyOrder, (ways.kinds)(b.head, a.head) is InAnyOrder,
    ensures one_kind(ways, b, a),
    decreases a, 0int,
{
    a_matching_is_one_kind(ways, a, b);
    let (to, from) = choose|to: Seq<int>, from: Seq<int>| #[trigger] matched(ways, a.members, b.members, to, from);
    assert forall|j: int| 0 <= j < b.members.len() implies together(ways, #[trigger] b.members[j], a.members[from[j]]) by {
        let i = from[j];
        assert(to[i] == j);
        assert(every(ways.among, a.members[i]) && every(ways.among, b.members[j]));
        assert(together(ways, a.members[i], b.members[to[i]]));
        together_is_mutual(ways, a.members[i], b.members[j]);
    }
    assert(pairing(from, to, b.members.len() as int));
    assert(matched(ways, b.members, a.members, from, to));
    a_matching_is_one_kind(ways, b, a);
}

// LAW: two values that are both together with a third one are together.
pub proof fn together_carries<H>(ways: Ways<H>, a: Tree<H>, b: Tree<H>, c: Tree<H>)
    requires
        stand(ways), every(ways.among, a), every(ways.among, b), every(ways.among, c),
        together(ways, a, b), together(ways, b, c),
    ensures together(ways, a, c),
    decreases a, 1int,
{
    an_exchange_reverses(ways.ties, ways.among, a, b);
    an_exchange_reverses(ways.ties, ways.among, b, c);
    an_exchange_reverses(ways.ties, ways.among, a, c);
    the_order_is_transitive(ways.ties, ways.among, a, b, c);
    the_order_is_transitive(ways.ties, ways.among, c, b, a);
    assert(mutual(ways, a.head, b.head) && mutual(ways, b.head, c.head));
    assert(carried(ways, a.head, b.head, c.head));
    match (ways.kinds)(a.head, b.head) {
        Kinds::Are(_) => {}
        Kinds::InOrder => {
            reveal(order_from);
            members_that_tie(ways.ties, a.members, b.members, 0);
            members_that_tie(ways.ties, b.members, c.members, 0);
            assert forall|i: int| 0 <= i < a.members.len() implies one_kind(ways, #[trigger] a.members[i], c.members[i]) by {
                assert(every(ways.among, a.members[i]) && every(ways.among, b.members[i]) && every(ways.among, c.members[i]));
                together_carries(ways, a.members[i], b.members[i], c.members[i]);
            }
        }
        Kinds::InAnyOrder => { sets_carry(ways, a, b, c); }
    }
}

proof fn sets_carry<H>(ways: Ways<H>, a: Tree<H>, b: Tree<H>, c: Tree<H>)
    requires
        stand(ways), every(ways.among, a), every(ways.among, b), every(ways.among, c),
        one_kind(ways, a, b), one_kind(ways, b, c),
        (ways.kinds)(a.head, b.head) is InAnyOrder, (ways.kinds)(b.head, c.head) is InAnyOrder,
        (ways.kinds)(a.head, c.head) is InAnyOrder,
    ensures one_kind(ways, a, c),
    decreases a, 0int,
{
    a_matching_is_one_kind(ways, a, b);
    a_matching_is_one_kind(ways, b, c);
    let many = a.members.len();
    let (to, from) = choose|to: Seq<int>, from: Seq<int>| #[trigger] matched(ways, a.members, b.members, to, from);
    let (on, back) = choose|to: Seq<int>, from: Seq<int>| #[trigger] matched(ways, b.members, c.members, to, from);
    let there = Seq::new(many, |i: int| on[to[i]]);
    let home = Seq::new(many, |j: int| from[back[j]]);
    assert(pairing(there, home, many as int));
    assert forall|i: int| 0 <= i < many implies together(ways, #[trigger] a.members[i], c.members[there[i]]) by {
        let j = to[i];
        assert(0 <= j < many);
        let k = on[j];
        assert(0 <= k < many);
        assert(every(ways.among, a.members[i]) && every(ways.among, b.members[j]) && every(ways.among, c.members[k]));
        assert(together(ways, a.members[i], b.members[j]) && together(ways, b.members[j], c.members[k]));
        together_carries(ways, a.members[i], b.members[j], c.members[k]);
    }
    assert(matched(ways, a.members, c.members, there, home));
    a_matching_is_one_kind(ways, a, c);
}

/// Two heads that are equal, or leave it to their members.
pub open spec fn meet<H>(equals: TruthRule<H>, a: H, b: H) -> bool {
    equals(a, b) is None || equals(a, b) == Some(Some(true))
}

pub open spec fn meets_itself<H>(equals: TruthRule<H>, a: H) -> bool { meet(equals, a, a) }

pub open spec fn meets_back<H>(equals: TruthRule<H>, ways: Ways<H>, a: H, b: H) -> bool {
    meet(equals, a, b) ==> {
        &&& equals(a, b) == equals(b, a)
        &&& (ways.kinds)(a, b) == (ways.kinds)(b, a)
        &&& (equals(a, b) is None) == ((ways.kinds)(a, b) is InOrder)
    }
}

pub open spec fn meets_on<H>(equals: TruthRule<H>, ways: Ways<H>, a: H, b: H, c: H) -> bool {
    meet(equals, a, b) && meet(equals, b, c) ==> {
        &&& equals(a, b) == equals(b, c) && equals(a, b) == equals(a, c)
        &&& (ways.kinds)(a, b) != Kinds::Are(false) && (ways.kinds)(b, c) != Kinds::Are(false)
            ==> (ways.kinds)(a, b) == (ways.kinds)(b, c) && (ways.kinds)(a, b) == (ways.kinds)(a, c)
    }
}

/// `equals` is an equivalence of the heads in `whole`, and leaves to the members what the kinds leave to them in order.
pub open spec fn groups<H>(equals: TruthRule<H>, ways: Ways<H>, whole: Among<H>) -> bool {
    &&& forall|a: H| whole(a) ==> #[trigger] meets_itself(equals, a)
    &&& forall|a: H, b: H| whole(a) && whole(b) ==> #[trigger] meets_back(equals, ways, a, b)
    &&& forall|a: H, b: H, c: H| whole(a) && whole(b) && whole(c) ==> #[trigger] meets_on(equals, ways, a, b, c)
}

/// Whether a grouping by `equals` puts two values together.
pub open spec fn grouped<H>(equals: TruthRule<H>, ways: Ways<H>, a: Tree<H>, b: Tree<H>) -> bool {
    truth(equals, a, b) == Some(true) && one_kind(ways, a, b)
}

/// `AND` holds exactly where every pair does.
proof fn all_hold<H>(equals: TruthRule<H>, a: Seq<Tree<H>>, b: Seq<Tree<H>>, at: int)
    requires 0 <= at <= a.len(), a.len() == b.len(),
    ensures (truth_from(equals, a, b, at) == Some(true))
        == (forall|i: int| at <= i < a.len() ==> truth(equals, #[trigger] a[i], b[i]) == Some(true)),
    decreases a.len() - at,
{
    reveal(truth_from);
    if at < a.len() {
        all_hold(equals, a, b, at + 1);
        assert(truth_from(equals, a, b, at) == conjunction(truth(equals, a[at], b[at]), truth_from(equals, a, b, at + 1)));
    }
}

proof fn members_are_grouped<H>(equals: TruthRule<H>, ways: Ways<H>, a: Tree<H>, b: Tree<H>)
    requires equals(a.head, b.head) is None, (ways.kinds)(a.head, b.head) is InOrder,
    ensures grouped(equals, ways, a, b) == (a.members.len() == b.members.len()
        && forall|i: int| 0 <= i < a.members.len() ==> grouped(equals, ways, #[trigger] a.members[i], b.members[i])),
{
    reveal(truth_from);
    if a.members.len() == b.members.len() {
        all_hold(equals, a.members, b.members, 0);
        if grouped(equals, ways, a, b) {
            assert forall|i: int| 0 <= i < a.members.len() implies grouped(equals, ways, #[trigger] a.members[i], b.members[i]) by {
                assert(one_kind(ways, a.members[i], b.members[i]));
            }
        }
        if forall|i: int| 0 <= i < a.members.len() ==> grouped(equals, ways, #[trigger] a.members[i], b.members[i]) {
            assert forall|i: int| 0 <= i < a.members.len() implies truth(equals, #[trigger] a.members[i], b.members[i]) == Some(true) by {
                assert(grouped(equals, ways, a.members[i], b.members[i]));
            }
            assert forall|i: int| 0 <= i < a.members.len() implies one_kind(ways, #[trigger] a.members[i], b.members[i]) by {
                assert(grouped(equals, ways, a.members[i], b.members[i]));
            }
        }
    }
}

proof fn a_group_is_reflexive<H>(equals: TruthRule<H>, ways: Ways<H>, whole: Among<H>, a: Tree<H>)
    requires stand(ways), groups(equals, ways, whole), every(ways.among, a), every(whole, a),
    ensures grouped(equals, ways, a, a),
    decreases a,
{
    hide(order);
    hide(one_kind);
    assert(meets_itself(equals, a.head) && meets_back(equals, ways, a.head, a.head));
    a_value_is_with_itself(ways, a);
    if equals(a.head, a.head) is None {
        assert forall|i: int| 0 <= i < a.members.len() implies grouped(equals, ways, #[trigger] a.members[i], a.members[i]) by {
            assert(every(ways.among, a.members[i]) && every(whole, a.members[i]));
            a_group_is_reflexive(equals, ways, whole, a.members[i]);
        }
        members_are_grouped(equals, ways, a, a);
    } else {
        reveal_with_fuel(one_kind, 2);
    }
}

proof fn a_group_is_symmetric<H>(equals: TruthRule<H>, ways: Ways<H>, whole: Among<H>, a: Tree<H>, b: Tree<H>)
    requires
        stand(ways), groups(equals, ways, whole),
        every(ways.among, a), every(ways.among, b),
        every(whole, a), every(whole, b),
        grouped(equals, ways, a, b),
    ensures grouped(equals, ways, b, a),
    decreases a,
{
    hide(order);
    hide(one_kind);
    assert(meets_back(equals, ways, a.head, b.head));
    if equals(a.head, b.head) is None {
        members_are_grouped(equals, ways, a, b);
        assert forall|i: int| 0 <= i < b.members.len() implies grouped(equals, ways, #[trigger] b.members[i], a.members[i]) by {
            assert(every(ways.among, a.members[i]) && every(whole, a.members[i]));
            assert(every(ways.among, b.members[i]) && every(whole, b.members[i]));
            assert(grouped(equals, ways, a.members[i], b.members[i]));
            a_group_is_symmetric(equals, ways, whole, a.members[i], b.members[i]);
        }
        members_are_grouped(equals, ways, b, a);
    } else if (ways.kinds)(a.head, b.head) is InAnyOrder {
        sets_are_mutual(ways, a, b);
    } else {
        reveal_with_fuel(one_kind, 2);
    }
}

proof fn a_group_is_transitive<H>(equals: TruthRule<H>, ways: Ways<H>, whole: Among<H>, a: Tree<H>, b: Tree<H>, c: Tree<H>)
    requires
        stand(ways), groups(equals, ways, whole),
        every(ways.among, a), every(ways.among, b), every(ways.among, c),
        every(whole, a), every(whole, b), every(whole, c),
        grouped(equals, ways, a, b), grouped(equals, ways, b, c),
    ensures grouped(equals, ways, a, c),
    decreases a,
{
    hide(order);
    hide(one_kind);
    assert(meets_on(equals, ways, a.head, b.head, c.head));
    assert(meets_back(equals, ways, a.head, b.head) && meets_back(equals, ways, b.head, c.head));
    if equals(a.head, b.head) is None {
        members_are_grouped(equals, ways, a, b);
        members_are_grouped(equals, ways, b, c);
        assert forall|i: int| 0 <= i < a.members.len() implies grouped(equals, ways, #[trigger] a.members[i], c.members[i]) by {
            assert(every(ways.among, a.members[i]) && every(whole, a.members[i]));
            assert(every(ways.among, b.members[i]) && every(whole, b.members[i]));
            assert(every(ways.among, c.members[i]) && every(whole, c.members[i]));
            assert(grouped(equals, ways, a.members[i], b.members[i]) && grouped(equals, ways, b.members[i], c.members[i]));
            a_group_is_transitive(equals, ways, whole, a.members[i], b.members[i], c.members[i]);
        }
        members_are_grouped(equals, ways, a, c);
    } else if (ways.kinds)(a.head, b.head) is InAnyOrder {
        assert((ways.kinds)(b.head, c.head) != Kinds::Are(false)) by { reveal_with_fuel(one_kind, 2); }
        sets_carry(ways, a, b, c);
    } else {
        reveal_with_fuel(one_kind, 2);
    }
}

// LAW: a grouping is an equivalence. So a value is in one group, and which row came first decides nothing.
pub proof fn a_group_is_an_equivalence<H>(equals: TruthRule<H>, ways: Ways<H>, whole: Among<H>, a: Tree<H>, b: Tree<H>, c: Tree<H>)
    requires
        stand(ways), groups(equals, ways, whole),
        every(ways.among, a), every(ways.among, b), every(ways.among, c),
        every(whole, a), every(whole, b), every(whole, c),
    ensures
        grouped(equals, ways, a, a),
        grouped(equals, ways, a, b) ==> grouped(equals, ways, b, a),
        grouped(equals, ways, a, b) && grouped(equals, ways, b, c) ==> grouped(equals, ways, a, c),
{
    a_group_is_reflexive(equals, ways, whole, a);
    if grouped(equals, ways, a, b) {
        a_group_is_symmetric(equals, ways, whole, a, b);
        if grouped(equals, ways, b, c) {
            a_group_is_transitive(equals, ways, whole, a, b, c);
        }
    }
}

/// All that is together with `member`.
pub open spec fn class<H>(ways: Ways<H>, member: Tree<H>) -> spec_fn(Tree<H>) -> bool {
    |other: Tree<H>| every(ways.among, other) && together(ways, member, other)
}

pub open spec fn classes<H>(ways: Ways<H>, members: Seq<Tree<H>>) -> Seq<spec_fn(Tree<H>) -> bool> {
    Seq::new(members.len(), |i: int| class(ways, members[i]))
}

/// The classes of the members at the places in `rest`.
pub open spec fn classes_at<H>(ways: Ways<H>, members: Seq<Tree<H>>, rest: Seq<usize>) -> Seq<spec_fn(Tree<H>) -> bool> {
    Seq::new(rest.len(), |i: int| class(ways, members[rest[i] as int]))
}

// LAW: two members are together exactly where their classes are the same.
pub proof fn a_class_names_its_members<H>(ways: Ways<H>, a: Tree<H>, b: Tree<H>)
    requires stand(ways), every(ways.among, a), every(ways.among, b),
    ensures together(ways, a, b) == (class(ways, a) == class(ways, b)),
{
    if together(ways, a, b) {
        together_is_mutual(ways, a, b);
        assert forall|other: Tree<H>| #[trigger] class(ways, a)(other) == class(ways, b)(other) by {
            if every(ways.among, other) {
                if together(ways, a, other) { together_carries(ways, b, a, other); }
                if together(ways, b, other) { together_carries(ways, a, b, other); }
            }
        }
        assert(class(ways, a) =~= class(ways, b));
    } else {
        a_value_is_with_itself(ways, b);
        assert(class(ways, b)(b) && !class(ways, a)(b));
    }
}

/// One sequence that is another in a different order holds each element equally often.
proof fn rearranged<A>(left: Seq<A>, right: Seq<A>, to: Seq<int>)
    requires
        left.len() == right.len(), to.len() == left.len(),
        forall|i: int| 0 <= i < to.len() ==> 0 <= #[trigger] to[i] < right.len() && left[i] == right[to[i]],
        forall|i: int, j: int| #![trigger to[i], to[j]] 0 <= i < j < to.len() ==> to[i] != to[j],
    ensures left.to_multiset() =~= right.to_multiset(),
    decreases left.len(),
{
    broadcast use vstd::multiset::group_multiset_axioms;
    if left.len() == 0 {
        assert(left =~= right);
    } else {
        let last = left.len() - 1;
        let gone = to[last];
        let (less, fewer) = (left.drop_last(), right.remove(gone));
        let on = Seq::new(last as nat, |i: int| if to[i] > gone { to[i] - 1 } else { to[i] });
        assert forall|i: int| 0 <= i < on.len() implies 0 <= #[trigger] on[i] < fewer.len() && less[i] == fewer[on[i]] by {
            assert(to[i] != to[last]);
            assert(left[i] == right[to[i]]);
        }
        assert forall|i: int, j: int| #![trigger on[i], on[j]] 0 <= i < j < on.len() implies on[i] != on[j] by {
            assert(to[i] != to[j] && to[i] != to[last] && to[j] != to[last]);
        }
        rearranged(less, fewer, on);
        assert(left =~= less.push(left[last]));
        vstd::seq_lib::to_multiset_build(less, left[last]);
        vstd::seq_lib::to_multiset_remove(right, gone);
        assert(right.contains(right[gone]));
        vstd::seq_lib::to_multiset_contains(right, right[gone]);
        assert(right.to_multiset() =~= right.to_multiset().remove(right[gone]).insert(right[gone]));
    }
}

/// Members that are matched have the same classes, each equally often.
proof fn a_matching_keeps_the_classes<H>(ways: Ways<H>, a: Seq<Tree<H>>, b: Seq<Tree<H>>, to: Seq<int>, from: Seq<int>)
    requires
        stand(ways), matched(ways, a, b, to, from),
        forall|i: int| 0 <= i < a.len() ==> every(ways.among, #[trigger] a[i]),
        forall|i: int| 0 <= i < b.len() ==> every(ways.among, #[trigger] b[i]),
    ensures classes(ways, a).to_multiset() =~= classes(ways, b).to_multiset(),
{
    let (left, right) = (classes(ways, a), classes(ways, b));
    assert forall|i: int| 0 <= i < to.len() implies 0 <= #[trigger] to[i] < right.len() && left[i] == right[to[i]] by {
        assert(together(ways, a[i], b[to[i]]));
        a_class_names_its_members(ways, a[i], b[to[i]]);
    }
    assert forall|i: int, j: int| #![trigger to[i], to[j]] 0 <= i < j < to.len() implies to[i] != to[j] by {
        assert(from[to[i]] == i && from[to[j]] == j);
    }
    rearranged(left, right, to);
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

/// Every place of the right side is in `rest`, or it is taken by the member of the left side that `from` names.
pub open spec fn taken(to: Seq<int>, from: Seq<int>, rest: Seq<usize>, many: int) -> bool {
    &&& to.len() + rest.len() == many && from.len() == many
    &&& forall|i: int| 0 <= i < rest.len() ==> #[trigger] rest[i] < many
    &&& forall|i: int, j: int| #![trigger rest[i], rest[j]] 0 <= i < j < rest.len() ==> rest[i] > rest[j]
    &&& forall|i: int| 0 <= i < to.len() ==> 0 <= #[trigger] to[i] < many && from[to[i]] == i
    &&& forall|i: int, j: int| #![trigger to[i], rest[j]] 0 <= i < to.len() && 0 <= j < rest.len() ==> to[i] != rest[j]
    &&& forall|j: int| 0 <= j < many ==>
        rest.contains(j as usize) || (0 <= #[trigger] from[j] < to.len() && to[from[j]] == j)
}

proof fn one_more_is_taken(to: Seq<int>, from: Seq<int>, rest: Seq<usize>, many: int, place: int)
    requires taken(to, from, rest, many), 0 <= place < rest.len(), many <= usize::MAX,
    ensures taken(to.push(rest[place] as int), from.update(rest[place] as int, to.len() as int), rest.remove(place), many),
{
    let gone = rest[place] as int;
    let (on, back, left) = (to.push(gone), from.update(gone, to.len() as int), rest.remove(place));
    assert forall|i: int| 0 <= i < left.len() implies #[trigger] left[i] < many && left[i] != gone by {
        let was = if i < place { i } else { i + 1 };
        assert(left[i] == rest[was]);
        if was < place { assert(rest[was] > rest[place]); } else { assert(rest[place] > rest[was]); }
    }
    assert forall|i: int, j: int| #![trigger left[i], left[j]] 0 <= i < j < left.len() implies left[i] > left[j] by {
        let (one, other) = (if i < place { i } else { i + 1 }, if j < place { j } else { j + 1 });
        assert(rest[one] > rest[other]);
    }
    assert forall|i: int| 0 <= i < on.len() implies 0 <= #[trigger] on[i] < many && back[on[i]] == i by {
        if i < to.len() { assert(to[i] != rest[place]); }
    }
    assert forall|i: int, j: int| #![trigger on[i], left[j]] 0 <= i < on.len() && 0 <= j < left.len() implies on[i] != left[j] by {
        let was = if j < place { j } else { j + 1 };
        assert(left[j] == rest[was]);
        if i < to.len() { assert(to[i] != rest[was]); }
    }
    assert forall|j: int| 0 <= j < many implies
        left.contains(j as usize) || (0 <= #[trigger] back[j] < on.len() && on[back[j]] == j) by {
        if j != gone {
            if rest.contains(j as usize) {
                let was = choose|k: int| 0 <= k < rest.len() && rest[k] == j as usize;
                let now = if was < place { was } else { was - 1 };
                assert(left[now] == j as usize);
            } else {
                assert(0 <= from[j] < to.len() && to[from[j]] == j);
            }
        }
    }
}

/// The two callbacks implement these rules on a domain containing both trees.
pub open spec fn describes<T: TreeNode, F: Fn(&T, &T) -> bool, K: Fn(&T, &T) -> Kinds>(
    left: &T, right: &T, tied: F, kinds: K, ways: Ways<T::Head>,
) -> bool {
    &&& stand(ways)
    &&& every(ways.among, left.tree())
    &&& every(ways.among, right.tree())
    &&& forall|a: &T, b: &T, said: bool| #[trigger] call_ensures(tied, (a, b), said)
        ==> said == (order(ways.ties, a.tree(), b.tree()) == Order::Equal)
    &&& forall|a: &T, b: &T, said: Kinds| #[trigger] call_ensures(kinds, (a, b), said)
        ==> said == (ways.kinds)(a.tree().head, b.tree().head)
}

} // verus!

/// Whether two values that tie are of one kind. `tied` says of two nodes whether their values tie.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        exists|ways: Ways<T::Head>| #[trigger] describes(left, right, tied, kinds, ways),
        forall|a: &T, b: &T| #[trigger] call_requires(tied, (a, b)),
        forall|a: &T, b: &T| #[trigger] call_requires(kinds, (a, b)),
    ensures forall|ways: Ways<T::Head>| #[trigger] describes(left, right, tied, kinds, ways)
        ==> out == one_kind(ways, left.tree(), right.tree()),
    decreases left.tree(), 1int,
))]
pub(super) fn of_one_kind<T: TreeNode, F, K>(left: &T, right: &T, tied: F, kinds: K) -> bool
where F: Fn(&T, &T) -> bool + Copy, K: Fn(&T, &T) -> Kinds + Copy {
    match kinds(left, right) {
        Kinds::Are(said) => return said,
        Kinds::InAnyOrder => return paired(left, right, tied, kinds),
        Kinds::InOrder => {}
    }
    let many = left.count();
    if many != right.count() { return false; }
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= many, many == left.tree().members.len(), many == right.tree().members.len(),
            exists|ways: Ways<T::Head>| #[trigger] describes(left, right, tied, kinds, ways),
            forall|a: &T, b: &T| #[trigger] call_requires(tied, (a, b)),
            forall|a: &T, b: &T| #[trigger] call_requires(kinds, (a, b)),
            forall|ways: Ways<T::Head>| #[trigger] describes(left, right, tied, kinds, ways) ==> {
                &&& (ways.kinds)(left.tree().head, right.tree().head) is InOrder
                &&& forall|i: int| 0 <= i < at ==> one_kind(ways, #[trigger] left.tree().members[i], right.tree().members[i])
            },
        decreases many - at,
    ))]
    while at < many {
        let (one, other) = (left.member(at), right.member(at));
        #[cfg(verus_keep_ghost)]
        proof! {
            crate::tree::member_decreases(left.tree(), at as int);
            assert forall|ways: Ways<T::Head>| #[trigger] describes(left, right, tied, kinds, ways)
                implies describes(&one, &other, tied, kinds, ways) by {
                assert(every(ways.among, left.tree().members[at as int]) && every(ways.among, right.tree().members[at as int]));
            }
        }
        let said = of_one_kind(&one, &other, tied, kinds);
        if !said { return false; }
        at += 1;
    }
    true
}

/// How many places of `rest` there are up to the last one whose member of `right` is together with `member`, or 0.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        exists|ways: Ways<T::Head>| #[trigger] describes(member, right, tied, kinds, ways),
        forall|a: &T, b: &T| #[trigger] call_requires(tied, (a, b)),
        forall|a: &T, b: &T| #[trigger] call_requires(kinds, (a, b)),
        forall|i: int| 0 <= i < rest@.len() ==> (#[trigger] rest@[i]) < right.tree().members.len(),
    ensures
        out <= rest@.len(),
        forall|ways: Ways<T::Head>| #[trigger] describes(member, right, tied, kinds, ways) ==> {
            &&& out > 0 ==> together(ways, member.tree(), right.tree().members[rest@[out - 1] as int])
            &&& forall|i: int| out <= i < rest@.len() ==> !together(ways, member.tree(), right.tree().members[#[trigger] rest@[i] as int])
        },
    decreases member.tree(), 2int,
))]
#[allow(clippy::ptr_arg, reason = "The proof reads the vector.")]
fn last_together<T: TreeNode, F, K>(member: &T, right: &T, rest: &Vec<usize>, tied: F, kinds: K) -> usize
where F: Fn(&T, &T) -> bool + Copy, K: Fn(&T, &T) -> Kinds + Copy {
    let mut free = rest.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            free <= rest@.len(),
            forall|i: int| 0 <= i < rest@.len() ==> (#[trigger] rest@[i]) < right.tree().members.len(),
            exists|ways: Ways<T::Head>| #[trigger] describes(member, right, tied, kinds, ways),
            forall|a: &T, b: &T| #[trigger] call_requires(tied, (a, b)),
            forall|a: &T, b: &T| #[trigger] call_requires(kinds, (a, b)),
            forall|ways: Ways<T::Head>| #[trigger] describes(member, right, tied, kinds, ways) ==>
                forall|i: int| free <= i < rest@.len() ==> !together(ways, member.tree(), right.tree().members[#[trigger] rest@[i] as int]),
        decreases free,
    ))]
    while free > 0 {
        let other = right.member(rest[free - 1]);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|ways: Ways<T::Head>| #[trigger] describes(member, right, tied, kinds, ways)
                implies describes(member, &other, tied, kinds, ways) by {
                assert(every(ways.among, right.tree().members[rest@[free - 1] as int]));
            }
        }
        if tied(member, &other) {
            let said = of_one_kind(member, &other, tied, kinds);
            if said { return free; }
        }
        free -= 1;
    }
    0
}

/// Whether each member of `left` has one of `right` that ties with it and is of its kind, and no two have one member.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        exists|ways: Ways<T::Head>| #[trigger] describes(left, right, tied, kinds, ways),
        forall|a: &T, b: &T| #[trigger] call_requires(tied, (a, b)),
        forall|a: &T, b: &T| #[trigger] call_requires(kinds, (a, b)),
        forall|ways: Ways<T::Head>| #[trigger] describes(left, right, tied, kinds, ways) ==> (ways.kinds)(left.tree().head, right.tree().head) is InAnyOrder,
    ensures forall|ways: Ways<T::Head>| #[trigger] describes(left, right, tied, kinds, ways)
        ==> out == one_kind(ways, left.tree(), right.tree()),
    decreases left.tree(), 0int,
))]
fn paired<T: TreeNode, F, K>(left: &T, right: &T, tied: F, kinds: K) -> bool
where F: Fn(&T, &T) -> bool + Copy, K: Fn(&T, &T) -> Kinds + Copy {
    let many = left.count();
    if many != right.count() { return false; }
    // The places of the right side that are not taken, the first one last. Sides in one order then never search.
    let mut rest = matching_step::places(many);
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost ours = left.tree().members;
        let ghost theirs = right.tree().members;
        let ghost mut to: Seq<int> = Seq::empty();
        let ghost mut from: Seq<int> = Seq::new(many as nat, |j: int| 0);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        broadcast use vstd::multiset::group_multiset_axioms;
        assert forall|ways: Ways<T::Head>| #[trigger] describes(left, right, tied, kinds, ways) implies
            classes_at(ways, theirs, rest@).to_multiset().add(classes(ways, ours).take(0).to_multiset())
                == classes(ways, theirs).to_multiset() by {
            let all = classes(ways, theirs);
            assert(classes_at(ways, theirs, rest@) =~= all.reverse());
            all.lemma_reverse_to_multiset();
            let none = classes(ways, ours).take(0);
            assert(none =~= Seq::empty());
            vstd::seq_lib::to_multiset_len(none);
            assert(none.to_multiset() =~= vstd::multiset::Multiset::empty());
            assert(classes_at(ways, theirs, rest@).to_multiset().add(none.to_multiset()) =~= all.to_multiset());
        }
        assert forall|j: int| 0 <= j < many implies #[trigger] rest@.contains(j as usize) by { assert(rest@[many - 1 - j] == j); }
        assert(taken(to, from, rest@, many as int));
    }
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= many, many == ours.len(), many == theirs.len(), ours == left.tree().members, theirs == right.tree().members,
            to.len() == at, taken(to, from, rest@, many as int),
            exists|ways: Ways<T::Head>| #[trigger] describes(left, right, tied, kinds, ways),
            forall|a: &T, b: &T| #[trigger] call_requires(tied, (a, b)),
            forall|a: &T, b: &T| #[trigger] call_requires(kinds, (a, b)),
            forall|ways: Ways<T::Head>| #[trigger] describes(left, right, tied, kinds, ways) ==> {
                &&& (ways.kinds)(left.tree().head, right.tree().head) is InAnyOrder
                &&& forall|i: int| 0 <= i < at ==> together(ways, #[trigger] ours[i], theirs[to[i]])
                &&& classes_at(ways, theirs, rest@).to_multiset().add(classes(ways, ours).take(at as int).to_multiset())
                    == classes(ways, theirs).to_multiset()
            },
        decreases many - at,
    ))]
    while at < many {
        let member = left.member(at);
        #[cfg(verus_keep_ghost)]
        proof! {
            crate::tree::member_decreases(left.tree(), at as int);
            assert forall|ways: Ways<T::Head>| #[trigger] describes(left, right, tied, kinds, ways)
                implies describes(&member, right, tied, kinds, ways) by {
                assert(every(ways.among, ours[at as int]));
            }
        }
        let free = last_together(&member, right, &rest, tied, kinds);
        if free == 0 {
            #[cfg(verus_keep_ghost)]
            proof! {
                broadcast use vstd::multiset::group_multiset_axioms;
                assert forall|ways: Ways<T::Head>| #[trigger] describes(left, right, tied, kinds, ways)
                    implies !one_kind(ways, left.tree(), right.tree()) by {
                    let all = classes(ways, ours);
                    let held = classes_at(ways, theirs, rest@);
                    assert(describes(&member, right, tied, kinds, ways));
                    counted_once_more(all, at as int);
                    vstd::seq_lib::to_multiset_contains(held, all[at as int]);
                    assert forall|i: int| 0 <= i < rest@.len() implies
                        together(ways, ours[at as int], theirs[#[trigger] rest@[i] as int]) == (all[at as int] == held[i]) by {
                        assert(every(ways.among, theirs[rest@[i] as int]));
                        a_class_names_its_members(ways, ours[at as int], theirs[rest@[i] as int]);
                    }
                    assert(!held.contains(all[at as int]));
                    assert(held.to_multiset().count(all[at as int]) == 0);
                    assert(classes(ways, theirs).to_multiset().count(all[at as int]) == all.take(at as int).to_multiset().count(all[at as int]));
                    a_matching_is_one_kind(ways, left.tree(), right.tree());
                    if one_kind(ways, left.tree(), right.tree()) {
                        let (on, back) = choose|on: Seq<int>, back: Seq<int>| #[trigger] matched(ways, ours, theirs, on, back);
                        assert forall|i: int| 0 <= i < ours.len() implies every(ways.among, #[trigger] ours[i]) by {}
                        assert forall|i: int| 0 <= i < theirs.len() implies every(ways.among, #[trigger] theirs[i]) by {}
                        a_matching_keeps_the_classes(ways, ours, theirs, on, back);
                    }
                }
            }
            return false;
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost remaining = rest@;
            let ghost gone = remaining[free - 1] as int;
        }
        #[cfg(verus_keep_ghost)]
        proof! { one_more_is_taken(to, from, rest@, many as int, free - 1); }
        rest.remove(free - 1);
        #[cfg(verus_keep_ghost)]
        proof! {
            broadcast use vstd::multiset::group_multiset_axioms;
            assert forall|ways: Ways<T::Head>| #[trigger] describes(left, right, tied, kinds, ways) implies {
                &&& together(ways, ours[at as int], theirs[gone])
                &&& classes_at(ways, theirs, rest@).to_multiset().add(classes(ways, ours).take(at + 1).to_multiset())
                    == classes(ways, theirs).to_multiset()
            } by {
                let all = classes(ways, ours);
                let held = classes_at(ways, theirs, remaining);
                counted_once_more(all, at as int);
                assert(describes(&member, right, tied, kinds, ways));
                assert(together(ways, ours[at as int], theirs[gone]));
                a_class_names_its_members(ways, ours[at as int], theirs[gone]);
                assert(held[free - 1] == all[at as int]);
                assert(classes_at(ways, theirs, rest@) =~= held.remove(free - 1));
                vstd::seq_lib::to_multiset_remove(held, free - 1);
                assert(held.contains(held[free - 1]));
                vstd::seq_lib::to_multiset_contains(held, held[free - 1]);
                assert(held.to_multiset().remove(held[free - 1]).add(all.take(at as int).to_multiset().insert(held[free - 1]))
                    =~= held.to_multiset().add(all.take(at as int).to_multiset()));
            }
            from = from.update(gone, at as int);
            to = to.push(gone);
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(pairing(to, from, many as int)) by {
            assert forall|j: int| 0 <= j < many implies 0 <= #[trigger] from[j] < many && to[from[j]] == j by {
                assert(!rest@.contains(j as usize));
            }
        }
        assert forall|ways: Ways<T::Head>| #[trigger] describes(left, right, tied, kinds, ways) implies one_kind(ways, left.tree(), right.tree()) by {
            assert(matched(ways, ours, theirs, to, from));
            a_matching_is_one_kind(ways, left.tree(), right.tree());
        }
    }
    true
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{Kinds, of_one_kind};
    use crate::tree::{Shape, TreeNode};

    /// A number ties with those of its last digit, and is of one kind with those of its sign.
    #[derive(Clone)]
    enum Shown { Number(i32), Set(Vec<Shown>) }

    impl Shape for Shown {}

    impl TreeNode for Shown {
        fn count(&self) -> usize { match self { Self::Set(members) => members.len(), Self::Number(_) => 0 } }
        fn member(&self, at: usize) -> Self {
            match self { Self::Set(members) => members[at].clone(), Self::Number(_) => unreachable!("a number has no member") }
        }
    }

    fn set(members: &[i32]) -> Shown { Shown::Set(members.iter().copied().map(Shown::Number).collect()) }

    #[test]
    fn members_pair_off_in_any_order_and_none_twice() {
        let tied = |a: &Shown, b: &Shown| match (a, b) {
            (Shown::Number(a), Shown::Number(b)) => a.abs() % 10 == b.abs() % 10,
            (Shown::Set(a), Shown::Set(b)) => a.len() == b.len(),
            _ => false,
        };
        let kinds = |a: &Shown, b: &Shown| match (a, b) {
            (Shown::Number(a), Shown::Number(b)) => Kinds::Are((*a < 0) == (*b < 0)),
            (Shown::Set(_), Shown::Set(_)) => Kinds::InAnyOrder,
            _ => Kinds::Are(true),
        };
        for (left, right, paired) in [
            (set(&[]), set(&[]), true), (set(&[1, 2]), set(&[1, 2]), true), (set(&[1, 2, 11]), set(&[2, 1, 21]), true),
            (set(&[1, 1]), set(&[1, 2]), false), (set(&[1, 2, 2]), set(&[1, 1, 2]), false), (set(&[1]), set(&[1, 1]), false),
            (set(&[1, -1]), set(&[-1, 1]), true), (set(&[1, -1]), set(&[1, 1]), false),
            (Shown::Set(vec![set(&[1]), set(&[-1])]), Shown::Set(vec![set(&[-1]), set(&[1])]), true),
        ] {
            assert_eq!(of_one_kind(&left, &right, tied, kinds), paired);
            assert_eq!(of_one_kind(&right, &left, tied, kinds), paired);
        }
    }
}
