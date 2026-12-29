//! A key of the order as a tree, and what two of its heads decide.
//!
//! Every reader of two keys walks them by [`crate::tree`] and asks one of the three steps here about each pair of heads:
//! [`decide`] for an order, [`equal`] for SQL's `=` and [`kinds`] for the kinds of a group. The numbers that are not
//! both integers and the URIs come from the caller.

#![allow(unexpected_cfgs)]

#[path = "node_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod node_step;

use super::{key::{OrderKey, text_of}, matching::Kinds, settled::{bytes, settled}};
use {crate::tree::{Shape, TreeNode}, rtdb_scalar::truth::{self, NullEquality, Order, Relation}};
#[cfg(verus_keep_ghost)]
use super::{date_order::dates_of_one_zone_stand, number::{numbers_stand_in_one_order, reads_heights}, placed::placed_by, key::{buffer_of, is_date, is_number, rank_of}, matching::{Ways, a_group_is_an_equivalence, carried, grouped, meets_back, meets_itself, meets_on, mutual, stand}, settled::{bytes_order, settled_order}};
#[cfg(verus_keep_ghost)]
use {
    rtdb_scalar::{
        lex,
        truth::{absent_rule, comparison},
    },
    rtdb_value::scalar_order::reverse_order,
    crate::{tree::{Among, Rule, Tree, TruthRule, a_value_ties_with_itself, an_exchange_reverses, chains, every, exchanges, lawful, order, the_order_is_transitive}, zone::{Zone, steady}},
};
use std::borrow::Cow;
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, utf8::encode_utf8};

/// A node of a key. The members of a map and of a struct are pairs, and a pair has two.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum KeyNode<'k, 'a> {
    Key(&'k OrderKey<'a>),
    Entry(&'k (OrderKey<'a>, OrderKey<'a>)),
    Field(&'k (Cow<'a, str>, OrderKey<'a>)),
    Name(&'k str),
}

#[cfg(not(verus_keep_ghost))]
impl Shape for KeyNode<'_, '_> {}

#[cfg(verus_keep_ghost)]
verus! {

/// What a node is without its members. No rule here reads the members of a key.
pub ghost enum KeyHead<'a> { Key(OrderKey<'a>), Name(Seq<u8>), Pair }

pub open spec fn key_tree<'a>(key: OrderKey<'a>) -> Tree<KeyHead<'a>>
    decreases key,
{
    let members = match key {
        OrderKey::List(items) => Seq::new(items.len() as nat, |i: int|
            if 0 <= i < items.len() { key_tree(items[i]) } else { arbitrary() }),
        OrderKey::Set(items) => Seq::new(items.len() as nat, |i: int|
            if 0 <= i < items.len() { key_tree(items[i]) } else { arbitrary() }),
        OrderKey::Map(entries) => Seq::new(entries.len() as nat, |i: int|
            if 0 <= i < entries.len() {
                Tree { head: KeyHead::Pair, members: seq![key_tree(entries[i].0), key_tree(entries[i].1)] }
            } else { arbitrary() }),
        OrderKey::Struct(fields) => Seq::new(fields.len() as nat, |i: int|
            if 0 <= i < fields.len() {
                Tree { head: KeyHead::Pair, members: seq![name_tree(fields[i].0@), key_tree(fields[i].1)] }
            } else { arbitrary() }),
        _ => Seq::empty(),
    };
    Tree { head: KeyHead::Key(key), members }
}

pub open spec fn name_tree<'a>(name: Seq<char>) -> Tree<KeyHead<'a>> {
    Tree { head: KeyHead::Name(encode_utf8(name)), members: Seq::empty() }
}

impl<'k, 'a> Shape for KeyNode<'k, 'a> {
    type Head = KeyHead<'a>;

    open spec fn tree(&self) -> Tree<KeyHead<'a>> {
        match *self {
            KeyNode::Key(key) => key_tree(*key),
            KeyNode::Entry(entry) => Tree { head: KeyHead::Pair, members: seq![key_tree(entry.0), key_tree(entry.1)] },
            KeyNode::Field(field) => Tree { head: KeyHead::Pair, members: seq![name_tree(field.0@), key_tree(field.1)] },
            KeyNode::Name(name) => name_tree(name@),
        }
    }
}

/// What is asked before the order, and the order of two keys that `settled` leaves over and that have no members.
pub type Early<'a> = spec_fn(OrderKey<'a>, OrderKey<'a>) -> Option<Order>;

pub type Rest<'a> = spec_fn(OrderKey<'a>, OrderKey<'a>) -> Order;

pub open spec fn decides_early<'a, E, F: Fn(&OrderKey<'a>, &OrderKey<'a>) -> Result<Option<Order>, E>>(
    first: F, early: Early<'a>,
) -> bool {
    forall|a: &OrderKey<'a>, b: &OrderKey<'a>, said: Result<Option<Order>, E>|
        #[trigger] call_ensures(first, (a, b), said) && said is Ok ==> said->Ok_0 == early(*a, *b)
}

pub open spec fn decides_rest<'a, R: Fn(&OrderKey<'a>, &OrderKey<'a>) -> Order>(
    rest: R, others: Rest<'a>,
) -> bool {
    forall|a: &OrderKey<'a>, b: &OrderKey<'a>, order: Order|
        #[trigger] call_ensures(rest, (a, b), order) ==> order == others(*a, *b)
}

pub open spec fn has_members(key: OrderKey<'_>) -> bool { key is List || key is Set || key is Map || key is Struct }

pub open spec fn head_order<'a>(early: Early<'a>, rest: Rest<'a>, left: KeyHead<'a>, right: KeyHead<'a>) -> Option<Order> {
    match (left, right) {
        (KeyHead::Key(a), KeyHead::Key(b)) =>
            if early(a, b) is Some {
                early(a, b)
            } else if settled_order(a, b) is Some {
                settled_order(a, b)
            } else if has_members(a) {
                None
            } else {
                Some(rest(a, b))
            },
        (KeyHead::Name(a), KeyHead::Name(b)) => Some(bytes_order(a, b)),
        (KeyHead::Pair, KeyHead::Pair) => None,
        // No walk of two keys meets these.
        (KeyHead::Key(_), _) | (KeyHead::Name(_), KeyHead::Pair) => Some(Order::Less),
        _ => Some(Order::Greater),
    }
}

/// The rule of every sort: nothing is asked first.
pub open spec fn place_rule<'a>(rest: Rest<'a>) -> Rule<KeyHead<'a>> {
    |left: KeyHead<'a>, right: KeyHead<'a>| head_order(|_a: OrderKey<'a>, _b: OrderKey<'a>| None::<Order>, rest, left, right)
}

pub open spec fn head_equality<'a>(nulls: NullEquality, place: Rest<'a>, left: KeyHead<'a>, right: KeyHead<'a>)
    -> Option<Option<bool>>
{
    match (left, right) {
        (KeyHead::Key(a), KeyHead::Key(b)) =>
            if absent_rule(nulls, a is Null, b is Null) is Some {
                absent_rule(nulls, a is Null, b is Null)
            } else if buffer_of(a) is Some && buffer_of(b) is Some {
                Some(Some(buffer_of(a) == buffer_of(b)))
            } else if (a is List && b is List) || (a is Struct && b is Struct) {
                None
            } else {
                Some(comparison(Relation::Eq, Some(place(a, b))))
            },
        (KeyHead::Name(a), KeyHead::Name(b)) => Some(Some(a == b)),
        (KeyHead::Pair, KeyHead::Pair) => None,
        _ => Some(Some(false)),
    }
}

/// What two heads of keys that tie say of their kinds: an instant is of another kind than a date or a local time.
pub open spec fn head_kinds<'a>(left: KeyHead<'a>, right: KeyHead<'a>) -> Kinds {
    match (left, right) {
        (KeyHead::Key(a), KeyHead::Key(b)) =>
            if is_date(a) && is_date(b) {
                Kinds::Are((a is Instant) == (b is Instant))
            } else if (a is List && b is List) || (a is Struct && b is Struct) {
                Kinds::InOrder
            } else if (a is Set && b is Set) || (a is Map && b is Map) {
                Kinds::InAnyOrder
            } else {
                Kinds::Are(true)
            },
        (KeyHead::Pair, KeyHead::Pair) => Kinds::InOrder,
        _ => Kinds::Are(true),
    }
}

proof fn three_byte_strings(a: Seq<u8>, b: Seq<u8>, c: Seq<u8>)
    ensures
        bytes_order(b, a) == reverse_order(bytes_order(a, b)),
        bytes_order(a, b) == Order::Equal <==> a == b,
        bytes_order(a, b) != Order::Greater && bytes_order(b, c) != Order::Greater ==> {
            &&& bytes_order(a, c) != Order::Greater
            &&& bytes_order(a, c) == Order::Equal ==> a == b && b == c
        },
{
    lex::order(a, b);
    lex::order(b, c);
    lex::order(a, c);
    if !lex::before(b, a) && !lex::before(c, b) { lex::chained(a, b, c); }
}

/// One zone placed the dates among some heads, `rest` orders numbers by their exact values, and the URIs stand in an order of
/// their own. Every law about keys needs this and nothing else of `rest`.
pub open spec fn families_stand<'a>(rest: Rest<'a>, zone: Zone, among: Among<KeyHead<'a>>) -> bool {
    &&& steady(zone)
    &&& reads_heights(rest)
    &&& forall|key: OrderKey<'a>| #[trigger] among(KeyHead::Key(key)) && is_date(key) ==> placed_by(zone, key)
    &&& forall|a: OrderKey<'a>, b: OrderKey<'a>|
        among(KeyHead::Key(a)) && among(KeyHead::Key(b)) && a is Uri && b is Uri
            ==> #[trigger] exchanges(place_rule(rest), KeyHead::Key(a), KeyHead::Key(b))
    &&& forall|a: OrderKey<'a>, b: OrderKey<'a>, c: OrderKey<'a>|
        among(KeyHead::Key(a)) && among(KeyHead::Key(b)) && among(KeyHead::Key(c))
            && a is Uri && b is Uri && c is Uri
            ==> #[trigger] chains(place_rule(rest), KeyHead::Key(a), KeyHead::Key(b), KeyHead::Key(c))
}

proof fn key_heads_exchange<'a>(rest: Rest<'a>, zone: Zone, among: Among<KeyHead<'a>>, a: KeyHead<'a>, b: KeyHead<'a>)
    requires families_stand(rest, zone, among), among(a), among(b),
    ensures exchanges(place_rule(rest), a, b),
{
    hide(rtdb_scalar::lex::before);
    match (a, b) {
        (KeyHead::Key(x), KeyHead::Key(y)) => {
            if rank_of(x) != rank_of(y) {
                assert(exchanges(place_rule(rest), a, b)) by {};
            } else if is_number(x) && is_number(y) {
                assert(exchanges(place_rule(rest), a, b)) by { numbers_stand_in_one_order(rest, x, y, y); };
            } else if is_date(x) && is_date(y) {
                assert(exchanges(place_rule(rest), a, b)) by { dates_of_one_zone_stand(rest, zone, x, y, y); };
            } else if let (Some(s), Some(t)) = (buffer_of(x), buffer_of(y)) {
                assert(exchanges(place_rule(rest), a, b)) by { three_byte_strings(s, t, t); };
            } else if x is Uri && y is Uri {
                assert(exchanges(place_rule(rest), a, b));
            } else {
                match x {
                    OrderKey::Null => assert(exchanges(place_rule(rest), a, b)) by {},
                    OrderKey::Bool(_) => assert(exchanges(place_rule(rest), a, b)) by {},
                    OrderKey::TimeNanos(_) => assert(exchanges(place_rule(rest), a, b)) by {},
                    OrderKey::DurationNanos(_) => assert(exchanges(place_rule(rest), a, b)) by {},
                    OrderKey::IntervalYearMonth(_) => assert(exchanges(place_rule(rest), a, b)) by {},
                    OrderKey::IntervalDayNanos(_) => assert(exchanges(place_rule(rest), a, b)) by {},
                    OrderKey::IntervalDayTime { .. } => assert(exchanges(place_rule(rest), a, b)) by {},
                    OrderKey::IntervalMonthDayNano { .. } => assert(exchanges(place_rule(rest), a, b)) by {},
                    OrderKey::Oid(_) => assert(exchanges(place_rule(rest), a, b)) by {},
                    OrderKey::RegClass(_) => assert(exchanges(place_rule(rest), a, b)) by {},
                    OrderKey::RegProc(_) => assert(exchanges(place_rule(rest), a, b)) by {},
                    OrderKey::TimestampTzRange { .. } => assert(exchanges(place_rule(rest), a, b)) by {},
                    _ => assert(exchanges(place_rule(rest), a, b)) by {},
                }
            }
        }
        (KeyHead::Name(x), KeyHead::Name(y)) => {
            assert(exchanges(place_rule(rest), a, b)) by { three_byte_strings(x, y, y); };
        }
        _ => { assert(exchanges(place_rule(rest), a, b)) by {}; }
    }
}

proof fn key_heads_chain<'a>(
    rest: Rest<'a>, zone: Zone, among: Among<KeyHead<'a>>, a: KeyHead<'a>, b: KeyHead<'a>, c: KeyHead<'a>,
)
    requires families_stand(rest, zone, among), among(a), among(b), among(c),
    ensures chains(place_rule(rest), a, b, c),
{
    hide(rtdb_scalar::lex::before);
    match (a, b, c) {
        (KeyHead::Key(x), KeyHead::Key(y), KeyHead::Key(z)) => {
            if rank_of(x) != rank_of(y) || rank_of(y) != rank_of(z) {
                assert(chains(place_rule(rest), a, b, c)) by {};
            } else if is_number(x) && is_number(y) && is_number(z) {
                assert(chains(place_rule(rest), a, b, c)) by { numbers_stand_in_one_order(rest, x, y, z); };
            } else if is_date(x) && is_date(y) && is_date(z) {
                assert(chains(place_rule(rest), a, b, c)) by { dates_of_one_zone_stand(rest, zone, x, y, z); };
            } else if let (Some(s), Some(t), Some(u)) = (buffer_of(x), buffer_of(y), buffer_of(z)) {
                assert(chains(place_rule(rest), a, b, c)) by { three_byte_strings(s, t, u); };
            } else if x is Uri && y is Uri && z is Uri {
                assert(chains(place_rule(rest), a, b, c));
            } else {
                match x {
                    OrderKey::Null => assert(chains(place_rule(rest), a, b, c)) by {},
                    OrderKey::Bool(_) => assert(chains(place_rule(rest), a, b, c)) by {},
                    OrderKey::TimeNanos(_) => assert(chains(place_rule(rest), a, b, c)) by {},
                    OrderKey::DurationNanos(_) => assert(chains(place_rule(rest), a, b, c)) by {},
                    OrderKey::IntervalYearMonth(_) => assert(chains(place_rule(rest), a, b, c)) by {},
                    OrderKey::IntervalDayNanos(_) => assert(chains(place_rule(rest), a, b, c)) by {},
                    OrderKey::IntervalDayTime { .. } => assert(chains(place_rule(rest), a, b, c)) by {},
                    OrderKey::IntervalMonthDayNano { .. } => assert(chains(place_rule(rest), a, b, c)) by {},
                    OrderKey::Oid(_) => assert(chains(place_rule(rest), a, b, c)) by {},
                    OrderKey::RegClass(_) => assert(chains(place_rule(rest), a, b, c)) by {},
                    OrderKey::RegProc(_) => assert(chains(place_rule(rest), a, b, c)) by {},
                    OrderKey::TimestampTzRange { .. } => assert(chains(place_rule(rest), a, b, c)) by {},
                    _ => assert(chains(place_rule(rest), a, b, c)) by {},
                }
            }
        }
        (KeyHead::Name(x), KeyHead::Name(y), KeyHead::Name(z)) => {
            assert(chains(place_rule(rest), a, b, c)) by { three_byte_strings(x, y, z); };
        }
        _ => { assert(chains(place_rule(rest), a, b, c)) by {}; }
    }
}

// LAW: the heads of keys stand in one total order where one zone placed the dates and URIs stand in one.
pub proof fn heads_stand_in_one_order<'a>(rest: Rest<'a>, zone: Zone, among: Among<KeyHead<'a>>)
    requires families_stand(rest, zone, among),
    ensures lawful(place_rule(rest), among),
{
    let rule = place_rule(rest);
    assert forall|a: KeyHead<'a>, b: KeyHead<'a>| among(a) && among(b) implies #[trigger] exchanges(rule, a, b) by {
        key_heads_exchange(rest, zone, among, a, b);
    }
    assert forall|a: KeyHead<'a>, b: KeyHead<'a>, c: KeyHead<'a>| among(a) && among(b) && among(c)
        implies #[trigger] chains(rule, a, b, c) by {
        key_heads_chain(rest, zone, among, a, b, c);
    }
}

/// How the members of two sets of keys are put together: by their places and their kinds.
pub open spec fn key_ways<'a>(rest: Rest<'a>, among: Among<KeyHead<'a>>) -> Ways<KeyHead<'a>> {
    Ways { ties: place_rule(rest), kinds: |left: KeyHead<'a>, right: KeyHead<'a>| head_kinds(left, right), among }
}

proof fn equal_heads_share_rank<'a>(rest: Rest<'a>, a: KeyHead<'a>, b: KeyHead<'a>)
    requires crate::tree::level(place_rule(rest), a, b) == Order::Equal,
    ensures
        a is Key <==> b is Key,
        a is Name <==> b is Name,
        a is Pair <==> b is Pair,
        match (a, b) {
            (KeyHead::Key(x), KeyHead::Key(y)) => {
                &&& rank_of(x) == rank_of(y)
                &&& (x is List && y is List) || (x is Struct && y is Struct) ==> place_rule(rest)(a, b) is None
            }
            (KeyHead::Pair, KeyHead::Pair) => place_rule(rest)(a, b) is None,
            _ => true,
        },
{}

// LAW: keys that tie and are of one kind stand in an equivalence, which the matching of two sets needs.
pub proof fn the_ways_of_keys_stand<'a>(rest: Rest<'a>, zone: Zone, among: Among<KeyHead<'a>>)
    requires families_stand(rest, zone, among),
    ensures stand(key_ways(rest, among)),
{
    hide(rtdb_scalar::lex::before);
    hide(settled_order);
    hide(head_order);
    let ways = key_ways(rest, among);
    heads_stand_in_one_order(rest, zone, among);
    assert forall|a: KeyHead<'a>, b: KeyHead<'a>| among(a) && among(b) implies #[trigger] mutual(ways, a, b) by {
        if crate::tree::level(ways.ties, a, b) == Order::Equal {
            equal_heads_share_rank(rest, a, b);
        }
    }
    assert forall|a: KeyHead<'a>, b: KeyHead<'a>, c: KeyHead<'a>| among(a) && among(b) && among(c)
        implies #[trigger] carried(ways, a, b, c) by {
        if crate::tree::level(ways.ties, a, b) == Order::Equal && crate::tree::level(ways.ties, b, c) == Order::Equal {
            equal_heads_share_rank(rest, a, b);
            equal_heads_share_rank(rest, b, c);
        }
    }
}

/// The place of a key beside another (`OrderKey::place`).
pub open spec fn key_place<'a>(rest: Rest<'a>) -> Rest<'a> {
    |a: OrderKey<'a>, b: OrderKey<'a>| order(place_rule(rest), key_tree(a), key_tree(b))
}

pub open spec fn group_rule<'a>(rest: Rest<'a>) -> TruthRule<KeyHead<'a>> {
    |left: KeyHead<'a>, right: KeyHead<'a>| head_equality(NullEquality::Grouped, key_place(rest), left, right)
}

/// A head whose key has all its members in `among`. SQL's `=` reads a set and a map whole.
pub open spec fn whole<'a>(among: Among<KeyHead<'a>>) -> Among<KeyHead<'a>> {
    |head: KeyHead<'a>| match head {
        KeyHead::Key(key) => every(among, key_tree(key)),
        _ => among(head),
    }
}

proof fn a_key_is_whole<'a>(among: Among<KeyHead<'a>>, key: OrderKey<'a>)
    requires every(among, key_tree(key)),
    ensures every(whole(among), key_tree(key)),
    decreases key,
{
    reveal(key_tree);
    let tree = key_tree(key);
    assert(tree.head == KeyHead::Key(key));
    assert forall|i: int| 0 <= i < tree.members.len() implies every(whole(among), #[trigger] tree.members[i]) by {
        let member = tree.members[i];
        assert(every(among, member));
        match key {
            OrderKey::List(items) => { a_key_is_whole(among, items[i]); }
            OrderKey::Set(items) => { a_key_is_whole(among, items[i]); }
            OrderKey::Map(entries) => {
                assert(every(among, member.members[0]) && every(among, member.members[1]));
                a_key_is_whole(among, entries[i].0);
                a_key_is_whole(among, entries[i].1);
                assert(every(whole(among), member.members[0]) && every(whole(among), member.members[1]));
            }
            OrderKey::Struct(fields) => {
                assert(every(among, member.members[0]) && every(among, member.members[1]));
                a_key_is_whole(among, fields[i].1);
                assert(every(whole(among), member.members[0]) && every(whole(among), member.members[1]));
            }
            _ => {}
        }
    }
}

/// Two keys tie, or not, by their families first.
proof fn keys_that_tie_are_of_one_family<'a>(rest: Rest<'a>, a: OrderKey<'a>, b: OrderKey<'a>)
    requires key_place(rest)(a, b) == Order::Equal,
    ensures rank_of(a) == rank_of(b),
{
    if rank_of(a) != rank_of(b) {
        assert(settled_order(a, b) is Some && settled_order(a, b) != Some(Order::Equal));
        assert(place_rule(rest)(KeyHead::Key(a), KeyHead::Key(b)) == settled_order(a, b));
    }
}

proof fn key_heads_meet_on<'a>(
    rest: Rest<'a>, zone: Zone, among: Among<KeyHead<'a>>,
    x: KeyHead<'a>, y: KeyHead<'a>, z: KeyHead<'a>,
)
    requires
        families_stand(rest, zone, among),
        stand(key_ways(rest, among)),
        whole(among)(x), whole(among)(y), whole(among)(z),
    ensures meets_on(group_rule(rest), key_ways(rest, among), x, y, z),
{
    hide(rtdb_scalar::lex::before);
    hide(order);
    hide(key_tree);
    hide(settled_order);
    hide(head_order);
    let (rule, place) = (place_rule(rest), key_place(rest));
    if let (KeyHead::Key(k), KeyHead::Key(l), KeyHead::Key(m)) = (x, y, z) {
        let (one, two, three) = (key_tree(k), key_tree(l), key_tree(m));
        an_exchange_reverses(rule, among, one, two);
        an_exchange_reverses(rule, among, two, three);
        an_exchange_reverses(rule, among, one, three);
        if place(k, l) == Order::Equal { keys_that_tie_are_of_one_family(rest, k, l); }
        if place(l, m) == Order::Equal { keys_that_tie_are_of_one_family(rest, l, m); }
        if place(k, l) == Order::Equal && place(l, m) == Order::Equal {
            the_order_is_transitive(rule, among, one, two, three);
            the_order_is_transitive(rule, among, three, two, one);
        }
    }
}

// LAW: GROUP BY puts keys together by an equivalence (`OrderKey::same_sql_group`): equality with NULL beside NULL, among
// values of one kind.
pub proof fn keys_group_by_an_equivalence<'a>(
    rest: Rest<'a>, zone: Zone, among: Among<KeyHead<'a>>, a: OrderKey<'a>, b: OrderKey<'a>, c: OrderKey<'a>,
)
    requires
        families_stand(rest, zone, among),
        every(among, key_tree(a)), every(among, key_tree(b)), every(among, key_tree(c)),
    ensures ({
        let one = |x: OrderKey<'a>, y: OrderKey<'a>| grouped(group_rule(rest), key_ways(rest, among), key_tree(x), key_tree(y));
        &&& one(a, a)
        &&& one(a, b) ==> one(b, a)
        &&& one(a, b) && one(b, c) ==> one(a, c)
    }),
{
    let (equals, ways, whole) = (group_rule(rest), key_ways(rest, among), whole(among));
    let (rule, place) = (place_rule(rest), key_place(rest));
    the_ways_of_keys_stand(rest, zone, among);
    assert forall|x: KeyHead<'a>| whole(x) implies #[trigger] meets_itself(equals, x) by {
        if let KeyHead::Key(k) = x { a_value_ties_with_itself(rule, among, key_tree(k)); }
    }
    assert forall|x: KeyHead<'a>, y: KeyHead<'a>| whole(x) && whole(y) implies #[trigger] meets_back(equals, ways, x, y) by {
        if let (KeyHead::Key(k), KeyHead::Key(l)) = (x, y) {
            an_exchange_reverses(rule, among, key_tree(k), key_tree(l));
            if place(k, l) == Order::Equal { keys_that_tie_are_of_one_family(rest, k, l); }
        }
    }
    assert forall|x: KeyHead<'a>, y: KeyHead<'a>, z: KeyHead<'a>| whole(x) && whole(y) && whole(z)
        implies #[trigger] meets_on(equals, ways, x, y, z) by {
        key_heads_meet_on(rest, zone, among, x, y, z);
    }
    a_key_is_whole(among, a);
    a_key_is_whole(among, b);
    a_key_is_whole(among, c);
    a_group_is_an_equivalence(equals, ways, whole, key_tree(a), key_tree(b), key_tree(c));
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TreeNode for KeyNode<'_, '_> {
    fn count(&self) -> usize {
        match self {
            Self::Key(OrderKey::List(items) | OrderKey::Set(items)) => items.len(),
            Self::Key(OrderKey::Map(entries)) => entries.len(),
            Self::Key(OrderKey::Struct(fields)) => fields.len(),
            Self::Key(_) | Self::Name(_) => 0,
            Self::Entry(_) | Self::Field(_) => 2,
        }
    }

    #[allow(clippy::unreachable, reason = "Verus proves that a node without members is asked for none.")]
    fn member(&self, at: usize) -> Self {
        match self {
            Self::Key(OrderKey::List(items) | OrderKey::Set(items)) => Self::Key(&items[at]),
            Self::Key(OrderKey::Map(entries)) => Self::Entry(&entries[at]),
            Self::Key(OrderKey::Struct(fields)) => Self::Field(&fields[at]),
            Self::Entry(entry) => Self::Key(if at == 0 { &entry.0 } else { &entry.1 }),
            Self::Field(field) => if node_step::field_name(at) { Self::Name(text_of(&field.0)) } else { Self::Key(&field.1) },
            Self::Key(_) | Self::Name(_) => unreachable!(),
        }
    }
}

/// What two nodes decide of the order of their keys. `first` is asked about two keys before anything else: it refuses
/// them, orders them or says nothing. `rest` orders two numbers or two URIs that [`settled`] leaves over.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|a: &OrderKey<'a>, b: &OrderKey<'a>| #[trigger] call_requires(first, (a, b)),
        forall|a: &OrderKey<'a>, b: &OrderKey<'a>| #[trigger] call_requires(rest, (a, b)),
    ensures
        forall|early: Early<'a>, others: Rest<'a>|
            #[trigger] decides_early(first, early) && #[trigger] decides_rest(rest, others)
            ==> (out matches Ok(said) ==> said == head_order(early, others, left.tree().head, right.tree().head)),
        out matches Err(refusal) ==> exists|a: &OrderKey<'a>, b: &OrderKey<'a>| #[trigger] call_ensures(first, (a, b), Err(refusal)),
))]
pub(super) fn decide<'k, 'a, E, F, R>(
    left: &KeyNode<'k, 'a>, right: &KeyNode<'k, 'a>, first: F, rest: R,
) -> Result<Option<Order>, E>
where
    F: Fn(&OrderKey<'a>, &OrderKey<'a>) -> Result<Option<Order>, E>,
    R: Fn(&OrderKey<'a>, &OrderKey<'a>) -> Order,
{
    Ok(match (left, right) {
        (KeyNode::Key(a), KeyNode::Key(b)) => {
            let early = first(a, b);
            if node_step::overrides(&early) {
                #[cfg(verus_keep_ghost)]
                proof! {
                    if early is Err {
                        assert(call_ensures(first, (a, b), Err(early->Err_0)));
                    }
                }
                return early;
            }
            let order = settled(a, b);
            if node_step::decided(&order) { return Ok(order); }
            match a {
                OrderKey::List(_) | OrderKey::Set(_) | OrderKey::Map(_) | OrderKey::Struct(_) => None,
                _ => Some(rest(a, b)),
            }
        }
        (KeyNode::Name(a), KeyNode::Name(b)) => Some(bytes(a.as_bytes(), b.as_bytes())),
        (KeyNode::Entry(_) | KeyNode::Field(_), KeyNode::Entry(_) | KeyNode::Field(_)) => None,
        (KeyNode::Key(_), _) | (KeyNode::Name(_), KeyNode::Entry(_) | KeyNode::Field(_)) => Some(Order::Less),
        _ => Some(Order::Greater),
    })
}

/// What two nodes decide of SQL's `=`. Lists and structs leave it to their members, and any other two keys to their `place`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|a: &OrderKey<'a>, b: &OrderKey<'a>| #[trigger] call_requires(place, (a, b)),
    ensures
        forall|places: Rest<'a>| #[trigger] decides_rest(place, places) ==>
            out == head_equality(nulls, places, left.tree().head, right.tree().head),
))]
pub(super) fn equal<'k, 'a, P>(
    left: &KeyNode<'k, 'a>, right: &KeyNode<'k, 'a>, nulls: NullEquality, place: P,
) -> Option<Option<bool>>
where P: Fn(&OrderKey<'a>, &OrderKey<'a>) -> Order {
    match (left, right) {
        (KeyNode::Key(a), KeyNode::Key(b)) => {
            let decided = truth::absent_equality(nulls, a.is_null(), b.is_null());
            if node_step::decided(&decided) { return decided; }
            if let (Some(one), Some(other)) = (a.byte_buffer(), b.byte_buffer()) { return node_step::byte_equality(same_bytes(one, other)); }
            match (a, b) {
                (OrderKey::List(_), OrderKey::List(_)) | (OrderKey::Struct(_), OrderKey::Struct(_)) => None,
                _ => Some(truth::compared(Relation::Eq, Some(place(a, b)))),
            }
        }
        (KeyNode::Name(a), KeyNode::Name(b)) => node_step::byte_equality(same_bytes(a.as_bytes(), b.as_bytes())),
        _ => node_step::pair_equality(node_step::pair_heads(
            matches!(left, KeyNode::Entry(_) | KeyNode::Field(_)),
            matches!(right, KeyNode::Entry(_) | KeyNode::Field(_)),
        )),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left@ == right@)))]
fn same_bytes(left: &[u8], right: &[u8]) -> bool {
    if let Some(equal) = node_step::by_length(left.len(), right.len()) {
        #[cfg(verus_keep_ghost)]
        proof! { if equal { assert(left@ =~= right@); } }
        return equal;
    }
    #[cfg(verus_keep_ghost)]
    proof! { three_byte_strings(left@, right@, right@); }
    matches!(bytes(left, right), Order::Equal)
}

/// What two nodes of equal keys say of their kinds: an instant is of another kind than a date or a local time. The equal
/// members of two sets and two maps may stand in another order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == head_kinds(left.tree().head, right.tree().head)))]
pub(super) fn kinds(left: &KeyNode<'_, '_>, right: &KeyNode<'_, '_>) -> Kinds {
    match (left, right) {
        (KeyNode::Key(a), KeyNode::Key(b)) => match (a, b) {
            (OrderKey::Day(_) | OrderKey::Local(_), OrderKey::Instant(_))
            | (OrderKey::Instant(_), OrderKey::Day(_) | OrderKey::Local(_)) => Kinds::Are(false),
            (OrderKey::List(_), OrderKey::List(_)) | (OrderKey::Struct(_), OrderKey::Struct(_)) => Kinds::InOrder,
            (OrderKey::Set(_), OrderKey::Set(_)) | (OrderKey::Map(_), OrderKey::Map(_)) => Kinds::InAnyOrder,
            _ => Kinds::Are(true),
        },
        (KeyNode::Entry(_) | KeyNode::Field(_), KeyNode::Entry(_) | KeyNode::Field(_)) => Kinds::InOrder,
        _ => Kinds::Are(true),
    }
}
