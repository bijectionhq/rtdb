//! A key of the order as a tree, and what two of its heads decide.
//!
//! Every reader of two keys walks them by [`crate::tree`] and asks one of the three steps here about each pair of heads:
//! [`decide`] for an order, [`equal`] for SQL's `=` and [`one_kind`] for the kinds of a group. The numbers that are not
//! both integers and the URIs come from the caller.

#![allow(unexpected_cfgs)]

use super::{key::{OrderKey, text_of}, settled::{bytes, settled}};
use crate::{tree::Node, truth::{self, NullEquality, Order, Relation}};
#[cfg(verus_keep_ghost)]
use super::{key::{buffer_of, is_date, is_number, rank_of}, settled::{bytes_order, settled_order}};
#[cfg(verus_keep_ghost)]
use crate::{
    lex, scalar_order::reverse_order, tree::{Among, Rule, Shape, Tree, TruthRule, chains, exchanges, lawful},
    truth::{absent_rule, comparison},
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

pub open spec fn head_kind<'a>(
    matches: spec_fn(OrderKey<'a>, OrderKey<'a>) -> bool, left: KeyHead<'a>, right: KeyHead<'a>,
) -> Option<Option<bool>> {
    match (left, right) {
        (KeyHead::Key(a), KeyHead::Key(b)) =>
            if is_date(a) && is_date(b) {
                Some(Some((a is Instant) == (b is Instant)))
            } else if (a is List && b is List) || (a is Struct && b is Struct) {
                None
            } else if (a is Set && b is Set) || (a is Map && b is Map) {
                Some(Some(matches(a, b)))
            } else {
                Some(Some(true))
            },
        (KeyHead::Pair, KeyHead::Pair) => None,
        _ => Some(Some(true)),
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

/// The families whose order rests on more than the keys: on the arithmetic of numbers, on the normal form of a URI, and on
/// the zone that placed the local times.
pub open spec fn rests(key: OrderKey<'_>) -> bool { is_number(key) || is_date(key) || key is Uri }

// LAW: the heads of keys stand in one total order where numbers, dates and URIs do, each family among its own.
pub proof fn heads_stand_in_one_order<'a>(rest: Rest<'a>, among: Among<KeyHead<'a>>)
    requires
        forall|a: OrderKey<'a>, b: OrderKey<'a>|
            among(KeyHead::Key(a)) && among(KeyHead::Key(b)) && rests(a) && rank_of(a) == rank_of(b)
                ==> #[trigger] exchanges(place_rule(rest), KeyHead::Key(a), KeyHead::Key(b)),
        forall|a: OrderKey<'a>, b: OrderKey<'a>, c: OrderKey<'a>|
            among(KeyHead::Key(a)) && among(KeyHead::Key(b)) && among(KeyHead::Key(c))
                && rests(a) && rank_of(a) == rank_of(b) && rank_of(b) == rank_of(c)
                ==> #[trigger] chains(place_rule(rest), KeyHead::Key(a), KeyHead::Key(b), KeyHead::Key(c)),
    ensures lawful(place_rule(rest), among),
{
    let rule = place_rule(rest);
    assert forall|a: KeyHead<'a>, b: KeyHead<'a>| among(a) && among(b) implies #[trigger] exchanges(rule, a, b) by {
        match (a, b) {
            (KeyHead::Key(x), KeyHead::Key(y)) => {
                if let (Some(s), Some(t)) = (buffer_of(x), buffer_of(y)) { three_byte_strings(s, t, t); }
            }
            (KeyHead::Name(x), KeyHead::Name(y)) => { three_byte_strings(x, y, y); }
            _ => {}
        }
    }
    assert forall|a: KeyHead<'a>, b: KeyHead<'a>, c: KeyHead<'a>| among(a) && among(b) && among(c)
        implies #[trigger] chains(rule, a, b, c) by {
        match (a, b, c) {
            (KeyHead::Key(x), KeyHead::Key(y), KeyHead::Key(z)) => {
                if let (Some(s), Some(t), Some(u)) = (buffer_of(x), buffer_of(y), buffer_of(z)) { three_byte_strings(s, t, u); }
            }
            (KeyHead::Name(x), KeyHead::Name(y), KeyHead::Name(z)) => { three_byte_strings(x, y, z); }
            _ => {}
        }
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Node for KeyNode<'_, '_> {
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
            Self::Field(field) => if at == 0 { Self::Name(text_of(&field.0)) } else { Self::Key(&field.1) },
            Self::Key(_) | Self::Name(_) => unreachable!(),
        }
    }
}

/// What two nodes decide of the order of their keys. `first` is asked about two keys before anything else: it refuses
/// them, orders them or says nothing. `rest` orders two numbers or two URIs that [`settled`] leaves over.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(early): Ghost<Early<'a>>, Ghost(others): Ghost<Rest<'a>>
    requires
        forall|a: &OrderKey<'a>, b: &OrderKey<'a>| #[trigger] call_requires(first, (a, b)),
        forall|a: &OrderKey<'a>, b: &OrderKey<'a>, said: Result<Option<Order>, E>|
            #[trigger] call_ensures(first, (a, b), said) && said is Ok ==> said->Ok_0 == early(*a, *b),
        forall|a: &OrderKey<'a>, b: &OrderKey<'a>| #[trigger] call_requires(rest, (a, b)),
        forall|a: &OrderKey<'a>, b: &OrderKey<'a>, order: Order| #[trigger] call_ensures(rest, (a, b), order)
            ==> order == others(*a, *b),
    ensures
        out matches Ok(said) ==> said == head_order(early, others, left.tree().head, right.tree().head),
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
            match first(a, b) {
                Ok(None) => {}
                said => return said,
            }
            let order = settled(a, b);
            if order.is_some() { return Ok(order); }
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
    with Ghost(places): Ghost<Rest<'a>>
    requires
        forall|a: &OrderKey<'a>, b: &OrderKey<'a>| #[trigger] call_requires(place, (a, b)),
        forall|a: &OrderKey<'a>, b: &OrderKey<'a>, order: Order| #[trigger] call_ensures(place, (a, b), order)
            ==> order == places(*a, *b),
    ensures out == head_equality(nulls, places, left.tree().head, right.tree().head),
))]
pub(super) fn equal<'k, 'a, P>(
    left: &KeyNode<'k, 'a>, right: &KeyNode<'k, 'a>, nulls: NullEquality, place: P,
) -> Option<Option<bool>>
where P: Fn(&OrderKey<'a>, &OrderKey<'a>) -> Order {
    match (left, right) {
        (KeyNode::Key(a), KeyNode::Key(b)) => {
            let decided = truth::absent_equality(nulls, a.is_null(), b.is_null());
            if decided.is_some() { return decided; }
            if let (Some(one), Some(other)) = (a.byte_buffer(), b.byte_buffer()) { return Some(Some(same_bytes(one, other))); }
            match (a, b) {
                (OrderKey::List(_), OrderKey::List(_)) | (OrderKey::Struct(_), OrderKey::Struct(_)) => None,
                _ => Some(truth::compared(Relation::Eq, Some(place(a, b)))),
            }
        }
        (KeyNode::Name(a), KeyNode::Name(b)) => Some(Some(same_bytes(a.as_bytes(), b.as_bytes()))),
        (KeyNode::Entry(_) | KeyNode::Field(_), KeyNode::Entry(_) | KeyNode::Field(_)) => None,
        _ => Some(Some(false)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left@ == right@)))]
fn same_bytes(left: &[u8], right: &[u8]) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { three_byte_strings(left@, right@, right@); }
    matches!(bytes(left, right), Order::Equal)
}

/// What two nodes of equal keys decide of their kinds: an instant is of another kind than a date or a local time.
/// `matched` answers for two sets and two maps, whose equal members may stand in another order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(matches): Ghost<spec_fn(OrderKey<'a>, OrderKey<'a>) -> bool>
    requires
        forall|a: &OrderKey<'a>, b: &OrderKey<'a>| #[trigger] call_requires(matched, (a, b)),
        forall|a: &OrderKey<'a>, b: &OrderKey<'a>, said: bool| #[trigger] call_ensures(matched, (a, b), said)
            ==> said == matches(*a, *b),
    ensures out == head_kind(matches, left.tree().head, right.tree().head),
))]
pub(super) fn one_kind<'k, 'a, M>(left: &KeyNode<'k, 'a>, right: &KeyNode<'k, 'a>, matched: M) -> Option<Option<bool>>
where M: Fn(&OrderKey<'a>, &OrderKey<'a>) -> bool {
    match (left, right) {
        (KeyNode::Key(a), KeyNode::Key(b)) => match (a, b) {
            (OrderKey::Day(_) | OrderKey::Local(_), OrderKey::Instant(_))
            | (OrderKey::Instant(_), OrderKey::Day(_) | OrderKey::Local(_)) => Some(Some(false)),
            (OrderKey::List(_), OrderKey::List(_)) | (OrderKey::Struct(_), OrderKey::Struct(_)) => None,
            (OrderKey::Set(_), OrderKey::Set(_)) | (OrderKey::Map(_), OrderKey::Map(_)) => Some(Some(matched(a, b))),
            _ => Some(Some(true)),
        },
        (KeyNode::Entry(_) | KeyNode::Field(_), KeyNode::Entry(_) | KeyNode::Field(_)) => None,
        _ => Some(Some(true)),
    }
}
