//! The key by which an equality join finds the partners of a row, and the one function that computes it.
//!
//! A row's key depends on the row alone, so a live join keeps up what a fresh read answers without a look at the other side:
//!
//! - Under standard equality a key with a NULL component joins nothing, whatever its other components do. NULL wins over a
//!   failure, before it or behind it.
//! - A key without NULL whose component fails, or has a value without an order, fails the join, also where the other side has
//!   no row.
//! - Under exact equality NULL is a component like any other, so every failure fails the join.
//!
//! A SQL join has another rule: it fails only where a pair of rows needs the key that failed, since it reads both sides at
//! once and keeps nothing up.
//!
//! The interest index files filters by such keys too: the values that a filter asks for, and the bounds of a range. There a
//! key has as many components as it needs ([`JoinKey::ordered`]), and a bound is compared under the directions of its order
//! ([`JoinKey::compare_under`]).
//!
//! The order of two keys is lawful: total, transitive and one with their equality. Vectors, points, lists, structs and
//! geometries have no order here, as in a predicate ([`crate::query::tuple_expr::try_compare_values`]), so no key holds one.
//! `verification/verus/join_key` mounts this file.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use crate::{model::Value, ordered_merge::keyset, query::tuple_expr::compare_values};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::{
    ordered_merge::{keyset::{between, shorter}, page::refined, position::{Keys, Steps, beside, settled}},
    query::tuple_expr::value_order::{order, rank_of}, seek::term::ordered,
};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::{prelude::*, std_specs::cmp as orders};

/// The most key fields one composite equality join names.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub const MAX_JOIN_KEYS: usize = 8;

/// How an equality join compares null key components.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Default, Eq, PartialEq))]
pub enum KeyEquality {
    /// Standard equality: any null or absent key component matches nothing.
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), default)]
    Standard,
    /// Null-safe equality (`IS NOT DISTINCT FROM`): null equals null in every key position.
    Exact,
}

/// A composite join key (1 to [`MAX_JOIN_KEYS`] lowered values, each of a kind that has an order), compared componentwise
/// under [`compare_values`]: no string-delimited packing, so `("ab", "c") != ("a", "bc")`
/// and `Null` never collides with `""` or `0`.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub struct JoinKey(Vec<Value>);

/// Why a row has no key and no answer either.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, Eq, PartialEq))]
pub enum KeyFault<E> {
    /// A component could not be computed. It is the first that failed.
    Component(E),
    /// The value of this component has no order.
    Unordered(usize),
    /// A key has 1 to [`MAX_JOIN_KEYS`] components.
    Width,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

pub type Descends = spec_fn(int) -> bool;

/// Whether a value is of a kind that has an order.
pub open spec fn placed(value: Value) -> bool {
    match value {
        Value::Null | Value::Bool(_) | Value::Int64(_) | Value::Float64(_) | Value::Utf8(_) | Value::Binary(_)
        | Value::Timestamp(_) | Value::Id(_) | Value::Decimal { .. } => true,
        Value::Vector(_) | Value::Point { .. } | Value::List(_) | Value::Struct(_) | Value::Geometry(_) => false,
    }
}

pub open spec fn fault_at<E>(part: Result<Value, E>, at: int) -> Option<KeyFault<E>> {
    match part {
        Err(error) => Some(KeyFault::Component(error)),
        Ok(value) => if placed(value) { None } else { Some(KeyFault::Unordered(at as usize)) },
    }
}

/// The first fault among the first `count` components.
pub open spec fn first_fault<E>(parts: Seq<Result<Value, E>>, count: int) -> Option<KeyFault<E>>
    decreases count,
{
    if count <= 0 {
        None
    } else {
        match first_fault(parts, count - 1) {
            Some(fault) => Some(fault),
            None => fault_at(parts[count - 1], count - 1),
        }
    }
}

pub open spec fn holds_null<E>(parts: Seq<Result<Value, E>>) -> bool {
    exists|at: int| 0 <= at < parts.len() && #[trigger] parts[at] == Ok::<Value, E>(Value::Null)
}

pub open spec fn values_of<E>(parts: Seq<Result<Value, E>>, count: int) -> Seq<Value> {
    Seq::new(count as nat, |at: int| parts[at]->Ok_0)
}

/// The key of a row whose components came out as `parts`. `Ok(None)` joins nothing.
pub open spec fn said<E>(parts: Seq<Result<Value, E>>, equality: KeyEquality) -> Result<Option<Seq<Value>>, KeyFault<E>> {
    if parts.len() == 0 || parts.len() > MAX_JOIN_KEYS {
        Err(KeyFault::Width)
    } else if equality is Standard && holds_null(parts) {
        Ok(None)
    } else {
        match first_fault(parts, parts.len() as int) {
            Some(fault) => Err(fault),
            None => Ok(Some(values_of(parts, parts.len() as int))),
        }
    }
}

/// The order of two values. It is [`compare_values`] on every kind that a key can hold. The other kinds, which no key holds,
/// stand behind those and tie with their own kind, so that this is an order of all values.
pub open spec fn value_order(a: Value, b: Value) -> Ordering {
    if placed(a) && placed(b) { order(a, b) } else { ordered(rank_of(a), rank_of(b)) }
}

/// What [`compare_values`] says of two values.
pub open spec fn compared_values() -> spec_fn(Value, Value) -> Ordering { |a: Value, b: Value| order(a, b) }

pub open spec fn never() -> spec_fn(int) -> bool { |at: int| false }

/// The order of all values, where the keys that `down` names descend.
pub(crate) open spec fn under(down: spec_fn(int) -> bool) -> Keys<Value> { Keys { ord: |a: Value, b: Value| value_order(a, b), down, len: 0 } }

pub(crate) open spec fn in_order() -> Keys<Value> { under(never()) }

pub closed spec fn parts_order(a: Seq<Value>, b: Seq<Value>) -> Ordering { between(in_order(), a, b) }

pub(crate) proof fn parts_order_is(a: Seq<Value>, b: Seq<Value>)
    ensures parts_order(a, b) == between(in_order(), a, b),
{
}

pub open spec fn key_order(a: JoinKey, b: JoinKey) -> Ordering { parts_order(a.parts(), b.parts()) }

/// The order of two keys where the components that `down` names descend.
pub closed spec fn key_order_under(down: spec_fn(int) -> bool, a: JoinKey, b: JoinKey) -> Ordering {
    between(under(down), a.parts(), b.parts())
}

pub(crate) proof fn key_order_under_is(down: spec_fn(int) -> bool, a: JoinKey, b: JoinKey)
    ensures key_order_under(down, a, b) == between(under(down), a.parts(), b.parts()),
{
}

/// `out` has the content of `value`. Two texts of one spelling may lie at two addresses.
pub open spec fn copies(value: Value, out: Value) -> bool {
    match (value, out) {
        (Value::Utf8(a), Value::Utf8(b)) => a@ == b@,
        (Value::Binary(a), Value::Binary(b)) => a@ == b@,
        (Value::Id(a), Value::Id(b)) => a@ == b@,
        _ => out == value,
    }
}

impl JoinKey {
    pub closed spec fn parts(self) -> Seq<Value> { self.0@ }

    #[verifier::type_invariant]
    closed spec fn sound(&self) -> bool { forall|at: int| 0 <= at < self.0@.len() ==> placed(#[trigger] self.0@[at]) }
}

/// Over values that a key can hold, the comparison of the values is the order of all values.
proof fn held_values_compare_alike(raw: Keys<Value>, a: Seq<Value>, b: Seq<Value>, len: int)
    requires
        raw.ord == compared_values(),
        len <= a.len(), len <= b.len(),
        forall|at: int| 0 <= at < a.len() ==> placed(#[trigger] a[at]),
        forall|at: int| 0 <= at < b.len() ==> placed(#[trigger] b[at]),
    ensures settled(beside(raw, a, b), len) == settled(beside(under(raw.down), a, b), len),
    decreases len,
{
    if len > 0 {
        held_values_compare_alike(raw, a, b, len - 1);
        assert(placed(a[len - 1]) && placed(b[len - 1]));
        assert(beside(raw, a, b)(len - 1) == beside(under(raw.down), a, b)(len - 1));
    }
}

impl orders::PartialEqSpecImpl for JoinKey {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, other: &Self) -> bool { key_order(*self, *other) == Ordering::Equal }
}

impl orders::PartialOrdSpecImpl for JoinKey {
    open spec fn obeys_partial_cmp_spec() -> bool { true }
    open spec fn partial_cmp_spec(&self, other: &Self) -> Option<Ordering> { Some(key_order(*self, *other)) }
}

impl orders::OrdSpecImpl for JoinKey {
    open spec fn obeys_cmp_spec() -> bool { true }
    open spec fn cmp_spec(&self, other: &Self) -> Ordering { key_order(*self, *other) }
}

}

/// Whether a value is of a kind that has an order, so that a predicate can compare it and a key can hold it.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == placed(*value)))]
pub(crate) fn has_order(value: &Value) -> bool {
    match value {
        Value::Null | Value::Bool(_) | Value::Int64(_) | Value::Float64(_) | Value::Utf8(_) | Value::Binary(_)
        | Value::Timestamp(_) | Value::Id(_) | Value::Decimal { .. } => true,
        Value::Vector(_) | Value::Point { .. } | Value::List(_) | Value::Struct(_) | Value::Geometry(_) => false,
    }
}

/// The key of a row, from what each expression of the key gave for it, in their order. Every join asks this function: a fresh
/// read for either side, and a live one.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    match said(parts@, equality) {
        Err(fault) => out matches Err(told) && told == fault,
        Ok(None) => out matches Ok(None),
        Ok(Some(values)) => out matches Ok(Some(key)) && key.parts() == values,
    },
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sum in range.")]
pub(crate) fn of_row<E>(parts: Vec<Result<Value, E>>, equality: KeyEquality) -> Result<Option<JoinKey>, KeyFault<E>> {
    let count = parts.len();
    if count == 0 || count > MAX_JOIN_KEYS { return Err(KeyFault::Width); }
    let null_joins = matches!(equality, KeyEquality::Exact);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost row = parts@; }
    let mut left = parts;
    let mut values: Vec<Value> = Vec::with_capacity(count);
    let mut fault: Option<KeyFault<E>> = None;
    let mut at: usize = 0;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(left@ =~= row.skip(0)); assert(values@ =~= values_of(row, 0)); }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            0 < count <= MAX_JOIN_KEYS, row == parts@,
            at <= count, count == row.len(), left@ == row.skip(at as int),
            null_joins == (equality is Exact),
            !null_joins ==> forall|i: int| 0 <= i < at ==> #[trigger] row[i] != Ok::<Value, E>(Value::Null),
            fault == first_fault(row, at as int),
            fault is None ==> values@ == values_of(row, at as int),
            forall|i: int| 0 <= i < values@.len() ==> placed(#[trigger] values@[i]),
        decreases count - at,
    ))]
    while at < count {
        // A key has few components, so taking the first one moves little.
        let part = left.remove(0);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(part == row[at as int]); assert(left@ =~= row.skip(at + 1)); }
        match part {
            Ok(value) => {
                if !null_joins && matches!(value, Value::Null) {
                    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                    proof! {
                        assert(parts@[at as int] == Ok::<Value, E>(Value::Null));
                        assert(holds_null(parts@));
                    }
                    return Ok(None);
                }
                if fault.is_none() {
                    if has_order(&value) { values.push(value); } else { fault = Some(KeyFault::Unordered(at)); }
                }
            }
            Err(error) => {
                if fault.is_none() { fault = Some(KeyFault::Component(error)); }
            }
        }
        at += 1;
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { if fault is None { assert(values@ =~= values_of(row, at as int)); } }
    }
    match fault { Some(fault) => Err(fault), None => Ok(Some(JoinKey(values))) }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl JoinKey {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out@ == self.parts()))]
    pub fn values(&self) -> &[Value] { self.0.as_slice() }

    /// The key of any number of values, or nothing where one of them is of a kind that has no order.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        match out {
            Some(key) => key.parts() == values@,
            None => exists|at: int| 0 <= at < values@.len() && !placed(#[trigger] values@[at]),
        },
    ))]
    #[allow(clippy::indexing_slicing, reason = "Verus proves the index in bounds.")]
    pub fn ordered(values: Vec<Value>) -> Option<Self> {
        let mut at: usize = 0;
        #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
            invariant at <= values@.len(), forall|i: int| 0 <= i < at ==> placed(#[trigger] values@[i]),
            decreases values@.len() - at,
        ))]
        while at < values.len() {
            if !has_order(&values[at]) { return None; }
            at += 1;
        }
        Some(Self(values))
    }

    /// A copy of a value that a key can hold, or nothing where its kind has no order.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        match out {
            Some(copy) => placed(*value) && copies(*value, copy),
            None => !placed(*value),
        },
    ))]
    pub fn component(value: &Value) -> Option<Value> {
        match value {
            Value::Null => Some(Value::Null),
            Value::Bool(flag) => Some(Value::Bool(*flag)),
            Value::Int64(number) => Some(Value::Int64(*number)),
            Value::Float64(float) => Some(Value::Float64(*float)),
            Value::Utf8(text) => Some(Value::Utf8(text.clone())),
            Value::Binary(bytes) => {
                let copy = bytes.clone();
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! { assert(copy@ =~= bytes@); }
                Some(Value::Binary(copy))
            }
            Value::Timestamp(micros) => Some(Value::Timestamp(*micros)),
            Value::Id(bytes) => {
                let copy = bytes.clone();
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! { assert(copy@ =~= bytes@); }
                Some(Value::Id(copy))
            }
            Value::Decimal { scale, unscaled } => Some(Value::Decimal { scale: *scale, unscaled: *unscaled }),
            Value::Vector(_) | Value::Point { .. } | Value::List(_) | Value::Struct(_) | Value::Geometry(_) => None,
        }
    }

    /// Compares two keys where the components descend that `descends` names. It is asked only for places that both have.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        with Ghost(down): Ghost<Descends>
        requires
            forall|i: usize| #[trigger] descends.requires((i,)),
            forall|i: usize, said: bool| #[trigger] descends.ensures((i,), said) ==> said == down(i as int),
        ensures out == key_order_under(down, *self, *other),
    ))]
    #[allow(clippy::indexing_slicing, reason = "`compare` asks only for places that both keys have.")]
    pub fn compare_under<F: Fn(usize) -> bool>(&self, other: &Self, descends: F) -> Ordering {
        let (left, right) = (&self.0, &other.0);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! {
            let ghost raw = Keys::<Value> { ord: compared_values(), down, len: 0 };
            let ghost steps: Steps = beside(raw, left@, right@);
        }
        let step = {
            #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(said =>
                requires i < left@.len(), i < right@.len(),
                ensures said == steps(i as int),
            ))]
            |i: usize| -> (Ordering, bool) { (compare_values(&left[i], &right[i]), descends(i)) }
        };
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_with! { Ghost(steps) }
        let out = keyset::compare(left.len(), right.len(), step);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            use_type_invariant(self);
            use_type_invariant(other);
            held_values_compare_alike(raw, left@, right@, shorter(left@.len() as int, right@.len() as int));
        }
        out
    }
}

impl PartialEq for JoinKey {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == (key_order(*self, *other) == Ordering::Equal)))]
    fn eq(&self, other: &Self) -> bool { matches!(self.cmp(other), Ordering::Equal) }
}

impl Eq for JoinKey {}

impl PartialOrd for JoinKey {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == Some(key_order(*self, *other))))]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl Ord for JoinKey {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == key_order(*self, *other)))]
    fn cmp(&self, other: &Self) -> Ordering {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_with! { Ghost(compared_values()) }
        let out = keyset::componentwise(self.0.as_slice(), other.0.as_slice(), compare_values);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            use_type_invariant(self);
            use_type_invariant(other);
            let (a, b) = (self.0@, other.0@);
            let raw = Keys::<Value> { ord: compared_values(), down: never(), len: 0 };
            assert(forall|at: int| !#[trigger] (raw.down)(at));
            assert(out == between(raw, a, b));
            held_values_compare_alike(raw, a, b, shorter(a.len() as int, b.len() as int));
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EQUALITIES: [KeyEquality; 2] = [KeyEquality::Standard, KeyEquality::Exact];

    #[test]
    fn null_wins_over_a_failure_before_it_and_behind_it() {
        let row = |parts: [Result<Value, u8>; 2]| of_row(parts.into(), KeyEquality::Standard);
        assert_eq!(row([Err(7), Ok(Value::Null)]), Ok(None));
        assert_eq!(row([Ok(Value::Null), Err(7)]), Ok(None));
        assert_eq!(row([Ok(Value::List(vec![])), Ok(Value::Null)]), Ok(None));
        assert_eq!(row([Err(7), Ok(Value::Bool(true))]), Err(KeyFault::Component(7)));
        assert_eq!(row([Err(7), Err(8)]), Err(KeyFault::Component(7)));
        let exact = |parts: [Result<Value, u8>; 2]| of_row(parts.into(), KeyEquality::Exact);
        assert_eq!(exact([Ok(Value::Null), Err(7)]), Err(KeyFault::Component(7)));
        let key = exact([Ok(Value::Null), Ok(Value::Int64(1))]).unwrap().unwrap();
        assert_eq!(key.values(), [Value::Null, Value::Int64(1)]);
    }

    #[test]
    fn a_bound_is_compared_under_the_directions_of_its_order() {
        let key = |parts: [i64; 2]| JoinKey::ordered(parts.map(Value::Int64).into()).unwrap();
        let second_descends = |a: [i64; 2], b: [i64; 2]| key(a).compare_under(&key(b), |at| at == 1);
        assert_eq!(second_descends([1, 5], [2, 5]), Ordering::Less);
        assert_eq!(second_descends([1, 5], [1, 7]), Ordering::Greater);
        assert_eq!(second_descends([1, 5], [1, 5]), Ordering::Equal);
        let whole = JoinKey::ordered(vec![Value::Decimal { scale: 1, unscaled: 10 }]).unwrap();
        assert_eq!(whole, JoinKey::ordered(vec![Value::Int64(1)]).unwrap());
        assert_eq!(JoinKey::ordered(vec![Value::Null, Value::List(vec![])]), None);
        assert_eq!(JoinKey::component(&Value::Vector(vec![])), None);
        assert_eq!(JoinKey::component(&Value::Utf8("a".into())), Some(Value::Utf8("a".into())));
    }

    #[test]
    fn a_key_holds_no_value_without_an_order_and_one_to_eight_components() {
        let point = Value::Point { lon: crate::model::F64(0.0), lat: crate::model::F64(0.0) };
        for value in [Value::Vector(vec![]), point, Value::List(vec![]), Value::Struct(Default::default()), Value::Geometry(vec![])] {
            for equality in EQUALITIES {
                let row: Vec<Result<Value, u8>> = vec![Ok(Value::Bool(true)), Ok(value.clone())];
                assert_eq!(of_row(row, equality), Err(KeyFault::Unordered(1)), "{value:?}");
            }
        }
        for count in [0, MAX_JOIN_KEYS + 1] {
            let row: Vec<Result<Value, u8>> = (0..count).map(|_| Ok(Value::Null)).collect();
            assert_eq!(of_row(row, KeyEquality::Standard), Err(KeyFault::Width));
        }
    }
}
