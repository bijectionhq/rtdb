//! Interest index keys compare in the same total order as a row cursor.
//! `verification/verus/join_key` mounts this file.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use rtdb_schema::model::Value;
use rtdb_storage_encoding::ordered_merge::keyset;
use rtdb_read::query::tuple_expr::compare_values;
#[cfg(all(verus_keep_ghost, typed_area))]
use rtdb_storage_encoding::ordered_merge::{keyset::{between, shorter}, position::{answers, beside, settled, Keys, Steps}};
#[cfg(all(verus_keep_ghost, typed_area))]
use rtdb_read::query::tuple_expr::value_order::{order, rank_of};
#[cfg(all(verus_keep_ghost, typed_area))]
use rtdb_read::filter::term::ordered;
#[cfg(all(verus_keep_ghost, typed_area))]
use vstd::{prelude::*, std_specs::cmp as orders};

#[cfg_attr(not(typed_area), derive(Clone, Debug))]
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_verify)]
pub struct OrderedKey(Vec<Value>);

#[cfg(all(verus_keep_ghost, typed_area))]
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

pub open spec fn key_order(a: OrderedKey, b: OrderedKey) -> Ordering { parts_order(a.parts(), b.parts()) }

/// The order of two keys where the components that `down` names descend.
pub closed spec fn key_order_under(down: spec_fn(int) -> bool, a: OrderedKey, b: OrderedKey) -> Ordering {
    between(under(down), a.parts(), b.parts())
}

pub(crate) proof fn key_order_under_is(down: spec_fn(int) -> bool, a: OrderedKey, b: OrderedKey)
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

impl OrderedKey {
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
    reveal(settled);
    if len > 0 {
        held_values_compare_alike(raw, a, b, len - 1);
        assert(placed(a[len - 1]) && placed(b[len - 1]));
        assert(beside(raw, a, b)(len - 1) == beside(under(raw.down), a, b)(len - 1));
    }
}

impl orders::PartialEqSpecImpl for OrderedKey {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, other: &Self) -> bool { key_order(*self, *other) == Ordering::Equal }
}

impl orders::PartialOrdSpecImpl for OrderedKey {
    open spec fn obeys_partial_cmp_spec() -> bool { true }
    open spec fn partial_cmp_spec(&self, other: &Self) -> Option<Ordering> { Some(key_order(*self, *other)) }
}

impl orders::OrdSpecImpl for OrderedKey {
    open spec fn obeys_cmp_spec() -> bool { true }
    open spec fn cmp_spec(&self, other: &Self) -> Ordering { key_order(*self, *other) }
}
}

/// Whether a value is of a kind that has an order, so that a predicate can compare it and a key can hold it.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out == placed(*value)))]
pub fn has_order(value: &Value) -> bool {
    match value {
        Value::Null | Value::Bool(_) | Value::Int64(_) | Value::Float64(_) | Value::Utf8(_) | Value::Binary(_)
        | Value::Timestamp(_) | Value::Id(_) | Value::Decimal { .. } => true,
        Value::Vector(_) | Value::Point { .. } | Value::List(_) | Value::Struct(_) | Value::Geometry(_) => false,
    }
}

#[cfg_attr(all(verus_keep_ghost, typed_area), verus_verify)]
impl OrderedKey {
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out@ == self.parts()))]
    pub fn values(&self) -> &[Value] { self.0.as_slice() }

    /// The key of any number of values, or nothing where one of them is of a kind that has no order.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures
        match out {
            Some(key) => key.parts() == values@,
            None => exists|at: int| 0 <= at < values@.len() && !placed(#[trigger] values@[at]),
        },
    ))]
    #[allow(clippy::indexing_slicing, reason = "Verus proves the index in bounds.")]
    pub fn ordered(values: Vec<Value>) -> Option<Self> {
        let mut at: usize = 0;
        #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(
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
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures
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
                #[cfg(all(verus_keep_ghost, typed_area))]
                proof! { assert(copy@ =~= bytes@); }
                Some(Value::Binary(copy))
            }
            Value::Timestamp(micros) => Some(Value::Timestamp(*micros)),
            Value::Id(bytes) => {
                let copy = bytes.clone();
                #[cfg(all(verus_keep_ghost, typed_area))]
                proof! { assert(copy@ =~= bytes@); }
                Some(Value::Id(copy))
            }
            Value::Decimal { scale, unscaled } => Some(Value::Decimal { scale: *scale, unscaled: *unscaled }),
            Value::Vector(_) | Value::Point { .. } | Value::List(_) | Value::Struct(_) | Value::Geometry(_) => None,
        }
    }

    /// Compares two keys where the components descend that `descends` names. It is asked only for places that both have.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
        with Ghost(down): Ghost<Descends>
        requires
            forall|i: usize| #[trigger] descends.requires((i,)),
            forall|i: usize, said: bool| #[trigger] descends.ensures((i,), said) ==> said == down(i as int),
        ensures out == key_order_under(down, *self, *other),
    ))]
    #[allow(clippy::indexing_slicing, reason = "`compare` asks only for places that both keys have.")]
    pub fn compare_under<F: Fn(usize) -> bool>(&self, other: &Self, descends: F) -> Ordering {
        let (left, right) = (&self.0, &other.0);
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof_decl! {
            let ghost raw = Keys::<Value> { ord: compared_values(), down, len: 0 };
            let ghost steps: Steps = beside(raw, left@, right@);
        }
        let step = {
            #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(said =>
                requires i < left@.len(), i < right@.len(),
                ensures said == steps(i as int),
            ))]
            |i: usize| -> (Ordering, bool) { (compare_values(&left[i], &right[i]), descends(i)) }
        };
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! { assert(answers(step, shorter(left@.len() as int, right@.len() as int), steps)); }
        let out = keyset::compare(left.len(), right.len(), step);
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! {
            use_type_invariant(self);
            use_type_invariant(other);
            held_values_compare_alike(raw, left@, right@, shorter(left@.len() as int, right@.len() as int));
        }
        out
    }
}

impl PartialEq for OrderedKey {
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out == (key_order(*self, *other) == Ordering::Equal)))]
    fn eq(&self, other: &Self) -> bool { matches!(self.cmp(other), Ordering::Equal) }
}

impl Eq for OrderedKey {}

impl PartialOrd for OrderedKey {
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out == Some(key_order(*self, *other))))]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl Ord for OrderedKey {
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out == key_order(*self, *other)))]
    fn cmp(&self, other: &Self) -> Ordering {
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! { assert(keyset::compares_as(compare_values, compared_values())); }
        let out = keyset::componentwise(self.0.as_slice(), other.0.as_slice(), compare_values);
        #[cfg(all(verus_keep_ghost, typed_area))]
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

    #[test]
    fn a_bound_is_compared_under_the_directions_of_its_order() {
        let key = |parts: [i64; 2]| OrderedKey::ordered(parts.map(Value::Int64).into()).unwrap();
        let second_descends = |a: [i64; 2], b: [i64; 2]| key(a).compare_under(&key(b), |at| at == 1);
        assert_eq!(second_descends([1, 5], [2, 5]), Ordering::Less);
        assert_eq!(second_descends([1, 5], [1, 7]), Ordering::Greater);
        assert_eq!(second_descends([1, 5], [1, 5]), Ordering::Equal);
        let whole = OrderedKey::ordered(vec![Value::Decimal { scale: 1, unscaled: 10 }]).unwrap();
        assert_eq!(whole, OrderedKey::ordered(vec![Value::Int64(1)]).unwrap());
        assert_eq!(OrderedKey::ordered(vec![Value::Null, Value::List(vec![])]), None);
        assert_eq!(OrderedKey::component(&Value::Vector(vec![])), None);
        assert_eq!(OrderedKey::component(&Value::Utf8("a".into())), Some(Value::Utf8("a".into())));
    }
}
