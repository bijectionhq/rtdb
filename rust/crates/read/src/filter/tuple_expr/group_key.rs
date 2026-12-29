//! The key of a group, found by its bytes.
//!
//! A group of the native typed profile holds null with null, every NaN, 5 with 5.0 and 5.00, and the two zeros apart. (A SQL
//! group holds both zeros and is another relation, `rtdb_storage_encoding::order::OrderKey::same_sql_group`.) So a key has the bytes of
//! the one form of each of its values, and two keys of one query are the same bytes exactly where they are one group
//! (`verification/verus/group_key`). Every map of groups is ordered by those bytes, whose order is lawful whatever the values
//! are. An answer that lists its groups sorts them once by [`super::compare_key`].
//!
//! A distinct value is counted by the same bytes.

#![allow(unexpected_cfgs)]

use super::number_form;
#[cfg(all(verus_keep_ghost, typed_area))]
use super::{alike::number, number_form::is_form, value_order::order};
#[cfg(all(verus_keep_ghost, typed_area))]
use crate::count_contributors::value_bytes::{Said, code, formed, list_code, list_code_kept, means, sound};
use super::shown::Shown;
use crate::count_contributors::shown_value;
use rtdb_schema::model::Value;
#[cfg(all(verus_keep_ghost, typed_area))]
use std::cmp::Ordering;
#[cfg(all(verus_keep_ghost, typed_area))]
use vstd::prelude::*;

/// The values of a key, compared by the bytes that [`group_key`] gives them. Which form a group shows of a number that its
/// rows write in several is for the owner of the groups to settle: in each column the first by [`super::compare_written`].
pub type GroupKey = Shown<Vec<Value>>;

#[cfg(all(verus_keep_ghost, typed_area))]
verus! {
/// Whether `form` is the one form of `value`: of a number the form that all its scales share, and otherwise the value.
pub open spec fn is_shown_as(form: Value, value: Value) -> bool {
    &&& is_form(form)
    &&& number(value) is None ==> form == value
    &&& number(value) is Some ==> number(form) is Some && order(value, form) == Ordering::Equal
}

/// Whether `said` is what the bytes of a key say of `value`.
pub open spec fn said_of(said: Said, value: Value) -> bool {
    formed(said) && exists|form: Value| #[trigger] is_shown_as(form, value) && means(said, form, true)
}

pub open spec fn all_said_of(parts: Seq<Said>, values: Seq<Value>) -> bool {
    parts.len() == values.len() && forall|i: int| 0 <= i < parts.len() ==> said_of(#[trigger] parts[i], values[i])
}

/// Whether `bytes` are what a key of these values is found by.
pub open spec fn names(bytes: Seq<u8>, values: Seq<Value>) -> bool {
    exists|parts: Seq<Said>| #[trigger] all_said_of(parts, values) && bytes == list_code(parts, parts.len())
}

pub open spec fn all_sound(values: Seq<Value>) -> bool {
    forall|i: int| 0 <= i < values.len() ==> sound(#[trigger] values[i])
}
}

/// The bytes that tell a value apart in a group or a distinct count. Only bytes that no memory holds have no answer.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    requires sound(*value),
    ensures out matches Some(bytes) ==> exists|said: Said| #[trigger] said_of(said, *value) && bytes@ == code(said),
))]
pub fn distinct_bytes(value: &Value) -> Option<Vec<u8>> {
    let form = match value {
        Value::Int64(number) => number_form(Value::Int64(*number)),
        Value::Decimal { scale, unscaled } => number_form(Value::Decimal { scale: *scale, unscaled: *unscaled }),
        _ => {
            let bytes = shown_value(value)?;
            #[cfg(all(verus_keep_ghost, typed_area))]
            proof! {
                assert(is_shown_as(*value, *value));
                let said = choose|said: Said| #[trigger] means(said, *value, true) && formed(said) && bytes@ == code(said);
                assert(said_of(said, *value));
            }
            return Some(bytes);
        }
    };
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof! {
        assert(is_shown_as(form, *value));
        assert(sound(form));
    }
    let bytes = shown_value(&form)?;
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof! {
        let said = choose|said: Said| #[trigger] means(said, form, true) && formed(said) && bytes@ == code(said);
        assert(said_of(said, *value));
    }
    Some(bytes)
}

/// The bytes of each value, one after another.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    requires all_sound(values@),
    ensures
        values.len() == 0 ==> (out matches Some(bytes) && bytes.len() == 0),
        out matches Some(bytes) ==> names(bytes@, values@),
))]
fn key_bytes(values: &[Value]) -> Option<Vec<u8>> {
    let mut bytes: Vec<u8> = Vec::new();
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof_decl! { let ghost mut parts: Seq<Said> = Seq::empty(); }
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof! { assert(bytes@ =~= list_code(parts, 0)) by { reveal(list_code); } }
    let mut at: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(
        invariant
            at <= values.len(),
            at == 0 ==> bytes.len() == 0,
            all_sound(values@),
            parts.len() == at,
            forall|i: int| 0 <= i < parts.len() ==> said_of(#[trigger] parts[i], values@[i]),
            bytes@ == list_code(parts, at as nat),
        decreases values.len() - at,
    ))]
    while at < values.len() {
        let piece = distinct_bytes(&values[at])?;
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof_decl! { let ghost written = bytes@; }
        bytes.extend_from_slice(piece.as_slice());
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! {
            let said = choose|said: Said| #[trigger] said_of(said, values@[at as int]) && piece@ == code(said);
            let longer = parts.push(said);
            list_code_kept(parts, longer, at as nat);
            assert(bytes@ =~= list_code(longer, (at + 1) as nat)) by { reveal(list_code); }
            assert forall|i: int| 0 <= i < longer.len() implies said_of(#[trigger] longer[i], values@[i]) by {
                if i < at { assert(longer[i] == parts[i]); }
            }
            parts = longer;
        }
        at += 1;
    }
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof! { assert(all_said_of(parts, values@)); }
    Some(bytes)
}

/// The key keeps one NaN and each number as it is written.
#[cfg(not(typed_area))]
pub fn group_key(values: Vec<Value>) -> Option<GroupKey> { group_key_with(values, Value::canonical) }

/// The input determines the bytes independently of how the answer presents each column.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    requires
        all_sound(values@),
        forall|v: Value| #[trigger] present.requires((v,)),
    ensures
        values.len() == 0 ==> (out matches Some(key) && key.name().len() == 0),
        out matches Some(key) ==> (
            names(key.name(), values@) && key.thing().len() == values.len()
            && (forall|i: int| 0 <= i < values.len() ==> #[trigger] present.ensures((values@[i],), key.thing()@[i]))
        ),
))]
pub(crate) fn group_key_with<F: Fn(Value) -> Value>(values: Vec<Value>, present: F) -> Option<GroupKey> {
    let bytes = key_bytes(values.as_slice())?;
    let mut held: Vec<Value> = Vec::with_capacity(values.len());
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof_decl! { let ghost all = values@; }
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(iter =>
        invariant
            iter.seq() == all, held.len() == iter.index@,
            forall|v: Value| #[trigger] present.requires((v,)),
            forall|i: int| 0 <= i < held.len() ==> #[trigger] present.ensures((all[i],), held@[i]),
    ))]
    for value in values {
        let shown = present(value);
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! { assert(present.ensures((value,), shown)); }
        held.push(shown);
    }
    Some(Shown::new(held, bytes))
}

/// The key of the one group of a query that groups by nothing.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    ensures names(out.name(), Seq::empty()), out.thing().len() == 0,
))]
pub fn whole_key() -> GroupKey {
    let bytes: Vec<u8> = Vec::new();
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof! {
        assert(all_said_of(Seq::<Said>::empty(), Seq::empty()));
        assert(bytes@ =~= list_code(Seq::<Said>::empty(), 0)) by { reveal(list_code); }
    }
    Shown::new(Vec::new(), bytes)
}

/// What a reader of a stored key needs: its values, from which the bytes follow.
#[cfg(not(typed_area))]
impl serde::Serialize for Shown<Vec<Value>> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> { self.held().serialize(serializer) }
}

#[cfg(not(typed_area))]
impl<'de> serde::Deserialize<'de> for Shown<Vec<Value>> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let values = <Vec<Value> as serde::Deserialize>::deserialize(deserializer)?;
        group_key(values).ok_or_else(|| serde::de::Error::custom("The key of a group has no bytes"))
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use rtdb_schema::model::F64;
    use crate::filter::tuple_expr::compare_values;

    #[test]
    fn a_key_keeps_canonical_nan_and_signed_zero_in_column_order() {
        let nan = Value::Float64(F64(f64::from_bits(0xfff0_0000_0000_0001)));
        let key = group_key(vec![nan, Value::Float64(F64(-0.0))]).unwrap();
        let [Value::Float64(first), Value::Float64(second)] = key.held().as_slice() else { panic!() };
        assert_eq!(first.bits(), 0x7ff8_0000_0000_0000);
        assert_eq!(second.bits(), (-0.0f64).to_bits());
    }

    #[test]
    fn a_key_is_found_by_every_form_of_its_numbers_and_by_no_other_value() {
        let decimal = |unscaled, scale| Value::Decimal { scale, unscaled };
        let float = |number| Value::Float64(F64(number));
        let point = |lat| Value::Point { lon: F64(1.0), lat: F64(lat) };
        let named = |value: Value| Value::Struct([("a".to_owned(), value)].into());
        let values = [
            Value::Null, Value::Bool(true), Value::Int64(5), decimal(5, 0), decimal(500, 2), decimal(501, 2), float(5.0), float(0.0),
            float(-0.0), float(f64::NAN), float(f64::from_bits(0xfff0_0000_0000_0001)), Value::Utf8("5".into()),
            Value::Binary(b"5".to_vec()), Value::Id(b"5".to_vec()), Value::Timestamp(5), Value::List(vec![]),
            Value::List(vec![Value::Int64(5)]), Value::List(vec![decimal(5, 0)]), point(0.0), point(-0.0), point(f64::NAN),
            named(Value::Int64(5)), named(decimal(5, 0)), named(Value::Null),
        ];
        for one in &values {
            for other in &values {
                let ties = compare_values(one, other).is_eq();
                assert_eq!(distinct_bytes(one) == distinct_bytes(other), ties, "{one:?} {other:?}");
                let pair = |value: &Value| group_key(vec![value.clone(), Value::Int64(1)]).unwrap();
                assert_eq!(pair(one) == pair(other), ties, "{one:?} {other:?}");
            }
        }
        let held = group_key(vec![decimal(500, 2)]).unwrap();
        assert_eq!(held.held(), &[decimal(500, 2)]);
        assert_eq!(serde_json::from_str::<GroupKey>(&serde_json::to_string(&held).unwrap()).unwrap().held(), held.held());
        assert_eq!(whole_key(), group_key(vec![]).unwrap());
    }
}
