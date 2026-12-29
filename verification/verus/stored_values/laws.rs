// What a reader of a stored value learns of the value that was written.
//
// Left open: `typed.rs` refuses a value that is left out, and turns a lack into the refusal of a record.

use rtdb_tx_contract::proto::{typed_value::Kind, TypedValue};
use crate::signed_bytes::one_number;
use crate::stored_values::*;
use rtdb_schema::model::Value;
use vstd::prelude::*;

verus! {

/// Two values that a program cannot tell apart: the same bits, bytes and texts, down to the fields under one name.
#[verifier::opaque]
pub open spec fn alike(a: Value, b: Value) -> bool
    decreases a,
{
    match (a, b) {
        (Value::Binary(x), Value::Binary(y)) => x@ == y@,
        (Value::Id(x), Value::Id(y)) => x@ == y@,
        (Value::Geometry(x), Value::Geometry(y)) => x@ == y@,
        (Value::Vector(x), Value::Vector(y)) => {
            &&& x.len() == y.len()
            &&& forall|i: int| 0 <= i < x.len() ==> (#[trigger] x[i]).word() == y[i].word()
        },
        (Value::List(x), Value::List(y)) => {
            &&& x.len() == y.len()
            &&& forall|i: int| 0 <= i < x.len() ==> alike(#[trigger] x[i], y[i])
        },
        (Value::Struct(x), Value::Struct(y)) => {
            &&& forall|name: String| #[trigger] y@.contains_key(name) ==> x@.contains_key(name)
            &&& forall|name: String| #[trigger] x@.contains_key(name) ==> y@.contains_key(name) && alike(x@[name], y@[name])
        },
        _ => a == b,
    }
}

/// A stored value means one value.
pub(crate) proof fn a_stored_value_means_one(message: TypedValue, a: Value, b: Value)
    requires says(message, a), says(message, b),
    ensures alike(a, b),
    decreases message,
{
    reveal(says);
    reveal(alike);
    match (message.kind, a, b) {
        (Some(Kind::Decimal(_)), Value::Decimal { scale: _, unscaled: x }, Value::Decimal { scale: _, unscaled: y }) => {
            one_number(x, y);
        },
        (Some(Kind::Vector(stored)), Value::Vector(x), Value::Vector(y)) => {
            assert forall|i: int| 0 <= i < x.len() implies (#[trigger] x[i]).word() == y[i].word() by {
                assert(stored.components[i] == x[i].word());
            }
        },
        (Some(Kind::List(stored)), Value::List(x), Value::List(y)) => {
            assert forall|i: int| 0 <= i < x.len() implies alike(#[trigger] x[i], y[i]) by {
                assert(says(stored.values[i], x[i]) && says(stored.values[i], y[i]));
                a_stored_value_means_one(stored.values[i], x[i], y[i]);
            }
        },
        (Some(Kind::Struct(stored)), Value::Struct(x), Value::Struct(y)) => {
            assert forall|name: String| #[trigger] y@.contains_key(name) implies x@.contains_key(name) by {
                let i = choose|i: int| 0 <= i < stored.fields.len() && (#[trigger] stored.fields[i]).name == Some(name);
                assert(x@.contains_key(stored.fields[i].name->0));
            }
            assert forall|name: String| #[trigger] x@.contains_key(name) implies
                y@.contains_key(name) && alike(x@[name], y@[name]) by {
                let i = choose|i: int| 0 <= i < stored.fields.len() && (#[trigger] stored.fields[i]).name == Some(name);
                let field = stored.fields[i];
                assert(y@.contains_key(field.name->0));
                assert(says(field.value->0, x@[name]) && says(field.value->0, y@[name]));
                a_stored_value_means_one(field.value->0, x@[name], y@[name]);
            }
        },
        _ => {},
    }
}

/// A value that a column may hold is read as it was written, and never refused.
pub(crate) fn a_value_comes_back(held: &Value) -> (out: Option<Value>)
    requires fits(*held),
    ensures out matches Some(read) && alike(*held, read) && fits(read),
{
    let stored = value(held);
    let ghost written = stored;
    match value_said(stored) {
        Ok(read) => {
            proof { a_stored_value_means_one(written, *held, read); }
            Some(read)
        },
        Err(_) => None,
    }
}

/// A value that was read is written again. So the premise of the writer holds of whatever a reader answers.
pub(crate) fn a_read_value_is_written_again(stored: TypedValue) -> (out: Option<TypedValue>)
    ensures out matches Some(again) ==> exists|read: Value| #[trigger] says(stored, read) && says(again, read),
{
    match value_said(stored) {
        Ok(read) => Some(value(&read)),
        Err(_) => None,
    }
}

}
