//! The key range of a comparison with one value.
//!
//! A range stays inside the variant of its value, so an absent value or one of another variant never enters it.

#![allow(unexpected_cfgs)]

use super::bound::successor;
#[cfg(verus_keep_ghost)]
use super::bound::{below_successor, extends, extension_is_not_before, has_successor, successor_spec, within};
use super::field::{Scalar, append_scalar};
#[cfg(verus_keep_ghost)]
use super::field::{Key, code, key, key_before, keys_split, split_extends, split_orders, tag};
#[cfg(verus_keep_ghost)]
use rtdb_scalar::lex;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a stored value compares with the one a range is for.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Comparison {
    Eq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

impl Comparison {
    /// The same comparison read from the other operand: `bound op column` holds exactly when `column op.mirrored() bound` does.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == mirror_of(self),
            forall|held: Key, value: Key| #[trigger] admits(out, held, value) == admits(self, value, held),
    ))]
    pub fn mirrored(self) -> Comparison {
        match self {
            Comparison::Eq => Comparison::Eq,
            Comparison::Lt => Comparison::Gt,
            Comparison::LtEq => Comparison::GtEq,
            Comparison::Gt => Comparison::Lt,
            Comparison::GtEq => Comparison::LtEq,
        }
    }
}

#[cfg(verus_keep_ghost)]
verus! {

/// The same comparison read from the other operand (Lean `Relational.RangeComparison.mirror`, link area
/// `ordered_selection`).
// lean-link: ordered_selection = RTDB.Query.Relational.RangeComparison.mirror
pub open spec fn mirror_of(op: Comparison) -> Comparison {
    match op {
        Comparison::Eq => Comparison::Eq,
        Comparison::Lt => Comparison::Gt,
        Comparison::LtEq => Comparison::GtEq,
        Comparison::Gt => Comparison::Lt,
        Comparison::GtEq => Comparison::LtEq,
    }
}

/// The comparison's answer from where the stored value lies: in the compared value's variant or not, and there equal to
/// it, before it or after it (Lean `Relational.RangeComparison.answers`, link area `ordered_selection`).
// lean-link: ordered_selection = RTDB.Query.Relational.RangeComparison.answers
pub open spec fn answers(op: Comparison, same_variant: bool, equal: bool, before: bool, after: bool) -> bool {
    if same_variant {
        match op {
            Comparison::Eq => equal,
            Comparison::Lt => before,
            Comparison::LtEq => if equal { true } else { before },
            Comparison::Gt => after,
            Comparison::GtEq => if equal { true } else { after },
        }
    } else {
        false
    }
}

/// Whether a stored value is of the compared value's variant and compares with it as asked.
pub open spec fn admits(op: Comparison, held: Key, value: Key) -> bool {
    answers(op, tag(held) == tag(value), held == value, key_before(held, value), key_before(value, held))
}

/// Where a stored key lies against the compared value's key and against its variant.
pub proof fn placed(prefix: Seq<u8>, value: Key, held: Key, tail: Seq<u8>)
    ensures ({
        let at = prefix + code(value);
        let variant = prefix + seq![tag(value)];
        let stored = prefix + code(held) + tail;
        &&& lex::before(stored, at) == key_before(held, value)
        &&& lex::before(stored, successor_spec(at)) == (held == value || key_before(held, value))
        &&& lex::before(stored, variant) == (tag(held) < tag(value))
        &&& lex::before(stored, successor_spec(variant)) == (tag(held) <= tag(value))
        &&& held != value ==> key_before(held, value) == !key_before(value, held)
        &&& held == value ==> !key_before(held, value)
    }),
{
    let at = prefix + code(value);
    let variant = prefix + seq![tag(value)];
    let stored = prefix + code(held) + tail;
    let n = prefix.len() as int;
    has_successor(at, n);
    has_successor(variant, n);
    below_successor(stored, at);
    below_successor(stored, variant);
    if held == value {
        assert(lex::shared(stored, at, at.len() as int));
        extension_is_not_before(stored, at);
        match value {
            Key::Utf8(bytes) => lex::order(bytes, bytes),
            Key::Binary(bytes) => lex::order(bytes, bytes),
            Key::Id(bytes) => lex::order(bytes, bytes),
            _ => {},
        }
    } else {
        let none = Seq::<u8>::empty();
        let i = keys_split(held, value);
        let less = key_before(held, value);
        split_extends(prefix, code(held), tail, code(value), none, i, less);
        assert(prefix + code(value) + none =~= at);
        assert(stored[n + i] != at[n + i]);
        assert(!extends(stored, at));
        split_orders(code(held), code(value), i, less);
        let j = keys_split(value, held);
        split_orders(code(value), code(held), j, key_before(value, held));
    }
    assert(stored[n] == tag(held));
    assert(variant[n] == tag(value));
    if tag(held) == tag(value) {
        assert(lex::shared(stored, variant, n + 1));
        extension_is_not_before(stored, variant);
    } else {
        assert(lex::shared(stored, variant, n));
        lex::first_difference(stored, variant, n);
        assert(!extends(stored, variant));
    }
}

}

/// The keys after `prefix` whose next value compares with `value` as asked, whatever follows that value.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forall|held: Key, tail: Seq<u8>| #[trigger] within(out, prefix@ + code(held) + tail) == admits(op, held, key(value)),
))]
pub fn compared_range(prefix: &[u8], op: Comparison, value: Scalar<'_>) -> (Vec<u8>, Vec<u8>) {
    let mut at = Vec::new();
    at.extend_from_slice(prefix);
    append_scalar(value, &mut at);
    let mut variant = Vec::new();
    variant.extend_from_slice(prefix);
    variant.push(at[prefix.len()]);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(at@ =~= prefix@ + code(key(value)));
        assert(variant@ =~= prefix@ + seq![tag(key(value))]);
        assert forall|held: Key, tail: Seq<u8>| ({
            let stored = #[trigger] (prefix@ + code(held) + tail);
            &&& lex::before(stored, at@) == key_before(held, key(value))
            &&& lex::before(stored, successor_spec(at@)) == (held == key(value) || key_before(held, key(value)))
            &&& lex::before(stored, variant@) == (tag(held) < tag(key(value)))
            &&& lex::before(stored, successor_spec(variant@)) == (tag(held) <= tag(key(value)))
            &&& held != key(value) ==> key_before(held, key(value)) == !key_before(key(value), held)
            &&& held == key(value) ==> !key_before(held, key(value))
        }) by {
            placed(prefix@, key(value), held, tail);
        }
    }
    match op {
        Comparison::Eq => { let end = successor(&at); (at, end) }
        Comparison::Lt => (variant, at),
        Comparison::LtEq => (variant, successor(&at)),
        Comparison::Gt => (successor(&at), successor(&variant)),
        Comparison::GtEq => (at, successor(&variant)),
    }
}
