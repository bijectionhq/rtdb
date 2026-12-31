//! The standard library's order of texts: `String` and `str` compare as their UTF-8 bytes do.
//!
//! One thing is trusted, [`texts_compare_by_their_bytes`], which the library documents for `Ord for str` ("ordered
//! lexicographically by their byte values") and `String` takes over. That this order is lawful, that only equal texts compare
//! equal, and that a `String` found by `str` compares as itself is proved from it. A proof that needs an ordered set or map
//! of texts calls [`texts_are_ordered`]. `verification/verus/text_lookup` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use crate::lex::{before, order, transitive};
#[cfg(verus_keep_ghost)]
use core::cmp::Ordering;
#[cfg(verus_keep_ghost)]
use vstd::{
    laws_cmp::{obeys_cmp, obeys_cmp_ord, obeys_cmp_partial_ord, obeys_partial_cmp_spec_properties},
    laws_eq::{obeys_eq, obeys_eq_spec_properties},
    prelude::*,
    std_specs::{borrow::axiom_string_borrow, cmp::{OrdSpec, PartialEqSpec, PartialOrdSpec, borrowed_key_ordering_matches}},
    utf8::{encode_utf8, encode_utf8_decode_utf8},
};

#[cfg(verus_keep_ghost)]
verus! {

/// The order of two texts by their bytes.
pub open spec fn text_order(a: Seq<char>, b: Seq<char>) -> Ordering {
    if before(encode_utf8(a), encode_utf8(b)) {
        Ordering::Less
    } else if before(encode_utf8(b), encode_utf8(a)) {
        Ordering::Greater
    } else {
        Ordering::Equal
    }
}

/// TRUSTED: the comparisons of `String` and of `str` are the lexicographic comparison of their bytes.
/// <https://doc.rust-lang.org/std/primitive.str.html#impl-Ord-for-str>
// TRUST: `verification/rtdb/TRACE.md`, "The library compares `String` and `str` lexicographically by their bytes". No proof
// stands behind this body.
#[verifier::external_body]
pub proof fn texts_compare_by_their_bytes()
    ensures
        <String as OrdSpec>::obeys_cmp_spec(),
        <String as PartialOrdSpec<String>>::obeys_partial_cmp_spec(),
        forall|a: String, b: String| #[trigger] <String as OrdSpec>::cmp_spec(&a, &b) == text_order(a@, b@),
        forall|a: String, b: String| #[trigger] <String as PartialOrdSpec<String>>::partial_cmp_spec(&a, &b) == Some(text_order(a@, b@)),
        <str as OrdSpec>::obeys_cmp_spec(),
        <str as PartialOrdSpec<str>>::obeys_partial_cmp_spec(),
        forall|a: &str, b: &str| #[trigger] <str as OrdSpec>::cmp_spec(a, b) == text_order(a@, b@),
        forall|a: &str, b: &str| #[trigger] <str as PartialOrdSpec<str>>::partial_cmp_spec(a, b) == Some(text_order(a@, b@)),
{
}

/// Only a text is equal to itself, and the two directions of a comparison agree.
pub proof fn two_texts(a: Seq<char>, b: Seq<char>)
    ensures
        text_order(a, b) == Ordering::Equal <==> a == b,
        text_order(a, b) == Ordering::Less <==> text_order(b, a) == Ordering::Greater,
{
    order(encode_utf8(a), encode_utf8(b));
    encode_utf8_decode_utf8(a);
    encode_utf8_decode_utf8(b);
}

pub proof fn three_texts(a: Seq<char>, b: Seq<char>, c: Seq<char>)
    requires text_order(a, b) == Ordering::Less, text_order(b, c) == Ordering::Less,
    ensures text_order(a, c) == Ordering::Less,
{
    transitive(encode_utf8(a), encode_utf8(b), encode_utf8(c));
}

/// A type that shows a text and compares by it has a lawful order.
pub proof fn lawful<T: Ord + View<V = Seq<char>>>()
    requires
        T::obeys_eq_spec(), T::obeys_partial_cmp_spec(), T::obeys_cmp_spec(),
        forall|x: T, y: T| #[trigger] x.eq_spec(&y) == (x@ == y@),
        forall|x: T, y: T| #[trigger] x.partial_cmp_spec(&y) == Some(text_order(x@, y@)),
        forall|x: T, y: T| #[trigger] x.cmp_spec(&y) == text_order(x@, y@),
    ensures obeys_cmp::<T>(),
{
    reveal(obeys_eq_spec_properties);
    reveal(obeys_partial_cmp_spec_properties);
    reveal(obeys_cmp_partial_ord);
    reveal(obeys_cmp_ord);
    assert(obeys_eq_spec_properties::<T>());
    assert(obeys_eq::<T>());
    assert forall|x: T, y: T| #[trigger] x.partial_cmp_spec(&y) == Some(Ordering::Equal) <==> x.eq_spec(&y) by {
        two_texts(x@, y@);
    }
    assert forall|x: T, y: T| #[trigger] x.partial_cmp_spec(&y) == Some(Ordering::Less)
        <==> y.partial_cmp_spec(&x) == Some(Ordering::Greater) by {
        two_texts(x@, y@);
    }
    assert forall|x: T, y: T, z: T|
        x.partial_cmp_spec(&y) == Some(Ordering::Less) && #[trigger] y.partial_cmp_spec(&z) == Some(Ordering::Less)
        implies #[trigger] x.partial_cmp_spec(&z) == Some(Ordering::Less) by {
        three_texts(x@, y@, z@);
    }
    assert forall|x: T, y: T, z: T|
        x.partial_cmp_spec(&y) == Some(Ordering::Greater) && #[trigger] y.partial_cmp_spec(&z) == Some(Ordering::Greater)
        implies #[trigger] x.partial_cmp_spec(&z) == Some(Ordering::Greater) by {
        two_texts(y@, x@);
        two_texts(z@, y@);
        three_texts(z@, y@, x@);
        two_texts(z@, x@);
    }
    assert(obeys_partial_cmp_spec_properties::<T>());
    assert(obeys_cmp_partial_ord::<T>()) by {
        assert forall|x: T, y: T| x.eq_spec(&y) <==> x.partial_cmp_spec(&y) == Some(Ordering::Equal) by { two_texts(x@, y@); }
    }
    assert(obeys_cmp_ord::<T>());
}

/// What an ordered set or map of texts needs, also where it is asked by `&str`.
pub proof fn texts_are_ordered()
    ensures
        obeys_cmp::<String>(),
        obeys_cmp::<&str>(),
        borrowed_key_ordering_matches::<String, str>(),
        forall|a: String, b: String| (#[trigger] a.cmp_spec(&b) == Ordering::Equal) <==> a@ == b@,
        forall|a: &str, b: &str| (#[trigger] <str as OrdSpec>::cmp_spec(a, b) == Ordering::Equal) <==> a@ == b@,
{
    texts_compare_by_their_bytes();
    lawful::<String>();
    lawful::<&str>();
    assert forall|a: String, b: String| (#[trigger] a.cmp_spec(&b) == Ordering::Equal) <==> a@ == b@ by { two_texts(a@, b@); }
    assert forall|a: &str, b: &str| (#[trigger] <str as OrdSpec>::cmp_spec(a, b) == Ordering::Equal) <==> a@ == b@ by {
        two_texts(a@, b@);
    }
    assert(borrowed_key_ordering_matches::<String, str>()) by {
        broadcast use axiom_string_borrow;
    }
}

}

#[cfg(test)]
mod tests {
    use std::borrow::Borrow;

    /// The trusted sentence of this file, over the texts where another order would show.
    #[test]
    fn the_library_orders_texts_by_their_bytes() {
        let texts = [
            "", "\0", "\0\0", "\0a", "a", "a\0", "a\0b", "aa", "ab", "b", "B", "Z", "z", "~", "\u{7f}", "\u{80}", "\u{e9}", "e\u{301}",
            "\u{7ff}", "\u{800}", "\u{d7ff}", "\u{e000}", "\u{ffff}", "\u{10000}", "\u{10ffff}", "a\u{ffff}", "a\u{10000}", "a\u{10000}b",
        ];
        for left in texts {
            for right in texts {
                let bytes = crate::lex::compare(left.as_bytes(), right.as_bytes());
                let (a, b) = (left.to_owned(), right.to_owned());
                let (shown_a, shown_b): (&str, &str) = (a.borrow(), b.borrow());
                assert_eq!(left.cmp(right), bytes, "{left:?} {right:?}");
                assert_eq!(left.partial_cmp(right), Some(bytes), "{left:?} {right:?}");
                assert_eq!(a.cmp(&b), bytes, "{left:?} {right:?}");
                assert_eq!(a.partial_cmp(&b), Some(bytes), "{left:?} {right:?}");
                assert_eq!(shown_a.cmp(shown_b), bytes, "{left:?} {right:?}");
            }
        }
    }
}
