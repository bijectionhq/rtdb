//! The standard library's order of byte strings, for ordered sets and maps whose key is `[u8; N]`, `Vec<u8>` or `&[u8]`.
//!
//! One thing is trusted, [`byte_strings_compare_lexicographically`]. That this order is lawful, and that only equal bytes
//! compare equal, is proved from it. A proof that needs an ordered set or map of such keys calls [`arrays_are_ordered`] or
//! [`byte_strings_are_ordered`]. A key type of our own that compares by its bytes calls [`lawful_by`]. A function that
//! compares two keys itself takes [`crate::lex::compare`] or [`crate::lex_native::compare`] and needs nothing from here.
//!
//! `verification/verus/byte_keys` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use crate::lex::{before, order, transitive};
#[cfg(verus_keep_ghost)]
use core::cmp::Ordering;
#[cfg(verus_keep_ghost)]
use vstd::{
    laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq, obeys_cmp_ord, obeys_cmp_partial_ord, obeys_partial_cmp_spec_properties},
    laws_eq::{obeys_eq, obeys_eq_spec_properties},
    prelude::*,
    std_specs::cmp::{OrdSpec, PartialEqSpec, PartialOrdSpec},
};

#[cfg(verus_keep_ghost)]
verus! {

/// The order of two byte strings: the first different byte decides, and a proper prefix is less.
pub open spec fn byte_order(a: Seq<u8>, b: Seq<u8>) -> Ordering {
    if before(a, b) {
        Ordering::Less
    } else if before(b, a) {
        Ordering::Greater
    } else {
        Ordering::Equal
    }
}

/// TRUSTED: the standard library compares two byte strings (`[u8]`, `[u8; N]`, `Vec<u8>`) lexicographically: the first
/// different byte decides, and a proper prefix is less.
/// <https://doc.rust-lang.org/std/cmp/trait.Ord.html#lexicographical-comparison>
///
/// Read in the library of Rust 1.100.0 (`0ef1bc386059`), which production and Verus use. For `u8` the order of a slice is
/// `core/src/slice/cmp.rs`, `impl SliceOrd for A where A: UnsignedBytewiseOrd`:
///
/// ```text
/// let diff = left.len() as isize - right.len() as isize;
/// let len = if left.len() < right.len() { left.len() } else { right.len() };
/// let mut order = unsafe { compare_bytes(left, right, len) as isize };
/// if order == 0 { order = diff; }
/// order.cmp(&0)
/// ```
///
/// `compare_bytes` is `memcmp`, which compares unsigned bytes. The orders of `[u8; N]` (`core/src/array/mod.rs`) and of
/// `Vec<u8>` (`alloc/src/vec/mod.rs`) call the slice's.
// TRUST: `verification/rtdb/TRACE.md`, "The library compares two byte strings". No proof stands behind this body.
#[verifier::external_body]
pub proof fn byte_strings_compare_lexicographically<const N: usize>()
    ensures
        <[u8] as OrdSpec>::obeys_cmp_spec(),
        <[u8] as PartialOrdSpec<[u8]>>::obeys_partial_cmp_spec(),
        forall|a: &[u8], b: &[u8]| #[trigger] <[u8] as OrdSpec>::cmp_spec(a, b) == byte_order(a@, b@),
        forall|a: &[u8], b: &[u8]| #[trigger] <[u8] as PartialOrdSpec<[u8]>>::partial_cmp_spec(a, b) == Some(byte_order(a@, b@)),
        <[u8; N] as OrdSpec>::obeys_cmp_spec(),
        <[u8; N] as PartialOrdSpec<[u8; N]>>::obeys_partial_cmp_spec(),
        forall|a: [u8; N], b: [u8; N]| #[trigger] <[u8; N] as OrdSpec>::cmp_spec(&a, &b) == byte_order(a@, b@),
        forall|a: [u8; N], b: [u8; N]| #[trigger] <[u8; N] as PartialOrdSpec<[u8; N]>>::partial_cmp_spec(&a, &b) == Some(byte_order(a@, b@)),
        <Vec<u8> as OrdSpec>::obeys_cmp_spec(),
        <Vec<u8> as PartialOrdSpec<Vec<u8>>>::obeys_partial_cmp_spec(),
        forall|a: Vec<u8>, b: Vec<u8>| #[trigger] <Vec<u8> as OrdSpec>::cmp_spec(&a, &b) == byte_order(a@, b@),
        forall|a: Vec<u8>, b: Vec<u8>| #[trigger] <Vec<u8> as PartialOrdSpec<Vec<u8>>>::partial_cmp_spec(&a, &b) == Some(byte_order(a@, b@)),
{
}

/// Only equal byte strings compare equal, and the two directions of a comparison agree.
pub proof fn two_byte_strings(a: Seq<u8>, b: Seq<u8>)
    ensures
        byte_order(a, b) == Ordering::Equal <==> a == b,
        byte_order(a, b) == Ordering::Less <==> byte_order(b, a) == Ordering::Greater,
{
    order(a, b);
}

pub proof fn three_byte_strings(a: Seq<u8>, b: Seq<u8>, c: Seq<u8>)
    requires byte_order(a, b) == Ordering::Less, byte_order(b, c) == Ordering::Less,
    ensures byte_order(a, c) == Ordering::Less,
{
    transitive(a, b, c);
}

/// Every comparison of two keys answers as the comparison of the bytes that they show.
pub open spec fn compares_by<K: Ord>(shown: spec_fn(K) -> Seq<u8>) -> bool {
    &&& K::obeys_eq_spec() && K::obeys_partial_cmp_spec() && K::obeys_cmp_spec()
    &&& forall|x: K, y: K| #[trigger] x.eq_spec(&y) == (shown(x) == shown(y))
    &&& forall|x: K, y: K| #[trigger] x.partial_cmp_spec(&y) == Some(byte_order(shown(x), shown(y)))
    &&& forall|x: K, y: K| #[trigger] x.cmp_spec(&y) == byte_order(shown(x), shown(y))
}

/// A key that compares by the bytes it shows has a lawful order, and keys that compare equal show the same bytes.
pub proof fn lawful_by<K: Ord>(shown: spec_fn(K) -> Seq<u8>)
    requires compares_by(shown),
    ensures
        obeys_cmp::<K>(),
        forall|x: K, y: K| (#[trigger] x.cmp_spec(&y) == Ordering::Equal) <==> shown(x) == shown(y),
{
    reveal(obeys_eq_spec_properties);
    reveal(obeys_partial_cmp_spec_properties);
    reveal(obeys_cmp_partial_ord);
    reveal(obeys_cmp_ord);
    assert(obeys_eq_spec_properties::<K>());
    assert(obeys_eq::<K>());
    assert forall|x: K, y: K| (#[trigger] x.cmp_spec(&y) == Ordering::Equal) <==> shown(x) == shown(y) by {
        two_byte_strings(shown(x), shown(y));
    }
    assert forall|x: K, y: K| #[trigger] x.partial_cmp_spec(&y) == Some(Ordering::Equal) <==> x.eq_spec(&y) by {
        two_byte_strings(shown(x), shown(y));
    }
    assert forall|x: K, y: K| #[trigger] x.partial_cmp_spec(&y) == Some(Ordering::Less)
        <==> y.partial_cmp_spec(&x) == Some(Ordering::Greater) by {
        two_byte_strings(shown(x), shown(y));
    }
    assert forall|x: K, y: K, z: K|
        x.partial_cmp_spec(&y) == Some(Ordering::Less) && #[trigger] y.partial_cmp_spec(&z) == Some(Ordering::Less)
        implies #[trigger] x.partial_cmp_spec(&z) == Some(Ordering::Less) by {
        three_byte_strings(shown(x), shown(y), shown(z));
    }
    assert forall|x: K, y: K, z: K|
        x.partial_cmp_spec(&y) == Some(Ordering::Greater) && #[trigger] y.partial_cmp_spec(&z) == Some(Ordering::Greater)
        implies #[trigger] x.partial_cmp_spec(&z) == Some(Ordering::Greater) by {
        two_byte_strings(shown(y), shown(x));
        two_byte_strings(shown(z), shown(y));
        three_byte_strings(shown(z), shown(y), shown(x));
        two_byte_strings(shown(z), shown(x));
    }
    assert(obeys_partial_cmp_spec_properties::<K>());
    assert(obeys_cmp_partial_ord::<K>()) by {
        assert forall|x: K, y: K| x.eq_spec(&y) <==> x.partial_cmp_spec(&y) == Some(Ordering::Equal) by {
            two_byte_strings(shown(x), shown(y));
        }
    }
    assert(obeys_cmp_ord::<K>());
}

/// What an ordered set or map keyed by `[u8; N]` needs. Two arrays that compare equal are one array.
pub proof fn arrays_are_ordered<const N: usize>()
    ensures
        obeys_cmp::<[u8; N]>(),
        obeys_cmp_concrete_eq::<[u8; N]>(),
{
    byte_strings_compare_lexicographically::<N>();
    let shown = |key: [u8; N]| key@;
    assert forall|x: [u8; N], y: [u8; N]| #[trigger] <[u8; N] as PartialEqSpec<[u8; N]>>::eq_spec(&x, &y) == (shown(x) == shown(y)) by {
        if <[u8; N] as PartialEqSpec<[u8; N]>>::eq_spec(&x, &y) {
            assert forall|i: int| 0 <= i < N implies x@[i] == y@[i] by {
                assert(<u8 as PartialEqSpec<u8>>::eq_spec(&x@[i], &y@[i]));
            }
            assert(x@ =~= y@);
        }
    }
    lawful_by::<[u8; N]>(shown);
    assert forall|a: [u8; N], b: [u8; N]| (#[trigger] a.cmp_spec(&b) == Ordering::Equal) <==> a == b by {
        if a@ == b@ { assert(a =~= b); }
    }
}

/// What an ordered set or map of byte strings needs. Two strings that compare equal hold the same bytes.
pub proof fn byte_strings_are_ordered()
    ensures
        obeys_cmp::<Vec<u8>>(),
        obeys_cmp::<&[u8]>(),
        forall|a: Vec<u8>, b: Vec<u8>| (#[trigger] a.cmp_spec(&b) == Ordering::Equal) <==> a@ == b@,
        forall|a: &[u8], b: &[u8]| (#[trigger] <[u8] as OrdSpec>::cmp_spec(a, b) == Ordering::Equal) <==> a@ == b@,
{
    byte_strings_compare_lexicographically::<0>();
    let held = |key: Vec<u8>| key@;
    assert forall|x: Vec<u8>, y: Vec<u8>| #[trigger] <Vec<u8> as PartialEqSpec<Vec<u8>>>::eq_spec(&x, &y) == (held(x) == held(y)) by {
        if <Vec<u8> as PartialEqSpec<Vec<u8>>>::eq_spec(&x, &y) {
            assert forall|i: int| 0 <= i < x@.len() implies x@[i] == y@[i] by {
                assert(<u8 as PartialEqSpec<u8>>::eq_spec(&x[i], &y[i]));
            }
            assert(x@ =~= y@);
        }
    }
    lawful_by::<Vec<u8>>(held);
    let lent = |key: &[u8]| key@;
    assert forall|x: &[u8], y: &[u8]| #[trigger] <&[u8] as PartialEqSpec<&[u8]>>::eq_spec(&x, &y) == (lent(x) == lent(y)) by {
        if <[u8] as PartialEqSpec<[u8]>>::eq_spec(x, y) {
            assert forall|i: int| 0 <= i < x@.len() implies x@[i] == y@[i] by {
                assert(<u8 as PartialEqSpec<u8>>::eq_spec(&x@[i], &y@[i]));
            }
            assert(x@ =~= y@);
        }
    }
    lawful_by::<&[u8]>(lent);
    assert forall|a: &[u8], b: &[u8]| (#[trigger] <[u8] as OrdSpec>::cmp_spec(a, b) == Ordering::Equal) <==> a@ == b@ by {
        two_byte_strings(a@, b@);
    }
}

}

#[cfg(test)]
mod tests {
    use crate::lex;

    /// The bytes where another order would show: a signed comparison fails at `0x80` and `0xff`.
    const BYTES: [u8; 4] = [0x00, 0x7f, 0x80, 0xff];

    /// Strings of `length` bytes that differ in the first byte alone, in the last alone, or not at all.
    fn strings(length: usize) -> Vec<Vec<u8>> {
        let mut out = vec![vec![0x7f; length]];
        if length > 0 {
            for at in [0, length - 1] {
                for byte in BYTES {
                    let mut string = vec![0x7f; length];
                    string[at] = byte;
                    out.push(string);
                }
            }
        }
        out
    }

    fn arrays_follow_the_bytes<const N: usize>() {
        let arrays: Vec<[u8; N]> = strings(N).into_iter().map(|string| string.try_into().unwrap()).collect();
        for left in &arrays {
            for right in &arrays {
                let order = lex::compare(left, right);
                assert_eq!((left.cmp(right), left.partial_cmp(right)), (order, Some(order)), "{left:?} {right:?}");
            }
        }
    }

    /// The trusted sentence of this file, over every pair. Shorter strings are prefixes of longer ones here.
    #[test]
    fn the_library_orders_byte_strings_by_their_bytes() {
        let strings: Vec<_> = [0, 1, 16, 32, 33].into_iter().flat_map(strings).collect();
        for left in &strings {
            for right in &strings {
                let order = lex::compare(left, right);
                assert_eq!((left.cmp(right), left.partial_cmp(right)), (order, Some(order)), "{left:?} {right:?}");
                let (left, right) = (left.as_slice(), right.as_slice());
                assert_eq!((left.cmp(right), left.partial_cmp(right)), (order, Some(order)), "{left:?} {right:?}");
            }
        }
        arrays_follow_the_bytes::<0>();
        arrays_follow_the_bytes::<1>();
        arrays_follow_the_bytes::<16>();
        arrays_follow_the_bytes::<32>();
        arrays_follow_the_bytes::<33>();
    }
}
