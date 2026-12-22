//! The outer frame of a root object: a format byte, the length of the root bytes in four bytes with the most significant
//! first, the root bytes, and the basis to the end.
//!
//! The first bytes a recovery reads. [`split`] gives back what [`join`] was given, and [`join`] of what it gives back is
//! the object, so an object has one reading and any other bytes are refused. The Verus area `root_frame` proves it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Format 1 framed root objects whose names left out the catalog and birth objects that ended with no digest.
pub(super) const FORMAT: u8 = 2;

/// Why bytes are no root object.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Unframed {
    Truncated,
    Format(u8),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn word(n: u32) -> Seq<u8> {
    seq![(n >> 24u32) as u8, (n >> 16u32) as u8, (n >> 8u32) as u8, n as u8]
}

pub(super) open spec fn number(a: u8, b: u8, c: u8, d: u8) -> u32 {
    ((a as u32) << 24u32) | ((b as u32) << 16u32) | ((c as u32) << 8u32) | d as u32
}

pub(super) open spec fn framed(root: Seq<u8>, basis: Seq<u8>) -> Seq<u8> {
    seq![FORMAT] + word(root.len() as u32) + root + basis
}

pub(super) proof fn number_of_word(n: u32)
    ensures number((n >> 24u32) as u8, (n >> 16u32) as u8, (n >> 8u32) as u8, n as u8) == n,
{
    assert(((((n >> 24u32) as u8 as u32) << 24u32) | (((n >> 16u32) as u8 as u32) << 16u32)
        | (((n >> 8u32) as u8 as u32) << 8u32) | (n as u8 as u32)) == n) by (bit_vector);
}

pub(super) proof fn word_of_number(a: u8, b: u8, c: u8, d: u8)
    ensures word(number(a, b, c, d)) == seq![a, b, c, d],
{
    let n = number(a, b, c, d);
    assert((n >> 24u32) as u8 == a && (n >> 16u32) as u8 == b && (n >> 8u32) as u8 == c && n as u8 == d) by (bit_vector)
        requires n == (((a as u32) << 24u32) | ((b as u32) << 16u32) | ((c as u32) << 8u32) | d as u32);
    assert(word(n) =~= seq![a, b, c, d]);
}

/// Law ROOT-FRAME-1. Two objects with one frame hold one root and one basis.
pub(super) proof fn one_reading(root: Seq<u8>, basis: Seq<u8>, other: Seq<u8>, beside: Seq<u8>)
    requires root.len() <= u32::MAX, other.len() <= u32::MAX, framed(root, basis) == framed(other, beside),
    ensures root == other, basis == beside,
{
    let (left, right) = (framed(root, basis), framed(other, beside));
    let (n, m) = (root.len() as u32, other.len() as u32);
    assert(left.subrange(1, 5) =~= word(n));
    assert(right.subrange(1, 5) =~= word(m));
    number_of_word(n);
    number_of_word(m);
    assert(word(n)[0] == word(m)[0] && word(n)[1] == word(m)[1] && word(n)[2] == word(m)[2] && word(n)[3] == word(m)[3]);
    assert(n == m);
    assert(left.subrange(5, 5 + root.len() as int) =~= root);
    assert(right.subrange(5, 5 + other.len() as int) =~= other);
    assert(left.skip(5 + root.len() as int) =~= basis);
    assert(right.skip(5 + other.len() as int) =~= beside);
}

}

/// The object that holds `root` beside `basis`. None for a root its length word cannot count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (root@.len() <= u32::MAX),
    out matches Some(bytes) ==> bytes@ == framed(root@, basis@),
))]
pub(super) fn join(root: &[u8], basis: &[u8]) -> Option<Vec<u8>> {
    if root.len() > u32::MAX as usize { return None; }
    let n = root.len() as u32;
    let head = [FORMAT, (n >> 24) as u8, (n >> 16) as u8, (n >> 8) as u8, n as u8];
    let mut bytes = Vec::with_capacity(5);
    bytes.extend_from_slice(&head);
    bytes.extend_from_slice(root);
    bytes.extend_from_slice(basis);
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= framed(root@, basis@)); }
    Some(bytes)
}

/// The root and basis bytes of an object.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok((root, basis)) ==> root@.len() <= u32::MAX && bytes@ == framed(root@, basis@),
    out is Err ==> forall|root: Seq<u8>, basis: Seq<u8>| root.len() <= u32::MAX ==> bytes@ != #[trigger] framed(root, basis),
))]
pub(super) fn split(bytes: &[u8]) -> Result<(&[u8], &[u8]), Unframed> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|root: Seq<u8>, basis: Seq<u8>| root.len() <= u32::MAX && bytes@ == #[trigger] framed(root, basis)
            implies bytes@.len() >= 5 + root.len() && bytes@[0] == FORMAT
                && number(bytes@[1], bytes@[2], bytes@[3], bytes@[4]) == root.len() by {
            number_of_word(root.len() as u32);
        }
    }
    if bytes.is_empty() { return Err(Unframed::Truncated); }
    if bytes[0] != FORMAT { return Err(Unframed::Format(bytes[0])); }
    if bytes.len() < 5 { return Err(Unframed::Truncated); }
    let n = (bytes[1] as u32) << 24 | (bytes[2] as u32) << 16 | (bytes[3] as u32) << 8 | bytes[4] as u32;
    let rest = &bytes[5..];
    if rest.len() < n as usize { return Err(Unframed::Truncated); }
    let root = &rest[0..n as usize];
    let basis = &rest[n as usize..];
    #[cfg(verus_keep_ghost)]
    proof! {
        word_of_number(bytes@[1], bytes@[2], bytes@[3], bytes@[4]);
        assert(bytes@ =~= framed(root@, basis@));
    }
    Ok((root, basis))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_object_reads_back_and_no_shortened_or_foreign_one_does() {
        for root in [&b""[..], b"r", &[7; 300]] {
            for basis in [&b""[..], b"basis"] {
                let object = join(root, basis).unwrap();
                assert_eq!(split(&object), Ok((root, basis)));
                for end in 0..5 + root.len() {
                    assert_eq!(split(&object[..end]), Err(Unframed::Truncated), "{end}");
                }
                let mut other = object.clone();
                other[0] = FORMAT + 1;
                assert_eq!(split(&other), Err(Unframed::Format(FORMAT + 1)));
            }
        }
        assert_eq!(join(&[7; 0x0102], b"").unwrap()[..5], [FORMAT, 0, 0, 1, 2]);
    }
}
