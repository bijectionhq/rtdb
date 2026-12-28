//! The outer frame of a root object: a format byte, the length of the root bytes in four bytes with the most significant
//! first, the root bytes, and the basis to the end.
//!
//! The first bytes a recovery reads. [`split`] gives back what [`join`] was given, and [`join`] of what it gives back is
//! the object, so an object has one reading and any other bytes are refused. The Verus area `root_frame` proves it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use rtdb_value::big_endian;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Format 1 framed root objects whose names left out the catalog and birth objects that ended with no digest.
/// Format 2 wrote the basis in Logkeeper's form, with a masking position on each checkpoint and a cap on a fork.
/// Format 3 wrote Logkeeper's checkpoint as the basis.
pub(super) const FORMAT: u8 = 4;

/// Why bytes are no root object.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Unframed {
    Truncated,
    Format(u8),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn framed(root: Seq<u8>, basis: Seq<u8>) -> Seq<u8> {
    seq![FORMAT] + big_endian::bytes32(root.len() as u32) + root + basis
}

/// Law ROOT-FRAME-1. Two objects with one frame hold one root and one basis.
pub(super) proof fn one_reading(root: Seq<u8>, basis: Seq<u8>, other: Seq<u8>, beside: Seq<u8>)
    requires root.len() <= u32::MAX, other.len() <= u32::MAX, framed(root, basis) == framed(other, beside),
    ensures root == other, basis == beside,
{
    let (left, right) = (framed(root, basis), framed(other, beside));
    let (n, m) = (root.len() as u32, other.len() as u32);
    assert(left.subrange(1, 5) =~= big_endian::bytes32(n));
    assert(right.subrange(1, 5) =~= big_endian::bytes32(m));
    big_endian::value_bytes32(n);
    big_endian::value_bytes32(m);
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
                && big_endian::value32(bytes@.subrange(1, 5)) == root.len() by {
            assert(bytes@.subrange(1, 5) =~= big_endian::bytes32(root.len() as u32));
            big_endian::value_bytes32(root.len() as u32);
        }
    }
    if bytes.is_empty() { return Err(Unframed::Truncated); }
    if bytes[0] != FORMAT { return Err(Unframed::Format(bytes[0])); }
    if bytes.len() < 5 { return Err(Unframed::Truncated); }
    let n = (bytes[1] as u32) << 24 | (bytes[2] as u32) << 16 | (bytes[3] as u32) << 8 | bytes[4] as u32;
    #[cfg(verus_keep_ghost)]
    proof! { assert(n == big_endian::value32(bytes@.subrange(1, 5))); }
    let rest = &bytes[5..];
    if rest.len() < n as usize { return Err(Unframed::Truncated); }
    let root = &rest[0..n as usize];
    let basis = &rest[n as usize..];
    #[cfg(verus_keep_ghost)]
    proof! {
        let length = bytes@.subrange(1, 5);
        big_endian::bytes_value32(length);
        assert(length.take(4) =~= length);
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
