//! Shared predicates for row values and column buffers.
//! Both use the same byte-order contract as the index keys.

#![allow(unexpected_cfgs)]

use rtdb_value::lex_native;
use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (left@ == right@),
))]
pub(super) fn same_bytes(left: &[u8], right: &[u8]) -> bool {
    left.len() == right.len() && matches!(lex_native::compare(left, right), Ordering::Equal)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (prefix@.len() <= bytes@.len() && bytes@.subrange(0, prefix@.len() as int) == prefix@),
))]
pub(super) fn bytes_begin(bytes: &[u8], prefix: &[u8]) -> bool {
    if prefix.len() > bytes.len() { return false; }
    let (head, _) = bytes.split_at(prefix.len());
    #[cfg(verus_keep_ghost)]
    proof! { assert(head@ =~= bytes@.subrange(0, prefix@.len() as int)); }
    same_bytes(head, prefix)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_prefixes_and_whole_units_agree_with_slices() {
        let cases: &[&[u8]] = &[b"", b"\x00", b"\x00\xff", b"\x00\xff\x01", b"\x00\xfe", b"\xff"];
        for &bytes in cases {
            for &prefix in cases {
                assert_eq!(bytes_begin(bytes, prefix), bytes.starts_with(prefix));
                assert_eq!(same_bytes(bytes, prefix), bytes == prefix);
            }
        }
    }
}
