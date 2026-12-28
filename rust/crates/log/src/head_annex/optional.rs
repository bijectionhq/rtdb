//! The optional fixed-width fields of a head annex.
//! A tag stands before each value, and the bytes of the next field stay untouched.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::field;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn tagged<const N: usize>(value: Option<[u8; N]>) -> Seq<u8> {
    match value {
        None => seq![0u8],
        Some(bytes) => seq![1u8] + bytes@,
    }
}

}

/// A tag of one requires a complete field, and no other nonzero tag is valid.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (*old(input))@.len() > 0 && (
            (*old(input))@[0] == 0 || ((*old(input))@[0] == 1 && (*old(input))@.len() > N)
        ),
        out matches Some(value) ==> (*old(input))@ == tagged(value) + (*final(input))@,
))]
#[allow(clippy::indexing_slicing, reason = "The tag is an array of one byte.")]
pub(super) fn read_optional<const N: usize>(input: &mut &[u8]) -> Option<Option<[u8; N]>> {
    let tag = field::array::<1>(input)?;
    match tag[0] {
        0 => {
            #[cfg(verus_keep_ghost)]
            proof! { assert((*old(input))@ =~= seq![0u8] + (*input)@); }
            Some(None)
        }
        1 => {
            let value = field::array::<N>(input)?;
            #[cfg(verus_keep_ghost)]
            proof! { assert((*old(input))@ =~= (seq![1u8] + value@) + (*input)@); }
            Some(Some(value))
        }
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(bytes)@ == old(bytes)@ + tagged(value),
))]
pub(super) fn put_optional<const N: usize>(bytes: &mut Vec<u8>, value: Option<[u8; N]>) {
    match value {
        None => bytes.push(0),
        Some(payload) => {
            bytes.push(1);
            field::put(bytes, &payload);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= old(bytes)@ + tagged(value)); }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_field_leaves_the_following_bytes() {
        for value in [None, Some([17; 32])] {
            let mut written = vec![];
            put_optional(&mut written, value);
            written.push(7);
            let mut bytes = written.as_slice();
            assert_eq!(read_optional(&mut bytes), Some(value));
            assert_eq!(bytes, &[7]);
        }
    }

    #[test]
    fn a_bad_tag_or_partial_field_is_never_an_absent_field() {
        assert_eq!(read_optional::<8>(&mut &[][..]), None);
        assert_eq!(read_optional::<8>(&mut &[2; 9][..]), None);
        assert_eq!(read_optional::<8>(&mut &[1; 8][..]), None);
    }
}
