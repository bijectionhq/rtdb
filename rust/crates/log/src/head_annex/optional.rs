//! The optional fixed-width fields of a head annex.
//! The inline layout stores a tag before each value and the bounded layout keeps the tags in a flags word.
//! Both leave the bytes of the next field untouched.

#![allow(unexpected_cfgs)]

use rtdb_value::field;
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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> flags & flag == 0 || (*old(input))@.len() >= N,
        out matches Some(None) ==> flags & flag == 0 && *final(input) == *old(input),
        out matches Some(Some(value)) ==> flags & flag != 0 && (*old(input))@ == value@ + (*final(input))@,
))]
pub(super) fn optional<const N: usize>(input: &mut &[u8], flags: u16, flag: u16) -> Option<Option<[u8; N]>> {
    if flags & flag == 0 { return Some(None); }
    let value = field::array::<N>(input)?;
    #[cfg(verus_keep_ghost)]
    proof! { assert((*old(input))@ =~= value@ + (*input)@); }
    Some(Some(value))
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures
        value is None ==> *final(flags) == *old(flags) && final(out)@ == old(out)@,
        value matches Some(payload) ==> *final(flags) == (*old(flags) | flag) && final(out)@ == old(out)@ + payload@,
))]
pub(super) fn write<const N: usize>(out: &mut Vec<u8>, flags: &mut u16, flag: u16, value: Option<[u8; N]>) {
    if let Some(value) = value {
        *flags |= flag;
        field::put(out, &value);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inline_and_bounded_fields_preserve_the_following_bytes() {
        for value in [None, Some([17; 32])] {
            let mut inline = vec![];
            put_optional(&mut inline, value);
            inline.push(7);
            let mut bytes = inline.as_slice();
            assert_eq!(read_optional(&mut bytes), Some(value));
            assert_eq!(bytes, &[7]);
            let (mut flags, mut bounded) = (0x201, vec![]);
            write(&mut bounded, &mut flags, 8, value);
            assert_eq!(flags, if value.is_some() { 0x209 } else { 0x201 });
            bounded.push(7);
            let mut bytes = bounded.as_slice();
            assert_eq!(optional(&mut bytes, flags, 8), Some(value));
            assert_eq!(bytes, &[7]);
        }
    }

    #[test]
    fn a_bad_tag_or_partial_field_is_never_an_absent_field() {
        assert_eq!(read_optional::<8>(&mut &[][..]), None);
        assert_eq!(read_optional::<8>(&mut &[2; 9][..]), None);
        assert_eq!(read_optional::<8>(&mut &[1; 8][..]), None);
        assert_eq!(optional::<8>(&mut &[1; 7][..], 1, 1), None);
    }
}
