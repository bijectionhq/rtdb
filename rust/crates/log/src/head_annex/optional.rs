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

#[cfg_attr(verus_keep_ghost, verus_verify)]
const SLOTS: u16 = 0x08;
#[cfg_attr(verus_keep_ghost, verus_verify)]
const FIRED: u16 = 0x10;

pub(super) type Root = Option<[u8; 32]>;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn root_bytes(root: Root) -> Seq<u8> {
    match root {
        Some(digest) => digest@,
        None => Seq::empty(),
    }
}

pub(super) open spec fn deadline_bits(slots: Root, fired: Root) -> u16 {
    match (slots, fired) {
        (None, None) => 0u16,
        (Some(_), None) => 8u16,
        (None, Some(_)) => 16u16,
        (Some(_), Some(_)) => 24u16,
    }
}
}

/// Both deadline roots precede the collection section in the bounded layout.
#[cfg_attr(verus_keep_ghost, verus_spec(mask => ensures
    mask == deadline_bits(slots, fired),
    final(out)@ == old(out)@ + root_bytes(slots) + root_bytes(fired),
))]
pub(super) fn write_deadlines(out: &mut Vec<u8>, slots: Root, fired: Root) -> u16 {
    let mut mask = 0u16;
    write(out, &mut mask, SLOTS, slots);
    write(out, &mut mask, FIRED, fired);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(0u16 | 8u16 == 8u16 && 0u16 | 16u16 == 16u16 && 8u16 | 16u16 == 24u16) by (bit_vector);
        assert(out@ =~= old(out)@ + root_bytes(slots) + root_bytes(fired));
    }
    mask
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.is_some() == ((*old(input))@.len() >=
        (if flags & 8u16 != 0 { 32int } else { 0int }) + (if flags & 16u16 != 0 { 32int } else { 0int })),
    out matches Some((slots, fired)) ==> {
        &&& slots.is_some() == (flags & 8u16 != 0)
        &&& fired.is_some() == (flags & 16u16 != 0)
        &&& (*old(input))@ == root_bytes(slots) + root_bytes(fired) + (*final(input))@
    },
))]
pub(super) fn read_deadlines(input: &mut &[u8], flags: u16) -> Option<(Root, Root)> {
    let slots = optional::<32>(input, flags, SLOTS)?;
    let fired = optional::<32>(input, flags, FIRED)?;
    #[cfg(verus_keep_ghost)]
    proof! { assert((*old(input))@ =~= root_bytes(slots) + root_bytes(fired) + (*input)@); }
    Some((slots, fired))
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
    fn bounded_deadline_pairs_keep_the_collection_suffix_and_refuse_every_short_pair() {
        for slots in [None, Some([17; 32])] {
            for fired in [None, Some([29; 32])] {
                let mut wire = vec![];
                let flags = write_deadlines(&mut wire, slots, fired) | 0x7e7;
                assert_eq!(flags & 8 != 0, slots.is_some());
                assert_eq!(flags & 16 != 0, fired.is_some());
                for end in 0..wire.len() {
                    assert!(read_deadlines(&mut &wire[..end], flags).is_none());
                }
                wire.extend_from_slice(&[42, 43]);
                let mut remaining = wire.as_slice();
                assert_eq!(read_deadlines(&mut remaining, flags), Some((slots, fired)));
                assert_eq!(remaining, &[42, 43]);
            }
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
