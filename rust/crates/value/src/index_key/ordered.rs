//! Prefix-free place and field encodings shared by the read and write paths.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn ordered_spec(bytes: Seq<u8>) -> Seq<u8>
    decreases bytes.len(),
{
    if bytes.len() == 0 {
        seq![0u8, 1u8]
    } else if bytes[0] == 0 {
        seq![0u8, 255u8] + ordered_spec(bytes.drop_first())
    } else {
        seq![bytes[0]] + ordered_spec(bytes.drop_first())
    }
}
}

/// A place's ordered form: zero bytes escaped as `00 FF`, ended by `00 01`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == ordered_spec(place@),
))]
pub fn ordered_place(place: &[u8]) -> Vec<u8> {
    let mut ordered = Vec::with_capacity(place.len().saturating_add(2));
    ordered_bytes(place, &mut ordered);
    ordered
}

/// Variable-length bytes in ordered, prefix-free form: zero bytes escaped as `00 FF`, ended by `00 01`.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(out)@ == old(out)@ + ordered_spec(bytes@),
))]
pub fn ordered_bytes(bytes: &[u8], out: &mut Vec<u8>) {
    let mut i = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@.subrange(0, bytes@.len() as int) =~= bytes@); }
    #[cfg_attr(verus_keep_ghost, verus_spec(invariant
        i <= bytes.len(),
        out@ + ordered_spec(bytes@.subrange(i as int, bytes@.len() as int)) == old(out)@ + ordered_spec(bytes@),
        decreases bytes.len() - i,
    ))]
    while i < bytes.len() {
        #[cfg(verus_keep_ghost)]
        proof! {
            let rest = bytes@.subrange(i as int, bytes@.len() as int);
            assert(rest[0] == bytes@[i as int]);
            assert(rest.drop_first() =~= bytes@.subrange(i + 1, bytes@.len() as int));
            reveal_with_fuel(ordered_spec, 2);
        }
        let byte = bytes[i];
        out.push(byte);
        if byte == 0 { out.push(0xFF); }
        i += 1;
    }
    out.extend_from_slice(&[0, 1]);
}
