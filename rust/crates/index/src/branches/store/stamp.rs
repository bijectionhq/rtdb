#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The encoded width of a stamp, and of a placeholder.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const STAMP_BYTES: usize = 16;

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn big_endian(word: u64) -> Seq<u8> {
        seq![
            (word >> 56u64) as u8, (word >> 48u64) as u8, (word >> 40u64) as u8, (word >> 32u64) as u8,
            (word >> 24u64) as u8, (word >> 16u64) as u8, (word >> 8u64) as u8, word as u8,
        ]
    }

    pub open spec fn stamp_bytes(micros: i64, position: u64) -> Seq<u8> {
        big_endian((micros as int + 0x8000_0000_0000_0000) as u64) + big_endian(position)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == stamp_bytes(micros, position)))]
pub(super) fn encode(micros: i64, position: u64) -> [u8; STAMP_BYTES] {
    let high = (micros as i128 + 0x8000_0000_0000_0000i128) as u64;
    let bytes = [
        (high >> 56u64) as u8, (high >> 48u64) as u8, (high >> 40u64) as u8, (high >> 32u64) as u8,
        (high >> 24u64) as u8, (high >> 16u64) as u8, (high >> 8u64) as u8, high as u8,
        (position >> 56u64) as u8, (position >> 48u64) as u8, (position >> 40u64) as u8, (position >> 32u64) as u8,
        (position >> 24u64) as u8, (position >> 16u64) as u8, (position >> 8u64) as u8, position as u8,
    ];
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bytes@ =~= stamp_bytes(micros, position));
    };
    bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    requires at + 16 <= old(bytes)@.len(),
    ensures final(bytes)@ == old(bytes)@.take(at as int) + stamp@ + old(bytes)@.skip(at as int + 16),
))]
pub(super) fn fill(bytes: &mut Vec<u8>, at: usize, stamp: &[u8; STAMP_BYTES]) {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost input = bytes@; let ghost length = bytes.len(); }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(invariant
        i <= 16,
        at + 16 <= length <= usize::MAX,
        input.len() == length == bytes@.len(),
        forall|j: int| 0 <= j < input.len() ==> #[trigger] bytes@[j] ==
            if at <= j < at + i { stamp@[j - at] } else { input[j] },
        decreases 16 - i,
    ))]
    while i < STAMP_BYTES {
        bytes[at + i] = stamp[i];
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bytes@ =~= input.take(at as int) + stamp@ + input.skip(at as int + 16));
    };
}
