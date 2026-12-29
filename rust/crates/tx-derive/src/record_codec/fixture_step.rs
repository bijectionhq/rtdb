//! The deterministic salt shared by both sides of the plain record fixture.

#![allow(unexpected_cfgs)]

use rtdb_value::big_endian;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@.take(8) == big_endian::bytes(position),
    forall |i: int| 8 <= i < 32 ==> #[trigger] out@[i] == 0x5au8,
))]
pub(super) fn salt(position: u64) -> [u8; 32] {
    let word = big_endian::encode(position);
    let mut bytes = [0x5a; 32];
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 8,
            forall |j: int| 0 <= j < i ==> #[trigger] bytes@[j] == word@[j],
            forall |j: int| i <= j < 32 ==> #[trigger] bytes@[j] == 0x5au8,
        decreases 8 - i,
    ))]
    while i < 8 {
        bytes[i] = word[i];
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@.take(8) =~= word@); }
    bytes
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn position_precedes_the_fixed_padding() {
    let bytes = salt(0x0102_0304_0506_0708);
    assert_eq!(&bytes[..8], &[1, 2, 3, 4, 5, 6, 7, 8]);
    assert_eq!(&bytes[8..], &[0x5a; 24]);
}
