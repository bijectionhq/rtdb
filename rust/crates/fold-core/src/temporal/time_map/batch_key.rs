//! The row id of a batch: its position, the most significant byte first, and eight zeroes.
//!
//! Verus area `batch_key`.
#![allow(unexpected_cfgs)]

use rtdb_value::big_endian;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn zeroes() -> Seq<u8> { Seq::new(8, |k: int| 0u8) }

pub open spec fn row(position: u64) -> Seq<u8> { big_endian::bytes(position) + zeroes() }

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == row(position)))]
pub(super) fn encode(position: u64) -> [u8; 16] {
    let word = big_endian::encode(position);
    let id = [word[0], word[1], word[2], word[3], word[4], word[5], word[6], word[7], 0, 0, 0, 0, 0, 0, 0, 0];
    #[cfg(verus_keep_ghost)]
    proof! { assert(id@ =~= row(position)); }
    id
}

/// The position whose row `id` is. An id that no batch has gives none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|position: u64| out == Some(position) <==> id@ == #[trigger] row(position),
))]
pub(super) fn decode(id: &[u8]) -> Option<u64> {
    if id.len() != 16 { return None; }
    let (position, rest) = match big_endian::split(id) {
        Some(parts) => parts,
        None => return None,
    };
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= rest@.len(), rest@.len() == 8, id@.len() == 16, rest@ == id@.skip(8),
            forall|k: int| 0 <= k < at ==> #[trigger] rest@[k] == 0,
        decreases rest@.len() - at,
    ))]
    while at < rest.len() {
        if rest[at] != 0 {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(id@[8 + at] != 0);
                assert forall|other: u64| id@ != #[trigger] row(other) by { assert(row(other)[8 + at] == 0); }
            }
            return None;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(rest@ =~= zeroes());
        assert forall|other: u64| id@ == #[trigger] row(other) implies other == position by {
            big_endian::ends(other, position, zeroes(), rest@);
        }
    }
    Some(position)
}
