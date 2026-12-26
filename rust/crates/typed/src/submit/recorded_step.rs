//! The comparison of two blinding values, and the operation that a deadline receipt names.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The operation of an arm of `count` that `ordinal` names, or the place where there is none.
pub open spec fn place_in(ordinal: u32, count: usize) -> Result<usize, usize> {
    if ordinal < count { Ok(ordinal as usize) } else { Err(ordinal as usize) }
}

}

/// Zero where the two bytes are the same.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 0 <==> one == other,
))]
pub(super) fn byte_difference(one: u8, other: u8) -> u8 {
    #[cfg(verus_keep_ghost)]
    proof! { assert((one ^ other) == 0u8 <==> one == other) by (bit_vector); }
    one ^ other
}

/// Zero where nothing differed so far and nothing differs here.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 0 <==> differs == 0 && more == 0,
))]
pub(super) fn joined_difference(differs: u8, more: u8) -> u8 {
    #[cfg(verus_keep_ghost)]
    proof! { assert((differs | more) == 0u8 <==> differs == 0u8 && more == 0u8) by (bit_vector); }
    differs | more
}

/// Zero where the two values are the same. It reads every byte of both, so its time tells nothing of where they differ.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 0 <==> one@ == other@,
))]
pub(super) fn difference(one: &[u8; 32], other: &[u8; 32]) -> u8 {
    let mut differs = 0u8;
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 32,
            one@.len() == 32,
            other@.len() == 32,
            differs == 0 <==> forall|k: int| 0 <= k < i ==> #[trigger] one@[k] == other@[k],
        decreases 32 - i,
    ))]
    while i < 32 {
        differs = joined_difference(differs, byte_difference(one[i], other[i]));
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { if differs == 0 { assert(one@ =~= other@); } }
    differs
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> differs == 0,
))]
pub(super) fn is_same(differs: u8) -> bool {
    differs == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == ordinal as int,
))]
pub(super) fn place_of(ordinal: u32) -> usize {
    ordinal as usize
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> place < count,
))]
pub(super) fn in_arm(place: usize, count: usize) -> bool {
    place < count
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == place_in(ordinal, count),
))]
pub(super) fn named_place(ordinal: u32, count: usize) -> Result<usize, usize> {
    let place = place_of(ordinal);
    if in_arm(place, count) { Ok(place) } else { Err(place) }
}

/// The deadline edit at `place`, or the place where the arm has another operation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match edit { Some(found) => Ok(found), None => Err(place) },
))]
pub(super) fn named_edit<T>(edit: Option<T>, place: usize) -> Result<T, usize> {
    match edit { Some(found) => Ok(found), None => Err(place) }
}
