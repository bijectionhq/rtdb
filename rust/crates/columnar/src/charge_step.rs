//! What a column's buffers are charged for, and whose charge a buffer is under. `verification/verus/column_charge` mounts this
//! file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The bytes of a block that the budget allocates for a buffer. Its alignment is as large.
pub const BLOCK: usize = 64;

/// Whether a block is aligned as `align` asks.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (align == 1 || align == 2 || align == 4 || align == 8 || align == 16 || align == 32 || align == 64),
))]
pub fn aligned(align: usize) -> bool { matches!(align, 1 | 2 | 4 | 8 | 16 | 32 | 64) }

/// The blocks that hold `bytes` bytes, and no block more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    bytes <= 64 * out,
    64 * out < bytes + 64,
))]
pub fn blocks_for(bytes: usize) -> usize {
    if bytes % BLOCK == 0 { bytes / BLOCK } else { bytes / BLOCK + 1 }
}

/// Whose charge a decoded buffer is under.
pub enum Keeper {
    /// The allocation that was made for it.
    Own,
    /// The body of the message, of which it is a part.
    Body,
    /// The dictionary that the message refers to.
    Dictionary,
    Nobody,
}

/// Finds a buffer's keeper from who is known at its address.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Own <==> own,
    out is Body <==> !own && body,
    out is Dictionary <==> !own && !body && dictionary,
    out is Nobody <==> !own && !body && !dictionary,
))]
pub fn keeper(own: bool, body: bool, dictionary: bool) -> Keeper {
    if own { Keeper::Own } else if body { Keeper::Body } else if dictionary { Keeper::Dictionary } else { Keeper::Nobody }
}

/// Whether the `view_len` bytes at `view_at` of an allocation lie in the `held_len` bytes at `held_at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (held_at <= view_at && view_at + view_len <= held_at + held_len),
))]
pub fn covers(held_at: usize, held_len: usize, view_at: usize, view_len: usize) -> bool {
    if view_at < held_at { return false; }
    let skipped = view_at - held_at;
    skipped <= held_len && view_len <= held_len - skipped
}

/// Whether `owner` is not yet among those `seen`, so that its charge still counts.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !seen@.contains(owner)))]
pub fn is_new(seen: &[usize], owner: usize) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= seen@.len(), forall|i: int| 0 <= i < at ==> #[trigger] seen@[i] != owner,
        decreases seen@.len() - at,
    ))]
    while at < seen.len() {
        if seen[at] == owner { return false; }
        at += 1;
    }
    true
}

/// The bytes that a built column is charged in the end: its descriptors, its new allocations, 128 for each of its buffers and
/// 256 for itself. `None` where no `usize` holds them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> descriptors + allocated + 128 * buffers + 256 <= usize::MAX,
    out matches Some(bytes) ==> bytes == descriptors + allocated + 128 * buffers + 256,
))]
pub fn settled(descriptors: usize, allocated: usize, buffers: usize) -> Option<usize> {
    if buffers > usize::MAX / 128 { return None; }
    let each = 128 * buffers;
    if descriptors > usize::MAX - each { return None; }
    let sum = descriptors + each;
    if allocated > usize::MAX - sum { return None; }
    let sum = sum + allocated;
    if sum > usize::MAX - 256 { return None; }
    Some(sum + 256)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_buffer_has_its_blocks_its_keeper_and_its_charge() {
        assert_eq!([0, 1, 64, 65, usize::MAX].map(blocks_for), [0, 1, 1, 2, usize::MAX / 64 + 1]);
        for align in 0..200 { assert_eq!(aligned(align), align.is_power_of_two() && align <= 64, "{align}"); }
        assert!(matches!(keeper(true, true, true), Keeper::Own) && matches!(keeper(false, false, false), Keeper::Nobody));
        assert!(covers(4, 8, 6, 6) && !covers(4, 8, 6, 7) && !covers(4, 8, 3, 1) && covers(4, 8, 12, 0) && !covers(0, 9, 1, usize::MAX));
        assert!(is_new(&[], 3) && is_new(&[1, 2], 3) && !is_new(&[1, 3], 3));
        assert_eq!([settled(1, 2, 3), settled(usize::MAX - 256, 0, 0), settled(usize::MAX - 255, 0, 0), settled(0, 0, usize::MAX)],
            [Some(643), Some(usize::MAX), None, None]);
    }
}
