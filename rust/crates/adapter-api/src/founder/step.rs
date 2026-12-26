//! Founder operator orders carry a stamped nonce and may advance one revision.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (key@[0] < 128 && exists|j: int| 8 <= j < 32 && #[trigger] key@[j] != 0),
))]
#[allow(clippy::indexing_slicing, reason = "The key has 32 bytes and the loop bounds every nonce index.")]
pub(super) fn valid_key(key: &[u8; 32]) -> bool {
    if key[0] >= 128 { return false; }
    let mut i = 8usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            8 <= i <= 32, key@[0] < 128,
            forall|j: int| 8 <= j < i ==> #[trigger] key@[j] == 0,
        decreases 32 - i,
    ))]
    while i < 32 {
        if key[i] != 0 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(key@[i as int] != 0); }
            return true;
        }
        i += 1;
    }
    false
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (bound == Some(requested) && expected <= revision <= expected + 1),
))]
pub(super) fn answers_raise(expected: u64, requested: u64, revision: u64, bound: Option<u64>) -> bool {
    let Some(value) = bound else { return false };
    value == requested && (revision == expected || (expected < u64::MAX && revision == expected + 1))
}
