//! Founder operator orders carry a stamped nonce and may advance one revision.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn stamped_nonce(key: &[u8; 32]) -> bool {
        key@[0] < 128 && exists|j: int| 8 <= j < 32 && #[trigger] key@[j] != 0
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stamped_nonce(key)))]
#[allow(clippy::indexing_slicing, reason = "The key has 32 bytes and the loop bounds every nonce index.")]
fn valid_key(key: &[u8; 32]) -> bool {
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

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum OrderFault {
    MissingFounder,
    InvalidKey,
}

/// Only a raise carries a retry key. The founder must be named on either order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(OrderFault::MissingFounder) <==> !named,
    raise_key is None ==> (out is None <==> named),
    raise_key matches Some(key) ==> (
        (out == Some(OrderFault::InvalidKey) <==> (named && !stamped_nonce(key)))
        && (out is None <==> (named && stamped_nonce(key)))
    ),
))]
pub(super) fn order_fault(named: bool, raise_key: Option<&[u8; 32]>) -> Option<OrderFault> {
    let valid = match raise_key {
        None => None,
        Some(key) => Some(valid_key(key)),
    };
    match (named, valid) {
        (false, _) => Some(OrderFault::MissingFounder),
        (true, Some(false)) => Some(OrderFault::InvalidKey),
        (true, None | Some(true)) => None,
    }
}
