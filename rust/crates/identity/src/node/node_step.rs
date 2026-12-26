//! Whether a chain is for this process's key, and how an instant is told to a log.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the key that a certificate names is the process's `own`, byte for byte.
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (named@ == own@),
))]
pub(super) fn certifies(named: &[u8], own: &[u8]) -> bool {
    if named.len() != own.len() {
        return false;
    }
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= named@.len(),
            named@.len() == own@.len(),
            forall|i: int| 0 <= i < next ==> #[trigger] named@[i] == own@[i],
        decreases named@.len() - next,
    ))]
    while next < named.len() {
        if named[next] != own[next] {
            return false;
        }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(named@ =~= own@); }
    true
}

/// The seconds of an instant after the epoch. One before the epoch has none and counts as the epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        since matches Some(seconds) ==> out == seconds,
        since is None ==> out == 0,
))]
pub(super) fn seconds(since: Option<u64>) -> u64 {
    match since { Some(seconds) => seconds, None => 0 }
}
