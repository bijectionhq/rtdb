//! When the keys that an erase punctured can open nothing any more.
//!
//! A punctured key is gone from both regions only after a pass found the recovery copy of each recorded keyring in step. A
//! reader that took the key before can use it until its lease ends, and that pass records from when no lease is left.
//!
//! Verus area `reader_lease`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Without a recorded keyring there is nothing to wait for, unless a pass counted a puncture whose ring is not recorded.
pub(crate) open spec fn nothing_punctured(keyrings: nat, punctured: nat) -> bool { keyrings == 0 && punctured == 0 }

}

/// Whether the recovery region holds no copy of a punctured key. `until` is what the pass recorded that found every keyring of
/// the erase in step, and `None` where no pass did so for the keyrings that are recorded now.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (nothing_punctured(keyrings as nat, punctured as nat) || keyrings > 0 && until is Some),
))]
pub(crate) fn in_step(keyrings: usize, punctured: u64, until: Option<i64>) -> bool {
    if keyrings == 0 { return punctured == 0; }
    match until {
        Some(_) => true,
        None => false,
    }
}

/// Whether no reader holds a punctured key at `lower`, the least that the time can be.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (nothing_punctured(keyrings as nat, punctured as nat)
        || keyrings > 0 && (until matches Some(end) && lower >= end)),
))]
pub(crate) fn expired(keyrings: usize, punctured: u64, until: Option<i64>, lower: i64) -> bool {
    if keyrings == 0 { return punctured == 0; }
    match until {
        Some(end) => lower >= end,
        None => false,
    }
}
