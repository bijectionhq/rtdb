//! What the stored state of a lineage key says of the key.
//!
//! `verification/verus/w41_c07_steps` mounts this file and `rust/crates/keys` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use crate::key_state::KeyState;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A tombstone and an absent key both open nothing.
pub(crate) open spec fn live(state: KeyState) -> bool { state is Live }

}

/// Whether a family still has its key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> live(state)))]
pub(crate) fn is_live(state: KeyState) -> bool {
    matches!(state, KeyState::Live)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn neither_an_absent_nor_a_destroyed_key_is_live() {
        assert!(is_live(KeyState::Live));
        assert!(!is_live(KeyState::Absent) && !is_live(KeyState::Destroyed));
    }
}
