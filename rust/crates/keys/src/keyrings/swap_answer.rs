//! What an operation on the swap floor of a keyring may conclude from a key home that gave no value. Verus area
//! `swap_answer`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why the key home gave no value, as far as the swap floor depends on it.
#[derive(Clone, Copy)]
pub(super) enum HomeRefusal {
    /// The key home answered that it holds no such keyring.
    Missing,
    /// The keyring is retired.
    Retired,
    /// The operation was throttled or contended, and the same one is to be repeated.
    Busy,
    /// A region gave no answer, or the write has no known end. It says nothing about the floor.
    Unanswered,
    /// Anything else. It says nothing about the floor.
    Other,
}

/// Whether the refusal itself says that no floor stands. Without a keyring, no floor refuses a swap generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (refusal is Missing || refusal is Retired)))]
pub(super) fn proves_no_floor(refusal: HomeRefusal) -> bool {
    matches!(refusal, HomeRefusal::Missing | HomeRefusal::Retired)
}

/// Whether the closure stays owed and a later pass repeats it. Every other refusal goes to the caller.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (refusal is Busy)))]
pub(super) fn leaves_closure_owed(refusal: HomeRefusal) -> bool {
    matches!(refusal, HomeRefusal::Busy)
}
