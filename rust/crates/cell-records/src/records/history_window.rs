//! Which history windows a pool lets a database have. A keyed write names a horizon of up to one hour, and no horizon may lie
//! further ahead than the history window of its database (`tx/src/ledger.rs` `admit_key`). So a window below that hour would
//! refuse keys that every other database takes, and the caller could not see why.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: history_policy = RTDB.Core.KeyHorizon.windowWithin
pub open spec fn within(shortest: nat, longest: nat, window: nat) -> bool {
    shortest <= window && window <= longest
}

// lean-link: history_policy = RTDB.Core.KeyHorizon.policyHolds
pub open spec fn holds(shortest: nat, most: nat, default: nat, longest: nat) -> bool {
    within(shortest, longest, default) && longest <= most
}

}

/// Whether a database may be given `window`. All three are in one unit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == within(shortest as nat, longest as nat, window as nat)))]
pub(super) fn window_admitted(shortest: u128, longest: u128, window: u128) -> bool {
    shortest <= window && window <= longest
}

/// Whether a pool may have the default window `default` and the longest window `longest`. `most` is the longest that storage
/// keeps.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == holds(shortest as nat, most as nat, default as nat, longest as nat),
))]
pub(super) fn bounds_admitted(shortest: u128, most: u128, default: u128, longest: u128) -> bool {
    window_admitted(shortest, longest, default) && longest <= most
}
