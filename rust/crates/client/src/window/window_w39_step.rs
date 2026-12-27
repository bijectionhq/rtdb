//! What a registration takes from its window, and when a feed that ended begins a new outage.
//!
//! `verification/verus/w39_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::window_step::Registration;

/// Whether the interest of a registration is no longer waited for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> step is Take))]
pub(super) fn takes(step: Registration) -> bool {
    match step {
        Registration::Take => true,
        Registration::Reopen | Registration::Foreign => false,
    }
}

/// Whether the end of a feed that stood for `stood` nanoseconds is a new outage, with the whole budget of one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stood >= standing))]
pub(super) fn is_new_outage(stood: u128, standing: u128) -> bool {
    stood >= standing
}
