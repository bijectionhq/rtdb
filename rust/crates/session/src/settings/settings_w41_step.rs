//! What a client may do with a name among the user settings that it states.
//!
//! `verification/verus/w41_c03_steps` mounts this file, and `rust/crates/session` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Standing {
    /// It is the name of a typed setting, and never of a user setting.
    Typed,
    /// The same message stated it before.
    Twice,
    Fresh,
}

/// How a name stands. That it is `typed` is told before that it was `given`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Typed <==> typed,
    out is Twice <==> !typed && given,
    out is Fresh <==> !typed && !given,
))]
pub(super) fn standing(typed: bool, given: bool) -> Standing {
    if typed {
        Standing::Typed
    } else if given {
        Standing::Twice
    } else {
        Standing::Fresh
    }
}
