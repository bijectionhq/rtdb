//! Which staged part has a stored body.
//!
//! `verification/verus/w36_c04_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn stored<B>(same: bool, body: B) -> Option<B> {
    if same { Some(body) } else { None }
}

}

/// `body`, only where its bytes read back as the `same` part that was staged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stored(same, body)))]
pub(super) fn read_back<B>(same: bool, body: B) -> Option<B> {
    if same { Some(body) } else { None }
}
