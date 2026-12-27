//! What a read of the head says of an end that was given up.
//!
//! `verification/verus/w41_c04_steps` mounts this file, and `rust/crates/log` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// An absent head confirms no end. Any other refusal says nothing of the head and stays a refusal.
pub(super) open spec fn shown<T, E>(read: Result<T, E>, absent: bool) -> Result<Option<T>, E> {
    match read {
        Ok(head) => Ok(Some(head)),
        Err(error) => if absent { Ok(None) } else { Err(error) },
    }
}

}

/// `absent` says that the refusal of `read` is that no head is there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == shown(read, absent)))]
pub(super) fn shown_head<T, E>(read: Result<T, E>, absent: bool) -> Result<Option<T>, E> {
    match read {
        Ok(head) => Ok(Some(head)),
        Err(error) => if absent { Ok(None) } else { Err(error) },
    }
}
