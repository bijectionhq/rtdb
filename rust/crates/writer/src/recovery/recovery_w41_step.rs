//! What a recovery makes of a root or a predecessor that it could not read.
//!
//! `verification/verus/w41_c04_steps` mounts this file, and `rust/crates/writer` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Only an object that is gone was replaced by a newer root. Any other refusal says nothing of the root.
pub(super) open spec fn proven<T, E>(read: Result<T, E>, gone: bool) -> Result<Option<T>, E> {
    match read {
        Ok(root) => Ok(Some(root)),
        Err(error) => if gone { Ok(None) } else { Err(error) },
    }
}

/// A read that failed keeps its own reason, and is never told as a genesis that is gone.
pub(super) open spec fn ends_walk<E>(failed: bool, error: E, missing: E) -> E {
    if failed { error } else { missing }
}

}

/// `gone` says that the refusal of `read` is that the object is not there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == proven(read, gone)))]
pub(super) fn proven_root<T, E>(read: Result<T, E>, gone: bool) -> Result<Option<T>, E> {
    match read {
        Ok(root) => Ok(Some(root)),
        Err(error) => if gone { Ok(None) } else { Err(error) },
    }
}

/// Why a walk ends at a predecessor that no keeper described. `failed` says that the read settled nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ends_walk(failed, error, missing)))]
pub(super) fn walk_refusal<E>(failed: bool, error: E, missing: E) -> E {
    if failed { error } else { missing }
}
