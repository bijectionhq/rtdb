//! Which value of a setting a session has once a transaction that ran in another native session has committed.
//!
//! `verification/verus/carried_settings` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The setting of the session, which has it as `stands`, after a transaction that ended with `now`, and `changed` it or not.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if changed { now } else { stands }))]
pub(crate) fn carried<T>(stands: T, now: T, changed: bool) -> T { if changed { now } else { stands } }

/// A setting can be announced only with a new displayed value.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if changed { now } else { None },
    out is Some <==> changed && now is Some,
))]
pub(super) fn notification<T>(now: Option<T>, changed: bool) -> Option<T> {
    carried(None, now, changed)
}

/// The driver compares the normalized access mode. Every other SET keeps the caller's spelling.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> !access_mode,
    access_mode ==> out == Some(if read_only { on } else { off }),
))]
pub(super) fn access_reply<T>(access_mode: bool, read_only: bool, on: T, off: T) -> Option<T> {
    if !access_mode { return None; }
    if read_only { Some(on) } else { Some(off) }
}
