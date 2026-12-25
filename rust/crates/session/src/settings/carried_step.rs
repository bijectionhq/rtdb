//! Which value of a setting a session has once a transaction that ran in another native session has committed.
//!
//! `verification/verus/carried_settings` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The setting of the session, which has it as `stands`, after a transaction that ended with `now`, and `changed` it or not.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if changed { now } else { stands }))]
pub(crate) fn carried<T>(stands: T, now: T, changed: bool) -> T { if changed { now } else { stands } }
