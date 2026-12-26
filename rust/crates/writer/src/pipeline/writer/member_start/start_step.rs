//! Which evidence an unkeyed reaction needs before it can advance its host's cursor.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: keyed_wake
pub(super) enum Start {
    OwnCursor,
    OwesEarlier(u64),
    CheckAfter(u64),
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: keyed_wake = RTDB.Writer.KeyedWake.memberStart
pub(super) open spec fn member_start_spec(retained: bool, consumed: u64, complete: u64, enrolled_at: u64) -> Start {
    if !retained { Start::OwnCursor }
    else if complete < consumed { Start::OwesEarlier(consumed) }
    else { Start::CheckAfter(if complete < enrolled_at { enrolled_at } else { complete }) }
}

}

/// Only a retained wake can prove progress, and the enrollment already knew its own definition.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == member_start_spec(retained, consumed, complete, enrolled_at),
))]
pub(super) fn member_start(retained: bool, consumed: u64, complete: u64, enrolled_at: u64) -> Start {
    if !retained { return Start::OwnCursor; }
    if complete < consumed { return Start::OwesEarlier(consumed); }
    Start::CheckAfter(complete.max(enrolled_at))
}
