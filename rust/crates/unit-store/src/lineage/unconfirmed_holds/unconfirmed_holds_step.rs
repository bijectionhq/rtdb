//! What the record of the holds that an ended database left says as a whole.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// Somebody may have been told of a hold, and the retention authority did not decide yet.
pub(super) open spec fn undecided(told: bool, decided: bool) -> bool { told && !decided }
}

/// Whether no hold of the database waits for a decision, handed over or still to come.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !undecided(told, decided),
))]
pub(super) fn is_final(told: bool, decided: bool) -> bool {
    !told || decided
}

/// Whether a decision is owed. A record that could not be read counts as one that keeps a hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!failed && !keeps),
))]
pub(super) fn waits(failed: bool, keeps: bool) -> bool {
    failed || keeps
}

/// Whether a record of `bytes` can be stored.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bytes <= most),
))]
pub(super) fn fits(bytes: usize, most: usize) -> bool {
    bytes <= most
}

/// Whether what was read is damaged: a record that names another database than the one it was stored for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (recorded is None || recorded == Some(asked)),
))]
pub(super) fn is_foreign(recorded: Option<u128>, asked: u128) -> bool {
    match recorded { Some(recorded) => recorded != asked, None => false }
}

/// Whether a hand-over added an instance, so that the record has to be stored.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (now <= before),
))]
pub(super) fn grew(before: usize, now: usize) -> bool {
    now > before
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if stored == Some(false) { None } else { Some(record) },
))]
pub(crate) fn handoff_complete<T>(record: T, stored: Option<bool>) -> Option<T> {
    match stored {
        Some(false) => None,
        Some(true) | None => Some(record),
    }
}
