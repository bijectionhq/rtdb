//! What an ended log can still owe, from where its lost erases are unnamed, and what its disposal waits for.
//!
//! `verification/verus/w34_c09_steps` mounts this file and `rust/crates/erasure` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a masking record stands above the newest stored root of a dropped database, so that its erase may be unpublished.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !dropped ==> !out, dropped ==> (out <==> last_masking > rooted),
))]
pub(super) fn masked_above(dropped: bool, last_masking: u64, rooted: u64) -> bool {
    dropped && last_masking > rooted
}

/// The position above which nothing says that an erase was published: neither the mark nor the newest root reaches further.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= rooted,
        mark matches Some(at) ==> out >= at,
        out == rooted || mark == Some(out),
))]
pub(super) fn unnamed_above(mark: Option<u64>, rooted: u64) -> u64 {
    match mark {
        Some(at) => if at > rooted { at } else { rooted },
        None => rooted,
    }
}

/// Whether the holds of a lost database go now: only after its record says that the custodian `decided`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> decided == Some(true)))]
pub(super) fn releases(decided: Option<bool>) -> bool {
    match decided { Some(decided) => decided, None => false }
}

/// What a disposal says that it waits for. Only an erase that can never be published waits for the `family`, whose members
/// have to be flagged. Any other one waits for its publication, `owed`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        impossible && family is Some ==> family == Some(out),
        !impossible || family is None ==> out == owed,
))]
pub(super) fn told_wait<W>(impossible: bool, family: Option<W>, owed: W) -> W {
    match family {
        Some(wait) => if impossible { wait } else { owed },
        None => owed,
    }
}
