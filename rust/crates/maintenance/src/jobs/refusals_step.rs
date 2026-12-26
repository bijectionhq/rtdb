//! Refusal scope, trial selection and retention between planning passes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn retained(owner: bool, live: bool) -> bool { !owner || live }
pub open spec fn pending(owner: bool, live: bool, waiting: bool) -> bool {
    retained(owner, live && waiting)
}
pub open spec fn unknown(sound: bool, refused: bool) -> bool { !sound && !refused }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (database && table && kind),
))]
pub(crate) fn same_kind(database: bool, table: bool, kind: bool) -> bool {
    database && table && kind
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (files && !judged && known),
))]
pub(crate) fn trial_only(files: bool, judged: bool, known: bool) -> bool {
    files && !judged && known
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (waiting && !same),
))]
pub(crate) fn keep_job(waiting: bool, same: bool) -> bool {
    waiting && !same
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == seconds / 60,
))]
pub(crate) fn minutes(seconds: u64) -> u64 {
    seconds / 60
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (retained(owner, live)),
))]
pub(crate) fn keep_entry(owner: bool, live: bool) -> bool {
    !owner || live
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (database && job),
))]
pub(crate) fn same_job(database: bool, job: bool) -> bool {
    database && job
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (owner && !blocking),
))]
pub(crate) fn aside(owner: bool, blocking: bool) -> bool {
    owner && !blocking
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (unknown(sound, refused)),
))]
pub(crate) fn unread(sound: bool, refused: bool) -> bool {
    !sound && !refused
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (listed == Some(None) || listed == Some(Some(true))),
))]
pub(crate) fn catalog_holds(listed: Option<Option<bool>>) -> bool {
    match listed {
        None => false,
        Some(None) => true,
        Some(Some(found)) => found,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (pending(owner, live, waiting)),
))]
pub(crate) fn keep_wait(owner: bool, waiting: bool, live: bool) -> bool {
    !owner || (waiting && live)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (unexpired && !replaced),
))]
pub(crate) fn keep_pause(unexpired: bool, replaced: bool) -> bool {
    unexpired && !replaced
}
