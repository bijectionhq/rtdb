//! Purge receipt shape, issuer coordinates and durable settlement decisions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn source(recorded: Option<u64>, erased: u64) -> u64 {
    match recorded { Some(at) => at, None => erased }
}

pub open spec fn closed(complete: bool, judged: bool, retired: bool) -> bool {
    complete && judged && retired
}

pub open spec fn recovered(objects: bool, logged: bool) -> bool {
    objects && logged
}

// lean-link: embedded_wal = RTDB.Erase.Physical.localSettlement
pub open spec fn removal_time(memory: i64, barrier: i64) -> i64 {
    if barrier < memory { memory } else { barrier }
}
}

/// RTDB.Erase.Physical.localSettlement. Date a local file surface no
/// earlier than either the purge or the sample taken after publication.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == removal_time(memory, barrier),
        memory <= out,
        barrier <= out,
        out == memory || out == barrier,
))]
pub(crate) fn local_file_time(memory: i64, barrier: i64) -> i64 {
    if memory < barrier { barrier } else { memory }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == source(recorded, erased),
))]
pub(crate) fn issuer_position(recorded: Option<u64>, erased: u64) -> u64 {
    match recorded { None => erased, Some(at) => at }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (erased <= at),
))]
pub(crate) fn current_source(at: u64, erased: u64) -> bool {
    at >= erased
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (issuer && exact),
))]
pub(crate) fn settles(issuer: bool, exact: bool) -> bool {
    issuer && exact
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (databases > 0 && distinct == databases && named == surfaces && base),
))]
pub(crate) fn inventory(databases: usize, distinct: usize, surfaces: usize, named: usize, base: bool) -> bool {
    distinct != 0 && databases == distinct && surfaces == named && base
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (pending && dated),
))]
pub(crate) fn dated_pending(pending: bool, dated: bool) -> bool {
    pending && dated
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (cell > 0 && region > 0 && !repeated),
))]
pub(crate) fn valid_loss(cell: usize, region: usize, repeated: bool) -> bool {
    cell != 0 && region != 0 && !repeated
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(mask || retired || home || replica || punctured),
))]
pub(crate) fn volatile_shape(mask: bool, retired: bool, home: bool, replica: bool, punctured: bool) -> bool {
    !mask && !retired && !home && !replica && !punctured
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (mask && issuer && known),
))]
pub(crate) fn family(mask: bool, issuer: bool, known: bool) -> bool {
    mask && issuer && known
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (state && time && punctured == 0),
))]
pub(crate) fn backup_matches(state: bool, time: bool, punctured: u64) -> bool {
    state && time && punctured == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (punctured && state && time && count == objects),
))]
pub(crate) fn replica_matches(punctured: bool, state: bool, time: bool, count: u64, objects: u64) -> bool {
    punctured && state && time && count == objects
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (reviews == databases && listed && members),
))]
pub(crate) fn complete_reviews(reviews: usize, databases: usize, listed: bool, members: bool) -> bool {
    reviews == databases && listed && members
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> closed(complete, judged, retired),
))]
pub(crate) fn objects_punctured(complete: bool, judged: bool, retired: bool) -> bool {
    judged && complete && retired
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> recovered(objects, logged),
))]
pub(crate) fn replica_punctured(objects: bool, logged: bool) -> bool {
    logged && objects
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if complete && logged { frames } else { None },
))]
pub(crate) fn log_time(complete: bool, logged: bool, frames: Option<i64>) -> Option<i64> {
    if logged && complete { frames } else { None }
}
