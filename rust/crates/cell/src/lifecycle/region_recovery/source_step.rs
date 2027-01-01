//! Capture admission, writer continuity and half-open witness bucket coverage.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum BirthFault {
    ForeignRealm,
    MissingStatement,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: loss_view = RTDB.System.RegionLoss.exportableBirth
pub open spec fn birth_statement_spec(local_realm: bool, present: bool) -> bool {
    local_realm && present
}

// lean-link: loss_view = RTDB.System.RegionLoss.servingCut
pub open spec fn serving_cut_spec(live: bool, own_database: bool, recorded: bool) -> bool {
    recorded && own_database && live
}

// lean-link: loss_view = RTDB.System.RegionLoss.keepsSeat
pub open spec fn still_seated_spec(same: bool, epoch: u64, wanted: u64, transient: bool) -> bool {
    epoch == wanted && same && !transient
}

pub open spec fn bound(start: i64, width: u64) -> Option<i64> {
    if width > i64::MAX || start + width > i64::MAX { None } else { Some((start + width) as i64) }
}

pub open spec fn covers(start: i64, end: Option<i64>, time: i64) -> bool {
    start <= time && match end { Some(stop) => time < stop, None => false }
}

pub open spec fn lends(epoch: u64, wanted: u64, transient: bool) -> bool {
    epoch == wanted && !transient
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bound(start, width),
))]
pub(crate) fn bucket_end(start: i64, width: u64) -> Option<i64> {
    if width > i64::MAX as u64 { return None; }
    let span = width as i64;
    if start > i64::MAX - span { None } else { Some(start + span) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (covers(start, end, time)),
))]
pub(crate) fn in_bucket(start: i64, end: Option<i64>, time: i64) -> bool {
    match end { Some(stop) => start <= time && time < stop, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (database == wanted && founder == family && class_matches),
))]
pub(crate) fn bucket_identity(database: u128, wanted: u128, founder: u128, family: u128, class_matches: bool) -> bool {
    database == wanted && founder == family && class_matches
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (lends(epoch, wanted, transient)),
))]
pub(crate) fn seat_can_lend(epoch: u64, wanted: u64, transient: bool) -> bool {
    !transient && epoch == wanted
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> still_seated_spec(same, epoch, wanted, transient),
        out <==> (same && lends(epoch, wanted, transient)),
))]
pub(crate) fn still_seated(same: bool, epoch: u64, wanted: u64, transient: bool) -> bool {
    same && seat_can_lend(epoch, wanted, transient)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (through == final_position),
))]
pub(crate) fn park_matches(through: u64, final_position: u64) -> bool {
    through == final_position
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (length != 0),
))]
pub(crate) fn has_class(length: usize) -> bool {
    length != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> serving_cut_spec(live, own_database, recorded),
))]
pub(crate) fn serving_cut(live: bool, own_database: bool, recorded: bool) -> bool {
    live && own_database && recorded
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> birth_statement_spec(local_realm, statement is Some),
        out == if !local_realm { Err(BirthFault::ForeignRealm) } else {
            match statement {
                Some(value) => Ok(value),
                None => Err(BirthFault::MissingStatement),
            }
        },
))]
pub(crate) fn birth_statement<T>(local_realm: bool, statement: Option<T>) -> Result<T, BirthFault> {
    if !local_realm { return Err(BirthFault::ForeignRealm); }
    match statement {
        Some(value) => Ok(value),
        None => Err(BirthFault::MissingStatement),
    }
}

/// Whether the seat can still lend after its tenure was recorded. `occupied` says that its writer holds the wanted epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (still_seated_spec(same, epoch, wanted, transient) && occupied),
))]
pub(crate) fn still_lends(same: bool, epoch: u64, wanted: u64, transient: bool, occupied: bool) -> bool {
    still_seated(same, epoch, wanted, transient) && occupied
}
