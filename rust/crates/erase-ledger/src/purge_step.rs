//! Purge receipt shape, issuer coordinates and durable settlement decisions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// Every position is above all that stand before it.
pub open spec fn rising(positions: Seq<u64>) -> bool {
    forall|i: int, j: int| 0 <= i < j < positions.len() ==> #[trigger] positions[i] < #[trigger] positions[j]
}

/// Something that may have a time has none after `observed`.
pub open spec fn dated_by(at: Option<i64>, observed: i64) -> bool { at is None || at->0 <= observed }

/// A retirement stands above the erase that it covers.
pub open spec fn covered(erased: u64, floor: u64) -> bool { erased < floor }

pub open spec fn source(recorded: Option<u64>, erased: u64) -> u64 {
    match recorded { Some(at) => at, None => erased }
}

pub open spec fn closed(complete: bool, judged: bool, retired: bool) -> bool {
    complete && judged && retired
}

pub open spec fn recovered(objects: bool, logged: bool) -> bool {
    objects && logged
}

// lean-link: embedded_wal = RTDB.Erase.Physical.destructionCertificate
pub open spec fn supports_destruction(attested: bool, durable: bool) -> bool {
    attested && durable
}

// lean-link: embedded_wal = RTDB.Erase.Physical.localSettlement
pub open spec fn removal_time(memory: i64, barrier: i64) -> i64 {
    if barrier < memory { memory } else { barrier }
}
}

/// Only distributed attestation and a complete durable receipt support destruction.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == supports_destruction(attested, durable)))]
pub(super) fn attests_destruction(attested: bool, durable: bool) -> bool {
    durable && attested
}

#[cfg(test)]
#[test]
fn neither_durable_storage_nor_distributed_custody_alone_proves_destruction() {
    assert!(!attests_destruction(false, false));
    assert!(!attests_destruction(true, false));
    assert!(!attests_destruction(false, true));
    assert!(attests_destruction(true, true));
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
pub fn local_file_time(memory: i64, barrier: i64) -> i64 {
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
pub fn complete_reviews(reviews: usize, databases: usize, listed: bool, members: bool) -> bool {
    reviews == databases && listed && members
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> closed(complete, judged, retired),
))]
pub fn objects_punctured(complete: bool, judged: bool, retired: bool) -> bool {
    judged && complete && retired
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> recovered(objects, logged),
))]
pub fn replica_punctured(objects: bool, logged: bool) -> bool {
    logged && objects
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if complete && logged { frames } else { None },
))]
pub fn log_time(complete: bool, logged: bool, frames: Option<i64>) -> Option<i64> {
    if logged && complete { frames } else { None }
}

/// Whether the positions rise from each to the next, so none is stated twice.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> rising(positions@)))]
pub(super) fn positions_rise(positions: &[u64]) -> bool {
    let mut at = 1usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= at, at == 1 || at <= positions@.len(),
            forall|i: int, j: int| 0 <= i < j < at && j < positions@.len()
                ==> #[trigger] positions@[i] < #[trigger] positions@[j],
        decreases positions@.len() - at,
    ))]
    while at < positions.len() {
        if positions[at - 1] >= positions[at] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(positions@[at - 1] >= positions@[at as int]); }
            return false;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int, j: int| 0 <= i < j < at + 1 && j < positions@.len()
                implies #[trigger] positions@[i] < #[trigger] positions@[j] by {
                if j == at && i < at - 1 { assert(positions@[i] < positions@[at - 1]); }
            }
        }
        at += 1;
    }
    true
}

/// Whether a retirement covers the erase.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> covered(erased, floor)))]
pub(super) fn is_retired(erased: u64, floor: u64) -> bool {
    erased < floor
}

/// Whether something that may have a time had it by `observed`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> dated_by(at, observed)))]
pub(super) fn happened_by(at: Option<i64>, observed: i64) -> bool {
    match at {
        Some(at) => at <= observed,
        None => true,
    }
}

/// Whether the times of a receipt are in order: erased, then observed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> dated_by(Some(erased), observed),
))]
pub(super) fn times_in_order(erased: i64, observed: i64) -> bool {
    erased <= observed
}

/// Whether a decoded receipt stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> well_formed && in_order && lines && regions))]
pub(super) fn receipt_stands(well_formed: bool, in_order: bool, lines: bool, regions: bool) -> bool {
    well_formed && in_order && lines && regions
}

/// Whether the parts of a report have their shape: its inventory of surfaces and databases, its lines, its kept totals, and
/// what it says of its settlement.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> inventory && lines && totals && settlement))]
pub(super) fn report_shape(inventory: bool, lines: bool, totals: bool, settlement: bool) -> bool {
    inventory && lines && totals && settlement
}

/// Whether the settlement of a durable report is of this erase. The databases behind the issuer are in order, the settlement
/// names no `nil` member, its sources are the positions whose keys were destroyed, and its Log line is owed or proved.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ordered && !nil && sources && log))]
pub(super) fn durable_settled(ordered: bool, nil: bool, sources: bool, log: bool) -> bool {
    ordered && !nil && sources && log
}

/// Whether a report says anything: its receipt stands, no retirement in it misses the erase, and its holds and its
/// settlement stand.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> receipt && !misses && holds && settlement))]
pub(super) fn report_admitted(receipt: bool, misses: bool, holds: bool, settlement: bool) -> bool {
    receipt && !misses && holds && settlement
}

/// A kept total identifies an actual database (generation 0 is the initial table generation).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !database_zero))]
pub(super) fn kept_total_valid(database_zero: bool, _generation: u64) -> bool {
    !database_zero
}
