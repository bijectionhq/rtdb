//! When the projection of a recovery certificate is well formed, and when it attests the read that is outstanding.
//!
//! `verification/verus/w19_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A time of the bucket, which ends before it expires, and the cut is not after that time.
pub open spec fn covers(cut: i64, start: i64, at: i64, end: i64, expires: i64) -> bool {
    cut <= at && start <= at < end && end <= expires
}

}

/// Whether a read says who signs it and what it attests: the activation of the signer, and the bytes of the certificate.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (activation == 0 || certificate == 0)))]
pub(super) fn has_evidence(activation: u64, certificate: usize) -> bool {
    activation != 0 && certificate != 0
}

/// Whether the head that was checked is behind the certified one, or is another one of its revision.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (checked > certified || (checked == certified && same)),
))]
pub(super) fn regresses(checked: u64, certified: u64, same: bool) -> bool {
    checked < certified || (checked == certified && !same)
}

/// Whether the read was witnessed between the time of its bucket and the day the bucket expires.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> bucket_time <= now < expires))]
pub(super) fn is_witnessed(now: i64, bucket_time: i64, expires: i64) -> bool {
    bucket_time <= now && now < expires
}

/// Whether a head names both the database and its founder.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (no_database || no_founder)))]
pub(super) fn names_parties(no_database: bool, no_founder: bool) -> bool {
    !no_database && !no_founder
}

/// Whether a head names its storage domain and its retention class, by the bytes of each.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (domain == 0 || class == 0)))]
pub(super) fn names_bucket(domain: usize, class: usize) -> bool {
    domain != 0 && class != 0
}

/// Whether the two regions of a head are named and in order. `ordered` says that the first name is before the second.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (first == 0 || !ordered)))]
pub(super) fn regions_ascend(first: usize, ordered: bool) -> bool {
    first != 0 && ordered
}

/// Whether each number of a head that counts from one is set: the format epoch, the keys of both regions and the escrow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (epoch == 0 || first == 0 || second == 0 || escrow == 0),
))]
pub(super) fn are_numbered(epoch: u64, first: u64, second: u64, escrow: u64) -> bool {
    epoch != 0 && first != 0 && second != 0 && escrow != 0
}

/// Whether the bucket holds its time, at which the cut had passed, and ends before it expires.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == covers(cut, start, at, end, expires)))]
pub(super) fn bucket_holds(cut: i64, start: i64, at: i64, end: i64, expires: i64) -> bool {
    cut <= at && start <= at && at < end && end <= expires
}

/// Whether a list has the items that its form names, where a list was read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> found == Some(wanted)))]
pub(super) fn has_items(found: Option<u64>, wanted: u64) -> bool {
    match found {
        Some(items) => items == wanted,
        None => false,
    }
}

/// The revision of a family head. They count from one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> revision == 0,
        out matches Some(stated) ==> stated == revision,
))]
pub(super) fn stated_revision(revision: u64) -> Option<u64> {
    if revision == 0 { None } else { Some(revision) }
}
