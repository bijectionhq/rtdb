#![allow(unexpected_cfgs)]

//! When a scan may leave a file or a page unread.
//!
//! With these two tests the scan answers from the pages it reads as it would from all of them
//! (`RTDB.Read.FileReach.scan_reads_the_row`).

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The bounds of a page meet those of a read: its versions are valid from `valid_from` and until `valid_to`, start at
/// `system_from` or later, and none is current from `until` on. The read asks for valid times in `[lo, hi)` and system
/// times in `[since, till)`.
// lean-link: dated_file = RTDB.Read.FileReach.meets
pub open spec fn meets(
    valid_from: int, valid_to: int, system_from: int, until: int, lo: int, hi: int, since: int, till: int,
) -> bool {
    valid_from < hi && lo < valid_to && system_from < till && (lo < until || since < until)
}

/// A page is read whenever it holds a version that the read can show, whether or not that version matches a filter.
/// `closed` is the system time of the version that closed it, at the valid time `valid`.
pub proof fn a_shown_version_is_read(
    valid_from: int, valid_to: int, system_from: int, until: int, lo: int, hi: int, since: int, till: int,
    first: int, last: int, start: int, closed: int, valid: int, system: int,
)
    requires
        valid_from <= first, last <= valid_to, system_from <= start,
        (if last < closed { last } else { closed }) <= until,
        first <= valid < last, start <= system < closed,
        lo <= valid < hi, since <= system < till,
    ensures meets(valid_from, valid_to, system_from, until, lo, hi, since, till),
{
}

/// A page that shows a version but may hold no match is read when the scan is stale or when its newest version is as
/// new as the oldest of a matching page, which it may supersede.
// lean-link: dated_file = RTDB.Read.FileReach.Supersedes
pub open spec fn supersedes(newest: int, oldest_match: int, stale: bool) -> bool {
    stale || oldest_match <= newest
}

}

/// Whether a page may hold a version that a read shows. `valid` is the least start and the greatest end of its versions'
/// valid times.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == meets(valid.0 as int, valid.1 as int, system_from as int, until as int,
        read_valid.0 as int, read_valid.1 as int, read_system.0 as int, read_system.1 as int),
))]
pub fn may_show(valid: (i64, i64), system_from: i64, until: i64, read_valid: (i64, i64), read_system: (i64, i64)) -> bool {
    valid.0 < read_valid.1 && read_valid.0 < valid.1 && system_from < read_system.1
        && (read_valid.0 < until || read_system.0 < until)
}

/// Whether a page that may hold a shown version, but no match, must be read. It must where it holds a version as new as
/// the oldest of a matching page, which it may supersede. It also must where the scan reads a page that shows nothing
/// (`stale`): that page's matches are all superseded, by versions of any age.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == supersedes(newest as int, oldest_match as int, stale)))]
pub fn may_supersede(newest: i64, oldest_match: i64, stale: bool) -> bool {
    stale || oldest_match <= newest
}
