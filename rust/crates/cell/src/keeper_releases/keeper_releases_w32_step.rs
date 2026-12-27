//! When a listing starts over, how many scans it may begin, and what a traversal of releases reports.
//!
//! `verification/verus/w32_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The time that lies `retry` before `now`, and never one before the epoch.
pub open spec fn cutoff(now: int, retry: int) -> int {
    if now > retry { now - retry } else { 0 }
}

pub open spec fn one_more(failures: u8) -> int {
    if failures == u8::MAX { failures as int } else { failures + 1 }
}

pub open spec fn room(most: int, held: int) -> int {
    if held < most { most - held } else { 0 }
}

}

/// Installations up to this time are old enough to reconcile. Both arguments count milliseconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == cutoff(now as int, retry as int)))]
pub(super) fn issued_cutoff(now: i64, retry: u64) -> u64 {
    if now <= 0 {
        return 0;
    }
    let at = now as u64;
    if at > retry { at - retry } else { 0 }
}

/// The failures in a row at one place of a listing, with the one that was just seen.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == one_more(failures)))]
pub(super) fn counted(failures: u8) -> u8 {
    if failures == u8::MAX { failures } else { failures + 1 }
}

/// Whether a listing gives up its place after so many failures there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> failures >= limit))]
pub(super) fn is_abandoned(failures: u8, limit: u8) -> bool {
    failures >= limit
}

/// Whether the next pass begins at the first page: the listing ended, or it repeated itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (accepted ==> ended)))]
pub(super) fn starts_over(accepted: bool, ended: bool) -> bool {
    !accepted || ended
}

/// The scans that may begin beside the ones that are under way.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == room(most as int, held as int)))]
pub(super) fn free_slots(most: usize, held: usize) -> usize {
    if held < most { most - held } else { 0 }
}

/// What the count of a traversal carries to its next page. The last page ends the count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if last { 0usize } else { unsettled }))]
pub(super) fn carried_total(last: bool, unsettled: usize) -> usize {
    if last { 0 } else { unsettled }
}

/// Whether a traversal ends with releases that did not settle.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (last && unsettled != 0)))]
pub(super) fn is_reported(last: bool, unsettled: usize) -> bool {
    last && unsettled > 0
}
