//! Disposal evidence, retry windows, and register cleanup decisions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum NameAction<T> {
    Keep,
    ForgetName(T),
    MarkRetiring,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(crate) open spec fn delayed(at: i64, earliest: i64) -> i64 {
        if at < earliest { earliest } else { at }
    }

    pub(crate) open spec fn bounded(at: i64, latest: i64) -> i64 {
        if at > latest { latest } else { at }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (ended && recorded == selected),
))]
// lean-link: fork_disposal = RTDB.Cell.ForkList.selectedEnd
pub(crate) fn selected_end(ended: bool, recorded: u64, selected: u64) -> bool {
    ended && recorded == selected
}

/// Only the fork basis identifies the start of the child's log.
/// The lineage cut must also agree for the collection ledger to accept this ending.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (end == cap && end == birth_cut),
))]
// lean-link: fork_disposal = RTDB.Cell.ForkList.atInheritance
pub(crate) fn unwritten_fork(cap: u64, end: u64, birth_cut: u64) -> bool {
    cap == end && birth_cut == end
}

/// Only a fork still at its inherited cut needs a root-register lookup.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if cap == end && birth == Some((true, end)) { Some(cap) } else { None },
))]
// lean-link: fork_disposal = RTDB.Cell.ForkList.probeRoot
pub(crate) fn probe_root(cap: u64, end: u64, birth: Option<(bool, u64)>) -> Option<u64> {
    let Some((true, cut)) = birth else { return None };
    if unwritten_fork(cap, end, cut) { Some(cap) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if registered { None } else { Some(cut) },
))]
// lean-link: fork_disposal = RTDB.Cell.ForkList.unregisteredCut
pub(crate) fn unregistered_cut(cut: u64, registered: bool) -> Option<u64> {
    if registered { None } else { Some(cut) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if count == u32::MAX { count } else { (count + 1) as u32 },
))]
pub(crate) fn increment_deferrals(count: u32) -> u32 {
    count.saturating_add(1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if deferrals == 0 { 1i64 } else if deferrals == 1 { 2i64 } else if deferrals == 2 { 4i64 }
        else if deferrals == 3 { 8i64 } else if deferrals == 4 { 16i64 } else { 32i64 },
))]
pub(crate) fn backoff_factor(deferrals: u32) -> i64 {
    match deferrals {
        0 => 1,
        1 => 2,
        2 => 4,
        3 => 8,
        4 => 16,
        _ => 32,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(delay, maximum),
))]
pub(crate) fn cap_delay(delay: i64, maximum: i64) -> i64 {
    if delay > maximum { maximum } else { delay }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == delayed(until_ms, earliest),
))]
pub(crate) fn remaining_retry(until_ms: i64, earliest: i64) -> i64 {
    if until_ms < earliest { earliest } else { until_ms }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(next, latest),
))]
pub(crate) fn retention_retry(next: i64, latest: i64) -> i64 {
    if next > latest { latest } else { next }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!gone && stopped),
))]
pub(crate) fn resume_now(gone: bool, stopped: bool) -> bool {
    !gone && stopped
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if now < expires { Some(expires) } else { None },
))]
pub(crate) fn expiry_wait(now: i64, expires: i64) -> Option<i64> {
    if now < expires { Some(expires) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if through == i64::MAX { through } else { (through + 1) as i64 },
))]
pub(crate) fn after_retention(through: i64) -> i64 {
    if through == i64::MAX { through } else { through + 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if !ours { NameAction::Keep } else {
        match retiring { Some(stamp) => NameAction::ForgetName(stamp), None => NameAction::MarkRetiring }
    },
))]
pub(crate) fn name_action<T>(ours: bool, retiring: Option<T>) -> NameAction<T> {
    if !ours { return NameAction::Keep; }
    match retiring {
        Some(stamp) => NameAction::ForgetName(stamp),
        None => NameAction::MarkRetiring,
    }
}
