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

    // lean-link: fork_disposal = RTDB.Cell.ForkList.selectedRevision
    pub(crate) open spec fn selected_revision_spec(same_record: bool, ordered: Option<u64>) -> Option<u64> {
        if same_record { ordered } else { None }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == selected_revision_spec(same_record, ordered),
))]
pub(super) fn selected_revision(same_record: bool, ordered: Option<u64>) -> Option<u64> {
    if !same_record { return None; }
    ordered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (ended && recorded == selected),
))]
// lean-link: fork_disposal = RTDB.Cell.ForkList.selectedEnd
pub(crate) fn selected_end(ended: bool, recorded: u64, selected: u64) -> bool {
    ended && recorded == selected
}

/// A fork child starts its own log at 0, so one that ended there wrote nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (forked && end == 0),
))]
// lean-link: fork_disposal = RTDB.Cell.ForkList.atInheritance
pub(crate) fn unwritten_fork(forked: bool, end: u64) -> bool {
    forked && end == 0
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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if disposal && same_pool { db } else { None },
))]
pub(super) fn invited<D>(db: Option<D>, disposal: bool, same_pool: bool) -> Option<D> {
    if same_pool && disposal { db } else { None }
}

/// Rank is queried only for a claim by the requesting node.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match claim {
        Some((true, shard)) => out == Some(shard),
        _ => out == None,
    },
))]
pub(super) fn claimed_shard<S>(claim: Option<(bool, S)>) -> Option<S> {
    match claim {
        Some((same_node, shard)) if same_node => Some(shard),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (ended && terminal_gone && name_gone),
))]
pub(super) fn already_forgotten(ended: bool, terminal_gone: bool, name_gone: bool) -> bool {
    ended && terminal_gone && name_gone
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same && unbound),
))]
pub(super) fn unbound_timer(same: bool, unbound: bool) -> bool {
    same && unbound
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same && !survives),
))]
pub(super) fn disposed_timer(same: bool, survives: bool) -> bool {
    same && !survives
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same && !disposal && !survives),
))]
// lean-link: fork_disposal = RTDB.Cell.ForkList.clearMarker
pub(super) fn clear_before_disposal(same: bool, disposal: bool, survives: bool) -> bool {
    same && !disposal && !survives
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!ended && reserved_elsewhere),
))]
// lean-link: fork_disposal = RTDB.Cell.ForkList.foreignReservation
pub(crate) fn foreign_reservation(ended: bool, reserved_elsewhere: bool) -> bool {
    !ended && reserved_elsewhere
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!same_pool && names_database),
))]
// lean-link: fork_disposal = RTDB.Cell.ForkList.keepBinding
pub(crate) fn keep_binding(same_pool: bool, names_database: bool) -> bool {
    !same_pool && names_database
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!retired && !admitted),
))]
// lean-link: fork_disposal = RTDB.Cell.ForkList.openHeldTail
pub(crate) fn open_held_tail(retired: bool, admitted: bool) -> bool {
    !retired && !admitted
}

/// None means no record was selected.
/// A missing publication for a selected record is a mismatch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (publication_matches != Some(false)),
))]
pub(super) fn publication_allows_walk(publication_matches: Option<bool>) -> bool {
    match publication_matches {
        Some(published) => published,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (dropped && dropped_head),
))]
// lean-link: fork_disposal = RTDB.Cell.ForkList.checkInheritance
pub(crate) fn check_inheritance(dropped: bool, dropped_head: bool) -> bool {
    dropped && dropped_head
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (collected && unborn && named && !discarding),
))]
// lean-link: fork_disposal = RTDB.Cell.ForkList.armRegisters
pub(crate) fn arm_registers(collected: bool, unborn: bool, named: bool, discarding: bool) -> bool {
    collected && unborn && named && !discarding
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (discarding || discarded),
))]
// lean-link: fork_disposal = RTDB.Cell.ForkList.keepBirth
pub(crate) fn keep_birth(discarding: bool, discarded: bool) -> bool {
    discarding || discarded
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (ours && ended && same_position),
))]
// lean-link: fork_disposal = RTDB.Cell.ForkList.disposeHead
pub(crate) fn dispose_head(ours: bool, ended: bool, same_position: bool) -> bool {
    ours && ended && same_position
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (ended && !rooted),
))]
// lean-link: fork_disposal = RTDB.Cell.ForkList.inspectIncident
pub(crate) fn inspect_incident(ended: bool, rooted: bool) -> bool {
    ended && !rooted
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Envelope<T> {
    Named(T),
    Unbound(T),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match envelope {
        Envelope::Named(record) => Some(record),
        Envelope::Unbound(record) => Some(record),
    },
))]
pub(crate) fn selected_record<T>(envelope: Envelope<T>) -> Option<T> {
    match envelope {
        Envelope::Named(record) | Envelope::Unbound(record) => Some(record),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if missing { Ok(None) } else if retired { Ok(Some(fence)) } else { Err(error) },
))]
pub(crate) fn refused_head<T, E>(missing: bool, retired: bool, fence: T, error: E) -> Result<Option<T>, E> {
    if missing { return Ok(None); }
    if retired { return Ok(Some(fence)); }
    Err(error)
}
