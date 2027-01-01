//! Version, capacity, read and upload decisions for the in-memory provider.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use std::cmp::Ordering;

/// Keep equality for the provider's page decision.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> order != Some(Ordering::Less),
))]
pub(super) fn include_exact(order: Option<Ordering>) -> bool {
    match order {
        Some(Ordering::Less) => false,
        Some(Ordering::Equal) => true,
        Some(Ordering::Greater) | None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> current == u64::MAX,
    out matches Some(next) ==> next == current + 1,
))]
pub(super) fn next_version(current: u64) -> Option<u64> {
    current.checked_add(1)
}

/// Whether `incoming` more bytes fit once `released` of the retained ones are gone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (if released < retained { retained - released } else { 0 }) + incoming <= limit,
))]
pub(super) fn fits(limit: usize, retained: usize, incoming: usize, released: usize) -> bool {
    let kept = if released < retained { retained - released } else { 0 };
    kept <= limit && incoming <= limit - kept
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn held_after(retained: usize, released: usize, incoming: usize) -> int {
    let kept = if released >= retained { 0 } else { retained - released };
    if kept + incoming <= usize::MAX { kept + incoming } else { usize::MAX as int }
}
}

/// The bytes that the store holds once `released` went and `incoming` came. An overflow is never read as free space.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == held_after(retained, released, incoming)))]
pub(super) fn retained_after(retained: usize, released: usize, incoming: usize) -> usize {
    let kept = if released >= retained { 0 } else { retained - released };
    if incoming <= usize::MAX - kept { kept + incoming } else { usize::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> start <= end && end <= size,
))]
pub(super) fn readable(start: u64, end: u64, size: u64) -> bool {
    start <= end && end <= size
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) enum ConditionalRead<T> {
    Missing,
    Unchanged,
    Changed(T),
}

/// Return the observed version only when its tag differs from the caller's.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Missing <==> entry is None,
    out is Unchanged <==> (entry matches Some((same, _)) && same),
    out matches ConditionalRead::Changed(version) ==> entry == Some((false, version)),
))]
pub(super) fn conditional_read<T>(entry: Option<(bool, T)>) -> ConditionalRead<T> {
    match entry {
        None => ConditionalRead::Missing,
        Some((true, _)) => ConditionalRead::Unchanged,
        Some((false, version)) => ConditionalRead::Changed(version),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (until matches Some(deadline) && now < deadline),
    out matches Some(deadline) ==> until == Some(deadline),
))]
pub(super) fn active_hold(until: Option<i64>, now: i64) -> Option<i64> {
    match until {
        Some(deadline) if now < deadline => Some(deadline),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) enum ForkRequest { Transfer, Cancel }

/// Only cancellation can succeed a second time after the handle was consumed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> exact == Some(true) || (exact is None && request is Cancel),
))]
pub(super) fn permits_fork(request: ForkRequest, exact: Option<bool>) -> bool {
    match exact {
        Some(same) => same,
        None => matches!(request, ForkRequest::Cancel),
    }
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Stage<T> {
    Ready(T),
    Cancelled,
    Published,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) enum Completion<T> {
    Publish(T),
    CheckOwner,
    Inactive,
}

/// The handle lookup supplies the key comparison before lending the staged bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Publish <==> (entry matches Some((same, stage)) && same && *stage is Ready),
    out is CheckOwner <==> (entry matches Some((same, stage)) && same && *stage is Published),
    out matches Completion::Publish(bytes) ==>
        (entry matches Some((same, stage)) && same && *stage == Stage::Ready(*bytes)),
))]
pub(super) fn completion<T>(entry: Option<(bool, &Stage<T>)>) -> Completion<&T> {
    match entry {
        Some((true, Stage::Ready(bytes))) => Completion::Publish(bytes),
        Some((true, Stage::Published)) => Completion::CheckOwner,
        Some((true, Stage::Cancelled)) | Some((false, _)) | None => Completion::Inactive,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> *old(stage) is Ready,
    out ==> *final(stage) is Cancelled,
    !out ==> *final(stage) == *old(stage),
))]
pub(super) fn revoke<T>(stage: &mut Stage<T>) -> bool {
    if matches!(stage, Stage::Ready(_)) {
        *stage = Stage::Cancelled;
        true
    } else {
        false
    }
}
