//! Change-feed byte limits, positioned refusals, lapse order and release boundaries.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Frame<T> { Control(T), Released }

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Audience { PublicOnly, Unrestricted, Scoped }

/// A feed observes erasures and cuts across the whole database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> audience is Unrestricted))]
pub(super) fn raw_feed(audience: Audience) -> bool {
    match audience {
        Audience::Unrestricted => true,
        Audience::PublicOnly | Audience::Scoped => false,
    }
}

/// The wire outcome without its payload. The stream can send control traffic between released batches.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Event {
    Missing, Page, Refusal, Restored, Registered, InterestRefused, Unregistered, Ended,
    FloorsAdvanced, RetainedFloorAdvanced, WitnessInvalidated, CursorPinned, CursorPinLapsing,
    CursorAcknowledged, AuthorityRegistered, AuthorityRenewed, AuthorityRefused, AuthorityUnregistered, AuthorityEnded,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> event is Page || event is WitnessInvalidated || event is Restored
        || event is FloorsAdvanced || event is RetainedFloorAdvanced,
))]
pub(super) fn requires_release(event: Event) -> bool {
    match event {
        Event::Page | Event::WitnessInvalidated | Event::Restored
        | Event::FloorsAdvanced | Event::RetainedFloorAdvanced => true,
        Event::Missing | Event::Refusal | Event::Registered | Event::InterestRefused
        | Event::Unregistered | Event::Ended | Event::CursorPinned | Event::CursorPinLapsing
        | Event::CursorAcknowledged | Event::AuthorityRegistered | Event::AuthorityRenewed
        | Event::AuthorityRefused | Event::AuthorityUnregistered | Event::AuthorityEnded => false,
    }
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn bytes(mib: int) -> int {
    mib * 1048576
}

pub(crate) open spec fn unguarded<T>(frame: Frame<T>) -> Option<T> {
    match frame { Frame::Control(reply) => Some(reply), Frame::Released => None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count <= 4095,
    ensures out == bytes(count as int),
))]
pub(crate) const fn mebibytes(count: u16) -> usize {
    count as usize * 1024 * 1024
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bytes(64),
))]
pub(crate) const fn interest_budget() -> usize {
    let retained_mib = 64;
    mebibytes(retained_mib)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bytes(64),
))]
pub(crate) const fn message_limit() -> usize {
    mebibytes(64)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(limit as u64),
))]
pub(crate) fn wire_limit(limit: usize) -> Option<u64> {
    Some(limit as u64)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(position),
))]
pub(crate) fn offending_position<T>(position: T) -> Option<T> {
    Some(position)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == id, out.1 == reason, out.2,
))]
pub(crate) fn lapse<T>(id: u64, reason: T) -> (u64, T, bool) {
    (id, reason, true)
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(replies)@ == old(replies)@.push((id, refusal)),
))]
pub(crate) fn append_lapse<T>(replies: &mut Vec<(u64, T)>, id: u64, refusal: T) {
    replies.push((id, refusal));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == unguarded(frame),
))]
pub(crate) fn control_reply<T>(frame: Frame<T>) -> Option<T> {
    match frame {
        Frame::Control(reply) => Some(reply),
        Frame::Released => None,
    }
}
