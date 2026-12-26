//! Binding a consent to a child and admitting a still-live publication.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: audience_step = RTDB.Cell.FixedAudience.samePublication
pub open spec fn consented(child: bool, name: bool, receipt: bool, audience: bool, ceilings: bool) -> bool {
    receipt && child && name && audience && ceilings
}

// lean-link: audience_step = RTDB.Cell.FixedAudience.copyOwner
pub open spec fn assigned(principal: bool, key: Option<bool>) -> bool {
    principal && key != Some(false)
}

pub open spec fn unexpired(now: i64, expiry: i64) -> bool {
    expiry > now
}

pub open spec fn fresh(tick: u128, until: u128) -> bool {
    until > tick
}

// lean-link: audience_step = RTDB.Cell.FixedAudience.liveObservation
pub open spec fn live_observation(within: bool, lost: bool) -> bool {
    !lost && within
}

// lean-link: audience_step = RTDB.Cell.FixedAudience.copyAllowed
pub open spec fn allowed(live: bool, revoked: bool) -> bool {
    live && !revoked
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == consented(child, name, receipt, audience, ceilings),
))]
pub(super) fn same_target(child: bool, name: bool, receipt: bool, audience: bool, ceilings: bool) -> bool {
    child && name && receipt && audience && ceilings
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (bytes > 0),
))]
pub(super) fn has_birth(bytes: usize) -> bool {
    bytes != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (key != Some(false)),
))]
pub(super) fn key_agrees(key: Option<bool>) -> bool {
    match key { None => true, Some(equal) => equal }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == assigned(principal, key),
))]
pub(super) fn actor_agrees(principal: bool, key: Option<bool>) -> bool {
    principal && key_agrees(key)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == unexpired(now, expiry),
))]
pub(super) fn before_expiry(now: i64, expiry: i64) -> bool {
    now < expiry
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fresh(tick, until),
))]
pub(super) fn proof_fresh(tick: u128, until: u128) -> bool {
    tick < until
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == live_observation(within, lost),
))]
pub(super) fn observation_live(within: bool, lost: bool) -> bool {
    within && !lost
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == allowed(live, revoked),
))]
pub(super) fn may_publish(live: bool, revoked: bool) -> bool {
    !revoked && live
}
