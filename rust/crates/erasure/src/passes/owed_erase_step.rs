//! Ledger coverage, lost suffix bounds and outstanding hold decisions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub enum HoldAction {
    Wait,
    CheckSlot,
    CheckBirth,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn above(position: u64, published: u64) -> bool {
    position > published
}

pub open spec fn suffix_start(durable: Option<u64>) -> u64 {
    match durable {
        None => 0,
        Some(last) => if last == u64::MAX { last } else { (last + 1) as u64 },
    }
}

pub open spec fn floor(mark: Option<u64>) -> u64 {
    match mark { Some(at) => at, None => 0 }
}

pub open spec fn action(kept: Option<bool>) -> HoldAction {
    match kept {
        Some(true) => HoldAction::Wait,
        Some(false) => HoldAction::CheckSlot,
        None => HoldAction::CheckBirth,
    }
}

pub open spec fn waits_on_slot(born: bool, standing: bool) -> bool {
    born && standing
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> above(position, published),
))]
pub(crate) fn unpublished(position: u64, published: u64) -> bool {
    position > published
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (permanent || refused || certificate),
))]
pub(crate) fn lost_start(permanent: bool, refused: bool, certificate: bool) -> bool {
    permanent || refused || certificate
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> coverage == Some(true),
))]
pub(crate) fn flagged_family(coverage: Option<bool>) -> bool {
    match coverage { Some(all) => all, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == suffix_start(durable),
))]
pub(crate) fn first_lost(durable: Option<u64>) -> u64 {
    match durable {
        None => 0,
        Some(last) => if last == u64::MAX { last } else { last + 1 },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == floor(mark),
))]
pub(crate) fn ledger_floor(mark: Option<u64>) -> u64 {
    match mark { Some(at) => at, None => 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (entries > 0),
))]
pub(crate) fn named_loss(entries: usize) -> bool {
    entries > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (holds != 0),
))]
pub(crate) fn holds_pending(holds: usize) -> bool {
    holds != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == action(kept),
))]
pub(crate) fn hold_action(kept: Option<bool>) -> HoldAction {
    match kept {
        Some(true) => HoldAction::Wait,
        Some(false) => HoldAction::CheckSlot,
        None => HoldAction::CheckBirth,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> waits_on_slot(born, standing),
))]
pub(crate) fn slot_wait(born: bool, standing: bool) -> bool {
    born && standing
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same == Some(true),
))]
pub(crate) fn already_recorded(same: Option<bool>) -> bool {
    matches!(same, Some(true))
}
