//! When a group of a burst is sealed.
//!
//! `verification/verus/w29_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why a group takes no further write.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Seal {
    ResidentLimit,
    CostLimit,
    Barrier,
    Refresh,
    Idle,
    Control,
    Expiry,
}

/// The window of a group's first pass. Its first request can always attempt exact admission, whatever the pressure.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= 1,
    window >= 1 ==> out == window,
    window == 0 ==> out == 1,
))]
pub(crate) fn first_window(window: usize) -> usize {
    if window == 0 { 1 } else { window }
}

/// The seal of a group that spent its credit or met a barrier.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> admitted != limit && !full && !barrier,
    out == Some(Seal::ResidentLimit) <==> admitted == limit,
    out == Some(Seal::CostLimit) <==> admitted != limit && full,
    out == Some(Seal::Barrier) <==> admitted != limit && !full && barrier,
))]
pub(crate) fn spent(admitted: usize, limit: usize, full: bool, barrier: bool) -> Option<Seal> {
    if admitted == limit {
        Some(Seal::ResidentLimit)
    } else if full {
        Some(Seal::CostLimit)
    } else if barrier {
        Some(Seal::Barrier)
    } else {
        None
    }
}

/// The seal of a group that could take more, where other work goes first or no write is ready.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> !refresh && !idle && !control && !expiry,
    out == Some(Seal::Refresh) <==> refresh,
    out == Some(Seal::Idle) <==> !refresh && idle,
    out == Some(Seal::Control) <==> !refresh && !idle && control,
    out == Some(Seal::Expiry) <==> !refresh && !idle && !control && expiry,
))]
pub(crate) fn gives_way(refresh: bool, idle: bool, control: bool, expiry: bool) -> Option<Seal> {
    if refresh {
        Some(Seal::Refresh)
    } else if idle {
        Some(Seal::Idle)
    } else if control {
        Some(Seal::Control)
    } else if expiry {
        Some(Seal::Expiry)
    } else {
        None
    }
}
