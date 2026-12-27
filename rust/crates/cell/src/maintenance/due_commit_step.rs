//! Which pool timer a purpose of a database arms, and for when.
//!
//! `verification/verus/w28_c09_steps` mounts this file and `rust/crates/cell-due` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::maintenance::{due_kind::DueKind, pacing::pacing_millis};

/// What a purpose asks of the pool, with its deadline in microseconds.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Owed {
    Erase(Option<i64>),
    Collect(Option<i64>),
    PinExpiry(i64),
    Dispose(i64),
    RowExpiry(i64),
    ReceiptReclamation(i64),
    FinishErase,
    /// Another act arms it, or nothing does.
    Elsewhere,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn timer_kind(owed: Owed) -> Option<DueKind> {
    match owed {
        Owed::Erase(_) => Some(DueKind::Erasure),
        Owed::Collect(_) | Owed::PinExpiry(_) => Some(DueKind::Collect),
        Owed::Dispose(_) => Some(DueKind::Dispose),
        Owed::RowExpiry(_) => Some(DueKind::RowExpiry),
        Owed::ReceiptReclamation(_) => Some(DueKind::Maintenance),
        Owed::FinishErase => Some(DueKind::FinishErase),
        Owed::Elsewhere => None,
    }
}

/// An act without a deadline is due now, which the queue writes as zero.
pub(crate) open spec fn paced(deadline: Option<i64>) -> int {
    match deadline {
        Some(at) => crate::maintenance::pacing::pacing_of(at as int),
        None => 0,
    }
}

pub(crate) open spec fn deadline_of(owed: Owed) -> Option<i64> {
    match owed {
        Owed::Erase(at) | Owed::Collect(at) => at,
        Owed::PinExpiry(at) | Owed::Dispose(at) | Owed::RowExpiry(at) | Owed::ReceiptReclamation(at) => Some(at),
        Owed::FinishErase | Owed::Elsewhere => None,
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == timer_kind(owed)))]
pub(crate) fn kind(owed: Owed) -> Option<DueKind> {
    match owed {
        Owed::Erase(_) => Some(DueKind::Erasure),
        Owed::Collect(_) | Owed::PinExpiry(_) => Some(DueKind::Collect),
        Owed::Dispose(_) => Some(DueKind::Dispose),
        Owed::RowExpiry(_) => Some(DueKind::RowExpiry),
        Owed::ReceiptReclamation(_) => Some(DueKind::Maintenance),
        Owed::FinishErase => Some(DueKind::FinishErase),
        Owed::Elsewhere => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == deadline_of(owed)))]
pub(crate) fn deadline(owed: Owed) -> Option<i64> {
    match owed {
        Owed::Erase(at) | Owed::Collect(at) => at,
        Owed::PinExpiry(at) | Owed::Dispose(at) | Owed::RowExpiry(at) | Owed::ReceiptReclamation(at) => Some(at),
        Owed::FinishErase | Owed::Elsewhere => None,
    }
}

/// The millisecond that a timer is armed for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == paced(deadline)))]
pub(crate) fn fires_at(deadline: Option<i64>) -> i64 {
    match deadline {
        Some(at) => pacing_millis(at),
        None => 0,
    }
}

/// The timer that the purpose arms, none if the pool arms none for it here.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> timer_kind(owed) is Some,
    out matches Some((armed, at)) ==> Some(armed) == timer_kind(owed) && at as int == paced(deadline_of(owed)),
))]
pub(crate) fn armed(owed: Owed) -> Option<(DueKind, i64)> {
    match kind(owed) {
        Some(kind) => Some((kind, fires_at(deadline(owed)))),
        None => None,
    }
}
