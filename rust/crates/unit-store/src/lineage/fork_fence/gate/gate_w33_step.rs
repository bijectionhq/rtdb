//! When a gate can reuse, renew, repair or end its lease.
//!
//! `verification/verus/w33_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::gate_step::Lease;

pub(super) enum LeaseOpening<T> {
    Write { seq: u64, expected: Option<T> },
    Fenced,
    Exhausted,
}

/// Opening advances the sequence and preserves the compare tag of the record it replaces.
/// A newer epoch fences this writer even when that record has exhausted its sequence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match previous {
        None => LeaseOpening::Write { seq: 1, expected: None },
        Some((stored, seq, tag)) => if stored > epoch {
            LeaseOpening::Fenced
        } else if seq == u64::MAX {
            LeaseOpening::Exhausted
        } else {
            LeaseOpening::Write { seq: (seq + 1) as u64, expected: Some(tag) }
        },
    },
))]
pub(super) fn lease_opening<T>(epoch: u64, previous: Option<(u64, u64, T)>) -> LeaseOpening<T> {
    let (stored, seq, tag) = match previous {
        Some(record) => record,
        None => return LeaseOpening::Write { seq: 1, expected: None },
    };
    if stored > epoch {
        return LeaseOpening::Fenced;
    }
    match seq.checked_add(1) {
        Some(next) => LeaseOpening::Write { seq: next, expected: Some(tag) },
        None => LeaseOpening::Exhausted,
    }
}

/// At the boundary the view expires and an idle stream has waited long enough.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (age_ns >= interval_ns),
))]
pub(super) fn interval_elapsed(age_ns: u128, interval_ns: u128) -> bool {
    age_ns >= interval_ns
}

/// Only an open lease can admit a send on a cached view.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (is_open && (age_ns matches Some(age) && age < interval_ns)),
))]
pub(super) fn view_current(age_ns: Option<u128>, interval_ns: u128, is_open: bool) -> bool {
    match age_ns {
        Some(age) => is_open && !interval_elapsed(age, interval_ns),
        None => false,
    }
}

/// Recovery fixes the exact end, even when it retracts an unanswered send.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is None) == (sent == through),
        out matches Some(next) ==> next == through,
))]
pub(super) fn recovered_extent(sent: u64, through: u64) -> Option<u64> {
    if sent == through { None } else { Some(through) }
}

/// An idle stream still owes a live lease while its tail or a recovery is outstanding.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (settled >= sent && !recovery_due),
))]
pub(super) fn may_end(settled: u64, sent: u64, recovery_due: bool) -> bool {
    !super::gate_step::is_unsettled(settled, sent) && !recovery_due
}

pub(super) enum EraserAction {
    Read,
    Renew,
    Skip,
}

/// A read cannot rule out a late write whose answer never came.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Read) == (lease is Absent),
        (out is Renew) == super::gate_step::may_stand(lease),
        (out is Skip) == (lease is Ended),
))]
pub(super) fn eraser_action(lease: Lease) -> EraserAction {
    match lease {
        Lease::Absent => EraserAction::Read,
        Lease::Standing | Lease::Unanswered => EraserAction::Renew,
        Lease::Ended => EraserAction::Skip,
    }
}

/// With no local lease, only a live record of this epoch needs renewal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (observed == Some((epoch, false))),
))]
pub(super) fn renew_observed(epoch: u64, observed: Option<(u64, bool)>) -> bool {
    match observed {
        Some((stored_epoch, ended)) => stored_epoch == epoch && !ended,
        None => false,
    }
}

/// Whether a renewal opens a lease before it reads the slot. Only a stored lease that has not ended needs none. One whose last
/// write has no answer is opened again, because nothing says which lease is stored.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(lease is Standing)))]
pub(super) fn must_open(lease: Lease) -> bool {
    match lease {
        Lease::Standing => false,
        Lease::Absent | Lease::Ended | Lease::Unanswered => true,
    }
}
