//! When the gate of a descendant stream closes, how long its lease stands, and what it keeps of a slot that changed.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the gate knows of its lease.
#[derive(Clone, Copy)]
pub enum Lease {
    /// It wrote none that still stands.
    Absent,
    /// It is stored and has not ended.
    Standing,
    /// It is stored and has ended.
    Ended,
    /// Its last write has no answer, so it may stand.
    Unanswered,
}

#[cfg(verus_keep_ghost)]
verus! {
/// Whether a lease may still admit a send.
pub open spec fn may_stand(lease: Lease) -> bool { lease is Standing || lease is Unanswered }

/// Whether appends of the stream have no answer yet.
pub open spec fn tail(settled: u64, sent: u64) -> bool { settled < sent }

/// The mark that an issuer has to reach after two of its publications left the slot.
pub open spec fn owed(held: Option<u64>, published: u64) -> u64 {
    match held { Some(mark) => if mark >= published { mark } else { published }, None => published }
}
}

/// Whether a stream has a gate. The founder of a family has no ancestor whose holds could stop it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (member != family && ancestors > 0),
))]
pub(super) fn is_gated(member: u128, family: u128, ancestors: usize) -> bool {
    member != family && ancestors != 0
}

/// Whether the gate stops every unit because a removed publication waits for the mark of its issuer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (draining > 0),
))]
pub(super) fn stops_all(draining: usize) -> bool {
    draining > 0
}

/// Whether the lease may stand, so that it has to be ended once the stream is idle.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == may_stand(lease),
))]
pub(super) fn is_owed_end(lease: Lease) -> bool {
    match lease {
        Lease::Standing | Lease::Unanswered => true,
        Lease::Absent | Lease::Ended => false,
    }
}

/// Whether an idle tick may end the lease. One with an unknown tail stands until recovery settles it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (may_stand(lease) && !unsettled),
))]
pub(super) fn is_due(lease: Lease, unsettled: bool) -> bool {
    is_owed_end(lease) && !unsettled
}

/// Whether the stream sent appends that the keeper has not settled.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == tail(settled, sent),
))]
pub(super) fn is_unsettled(settled: u64, sent: u64) -> bool {
    settled < sent
}

/// Whether an acknowledgement settles more than was settled.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (settled < through),
))]
pub(super) fn settles_more(settled: u64, through: u64) -> bool {
    through > settled
}

/// Whether an operator is told of a fence now: once, after it stood for `long`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!told && stood >= long),
))]
pub(super) fn is_told_now(told: bool, stood: u128, long: u128) -> bool {
    !told && stood >= long
}

/// Whether the closures that the gate read at a mark still say what the ledger holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (read == mark),
))]
pub(super) fn keeps_closures(read: Option<u64>, mark: Option<u64>) -> bool {
    match (read, mark) {
        (Some(read), Some(mark)) => read == mark,
        (None, None) => true,
        _ => false,
    }
}

/// The mark that ends the wait for an issuer: the highest one of its removed publications.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == owed(held, published), out >= published, held matches Some(mark) ==> out >= mark,
))]
pub(super) fn owed_mark(held: Option<u64>, published: u64) -> u64 {
    match held {
        Some(mark) => if mark >= published { mark } else { published },
        None => published,
    }
}

/// Whether an instance of the slot is still the publication that the gate saw. A hold under its identity is not.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same && !hold),
))]
pub(super) fn is_still_published(same: bool, hold: bool) -> bool {
    same && !hold
}

/// Whether the writer has to recover its tail: a fence that the gate had not seen may order against an append of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (unseen && unsettled),
))]
pub(super) fn wakes_recovery(unseen: bool, unsettled: bool) -> bool {
    unseen && unsettled
}

/// Whether an ended issuer needs no further judgement: the slot has none of its instances, and its holds wait for no decision.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (instances == 0 && decided),
))]
pub(super) fn is_judged(instances: usize, decided: bool) -> bool {
    instances == 0 && decided
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (mask matches Some(m) && (read is None || (read matches Some(r) && r < m))),
))]
pub(crate) fn mask_moved(mask: Option<u64>, read: Option<u64>) -> bool {
    match (mask, read) {
        (None, _) => false,
        (Some(_), None) => true,
        (Some(m), Some(r)) => m > r,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> seen != Some(current),
))]
pub(crate) fn publish_generation(seen: Option<u64>, current: u64) -> bool {
    match seen { None => true, Some(old) => old != current }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> decision == Some(true),
))]
pub(crate) fn final_record(decision: Option<bool>) -> bool {
    matches!(decision, Some(true))
}
