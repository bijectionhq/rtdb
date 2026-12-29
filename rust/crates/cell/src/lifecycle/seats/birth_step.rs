//! Which edge, deadlines and evidence each kind of birth has, and when the timers of an attempt end it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a birth starts from.
#[derive(Clone, Copy)]
pub(super) enum BirthKind {
    /// Nothing.
    Created,
    /// A cut of a parent that goes on.
    Forked,
    /// The newest root of a database that was declared lost.
    LossSuccessor,
}

/// How a lineage says that a database came from its parent.
#[derive(Clone, Copy)]
pub(super) enum Descent {
    Fork,
    BitemporalFork,
    DeclaredLoss,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `at` moved on by `bound`, and held at the last time that there is.
pub open spec fn moved_on(at: i64, bound: i64) -> int {
    if at + bound <= i64::MAX { at + bound } else { i64::MAX as int }
}

}

/// A length in microseconds, held at the longest that a time can be moved by.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        micros <= i64::MAX ==> out == micros,
        micros > i64::MAX ==> out == i64::MAX,
))]
pub(super) fn bound_micros(micros: u128) -> i64 {
    if micros <= i64::MAX as u128 { micros as i64 } else { i64::MAX }
}

/// When an attempt that began by `latest` has had its time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 <= bound,
    ensures out == moved_on(latest, bound), latest <= out,
))]
pub(super) fn expires_at(latest: i64, bound: i64) -> i64 {
    if latest <= i64::MAX - bound { latest + bound } else { i64::MAX }
}

/// The latest possible start plus the representable part of the bound, capped at the last timestamp.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        latest <= out,
        out == moved_on(latest, if micros > i64::MAX { i64::MAX } else { micros as i64 }),
))]
pub(crate) fn birth_deadline(latest: i64, micros: u128) -> i64 {
    expires_at(latest, bound_micros(micros))
}

/// The wall clock as a timer takes it: none is set before the epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        0 <= out,
        0 <= millis ==> out == millis,
        millis < 0 ==> out == 0,
))]
pub(super) fn since_epoch(millis: i64) -> i64 {
    if millis < 0 { 0 } else { millis }
}

/// Whether a birth shares a cut with the database that it goes on from, which its record then names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> kind is LossSuccessor,
))]
pub(super) fn records_loss_cut(kind: BirthKind) -> bool {
    match kind {
        BirthKind::LossSuccessor => true,
        BirthKind::Created | BirthKind::Forked => false,
    }
}

/// Whether the edge that settles gives the parent a file to collect. A lost parent collects nothing any more.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> kind is Forked,
))]
pub(super) fn collects_parent(kind: BirthKind) -> bool {
    match kind {
        BirthKind::Forked => true,
        BirthKind::Created | BirthKind::LossSuccessor => false,
    }
}

/// Whether a database goes on from a loss, and not beside a parent that stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> descent is DeclaredLoss,
))]
pub(super) fn succeeds_loss(descent: Descent) -> bool {
    match descent {
        Descent::DeclaredLoss => true,
        Descent::Fork | Descent::BitemporalFork => false,
    }
}
