//! Whether an id is free for a replacement, which certified cut admits a born one, and what a settled record says.
//!
//! `verification/verus/w18_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where an earlier use of a replacement's id shows, in the order in which the places are read. Disposal records the end
/// before it deletes the birth record, and a fence writes its record before it spends the id, so this order misses neither.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Look {
    Named,
    Ended,
    Unborn,
    Spent,
}

/// What is known of an id after a look.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Looked {
    Taken,
    Free,
    Next(Look),
}

/// What a record that must have settled says of the one that was written.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Settled {
    Same,
    /// Another import wrote it.
    Fenced,
    /// It cannot be read back.
    Unsettled,
}

/// The cut that an admission proves, beside the one at which the replacement was born.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct ProvedCut {
    pub(super) version: u64,
    /// The version that the certificate covers.
    pub(super) covered: u64,
    pub(super) micros: i64,
    pub(super) born_version: u64,
    pub(super) born_micros: i64,
}

#[cfg(verus_keep_ghost)]
verus! {

/// How many places are read before this one.
pub(super) open spec fn rank(look: Look) -> int {
    match look {
        Look::Named => 0,
        Look::Ended => 1,
        Look::Unborn => 2,
        Look::Spent => 3,
    }
}

pub(super) open spec fn at_birth(cut: ProvedCut) -> bool {
    cut.version == cut.born_version && cut.covered == cut.born_version && cut.micros == cut.born_micros
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures rank(out) == 0))]
pub(super) fn first_look() -> Look {
    Look::Named
}

/// The place to read after this one. No place is left out, and the spent ids are read last.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(next) ==> rank(next) == rank(look) + 1,
        out is None <==> look is Spent,
))]
pub(super) fn next_look(look: Look) -> Option<Look> {
    match look {
        Look::Named => Some(Look::Ended),
        Look::Ended => Some(Look::Unborn),
        Look::Unborn => Some(Look::Spent),
        Look::Spent => None,
    }
}

/// An id is free only after the last look, and taken at the first place that shows it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Taken <==> found,
        out is Free <==> !found && look is Spent,
        out matches Looked::Next(next) ==> rank(next) == rank(look) + 1,
))]
pub(super) fn after_look(look: Look, found: bool) -> Looked {
    if found {
        return Looked::Taken;
    }
    match next_look(look) {
        Some(next) => Looked::Next(next),
        None => Looked::Free,
    }
}

/// The microseconds of a bound, or the most that a timestamp holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 0,
        bound <= i64::MAX ==> out == bound,
        bound > i64::MAX ==> out == i64::MAX,
))]
pub(super) fn bound_micros(bound: u128) -> i64 {
    if bound <= i64::MAX as u128 { bound as i64 } else { i64::MAX }
}

/// When the timer of an import fires. A time past the last timestamp is the last one, and never an early one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bound >= 0,
    ensures
        out >= end,
        end + bound <= i64::MAX ==> out == end + bound,
        end + bound > i64::MAX ==> out == i64::MAX,
))]
pub(super) fn timer_at(end: i64, bound: i64) -> i64 {
    if end > i64::MAX - bound { i64::MAX } else { end + bound }
}

/// The recovery node must answer for the requested source, replacement and covered
/// version under the same database certificate, even on a retry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (born == requested && same_certificate),
))]
pub(super) fn matches_intent(born: (u128, u128, u64), requested: (u128, u128, u64), same_certificate: bool) -> bool {
    let (source, replacement, version) = born;
    source == requested.0 && replacement == requested.1 && version == requested.2 && same_certificate
}

/// Whether the certificate, the cut and the digest of the birth all name the replacement's own birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> source && basis && digest))]
pub(super) fn is_own_birth(source: bool, basis: bool, digest: bool) -> bool {
    source && basis && digest
}

/// Whether the proved cut is the one at which the replacement was born, by its version, its certificate and its time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> at_birth(cut)))]
pub(super) fn is_birth_cut(cut: ProvedCut) -> bool {
    cut.version == cut.born_version && cut.covered == cut.born_version && cut.micros == cut.born_micros
}

/// Whether a proof admits the born replacement. Any other source, cut or birth is fenced.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> source && basis && digest && at_birth(cut)))]
pub(super) fn may_admit(source: bool, basis: bool, digest: bool, cut: ProvedCut) -> bool {
    is_own_birth(source, basis, digest) && is_birth_cut(cut)
}

/// Whether the writer that was opened is the replacement's, in its own cell and pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> cell && pool && database))]
pub(super) fn is_own_writer(cell: bool, pool: bool, database: bool) -> bool {
    cell && pool && database
}

/// `same` is none where the record is gone. That tells nothing of who wrote it, so it is no fence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Same <==> same == Some(true),
        out is Fenced <==> same == Some(false),
        out is Unsettled <==> same is None,
))]
pub(super) fn read_back(same: Option<bool>) -> Settled {
    match same {
        Some(true) => Settled::Same,
        Some(false) => Settled::Fenced,
        None => Settled::Unsettled,
    }
}
