//! Which epoch, generation and frame an adapter submission may rest on.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the epoch that an exchange bound stands to the one that serves.
pub(super) enum Binding {
    InForce,
    /// Another epoch serves, or none does here.
    Superseded(Option<u64>),
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn least(left: u64, right: u64) -> u64 {
    if left <= right { left } else { right }
}
}

/// Whether the generation that a decision rests on is no longer the one that serves. Each is an incarnation and its count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> serving == Some(basis),
))]
pub(super) fn generation_ended(basis: (u128, u64), serving: Option<(u128, u64)>) -> bool {
    match serving {
        Some(serving) => serving.0 != basis.0 || serving.1 != basis.1,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is InForce <==> serving == Some(bound),
        out matches Binding::Superseded(current) ==> current == serving,
))]
pub(super) fn bound_epoch(serving: Option<u64>, bound: u64) -> Binding {
    match serving {
        Some(current) if current == bound => Binding::InForce,
        _ => Binding::Superseded(serving),
    }
}

/// The epoch that a handoff names in place of the one in force, if it names another.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if asked == Some(current) { None } else { asked }),
))]
pub(super) fn other_epoch(asked: Option<u64>, current: u64) -> Option<u64> {
    match asked {
        Some(from) if from != current => asked,
        _ => None,
    }
}

/// Whether a position lies past the applied head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> at <= head))]
pub(super) fn past_head(at: u64, head: u64) -> bool {
    at > head
}

/// Whether a segment holds no batch yet: its writer has committed nothing at or above its first position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> base <= head))]
pub(crate) fn is_unwritten(head: u64, base: u64) -> bool {
    head < base
}

/// Whether the tip needs its frame beside its seal. A seal states a log position, and no version where the two differ.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ((0 < offset || offset < 0) && seated)))]
pub(super) fn needs_frame(offset: i64, seated: bool) -> bool {
    offset != 0 && seated
}

/// The last position that a seal shows as committed: what its batch holds of the commit, or the end of the segment before.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        batch matches Some(batch) ==> out == least(batch.0, batch.1),
        batch is None ==> out == predecessor_end,
))]
pub(super) fn reached(batch: Option<(u64, u64)>, predecessor_end: u64) -> u64 {
    match batch {
        Some((last, commit)) => if last < commit { last } else { commit },
        None => predecessor_end,
    }
}

/// Whether a receipt claims an admission that the durable row does not record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (claims ==> !differs)))]
pub(super) fn claims_other_admission(claims: bool, differs: bool) -> bool {
    claims && differs
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (decided || applied),
))]
pub(super) fn frame_expected(decided: bool, applied: bool) -> bool {
    decided || applied
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum SealCheck {
    Accept,
    MissingQuorum,
    Unsealed,
}

/// A fresh answer must show commitment. Even a replay needs a frame when quorum was requested.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is MissingQuorum <==> (quorum && evidence is None),
        out is Unsealed <==> ((!quorum || evidence is Some) && !replayed && evidence != Some(true)),
        out is Accept <==> ((!quorum || evidence is Some) && (replayed || evidence == Some(true))),
))]
pub(super) fn check_seal(quorum: bool, replayed: bool, evidence: Option<bool>) -> SealCheck {
    if quorum && evidence.is_none() {
        SealCheck::MissingQuorum
    } else if !replayed && !matches!(evidence, Some(true)) {
        SealCheck::Unsealed
    } else {
        SealCheck::Accept
    }
}
