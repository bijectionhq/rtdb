//! Whether a member of a fork family may be asked for, and whether it may be read without its writer. The Verus area
//! `family_walk` proves these steps.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: family_walk = RTDB.Read.FamilyIntake.holdsHead
pub open spec fn prefix_confirmed(answered: Option<u64>, recorded: u64) -> bool {
    match answered {
        Some(through) => through == recorded,
        None => false,
    }
}

// lean-link: family_walk = RTDB.Cell.FamilyWalk.admitsEvidence
pub open spec fn admits_evidence(required: bool, observed: Option<bool>) -> bool {
    match observed {
        Some(allowed) => allowed,
        None => !required,
    }
}
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Evidence {
    /// Coverage is measured only for a binding whose audience admitted the caller.
    Coverage(Option<bool>),
    /// An absent route leaves the local head to be checked.
    Route(Option<bool>),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    evidence matches Evidence::Coverage(covered) ==> (out == admits_evidence(true, covered) && (out <==> covered == Some(true))),
    evidence matches Evidence::Route(local) ==> (out == admits_evidence(false, local) && (out <==> local != Some(false))),
))]
pub(super) fn member_gate(evidence: Evidence) -> bool {
    match evidence {
        Evidence::Coverage(covered) => matches!(covered, Some(true)),
        Evidence::Route(local) => !matches!(local, Some(false)),
    }
}

/// What the head register names, and what a quorum round after that read answered.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Rest {
    Awake,
    /// Parked with everything through `recorded`. `answered` is what the round names, and `None` where it names no parked root.
    Parked { recorded: u64, answered: Option<u64> },
    Ended,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Prefix {
    Recorded,
    Ended,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ReadBy {
    /// Its writer answers for it.
    Writer,
    /// The prefix that the register names, on any node.
    Prefix(Prefix),
    /// Nobody yet: the head moves.
    Nobody,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        rest matches Rest::Parked { recorded, answered } ==> (out is Prefix <==> prefix_confirmed(answered, recorded)),
        out is Writer <==> rest is Awake,
        out is Prefix ==> (rest matches Rest::Parked { recorded, answered } ==> answered == Some(recorded)),
        out == ReadBy::Prefix(Prefix::Ended) <==> rest is Ended,
        out == ReadBy::Prefix(Prefix::Recorded) <==> rest is Parked && out is Prefix,
        rest is Ended ==> out is Prefix,
        rest matches Rest::Parked { recorded, answered } ==> (answered == Some(recorded) ==> out is Prefix),
))]
pub(super) fn read_by(rest: Rest) -> ReadBy {
    match rest {
        Rest::Awake => ReadBy::Writer,
        Rest::Ended => ReadBy::Prefix(Prefix::Ended),
        Rest::Parked { recorded, answered: Some(answered) } => {
            if answered == recorded { ReadBy::Prefix(Prefix::Recorded) } else { ReadBy::Nobody }
        }
        Rest::Parked { answered: None, .. } => ReadBy::Nobody,
    }
}
