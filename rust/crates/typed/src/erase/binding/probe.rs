//! What a descendant is asked about a binding, what it answers, and what an answer carries.
//!
//! `verification/verus/binding_probe` mounts this file.

#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;

use rtdb_value::{coord::{DatabaseId, Version}, hash::Digest};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::unit::BoundUnit;

/// A point in the placed live-unit relation, optionally requiring an issued incarnation.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, serde::Serialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize)))]
pub struct BindingRef {
    pub place: Vec<u8>,
    pub subject: Digest,
    pub intent: BindingIntent,
}

/// The exact unit the writer sealed under, with or without permission to create it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, Ord, PartialEq, PartialOrd, serde::Serialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize)))]
pub enum BindingIntent {
    Propose(BoundUnit),
    Existing(BoundUnit),
    Adopt { unit: BoundUnit, descendant: DatabaseId },
    Attach { unit: BoundUnit, descendant: DatabaseId },
}

/// The owner reads the live binding and checks closure at one ordered predecessor.
/// A point with no current incarnation is vacant even after its old closure evidence has retired.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum BindingState {
    Vacant,
    Live(BoundUnit),
    Freezing,
    Closed,
}

/// Per lineage, how far its erases are applied.
pub type AdoptionBasis = BTreeMap<DatabaseId, Version>;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DescendantBindingProbe {
    Live { unit: BoundUnit, issued: Version, basis: AdoptionBasis },
    Freezing,
    NotLive,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ProbeBatchError {
    Incomplete,
    Freezing,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AdoptionRefusal {
    InvalidDescendant,
    Unavailable,
    ProbeRequired,
    Retired,
    Closed,
    Freezing,
}

/// The evidence that admits an adoption.
pub(super) enum Carried<'a> {
    /// The birth of the descendant alone.
    Birth,
    /// The answer of the descendant, under this basis.
    Probe(&'a AdoptionBasis),
}

#[cfg(verus_keep_ghost)]
verus! {

impl BindingIntent {
    pub open spec fn names_unit(self) -> BoundUnit {
        match self {
            BindingIntent::Propose(unit) => unit,
            BindingIntent::Existing(unit) => unit,
            BindingIntent::Adopt { unit, .. } => unit,
            BindingIntent::Attach { unit, .. } => unit,
        }
    }

    pub open spec fn names_descendant(self) -> Option<DatabaseId> {
        match self {
            BindingIntent::Adopt { descendant, .. } => Some(descendant),
            BindingIntent::Attach { descendant, .. } => Some(descendant),
            _ => None,
        }
    }
}

/// Whether `answer` settles a question about `unit`: it is of that very unit, and no erase is halfway through it.
pub open spec fn settles(unit: BoundUnit, answer: DescendantBindingProbe) -> bool {
    match answer {
        DescendantBindingProbe::Live { unit: live, .. } => live == unit,
        DescendantBindingProbe::NotLive => true,
        DescendantBindingProbe::Freezing => false,
    }
}

/// One answer for each question, in order, and each settles its own.
pub open spec fn complete(asked: Seq<BindingRef>, answers: Seq<DescendantBindingProbe>) -> bool {
    asked.len() == answers.len()
        && forall|i: int| 0 <= i < asked.len() ==> settles((#[trigger] asked[i]).intent.names_unit(), answers[i])
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl BindingIntent {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.names_unit()))]
    pub fn unit(self) -> BoundUnit {
        match self {
            Self::Propose(unit) | Self::Existing(unit) => unit,
            Self::Adopt { unit, .. } | Self::Attach { unit, .. } => unit,
        }
    }

    /// The intent of these wire fields. Only an adoption names a descendant, and only one that names one can be an attachment
    /// alone.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> (if descendant is Some { !must_exist } else { !attach_only }),
        out matches Some(intent) ==> intent.names_unit() == unit && intent.names_descendant() == descendant
            && (intent is Existing <==> must_exist) && (intent is Attach <==> attach_only),
    ))]
    pub fn from_unit(unit: BoundUnit, must_exist: bool, descendant: Option<DatabaseId>, attach_only: bool) -> Option<Self> {
        match (must_exist, descendant, attach_only) {
            (true, None, false) => Some(Self::Existing(unit)),
            (false, None, false) => Some(Self::Propose(unit)),
            (false, Some(descendant), false) => Some(Self::Adopt { unit, descendant }),
            (false, Some(descendant), true) => Some(Self::Attach { unit, descendant }),
            _ => None,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is Attach)))]
    pub fn attach_only(self) -> bool { matches!(self, Self::Attach { .. }) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.names_descendant()))]
    pub fn descendant(self) -> Option<DatabaseId> {
        match self {
            Self::Adopt { descendant, .. } | Self::Attach { descendant, .. } => Some(descendant),
            Self::Propose(_) | Self::Existing(_) => None,
        }
    }
}

/// Accept a complete, ordered member reply before making any of it available to the judge.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> complete(bindings@, results@),
    out is Err && out->Err_0 is Freezing ==> exists|i: int| 0 <= i < results@.len() && (#[trigger] results@[i]) is Freezing,
))]
pub fn check_probe_batch(bindings: &[BindingRef], results: &[DescendantBindingProbe]) -> Result<(), ProbeBatchError> {
    if bindings.len() != results.len() { return Err(ProbeBatchError::Incomplete); }
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            bindings@.len() == results@.len(), at <= bindings@.len(),
            forall|i: int| 0 <= i < at ==> settles((#[trigger] bindings@[i]).intent.names_unit(), results@[i]),
        decreases bindings@.len() - at,
    ))]
    while at < bindings.len() {
        let asked = bindings[at].intent.unit();
        match &results[at] {
            DescendantBindingProbe::Live { unit, .. } => if !unit.same(asked) { return Err(ProbeBatchError::Incomplete); },
            DescendantBindingProbe::NotLive => {}
            DescendantBindingProbe::Freezing => return Err(ProbeBatchError::Freezing),
        }
        at += 1;
    }
    Ok(())
}

/// What a descendant born at `birth` answers about `unit`, where its binding point is in `state`. `issued` reads when the live
/// row was issued, and a row that does not tell is an error, never an answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(issued, ()),
    ensures match state {
        BindingState::Freezing => out is Ok && out->Ok_0 is Freezing,
        BindingState::Live(live) => if live != unit {
            out is Ok && out->Ok_0 is NotLive
        } else {
            exists|row: Result<Version, E>| #[trigger] call_ensures(issued, (), row) && match row {
                Ok(at) => if at.0 > birth.0 {
                    out == Ok::<DescendantBindingProbe, E>(DescendantBindingProbe::Live { unit, issued: at, basis })
                } else {
                    out is Ok && out->Ok_0 is NotLive
                },
                Err(unread) => out == Err::<DescendantBindingProbe, E>(unread),
            }
        },
        _ => out is Ok && out->Ok_0 is NotLive,
    },
))]
pub(super) fn probe_answer<E>(
    state: BindingState, unit: BoundUnit, birth: Version, basis: AdoptionBasis, issued: impl FnOnce() -> Result<Version, E>,
) -> Result<DescendantBindingProbe, E> {
    match state {
        BindingState::Freezing => Ok(DescendantBindingProbe::Freezing),
        BindingState::Live(live) => {
            if !live.same(unit) { return Ok(DescendantBindingProbe::NotLive); }
            match issued() {
                Ok(at) => if at.0 <= birth.0 {
                    Ok(DescendantBindingProbe::NotLive)
                } else {
                    Ok(DescendantBindingProbe::Live { unit, issued: at, basis })
                },
                Err(unread) => Err(unread),
            }
        }
        BindingState::Vacant | BindingState::Closed => Ok(DescendantBindingProbe::NotLive),
    }
}

/// What admits the adoption of `unit` from a descendant born at `through`. `born` says that its birth alone does. Otherwise it
/// must have answered, and `covers` judges the basis of its answer. Without an answer the descendant still has to be asked.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|basis: &AdoptionBasis| #[trigger] call_requires(covers, (basis,)),
    ensures match out {
        Ok(Carried::Birth) => born,
        Ok(Carried::Probe(basis)) => !born && call_ensures(covers, (basis,), true) && match answer {
            Some(DescendantBindingProbe::Live { unit: live, issued, basis: told }) =>
                *live == unit && issued.0 > through.0 && *told == *basis,
            _ => false,
        },
        Err(AdoptionRefusal::ProbeRequired) => !born && answer is None,
        Err(AdoptionRefusal::Freezing) => !born && match answer {
            Some(DescendantBindingProbe::Freezing) => true,
            _ => false,
        },
        Err(AdoptionRefusal::Closed) => !born && match answer {
            Some(DescendantBindingProbe::Live { unit: live, issued, .. }) => *live != unit || issued.0 <= through.0,
            Some(DescendantBindingProbe::NotLive) => true,
            _ => false,
        },
        Err(AdoptionRefusal::Retired) => !born && match answer {
            Some(DescendantBindingProbe::Live { unit: live, issued, basis }) =>
                *live == unit && issued.0 > through.0 && call_ensures(covers, (basis,), false),
            _ => false,
        },
        Err(_) => false,
    },
))]
pub(super) fn adopted<'a>(
    unit: BoundUnit, born: bool, through: Version, answer: Option<&'a DescendantBindingProbe>,
    covers: impl Fn(&AdoptionBasis) -> bool,
) -> Result<Carried<'a>, AdoptionRefusal> {
    if born { return Ok(Carried::Birth); }
    let Some(answer) = answer else { return Err(AdoptionRefusal::ProbeRequired); };
    match answer {
        DescendantBindingProbe::Live { unit: live, issued, basis } => {
            if !live.same(unit) || issued.0 <= through.0 { return Err(AdoptionRefusal::Closed); }
            if covers(basis) { Ok(Carried::Probe(basis)) } else { Err(AdoptionRefusal::Retired) }
        }
        DescendantBindingProbe::NotLive => Err(AdoptionRefusal::Closed),
        DescendantBindingProbe::Freezing => Err(AdoptionRefusal::Freezing),
    }
}
