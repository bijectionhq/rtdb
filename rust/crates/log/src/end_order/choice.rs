//! Which parts of the selected terminal evidence name the order.
//! These are the fields deserialized from the Named record itself.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "snake_case"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Deserialize)))]
pub(super) enum Holds {
    Ordered(Statement),
    /// The order names the root of the family and not this database.
    Family {},
    Unbound,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Deserialize)))]
pub(super) enum Scope {
    Ordinary,
    Quarantined { evidence_digest: [u8; 32] },
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Deserialize)))]
pub(super) struct Statement {
    pub(super) restore: Option<[u8; 32]>,
    pub(super) decision: Decision,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "snake_case"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Deserialize)))]
pub(super) enum Decision {
    NoneStands {},
    Released { statement: [u8; 32] },
    TargetOnly,
    ParentEnd {},
}

pub(super) enum Source {
    Unordered,
    Recorded,
    Release { statement: [u8; 32], restore: Option<[u8; 32]>, quarantine: Option<[u8; 32]> },
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match holds {
        Holds::Unbound | Holds::Family {} => Source::Unordered,
        Holds::Ordered(order) => match order.decision {
            Decision::Released { statement } => Source::Release {
                statement, restore: order.restore,
                quarantine: match scope {
                    Scope::Ordinary => None,
                    Scope::Quarantined { evidence_digest } => Some(evidence_digest),
                },
            },
            Decision::NoneStands {} | Decision::TargetOnly | Decision::ParentEnd {} => Source::Recorded,
        },
    },
))]
pub(super) fn source(holds: Holds, scope: Scope) -> Source {
    let Holds::Ordered(Statement { restore, decision }) = holds else { return Source::Unordered };
    let quarantine = match scope {
        Scope::Quarantined { evidence_digest } => Some(evidence_digest),
        Scope::Ordinary => None,
    };
    match decision {
        Decision::Released { statement } => Source::Release { statement, restore, quarantine },
        Decision::TargetOnly | Decision::NoneStands {} | Decision::ParentEnd {} => Source::Recorded,
    }
}
