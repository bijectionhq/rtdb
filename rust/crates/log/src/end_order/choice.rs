//! Which parts of the selected terminal evidence name the order.
//! These are the fields deserialized from the Named record itself.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "snake_case"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Deserialize)))]
pub(super) enum Basis {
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
    pub(super) coverage: Coverage,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "snake_case"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Deserialize)))]
pub(super) enum Coverage {
    Family { statement: [u8; 32] },
    TargetOnly,
    EndedBranch {},
}

pub(super) enum Source {
    Unordered,
    Recorded,
    Statement { statement: [u8; 32], restore: Option<[u8; 32]>, quarantine: Option<[u8; 32]> },
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match basis {
        Basis::Unbound | Basis::Family {} => Source::Unordered,
        Basis::Ordered(order) => match order.coverage {
            Coverage::Family { statement } => Source::Statement {
                statement, restore: order.restore,
                quarantine: match scope {
                    Scope::Ordinary => None,
                    Scope::Quarantined { evidence_digest } => Some(evidence_digest),
                },
            },
            Coverage::TargetOnly | Coverage::EndedBranch {} => Source::Recorded,
        },
    },
))]
pub(super) fn source(basis: Basis, scope: Scope) -> Source {
    let Basis::Ordered(Statement { restore, coverage }) = basis else { return Source::Unordered };
    let quarantine = match scope {
        Scope::Quarantined { evidence_digest } => Some(evidence_digest),
        Scope::Ordinary => None,
    };
    match coverage {
        Coverage::Family { statement } => Source::Statement { statement, restore, quarantine },
        Coverage::EndedBranch {} | Coverage::TargetOnly => Source::Recorded,
    }
}
