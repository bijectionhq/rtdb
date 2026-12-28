//! Whether an operator's certificate and the cell's revocations let an operation go on.
//!
//! The Verus area `operator_permit` proves this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an operation can change durable state.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum OperatorEffect {
    Read,
    Write,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl OperatorEffect {
    /// Whether this effect can change durable state.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is Write)))]
    pub const fn is_write(self) -> bool {
        matches!(self, Self::Write)
    }
}

/// What a use of an operator's permit finds.
#[derive(Clone, Copy)]
pub(crate) enum Use {
    /// The certificate has ended, or can have ended.
    Ended,
    /// The operator is revoked, or the revocations are those of another cell, which say nothing of this operator.
    Withdrawn,
    Stands,
}

/// The exact Cell, founder, database, route or extension target an operation names.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum OperatorTarget {
    Accounts { account: Option<String> },
    Recovery { source: String },
    RetirePool { pool: String },
    /// The member advertisements of one pool, or the Cell's list of pools.
    Members { pool: Option<String> },
    Node { pool: String, node: String },
    ReservationLimits { database: [u8; 16] },
    StoreAdmission,
    FounderTrust,
    Founder { founder: [u8; 16] },
    Create { pool: String, name: String },
    Fork { parent: String, child: String },
    Database { name: String },
    Quarantine { name: String, database: Option<[u8; 16]> },
    Move { name: String, to_pool: String },
    Route { name: String, pool: String },
    PoolSigner { name: String, pool: String },
    /// The key-encryption key generations of one pool.
    PoolKek { pool: String },
}

/// Each listed target is under cell control for either effect.
/// Adding a target requires an explicit admission decision.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> certified@ == requested@))]
pub(crate) fn operator_admitted(certified: &str, requested: &str, target: &OperatorTarget) -> bool {
    match target {
        OperatorTarget::Accounts { .. } | OperatorTarget::Recovery { .. }
        | OperatorTarget::RetirePool { .. }
        | OperatorTarget::Members { .. }
        | OperatorTarget::Node { .. } | OperatorTarget::ReservationLimits { .. } | OperatorTarget::StoreAdmission
        | OperatorTarget::FounderTrust | OperatorTarget::Founder { .. }
        | OperatorTarget::Create { .. } | OperatorTarget::Fork { .. } | OperatorTarget::Database { .. }
        | OperatorTarget::Quarantine { .. } | OperatorTarget::Move { .. } | OperatorTarget::Route { .. }
        | OperatorTarget::PoolSigner { .. } | OperatorTarget::PoolKek { .. } => certified == requested,
    }
}

/// Whether a certificate that counts as ended from `cutoff` on is live.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (now < cutoff)))]
pub(crate) fn is_live(now: i64, cutoff: i64) -> bool { now < cutoff }

/// What a use finds, given whether the revocations are of the operator's own cell and whether they name the operator.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Stands <==> now < cutoff && observed@ == certified@ && !revoked,
        out is Withdrawn <==> now < cutoff && (observed@ != certified@ || revoked),
        out is Ended <==> now >= cutoff,
))]
pub(crate) fn permit_use(now: i64, cutoff: i64, observed: &str, certified: &str, revoked: bool) -> Use {
    if !is_live(now, cutoff) {
        Use::Ended
    } else if observed != certified || revoked {
        Use::Withdrawn
    } else {
        Use::Stands
    }
}
