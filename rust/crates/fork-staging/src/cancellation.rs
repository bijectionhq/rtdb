//! A staging attempt controls admission. Only a provider receipt settles the outstanding transfer.
//!
//! `verification/verus/w38_c09_steps` mounts this file.

use rtdb_blob::CancelSettlement;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Admission state of the exact attempt containing the operation being settled.
/// Draining and LogicallyClosed both exclude successful publication by that attempt.
/// Neither asserts a provider fence or disposition of another attempt.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CancelAuthority {
    Open,
    Draining,
    LogicallyClosed,
}

/// Separation of logical closure (governed by a durable authority/operation
/// fence closing admission and visibility) from physical reclamation
/// obligations (governed by genuine provider settlement evidence).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CancelObligation {
    /// Neither logically closed nor physically discharged: admission is still
    /// open and the provider handle is not settled.
    Open,
    /// Logically closed under the durable authority/operation fence (no new
    /// writes or logical visibility can arise from this operation), while a
    /// durable physical reclamation obligation remains visible because the
    /// provider has not ruled out a delayed write from this handle.
    LogicallyClosedPhysicalOwed,
    /// Both logically closed and physically discharged with definite
    /// [`CancelSettlement`] (`Committed`, `ConvergedOther`, `Conflict`, or
    /// `Abandoned`; never `Pending`).
    PhysicallyDischarged(CancelSettlement),
}

#[cfg(verus_keep_ghost)]
verus! {

/// What the attempt still owes. Only a definite settlement discharges the provider handle, whatever the admission says.
pub open spec fn owed(authority: CancelAuthority, settlement: CancelSettlement) -> CancelObligation {
    if !(settlement is Pending) {
        CancelObligation::PhysicallyDischarged(settlement)
    } else if authority is Open {
        CancelObligation::Open
    } else {
        CancelObligation::LogicallyClosedPhysicalOwed
    }
}

}

/// Classifies the logical-closure vs physical-reclamation obligation of a
/// cancelled upload from:
/// - the durable admission state of this operation's attempt,
/// - the exact provider settlement produced by [`rtdb_blob::upload::settle_cancelled_upload`].
/// A pending handle remains owed through both stages of closure.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == owed(authority, settlement),
    out is PhysicallyDischarged <==> !(settlement is Pending),
))]
pub fn settle_cancel_obligation(
    authority: CancelAuthority,
    settlement: CancelSettlement,
) -> CancelObligation {
    match settlement {
        CancelSettlement::Pending => {
            if matches!(authority, CancelAuthority::Draining | CancelAuthority::LogicallyClosed) {
                CancelObligation::LogicallyClosedPhysicalOwed
            } else {
                CancelObligation::Open
            }
        }
        settled => CancelObligation::PhysicallyDischarged(settled),
    }
}


#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_blob::upload::{cancel_physically_settled, settle_cancelled_upload};

    #[test]
    fn cancel_obligation_separates_logical_closure_from_physical_discharge() {
        assert!(!cancel_physically_settled(CancelSettlement::Pending));
        for settled in [
            CancelSettlement::Committed,
            CancelSettlement::ConvergedOther,
            CancelSettlement::Conflict,
            CancelSettlement::Abandoned,
        ] {
            assert!(cancel_physically_settled(settled));
            for authority in [CancelAuthority::Open, CancelAuthority::Draining, CancelAuthority::LogicallyClosed] {
                assert_eq!(
                    settle_cancel_obligation(authority, settled),
                    CancelObligation::PhysicallyDischarged(settled),
                );
            }
        }

        // Unfenced absent upload: authority fence closes logically while keeping physical
        // obligation visible (never discharges Pending).
        let unfenced_absent = settle_cancelled_upload(false, false, false, false);
        assert_eq!(unfenced_absent, CancelSettlement::Pending);
        assert_eq!(settle_cancel_obligation(CancelAuthority::Open, unfenced_absent), CancelObligation::Open);
        assert_eq!(
            settle_cancel_obligation(CancelAuthority::Draining, unfenced_absent),
            CancelObligation::LogicallyClosedPhysicalOwed,
        );

        // Unfenced same-content other-operation or rival bytes stay physically owed even when
        // logically closed.
        assert_eq!(
            settle_cancel_obligation(CancelAuthority::LogicallyClosed, settle_cancelled_upload(false, true, true, false)),
            CancelObligation::LogicallyClosedPhysicalOwed,
        );
        assert_eq!(
            settle_cancel_obligation(CancelAuthority::LogicallyClosed, settle_cancelled_upload(false, true, false, true)),
            CancelObligation::LogicallyClosedPhysicalOwed,
        );

        // Delayed completion across restart: once THIS exact operation lands, Committed discharges
        // the physical obligation even on an unfenced provider.
        assert_eq!(
            settle_cancel_obligation(CancelAuthority::LogicallyClosed, settle_cancelled_upload(false, true, true, true)),
            CancelObligation::PhysicallyDischarged(CancelSettlement::Committed),
        );
    }
}
