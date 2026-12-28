//! Evidence the owner supplies for one drop. The owner establishes why the data may be removed.
//! RTDB checks identity, lineage, restore and fence, then keeps the exact statement with the first order.
//! A statement permitting one target need not authorize disposal of its relatives or an unreadable range.
//! Why the data may go, and what the owner read to be sure of it, is the owner's. RTDB keeps its digest alone.
use rtdb_storage_encoding::coord::Version;
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

#[path = "disposal_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod disposal_step;
pub use disposal_step::{Evidence, LocalRefusal, Operation};

/// Control fixes custody at creation. Descendants inherit it even if the audience,
/// statement, writer, region or placement changes. A request never supplies it again.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Custody {
    Standalone,
    Managed,
}

impl Evidence {
    /// Whether it settles the drop also over what was forked from the target and over a range that nobody can certify. The
    /// recorded end of a branch settles this one branch.
    pub fn covers_family_member(self) -> bool {
        disposal_step::covers_member(self)
    }
}

impl Custody {
    /// A positive answer admits only this kind of evidence. A statement
    /// about the end of data cannot authorize a managed rewind. A target exemption
    /// says nothing about a relative or an unreadable range.
    pub fn admits(self, operation: Operation, evidence: Evidence) -> bool {
        disposal_step::admits(self == Self::Standalone, operation, evidence)
    }
}

/// What the owner's statement covers. The owner guarantees that nothing obliges it to keep that data, and that this remains
/// true. In particular it must never mistake an incomplete read of its own records for a clear one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Coverage<D> {
    /// The target, what was forked from it, and a range that nobody can certify. `statement` names the owner's statement by a
    /// digest that RTDB compares and never opens. Only a head that cannot be suspended may omit the fence.
    Family {
        statement: [u8; 32],
        #[serde(deserialize_with = "Deserialize::deserialize")]
        fence_version: Option<Version>,
    },
    /// This target alone. It can never clear an unreadable range or settle a relative.
    TargetOnly,
    /// `parent` recorded the end of this fork, and nothing that it records later covers the fork. RTDB checks the parent
    /// against the signed origin of the line, including through a loss successor.
    EndedBranch { parent: D },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Statement<D> {
    /// Exactly the target the owner decided about.
    pub dropped: D,
    /// The database the owner's own records name, never inferred from an untrusted routing reply.
    /// The target is this database or continues it through signed loss-successor births.
    pub listed: D,
    /// Explicit absence matters. A hidden restore undoes commits that the owner may have decided on.
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub restore: Option<[u8; 32]>,
    pub coverage: Coverage<D>,
}

/// The fence that a statement over a family names. `None` says that it was made over a head that nothing suspends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FenceTold {
    pub fence: Option<Version>,
}

impl<D: Copy + Eq> Statement<D> {
    pub fn evidence(&self) -> Evidence {
        match self.coverage {
            Coverage::Family { .. } => Evidence::Family,
            Coverage::TargetOnly => Evidence::TargetOnly,
            Coverage::EndedBranch { .. } => Evidence::EndedBranch,
        }
    }

    pub fn fence_told(&self) -> Option<FenceTold> {
        match self.coverage {
            Coverage::Family { fence_version, .. } => Some(FenceTold { fence: fence_version }),
            Coverage::TargetOnly | Coverage::EndedBranch { .. } => None,
        }
    }

    /// The caller checks the exact target and the listed identity before consulting an earlier order.
    /// A fresh order in the local profile must answer the current suspension and the actual fork origin.
    pub fn check_local_head(&self, custody: Custody, parent: Option<D>, fence: Option<Version>) -> std::result::Result<(), LocalRefusal> {
        let fenced = self.fence_told().is_none_or(|told| disposal_step::answers_fence(told.fence.map(|at| at.0), fence.map(|at| at.0)));
        let parented = disposal_step::has_required_parent(self.required_parent().map(|db| Some(db) == parent));
        disposal_step::local_refusal(custody.admits(Operation::Drop, self.evidence()), self.restore.is_some(), fenced, parented)
            .map_or(Ok(()), Err)
    }

    pub fn required_parent(&self) -> Option<D> {
        match self.coverage {
            Coverage::EndedBranch { parent } => Some(parent),
            Coverage::Family { .. } | Coverage::TargetOnly => None,
        }
    }
}

impl<D: Eq + std::fmt::Display> Statement<D> {
    pub fn require_dropped(&self, database: D) -> Result<()> {
        if self.dropped == database { return Ok(()); }
        Err(Anomaly::from_code(crate::errors::DROP_STATEMENT, format!(
            "The statement allows the drop of {}, and the order drops {database}", self.dropped,
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_target_alone_never_spreads_and_a_statement_about_an_end_is_no_managed_restore() {
        for op in [Operation::Restore, Operation::Drop] {
            assert!(Custody::Standalone.admits(op, Evidence::TargetOnly));
            assert!(!Custody::Managed.admits(op, Evidence::TargetOnly));
        }
        assert!(!Evidence::TargetOnly.covers_family_member());
        assert!(Evidence::Family.covers_family_member());
        assert!(Evidence::EndedBranch.covers_family_member());
        for custody in [Custody::Standalone, Custody::Managed] {
            for evidence in [Evidence::Family, Evidence::EndedBranch] {
                assert!(custody.admits(Operation::Drop, evidence));
                assert!(!custody.admits(Operation::Restore, evidence));
            }
        }
    }

    #[test]
    fn an_order_is_scoped_even_when_its_statement_covers_the_target_alone() {
        let statement = Statement { dropped: 7u64, listed: 3, restore: None, coverage: Coverage::TargetOnly };
        assert_eq!(statement.check_local_head(Custody::Managed, None, None), Err(LocalRefusal::Custody));
        assert_eq!(statement.check_local_head(Custody::Standalone, None, None), Ok(()));
        assert!(statement.require_dropped(3).is_err());
        assert_eq!(statement.fence_told(), None);
        assert_eq!(statement.required_parent(), None);
        let ended = Statement { coverage: Coverage::EndedBranch { parent: 5 }, ..statement };
        assert_eq!(ended.required_parent(), Some(5));
        assert_eq!(ended.fence_told(), None);
        assert_eq!(ended.check_local_head(Custody::Managed, Some(5), None), Ok(()));
        assert_eq!(ended.check_local_head(Custody::Managed, Some(4), None), Err(LocalRefusal::Parent));
        let family = |fence_version| Statement { coverage: Coverage::Family { statement: [1; 32], fence_version }, ..statement };
        assert_eq!(family(Some(Version(7))).check_local_head(Custody::Managed, None, Some(Version(7))), Ok(()));
        assert_eq!(family(Some(Version(7))).check_local_head(Custody::Managed, None, Some(Version(8))), Err(LocalRefusal::Fence));
        assert_eq!(family(None).check_local_head(Custody::Managed, None, Some(Version(7))), Err(LocalRefusal::Fence));
        let hidden = Statement { restore: Some([9; 32]), ..statement };
        assert_eq!(hidden.check_local_head(Custody::Standalone, None, None), Err(LocalRefusal::Restore));
        let bytes = serde_json::to_vec(&ended).unwrap();
        assert_eq!(serde_json::from_slice::<Statement<u64>>(&bytes).unwrap(), ended);
        assert!(serde_json::from_str::<Statement<u64>>(r#"{"dropped":7,"listed":3,"coverage":"target_only"}"#).is_err());
    }
}
