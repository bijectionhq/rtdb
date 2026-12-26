//! Evidence the owner supplies for one drop. The owner establishes why the data may be removed.
//! RTDB checks identity, lineage, restore and fence, then keeps the exact statement with the first order.
//! A statement permitting one target need not authorize disposal of its relatives or an unreadable range.
use rtdb_value::{coord::Version, error::{Anomaly, Result}};
use serde::{Deserialize, Serialize};

/// Control fixes custody at creation. Descendants inherit it even if the audience,
/// statement, writer, region or placement changes. A request never supplies it again.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Custody {
    Standalone,
    Managed,
}

/// What one order can establish. The caller must still check the concrete
/// identity, fence, ownership, statement and scope required by that operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Evidence {
    TargetOnly,
    Read,
    Release,
    ParentEnd,
    Suspension { by_owner: bool },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Operation {
    Restore,
    Drop,
    Loss,
}

impl Evidence {
    /// A parent end settles this one fork. Only an actual register reading or
    /// release can speak for a region, including its other families.
    pub fn covers_family_member(self) -> bool {
        matches!(self, Self::ParentEnd) || self.covers_region()
    }

    pub fn covers_region(self) -> bool {
        matches!(self, Self::Read | Self::Release)
    }
}

impl Custody {
    /// A positive answer admits only this kind of evidence. A release to
    /// dispose of data cannot authorize a managed rewind. A target exemption
    /// says nothing about a relative or an unreadable range.
    pub fn admits(self, operation: Operation, evidence: Evidence) -> bool {
        let standalone = self == Self::Standalone;
        match evidence {
            Evidence::TargetOnly => standalone,
            Evidence::Suspension { by_owner } => operation == Operation::Restore && (standalone || by_owner),
            Evidence::Read => operation != Operation::Restore,
            Evidence::Release => operation != Operation::Restore || standalone,
            Evidence::ParentEnd => operation == Operation::Drop,
        }
    }
}

/// The owner guarantees that every relevant hold was considered and that the decision remains true
/// until ordering. In particular it must never mistake an incomplete read for an empty list.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Authority<D> {
    /// Complete read of the owner's register after suspension. A read of the target itself must reach its fence.
    NoneStands {
        database: D,
        position: u64,
        #[serde(deserialize_with = "Deserialize::deserialize")]
        fence_version: Option<Version>,
    },
    /// Signed release, identified by digest. As for a read, only a head that cannot be suspended may omit a fence.
    Released {
        statement: [u8; 32],
        #[serde(deserialize_with = "Deserialize::deserialize")]
        fence_version: Option<Version>,
    },
    /// The owner attests that no hold can apply to this target. It makes no claim about a register
    /// of holds. This alone can never clear an unreadable range or settle a relative.
    TargetOnly,
    /// The parent recorded the end of this fork. No hold stood at the read position or followed
    /// before the end. Later holds cannot cover the fork. RTDB checks the parent against the
    /// signed origin of the line, including through a loss successor.
    ParentEnd { database: D, position: u64 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Statement<D> {
    /// Exactly the target the owner decided about.
    pub dropped: D,
    /// The database the owner's own records name, never inferred from an untrusted routing reply.
    /// The target is this database or continues it through signed loss-successor births.
    pub listed: D,
    /// Explicit absence matters. A hidden restore may undo the lifting of a hold.
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub restore: Option<[u8; 32]>,
    pub decision: Authority<D>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FenceTold {
    pub fence: Option<Version>,
    /// Only a read of the target is comparable with its fence.
    pub read: Option<Version>,
}

/// A visible single-process head. No quarantine, hidden restore or declared loss can stand here.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LocalRefusal {
    Custody,
    Restore,
    Fence,
    Parent,
}

impl<D: Copy + Eq> Statement<D> {
    pub fn evidence(&self) -> Evidence {
        match self.decision {
            Authority::TargetOnly => Evidence::TargetOnly,
            Authority::NoneStands { .. } => Evidence::Read,
            Authority::Released { .. } => Evidence::Release,
            Authority::ParentEnd { .. } => Evidence::ParentEnd,
        }
    }

    pub fn fence_told(&self) -> Option<FenceTold> {
        match self.decision {
            Authority::NoneStands { database, position, fence_version } =>
                Some(FenceTold { fence: fence_version, read: (database == self.dropped).then_some(Version(position)) }),
            Authority::Released { fence_version, .. } => Some(FenceTold { fence: fence_version, read: None }),
            Authority::TargetOnly | Authority::ParentEnd { .. } => None,
        }
    }

    /// The caller checks the exact target and the listed identity before consulting an earlier order.
    /// A fresh order in the local profile must answer the current suspension and the actual fork origin.
    pub fn check_local_head(&self, custody: Custody, parent: Option<D>, fence: Option<Version>) -> std::result::Result<(), LocalRefusal> {
        if !custody.admits(Operation::Drop, self.evidence()) { return Err(LocalRefusal::Custody); }
        if self.restore.is_some() { return Err(LocalRefusal::Restore); }
        if let Some(told) = self.fence_told()
            && told.fence.is_none_or(|at| Some(at) != fence || told.read.is_some_and(|read| read < at))
        {
            return Err(LocalRefusal::Fence);
        }
        if self.required_parent().is_some_and(|db| Some(db) != parent) { return Err(LocalRefusal::Parent); }
        Ok(())
    }

    pub fn required_parent(&self) -> Option<D> {
        match self.decision {
            Authority::ParentEnd { database, .. } => Some(database),
            Authority::TargetOnly | Authority::NoneStands { .. } | Authority::Released { .. } => None,
        }
    }
}

impl<D: Eq + std::fmt::Display> Statement<D> {
    pub fn require_dropped(&self, database: D) -> Result<()> {
        if self.dropped == database { return Ok(()); }
        Err(Anomaly::from_code(crate::errors::DROP_STATEMENT, format!(
            "The hold decision allows the drop of {}, and the order drops {database}", self.dropped,
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exemptions_never_spread_and_a_release_is_not_a_managed_restore() {
        for op in [Operation::Restore, Operation::Drop, Operation::Loss] {
            assert!(Custody::Standalone.admits(op, Evidence::TargetOnly));
            assert!(!Custody::Managed.admits(op, Evidence::TargetOnly));
        }
        assert!(!Evidence::TargetOnly.covers_family_member());
        assert!(!Evidence::ParentEnd.covers_region());
        assert!(!Custody::Managed.admits(Operation::Restore, Evidence::Release));
        assert!(Custody::Managed.admits(Operation::Loss, Evidence::Release));
        assert!(!Custody::Managed.admits(Operation::Loss, Evidence::ParentEnd));
    }

    #[test]
    fn an_order_is_scoped_even_when_the_issuer_uses_no_register() {
        let statement = Statement { dropped: 7u64, listed: 3, restore: None, decision: Authority::TargetOnly };
        assert_eq!(statement.check_local_head(Custody::Managed, None, None), Err(LocalRefusal::Custody));
        assert_eq!(statement.check_local_head(Custody::Standalone, None, None), Ok(()));
        assert!(statement.require_dropped(3).is_err());
        assert_eq!(statement.fence_told(), None);
        assert_eq!(statement.required_parent(), None);
        let ended = Statement { decision: Authority::ParentEnd { database: 5, position: 0 }, ..statement };
        assert_eq!(ended.required_parent(), Some(5));
        assert_eq!(ended.fence_told(), None);
        assert_eq!(ended.check_local_head(Custody::Managed, Some(5), None), Ok(()));
        assert_eq!(ended.check_local_head(Custody::Managed, Some(4), None), Err(LocalRefusal::Parent));
        let read = |database| Statement { decision: Authority::NoneStands {
            database, position: 5, fence_version: Some(Version(7)),
        }, ..statement };
        assert_eq!(read(7).check_local_head(Custody::Managed, None, Some(Version(7))), Err(LocalRefusal::Fence));
        assert_eq!(read(3).check_local_head(Custody::Managed, None, Some(Version(7))), Ok(()));
        assert_eq!(read(3).check_local_head(Custody::Managed, None, Some(Version(8))), Err(LocalRefusal::Fence));
        let hidden = Statement { restore: Some([9; 32]), ..statement };
        assert_eq!(hidden.check_local_head(Custody::Standalone, None, None), Err(LocalRefusal::Restore));
        let bytes = serde_json::to_vec(&ended).unwrap();
        assert_eq!(serde_json::from_slice::<Statement<u64>>(&bytes).unwrap(), ended);
        assert!(serde_json::from_str::<Statement<u64>>(r#"{"dropped":7,"listed":3,"decision":"target_only"}"#).is_err());
    }
}
