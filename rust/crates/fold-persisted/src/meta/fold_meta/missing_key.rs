//! The missing-key law: a unit whose key is missing reads as absent only where an erase or a revocation explains it.

use rtdb_value::error::{Anomaly, Result};

use super::{Custody, CustodyGroupId};

/// What explains a unit whose key is missing, so that the unit reads as absent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Absence {
    /// The erase ledger covers the unit's entity.
    Erased,
    /// The unit's custody group is revoked.
    Revoked,
}

pub const UNIT_UNREADABLE: &str = "rtdb/unit-unreadable";

impl Custody {
    /// Why a unit whose key is missing reads as absent at this fold state, refusing [`UNIT_UNREADABLE`] where nothing
    /// explains it.
    /// `erased` is whether the erase ledger covers the unit's entity at the read's cut, and `group` is the custody group
    /// sealing the unit, if any.
    pub fn explain_missing_key(&self, erased: bool, group: Option<CustodyGroupId>) -> Result<Absence> {
        if erased { return Ok(Absence::Erased); }
        if group.is_some_and(|group| self.revocation(group).is_some()) { return Ok(Absence::Revoked); }
        Err(unit_unreadable())
    }
}

pub fn unit_unreadable() -> Anomaly {
    Anomaly::fault(UNIT_UNREADABLE, "A unit's key is missing and no erase or revocation explains it")
}

#[cfg(test)]
mod tests {
    use rtdb_value::error::AnomalyCategory;

    use super::*;
    use crate::meta::fold_meta::{FoldMeta, FoldMetaEffect};

    const INC: [u8; 16] = [7; 16];
    const GROUP: [u8; 16] = [8; 16];

    fn with_group() -> FoldMeta {
        FoldMeta::new(INC).apply(FoldMetaEffect::CreateCustodyGroup { group: GROUP }).unwrap()
    }

    #[test]
    fn a_missing_key_reads_as_absent_where_an_erase_covers_the_entity() {
        assert_eq!(with_group().custody().explain_missing_key(true, Some(GROUP)).unwrap(), Absence::Erased);
        assert_eq!(FoldMeta::new(INC).custody().explain_missing_key(true, None).unwrap(), Absence::Erased);
    }

    #[test]
    fn a_missing_key_reads_as_absent_where_its_custody_group_is_revoked() {
        let meta = with_group().apply(FoldMetaEffect::RevokeCustodyGroup { group: GROUP }).unwrap();
        assert_eq!(meta.custody().explain_missing_key(false, Some(GROUP)).unwrap(), Absence::Revoked);
    }

    #[test]
    fn an_unexplained_missing_key_refuses_unit_unreadable() {
        for (meta, group) in [(with_group(), Some(GROUP)), (with_group(), Some([9; 16])), (FoldMeta::new(INC), None)] {
            let refusal = meta.custody().explain_missing_key(false, group).unwrap_err();
            assert_eq!((refusal.category, refusal.code.as_str()), (AnomalyCategory::Fault, UNIT_UNREADABLE));
        }
    }
}
