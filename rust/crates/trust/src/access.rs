//! Lifecycle permissions attached directly to an authenticated database role.

use base64::{Engine as _, engine::general_purpose::STANDARD};
use rtdb_crypto::PublicKey;
use rtdb_value::{
    error::{Anomaly, Result},
};
use serde::Deserialize;

use crate::{
    access_step,
    rights::{Right, RightSet},
};

/// The id of the cell's single-key assignment root, which holds the cell's KMS assignment key.
pub const ASSIGNMENT_ROOT: &str = "assignment";

/// The cell's assignment root as its deployment declares it: the public half of the cell's KMS assignment key, given
/// as base64 DER SubjectPublicKeyInfo (P-256 or Ed25519).
#[derive(Clone, Debug, Eq, PartialEq, Deserialize)]
#[serde(try_from = "String")]
pub struct AssignmentRoot {
    key: PublicKey,
}

impl AssignmentRoot {
    pub fn new(key: PublicKey) -> Self {
        Self { key }
    }

    pub fn key(&self) -> &PublicKey {
        &self.key
    }

}

impl TryFrom<String> for AssignmentRoot {
    type Error = Anomaly;

    fn try_from(spki: String) -> Result<Self> {
        let der = STANDARD.decode(spki.trim()).map_err(|_| {
            Anomaly::from_code(crate::errors::SIGNATURE, "The assignment root key is not base64 DER SubjectPublicKeyInfo")
        })?;
        PublicKey::from_spki(&der).map(Self::new)
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod bits;
pub use bits::Access;
pub(crate) use bits::{Asked, RoleRights};
pub use crate::access_step::AccessVerb;

const _: () = assert!(access_step::RETIRE_POOL == RightSet::only(Right::RetirePool).bits());

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access_step::Reach;


    #[test]
    fn access_bits_are_closed_nonempty_and_admit_their_verbs() {
        assert_eq!(Access::from_bits(0), None);
        for unknown in [0x8000, 0x800, 0x2000, 0x7fff] { assert_eq!(Access::from_bits(unknown), None, "{unknown:#x}"); }
        assert_eq!(Access::from_bits(0x57ff).map(Access::bits), Some(0x57ff));
        assert_eq!(Access::from_bits(0x20), Some(Access::EXPORT));
        assert_eq!(Access::from_bits(0x10), Some(Access::ERASE));
        assert_eq!(Access::from_bits(15).map(Access::bits), Some(15));
        assert!(Access::READ.admits(AccessVerb::Feed));
        assert!(Access::SHAPE.admits(AccessVerb::Feed));
        assert!(!Access::SHAPE.admits(AccessVerb::Read));
        assert!(Access::SHAPE.admits(AccessVerb::Fork));
        assert!(Access::RECOVER.admits(AccessVerb::Fork));
        assert!(!Access::SHAPE.admits(AccessVerb::Create));
        for (own, verb) in ACTS {
            assert!(own.admits(verb), "{verb:?}");
            let others = Access::from_bits(bits::KNOWN_BITS & !own.bits()).unwrap();
            assert!(!others.admits(verb), "no other access admits the act {verb:?}");
        }
        assert!(Access::READ.union(Access::WRITE).contains(Access::READ));
        assert!(!Access::READ.contains(Access::READ.union(Access::WRITE)));
    }

    const ACTS: [(Access, AccessVerb); 7] = [
        (Access::SUSPEND, AccessVerb::Suspend), (Access::READ_SUSPENSION, AccessVerb::ReadSuspension),
        (Access::RESUME, AccessVerb::Resume), (Access::RESTORE, AccessVerb::Restore), (Access::DROP, AccessVerb::Drop),
        (Access::SPLIT, AccessVerb::Split), (Access::RAISE_FLOOR, AccessVerb::RaiseFloor),
    ];

    const READER: RightSet = RightSet::only(Right::Read);

    #[test]
    fn a_chain_that_only_retires_pools_orders_nothing_of_a_database() {
        let retire = RightSet::only(Right::RetirePool);
        let all = RoleRights::assigned(retire, Some(Access::from_bits(bits::KNOWN_BITS).unwrap()));
        let verbs = ACTS.map(|(_, verb)| verb).into_iter().chain([AccessVerb::Create, AccessVerb::Fork]);
        for verb in verbs {
            for reach in [Reach::Cell, Reach::Database, Reach::Range] {
                assert!(!all.admits_lifecycle(reach, verb), "{reach:?} {verb:?}");
            }
            assert!(!all.holds_lifecycle(verb), "{verb:?}");
        }
        for other in Right::ALL.into_iter().filter(|right| *right != Right::RetirePool) {
            for rights in [RightSet::only(other), retire.with(other)] {
                assert!(RoleRights::assigned(rights, Some(Access::RECOVER)).admits_lifecycle(Reach::Cell, AccessVerb::Create), "{rights:?}");
                assert!(RoleRights::assigned(rights, Some(Access::SHAPE)).holds_lifecycle(AccessVerb::Fork), "{rights:?}");
            }
        }
    }

    #[test]
    fn unsigned_access_cannot_hold_or_order_lifecycle_verbs() {
        let role = RoleRights::assigned(RightSet::ALL, None);
        for verb in ACTS.map(|(_, verb)| verb).into_iter().chain([AccessVerb::Create, AccessVerb::Fork]) {
            assert!(!role.holds_lifecycle(verb));
            assert!(!role.admits_lifecycle(Reach::Database, verb));
            assert!(!role.admits_lifecycle(Reach::Cell, verb));
        }
    }

    #[test]
    fn an_act_needs_its_own_bit_and_a_role_over_one_database() {
        let all = RoleRights::assigned(READER, Some(Access::from_bits(bits::KNOWN_BITS).unwrap()));
        for (access, verb) in ACTS {
            let own = RoleRights::assigned(READER, Some(access));
            assert!(own.admits_lifecycle(Reach::Database, verb), "{verb:?}");
            for (_, other) in ACTS.into_iter().filter(|(_, other)| *other != verb) {
                assert!(!own.admits_lifecycle(Reach::Database, other), "a grant for {verb:?} permits no {other:?}");
            }
            for reach in [Reach::Cell, Reach::Range] {
                assert!(!all.admits_lifecycle(reach, verb), "{reach:?} names no database for {verb:?}");
            }
            for verb in [AccessVerb::Create, AccessVerb::Fork] {
                assert!(!own.admits_lifecycle(Reach::Cell, verb) && !own.admits_lifecycle(Reach::Database, verb), "{verb:?}");
            }
        }
        let acts = ACTS.into_iter().fold(0u16, |mask, (access, _)| mask | access.bits());
        assert_eq!(acts, 0x57c0);
        assert!(Access::from_bits(acts).unwrap().database_rights(RightSet::ALL).is_empty());
        assert_eq!(Access::from_bits(0x7fc0), None);
    }

    #[test]
    fn access_narrows_database_and_feed_rights() {
        let all = RightSet::DATABASE_ALL.with(Right::HandoffWriter);
        assert!(!Access::READ.database_rights(all).contains(Right::Write));
        assert!(Access::READ.database_rights(all).contains(Right::Read));
        assert!(Access::WRITE.database_rights(all).contains(Right::Write));
        assert!(!Access::WRITE.database_rights(all).contains(Right::Read));
        assert!(Access::SHAPE.database_rights(all).is_empty());
        assert!(Access::SHAPE.feed_rights(all).contains(Right::Read));
        assert!(Access::RECOVER.feed_rights(all).is_empty());
    }

    #[test]
    fn copy_export_requires_each_of_its_assignment_bits() {
        let export = RightSet::only(Right::Export);
        let copy = Access::READ.union(Access::SHAPE).union(Access::EXPORT);
        let bits = copy.bits();
        assert!(copy.admits_copy_export());
        let role = RoleRights::assigned(RightSet::ALL, Some(copy));
        for verb in [AccessVerb::Drop, AccessVerb::Restore, AccessVerb::Suspend, AccessVerb::Resume] {
            assert!(!role.admits_lifecycle(Reach::Database, verb), "a copy grant never needs the right of {verb:?}");
        }
        for missing in [Access::READ, Access::SHAPE, Access::EXPORT] {
            assert!(!Access::from_bits(bits & !missing.bits()).unwrap().admits_copy_export());
        }
        assert_eq!(Access::EXPORT.database_rights(export), export);
        assert!(Access::EXPORT.database_rights(RightSet::ALL).is_empty());
        assert!(Access::READ.union(Access::SHAPE).union(Access::RECOVER).database_rights(export).is_empty());
    }

    #[test]
    fn a_signed_assignment_requires_both_explicit_erasure_bits() {
        let erase = RightSet::only(Right::Erase);
        assert_eq!(Access::ERASE.database_rights(erase), erase);
        assert_eq!(Access::ERASE.database_rights(RightSet::ALL), RightSet::NONE);
        assert_eq!(Access::WRITE.union(Access::RECOVER).database_rights(erase), RightSet::NONE);
    }
}
