//! The cell's assignment root and the access field of a chain under it.
//!
//! Every link of a chain under the cell's [`ASSIGNMENT_ROOT`] carries an [`Access`], no link narrows to a wider
//! access than its parent's, and the leaf's access decides which verbs the chain admits, beside its rights.
//! A chain under any other root carries no access.
//!
//! The deployment declares the root's key ([`AssignmentRoot`]), and the cell's control process registers it as the
//! cell's first root at genesis (round 28 items 6 and 8): no operator and no stored credential registers it.

use base64::{Engine as _, engine::general_purpose::STANDARD};
use rtdb_crypto::PublicKey;
use rtdb_value::{
    error::{Anomaly, Result},
};
use rtdb_domain::{
    names::RootId,
};
use serde::Deserialize;

use crate::{
    access_step,
    capability::{Coverage, RootCeiling, RootRule, RootTransition},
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

    /// The default assignment authority for the cell, narrowed by each link's access.
    pub fn ceiling() -> RootCeiling {
        let rights = RightSet::only(Right::Read).with(Right::Write).with(Right::HandoffWriter)
            .with(Right::ReadFootprint).with(Right::ReadProtected).with(Right::Span).with(Right::RetirePool);
        RootCeiling { pool_ceiling: crate::capability::PoolCeiling::CellWide, coverage: Coverage::Cell, rights }
    }

    /// The registration of this key as the cell's assignment root.
    pub fn registration(&self) -> Result<RootTransition> {
        Ok(RootTransition::Register {
            id: RootId::try_from(ASSIGNMENT_ROOT.to_owned())?,
            ceiling: Self::ceiling(),
            rule: RootRule::Single { key: self.key.clone() },
        })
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
pub(crate) use bits::{Asked, LeafRights};
pub use crate::access_step::AccessVerb;
pub(crate) use crate::access_step::Reach;

const _: () = assert!(access_step::RETIRE_POOL == RightSet::only(Right::RetirePool).bits());

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_assignment_root_is_base64_spki_registered_as_the_cell_wide_single_key_root() {
        let key = crate::capability::PoolSigner::new(1, &[9; 32]).slot().key().clone();
        let root = AssignmentRoot::try_from(STANDARD.encode(key.spki())).unwrap();
        assert_eq!(root.key(), &key);
        let RootTransition::Register { id, ceiling, rule } = root.registration().unwrap() else {
            panic!("the assignment root is registered");
        };
        assert_eq!(id.as_str(), ASSIGNMENT_ROOT);
        assert_eq!(ceiling, RootCeiling { pool_ceiling: crate::capability::PoolCeiling::CellWide, coverage: Coverage::Cell, rights: RightSet::ALL });
        assert_eq!(rule, RootRule::Single { key });
        for refused in ["", "not base64", &STANDARD.encode([4; 65])] {
            assert!(AssignmentRoot::try_from(refused.to_owned()).is_err(), "{refused}");
        }
    }

    #[test]
    fn access_bits_are_closed_nonempty_and_admit_their_verbs() {
        assert_eq!(Access::from_bits(0), None);
        assert_eq!(Access::from_bits(0x8000), None);
        assert_eq!(Access::from_bits(0x7fff).map(Access::bits), Some(0x7fff));
        assert_eq!(Access::from_bits(0x800), Some(Access::DECIDE_LOSS_HOLDS));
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

    #[test]
    fn only_its_own_bit_over_one_database_reads_or_decides_about_a_loss() {
        let every_right: RightSet = Right::ALL.into_iter().collect();
        for (own, verb) in [(Access::DECIDE_LOSS_HOLDS, AccessVerb::DecideLossHolds), (Access::READ_LOSS_HOLDS, AccessVerb::ReadLossHolds)] {
            for bits in 1..=bits::KNOWN_BITS {
                let access = Access::from_bits(bits).unwrap();
                assert_eq!(access.admits_lifecycle(Reach::Database, every_right, verb), access.contains(own), "{bits:#x} {verb:?}");
                for wider in [Reach::Cell, Reach::Range] { assert!(!access.admits_lifecycle(wider, every_right, verb), "{bits:#x} {verb:?}"); }
            }
            for other in [AccessVerb::Read, AccessVerb::Write, AccessVerb::Feed, AccessVerb::Create, AccessVerb::Fork, AccessVerb::Restore,
                AccessVerb::Drop, AccessVerb::Split, AccessVerb::Suspend, AccessVerb::ReadSuspension, AccessVerb::Resume,
                AccessVerb::ReadLossHolds, AccessVerb::DecideLossHolds, AccessVerb::RaiseFloor] {
                assert_eq!(own.admits(other), other == verb, "{own:?} {other:?}");
            }
            assert!(own.database_rights(every_right).is_empty());
            assert!(own.feed_rights(every_right).is_empty());
        }
    }

    const ACTS: [(Access, AccessVerb); 9] = [
        (Access::SUSPEND, AccessVerb::Suspend), (Access::READ_SUSPENSION, AccessVerb::ReadSuspension),
        (Access::RESUME, AccessVerb::Resume), (Access::RESTORE, AccessVerb::Restore), (Access::DROP, AccessVerb::Drop),
        (Access::DECIDE_LOSS_HOLDS, AccessVerb::DecideLossHolds), (Access::READ_LOSS_HOLDS, AccessVerb::ReadLossHolds),
        (Access::SPLIT, AccessVerb::Split), (Access::RAISE_FLOOR, AccessVerb::RaiseFloor),
    ];

    const READER: RightSet = RightSet::only(Right::Read);

    #[test]
    fn a_chain_that_only_retires_pools_orders_nothing_of_a_database() {
        let retire = RightSet::only(Right::RetirePool);
        let all = Access::from_bits(bits::KNOWN_BITS).unwrap();
        let verbs = ACTS.map(|(_, verb)| verb).into_iter().chain([AccessVerb::Create, AccessVerb::Fork]);
        for verb in verbs {
            for reach in [Reach::Cell, Reach::Database, Reach::Range] {
                assert!(!all.admits_lifecycle(reach, retire, verb), "{reach:?} {verb:?}");
            }
            assert!(!all.holds_lifecycle(retire, verb), "{verb:?}");
        }
        for other in Right::ALL.into_iter().filter(|right| *right != Right::RetirePool) {
            for rights in [RightSet::only(other), retire.with(other)] {
                assert!(Access::RECOVER.admits_lifecycle(Reach::Cell, rights, AccessVerb::Create), "{rights:?}");
                assert!(Access::SHAPE.holds_lifecycle(rights, AccessVerb::Fork), "{rights:?}");
            }
        }
    }

    #[test]
    fn an_act_needs_its_own_bit_and_a_chain_over_one_database() {
        for (own, verb) in ACTS {
            assert!(own.admits_lifecycle(Reach::Database, READER, verb), "{verb:?}");
            for (_, other) in ACTS.into_iter().filter(|(_, other)| *other != verb) {
                assert!(!own.admits_lifecycle(Reach::Database, READER, other), "a grant for {verb:?} permits no {other:?}");
            }
            for reach in [Reach::Cell, Reach::Range] {
                assert!(!Access::from_bits(bits::KNOWN_BITS).unwrap().admits_lifecycle(reach, READER, verb), "{reach:?} names no database for {verb:?}");
            }
            for verb in [AccessVerb::Create, AccessVerb::Fork] {
                assert!(!own.admits_lifecycle(Reach::Cell, READER, verb) && !own.admits_lifecycle(Reach::Database, READER, verb), "{verb:?}");
            }
        }
        assert!(Access::from_bits(0x7fc0).unwrap().database_rights(RightSet::ALL).is_empty(), "the right of an act reads nothing");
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
        for verb in [AccessVerb::Drop, AccessVerb::Restore, AccessVerb::Suspend, AccessVerb::Resume] {
            assert!(!copy.admits_lifecycle(Reach::Database, RightSet::ALL, verb), "a copy grant never needs the right of {verb:?}");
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
        assert!(!AssignmentRoot::ceiling().rights.contains(Right::Erase));
    }
}
