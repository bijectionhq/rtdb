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

/// Access bits: Read 1, Write 2, Shape 4, Recover 8, Erase 16, Export 32, and one for each act on one database: Suspend 64,
/// ReadSuspension 128, Resume 256, Restore 512, Drop 1024, DecideLossHolds 2048, Split 4096,
/// ReadLossHolds 8192.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Access(u16);

const _: () = assert!(access_step::RETIRE_POOL == RightSet::only(Right::RetirePool).bits());

pub use crate::access_step::AccessVerb;
pub(crate) use crate::access_step::Reach;

impl Access {
    pub const READ: Self = Self(access_step::READ);
    pub const WRITE: Self = Self(access_step::WRITE);
    pub const SHAPE: Self = Self(access_step::SHAPE);
    pub const RECOVER: Self = Self(access_step::RECOVER);
    pub const ERASE: Self = Self(0x10);
    pub const EXPORT: Self = Self(0x20);
    pub const SUSPEND: Self = Self(access_step::SUSPEND);
    pub const READ_SUSPENSION: Self = Self(access_step::READ_SUSPENSION);
    pub const RESUME: Self = Self(access_step::RESUME);
    pub const RESTORE: Self = Self(access_step::RESTORE);
    pub const DROP: Self = Self(access_step::DROP);
    pub const DECIDE_LOSS_HOLDS: Self = Self(access_step::DECIDE_LOSS_HOLDS);
    pub const SPLIT: Self = Self(access_step::SPLIT);
    pub const READ_LOSS_HOLDS: Self = Self(access_step::READ_LOSS_HOLDS);
    const KNOWN_BITS: u16 = 0x3fff;

    /// The access whose bits are `bits`, nonempty and within the known vocabulary.
    pub const fn from_bits(bits: u16) -> Option<Self> {
        if bits != 0 && bits & !Self::KNOWN_BITS == 0 { Some(Self(bits)) } else { None }
    }

    pub const fn bits(self) -> u16 {
        self.0
    }

    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    pub const fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }

    /// Whether this access admits `verb`.
    /// Read admits reads and feeds; Write admits appends; Shape admits splits, forks and feeds of a range;
    /// Recover admits lifecycle Create and Fork. Each act on one database has a bit of its own.
    pub const fn admits(self, verb: AccessVerb) -> bool {
        access_step::admits(self.0, verb)
    }

    /// Whether this access admits the lifecycle `verb` for a chain of this `reach` with these signed `rights`.
    pub(crate) const fn admits_lifecycle(self, reach: Reach, rights: RightSet, verb: AccessVerb) -> bool {
        access_step::lifecycle_admits(reach, rights.bits(), self.0, verb)
    }

    /// Whether this access holds the lifecycle `verb` for a chain with these signed `rights`, over whatever it covers.
    pub(crate) const fn holds_lifecycle(self, rights: RightSet, verb: AccessVerb) -> bool {
        access_step::lifecycle_holds(rights.bits(), self.0, verb)
    }

    /// A fresh audience uses source Read, and Shape for the history that the copy inherits. It needs neither
    /// Recover nor the right of any act, so a copy grant ends and stops nothing.
    pub const fn admits_copy_export(self) -> bool {
        self.contains(Self::READ.union(Self::SHAPE).union(Self::EXPORT))
    }

    /// Data rights are limited by the matching signed access bit.
    pub fn database_rights(self, rights: RightSet) -> RightSet {
        let mut kept = RightSet::NONE;
        if self.contains(Self::READ) {
            kept = kept
                .with(Right::Read)
                .with(Right::ReadFootprint)
                .with(Right::ReadProtected);
        }
        if self.contains(Self::WRITE) {
            kept = kept.with(Right::Write).with(Right::HandoffWriter);
        }
        if self.contains(Self::ERASE) {
            kept = kept.with(Right::Erase);
        }
        if self.contains(Self::EXPORT) {
            kept = kept.with(Right::Export);
        }
        rights.iter().filter(|right| kept.contains(*right)).collect()
    }

    /// The rights this access leaves of `rights` on a feed: Read or Shape keeps Read.
    pub fn feed_rights(self, rights: RightSet) -> RightSet {
        if !self.admits(AccessVerb::Feed) {
            return RightSet::NONE;
        }
        rights.iter().filter(|right| matches!(right, Right::Read)).collect()
    }
}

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
        assert_eq!(Access::from_bits(0x4000), None);
        assert_eq!(Access::from_bits(0x3fff).map(Access::bits), Some(0x3fff));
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
            let others = Access::from_bits(Access::KNOWN_BITS & !own.bits()).unwrap();
            assert!(!others.admits(verb), "no other access admits the act {verb:?}");
        }
        assert!(Access::READ.union(Access::WRITE).contains(Access::READ));
        assert!(!Access::READ.contains(Access::READ.union(Access::WRITE)));
    }

    #[test]
    fn only_its_own_bit_over_one_database_reads_or_decides_about_a_loss() {
        let every_right: RightSet = Right::ALL.into_iter().collect();
        for (own, verb) in [(Access::DECIDE_LOSS_HOLDS, AccessVerb::DecideLossHolds), (Access::READ_LOSS_HOLDS, AccessVerb::ReadLossHolds)] {
            for bits in 1..=Access::KNOWN_BITS {
                let access = Access::from_bits(bits).unwrap();
                assert_eq!(access.admits_lifecycle(Reach::Database, every_right, verb), access.contains(own), "{bits:#x} {verb:?}");
                for wider in [Reach::Cell, Reach::Range] { assert!(!access.admits_lifecycle(wider, every_right, verb), "{bits:#x} {verb:?}"); }
            }
            for other in [AccessVerb::Read, AccessVerb::Write, AccessVerb::Feed, AccessVerb::Create, AccessVerb::Fork, AccessVerb::Restore,
                AccessVerb::Drop, AccessVerb::Split, AccessVerb::Suspend, AccessVerb::ReadSuspension, AccessVerb::Resume,
                AccessVerb::ReadLossHolds, AccessVerb::DecideLossHolds] {
                assert_eq!(own.admits(other), other == verb, "{own:?} {other:?}");
            }
            assert!(own.database_rights(every_right).is_empty());
            assert!(own.feed_rights(every_right).is_empty());
        }
    }

    const ACTS: [(Access, AccessVerb); 8] = [
        (Access::SUSPEND, AccessVerb::Suspend), (Access::READ_SUSPENSION, AccessVerb::ReadSuspension),
        (Access::RESUME, AccessVerb::Resume), (Access::RESTORE, AccessVerb::Restore), (Access::DROP, AccessVerb::Drop),
        (Access::DECIDE_LOSS_HOLDS, AccessVerb::DecideLossHolds), (Access::READ_LOSS_HOLDS, AccessVerb::ReadLossHolds),
        (Access::SPLIT, AccessVerb::Split),
    ];

    const READER: RightSet = RightSet::only(Right::Read);

    #[test]
    fn a_chain_that_only_retires_pools_orders_nothing_of_a_database() {
        let retire = RightSet::only(Right::RetirePool);
        let all = Access(Access::KNOWN_BITS);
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
                assert!(!Access(Access::KNOWN_BITS).admits_lifecycle(reach, READER, verb), "{reach:?} names no database for {verb:?}");
            }
            for verb in [AccessVerb::Create, AccessVerb::Fork] {
                assert!(!own.admits_lifecycle(Reach::Cell, READER, verb) && !own.admits_lifecycle(Reach::Database, READER, verb), "{verb:?}");
            }
        }
        assert!(Access(0x3fc0).database_rights(RightSet::ALL).is_empty(), "the right of an act reads nothing");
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
