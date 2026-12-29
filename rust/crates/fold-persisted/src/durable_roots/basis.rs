//! What a root object says of its own origin.
//!
//! None of this is authority. The log says which root it goes on from ([`DurableRoot`]), and it never gives that value to
//! storage, so a stored cut counts only once it is compared with the one that the log installed.

use rtdb_log::DurableRoot;
use rtdb_storage_encoding::coord::Lsn;
use uuid::Uuid;

/// One root of one database: where its image ends in the log of that database, and the digest of its reference bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RootCut {
    pub database: Uuid,
    pub through: Lsn,
    pub digest: [u8; 32],
}

impl RootCut {
    /// The root that the log of its database goes on from.
    pub fn installed(root: &DurableRoot) -> Self {
        Self { database: root.cursor().database().uuid(), through: root.cursor().through(), digest: root.digest() }
    }
}

/// The origin of a root. The root object holds it beside the root's reference bytes.
///
/// A birth stands at position zero of its own log, whatever it inherits: `Empty` and `Fork` alike.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RootBasis {
    /// The birth of a database that inherits nothing.
    Empty,
    /// A root that this database cut from its own log.
    Own(RootCut),
    /// The birth of a child on the root `parent` of another database. The child's versions follow that root's, and its log is new.
    Fork { parent: RootCut },
}

impl RootBasis {
    /// The cut in this database's own log.
    pub fn own(&self) -> Option<&RootCut> {
        match self {
            Self::Own(cut) => Some(cut),
            Self::Empty | Self::Fork { .. } => None,
        }
    }

    /// The root of the parent that a child was born on.
    pub fn parent(&self) -> Option<&RootCut> {
        match self {
            Self::Fork { parent } => Some(parent),
            Self::Empty | Self::Own(_) => None,
        }
    }

    /// Where a root on this basis stands in the log of its database.
    pub fn through(&self) -> Lsn { Lsn(super::root_identity::basis_position(self.own().map(|cut| cut.through.0))) }
}
