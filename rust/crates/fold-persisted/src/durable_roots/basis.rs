//! What a root object says of its own origin.
//!
//! None of this is authority. The log says which root it goes on from ([`DurableRoot`]), and it never gives that value to
//! storage, so a stored cut counts only once it is compared with the one that the log installed.

use rtdb_log::DurableRoot;
use rtdb_storage_encoding::coord::{DatabaseId, Lsn};
use uuid::Uuid;
#[cfg(all(verus_keep_ghost, feature = "verus"))]
use vstd::prelude::*;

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
        let (database, through, digest) = Self::installed_fields(root);
        Self { database: database.uuid(), through, digest }
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
impl RootCut {
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures
        out.0 == root.spec_cursor().spec_database(),
        out.1 == root.spec_cursor().spec_through(),
        out.2 == root.spec_digest(),
        (out.0, out.1.0, out.2) == installed_fields_spec(
            (root.spec_cursor().spec_database(), root.spec_cursor().spec_through().0), root.spec_digest(),
        ),
    ))]
    fn installed_fields(root: &DurableRoot) -> (DatabaseId, Lsn, [u8; 32]) {
        let cursor = root.cursor();
        (cursor.database(), cursor.through(), root.digest())
    }
}

/// The origin of a root. The root object holds it beside the root's reference bytes.
///
/// A birth stands at position zero of its own log, whatever it inherits: `Empty` and `Fork` alike.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RootBasis {
    /// The birth of a database that inherits nothing.
    Empty,
    /// A root that this database cut from its own log.
    Own(RootCut),
    /// The birth of a child on the root `parent` of another database. The child's versions follow that root's, and its log is new.
    Fork { parent: RootCut },
}

#[cfg(all(verus_keep_ghost, feature = "verus"))]
verus! {

// lean-link: stored_root_basis = RTDB.Log.RootBasis.installedFields
pub open spec fn installed_fields_spec<B, H>(cursor: (B, u64), digest: H) -> (B, u64, H) {
    (cursor.0, cursor.1, digest)
}

/// Keep the entire borrowed cut opaque to the choice of log.
// lean-link: stored_root_basis
pub enum StoredBasis<T> {
    Empty,
    Own(T),
    Fork(T),
}

pub open spec fn stored_basis(basis: &RootBasis) -> StoredBasis<&RootCut> {
    match basis {
        RootBasis::Empty => StoredBasis::Empty,
        RootBasis::Own(cut) => StoredBasis::Own(cut),
        RootBasis::Fork { parent } => StoredBasis::Fork(parent),
    }
}

// lean-link: stored_root_basis = RTDB.Log.RootBasis.ownCheckpoint
pub open spec fn basis_own_spec<T>(basis: StoredBasis<T>) -> Option<T> {
    match basis {
        StoredBasis::Empty => None,
        StoredBasis::Own(cut) => Some(cut),
        StoredBasis::Fork(_) => None,
    }
}

// lean-link: stored_root_basis = RTDB.Log.RootBasis.parent
pub open spec fn basis_parent_spec<T>(basis: StoredBasis<T>) -> Option<T> {
    match basis {
        StoredBasis::Empty => None,
        StoredBasis::Own(_) => None,
        StoredBasis::Fork(parent) => Some(parent),
    }
}

// lean-link: stored_root_basis = RTDB.Log.RootBasis.cut
pub open spec fn basis_through_spec(own: Option<u64>) -> u64 {
    match own {
        Some(position) => position,
        None => 0,
    }
}

}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
impl RootBasis {
    /// The cut in this database's own log.
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures
        out == basis_own_spec(stored_basis(self)),
        out == match self {
            Self::Own(cut) => Some(cut),
            Self::Empty | Self::Fork { .. } => None,
        },
    ))]
    pub fn own(&self) -> Option<&RootCut> {
        match self {
            Self::Own(cut) => Some(cut),
            Self::Empty | Self::Fork { .. } => None,
        }
    }

    /// The root of the parent that a child was born on.
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures
        out == basis_parent_spec(stored_basis(self)),
        out == match self {
            Self::Fork { parent } => Some(parent),
            Self::Empty | Self::Own(_) => None,
        },
    ))]
    pub fn parent(&self) -> Option<&RootCut> {
        match self {
            Self::Fork { parent } => Some(parent),
            Self::Empty | Self::Own(_) => None,
        }
    }

    /// Where a root on this basis stands in the log of its database.
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures
        out.0 == basis_through_spec(match basis_own_spec(stored_basis(self)) {
            Some(local) => Some(local.through.0),
            None => None,
        }),
        out.0 == match self {
            Self::Own(cut) => cut.through.0,
            Self::Empty | Self::Fork { .. } => 0,
        },
    ))]
    pub fn through(&self) -> Lsn {
        let own = match self.own() {
            Some(cut) => Some(cut.through.0),
            None => None,
        };
        Lsn(super::root_identity::basis_position(own))
    }
}
