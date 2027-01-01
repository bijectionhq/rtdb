//! The database identity is carried unchanged through every projection.

use rtdb_storage_encoding::coord::Lsn;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One root of one database: where its image ends in the log of that database, and the digest of its reference bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub struct RootCut<D> {
    pub database: D,
    pub through: Lsn,
    pub digest: [u8; 32],
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<D> RootCut<D> {
    /// Keep the entire cursor and digest together when recording a cut.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out.database, out.through.0, out.digest) == installed_fields_spec((cursor.0, cursor.1.0), digest),
    ))]
    pub(super) fn from_cursor(cursor: (D, Lsn), digest: [u8; 32]) -> Self {
        Self { database: cursor.0, through: cursor.1, digest }
    }
}

/// The origin of a root. The root object holds it beside the root's reference bytes.
///
/// A birth stands at position zero of its own log, whatever it inherits: `Empty` and `Fork` alike.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub enum RootBasis<D> {
    /// The birth of a database that inherits nothing.
    Empty,
    /// A root that this database cut from its own log.
    Own(RootCut<D>),
    /// The birth of a child on the root `parent` of another database. The child's versions follow that root's, and its log is new.
    Fork { parent: RootCut<D> },
}

#[cfg(verus_keep_ghost)]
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

pub open spec fn stored_basis<D>(basis: &RootBasis<D>) -> StoredBasis<&RootCut<D>> {
    match basis {
        RootBasis::Empty => StoredBasis::Empty,
        RootBasis::Own(cut) => StoredBasis::Own(cut),
        RootBasis::Fork { parent } => StoredBasis::Fork(parent),
    }
}

// lean-link: stored_root_basis = RTDB.Log.RootBasis.ownCheckpoint
pub closed spec fn basis_own_spec<T>(basis: StoredBasis<T>) -> Option<T> {
    match basis {
        StoredBasis::Empty => None,
        StoredBasis::Own(cut) => Some(cut),
        StoredBasis::Fork(_) => None,
    }
}

// lean-link: stored_root_basis = RTDB.Log.RootBasis.parent
pub closed spec fn basis_parent_spec<T>(basis: StoredBasis<T>) -> Option<T> {
    match basis {
        StoredBasis::Empty => None,
        StoredBasis::Own(_) => None,
        StoredBasis::Fork(parent) => Some(parent),
    }
}

// lean-link: stored_root_basis = RTDB.Log.RootBasis.cut
pub closed spec fn basis_through_spec(own: Option<u64>) -> u64 {
    match own {
        Some(position) => position,
        None => 0,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<D> RootBasis<D> {
    /// The cut in this database's own log.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == basis_own_spec(stored_basis(self)),
        out == match self {
            Self::Own(cut) => Some(cut),
            Self::Empty | Self::Fork { .. } => None,
        },
    ))]
    pub fn own(&self) -> Option<&RootCut<D>> {
        match self {
            Self::Own(cut) => Some(cut),
            Self::Empty | Self::Fork { .. } => None,
        }
    }

    /// The root of the parent that a child was born on.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == basis_parent_spec(stored_basis(self)),
        out == match self {
            Self::Fork { parent } => Some(parent),
            Self::Empty | Self::Own(_) => None,
        },
    ))]
    pub fn parent(&self) -> Option<&RootCut<D>> {
        match self {
            Self::Fork { parent } => Some(parent),
            Self::Empty | Self::Own(_) => None,
        }
    }

    /// Where a root on this basis stands in the log of its database.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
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
