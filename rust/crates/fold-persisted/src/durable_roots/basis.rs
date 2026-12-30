//! What a root object says of its own origin.
//!
//! None of this is authority. The log says which root it goes on from ([`DurableRoot`]), and it never gives that value to
//! storage, so a stored cut counts only once it is compared with the one that the log installed.

use super::origin;
use rtdb_log::DurableRoot;
use rtdb_storage_encoding::coord::{DatabaseId, Lsn};
use uuid::Uuid;
#[cfg(all(verus_keep_ghost, feature = "verus"))]
use vstd::prelude::*;
#[cfg(all(verus_keep_ghost, feature = "verus"))]
use super::origin::installed_fields_spec;

/// The cut stored in a root object uses the database's UUID.
pub type RootCut = origin::RootCut<Uuid>;
/// The stored origin of this database's root.
pub type RootBasis = origin::RootBasis<Uuid>;

impl RootCut {
    /// The root that the log of its database goes on from.
    pub fn installed(root: &DurableRoot) -> Self {
        let (database, through, digest) = installed_fields(root);
        Self::from_cursor((database.uuid(), through), digest)
    }
}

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
