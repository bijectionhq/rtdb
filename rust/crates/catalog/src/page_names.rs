//! The names, the numbers and the store keys of the pages of a paged catalog. Publication, admission recovery and collection
//! all name a page by them, so none derives a key of its own.
//!
//! What a page holds is decided by `rtdb-fold-persisted`, whose top page binds the catalog to the registers of the history.

use rtdb_blob::key::ObjectKey;
use rtdb_keys::lineage::ObjectNameKey;
use rtdb_value::{coord::{Lsn, SpaceId}, error::{Anomaly, Result}, object::{ObjectName, ObjectRef}};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod address;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod readback;

/// The key of a catalog page at `path`.
pub fn object_key(path: String) -> Result<ObjectKey> {
    ObjectKey::new(path).map_err(|error| Anomaly::from_code(crate::errors::PAGE_KEY, error.to_string()))
}

/// The shared directory for publication, admission recovery and collection.
pub fn page_directory(space: SpaceId) -> Result<ObjectKey> {
    object_key(address::prefix(&space.0, String::with_capacity(address::DIRECTORY_BYTES)))
}

/// Whether `name` is in the top-page subspace, so that its key carries a digest.
pub fn is_top(name: &ObjectName) -> bool { readback::top(name.seq) }

/// The object key a leaf, table or fold-metadata page is stored under; a top page's is [`root_key`].
pub fn page_key(name: &ObjectName) -> Result<ObjectKey> {
    if is_top(name) {
        return Err(Anomaly::from_code(crate::errors::TOP_PAGE_KEY, "A top page is stored under its digest"));
    }
    object_key(address::key(
        &name.space.bytes(), name.seq, None, String::with_capacity(address::CHILD_BYTES),
    ))
}

/// The object key the top page `root` names is stored under, in the lineage `names` keys.
pub fn root_key(root: &ObjectRef, names: &ObjectNameKey) -> Result<ObjectKey> {
    if !is_top(&root.name) {
        return Err(Anomaly::from_code(crate::errors::ROOT_NAME, "A catalog root is named in the top-page subspace"));
    }
    object_key(address::key(
        &root.name.space.bytes(), root.name.seq, Some(&names.name(&root.digest)), String::with_capacity(address::TOP_BYTES),
    ))
}

/// Encode a physical cut in the top-page subspace. The reader checks the inverse
/// against the full published cut before opening the object.
pub fn root_name(database_id: SpaceId, through: Lsn) -> ObjectName {
    ObjectName { space: database_id.into(), seq: readback::sequence(through.0) }
}

/// The database id a database's catalog pages are named under.
pub fn database_id(database: uuid::Uuid) -> SpaceId {
    rtdb_value::coord::SpaceId::catalog(database.into())
}

/// The top page address and digest recorded for a database root.
pub fn root_ref(db_id: uuid::Uuid, through: Lsn, digest: [u8; 32]) -> ObjectRef {
    ObjectRef { name: root_name(database_id(db_id), through), digest }
}
