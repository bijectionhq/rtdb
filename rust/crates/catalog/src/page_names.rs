//! The names, the numbers and the store keys of the pages of a paged catalog. Publication, admission recovery and collection
//! all name a page by them, so none derives a key of its own.
//!
//! What a page holds is decided by `rtdb-fold-persisted`, whose top page binds the catalog to the registers of the history.

use rtdb_unit_contract::key::ObjectKey;
use rtdb_keys::lineage::ObjectNameKey;
use rtdb_storage_encoding::{coord::{Lsn, SpaceId}, object::{ObjectName, ObjectRef}};
use rtdb_value::error::{Anomaly, Result};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod address;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_names_w43_step;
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
    stored_key(name, None)
}

/// The object key the top page `root` names is stored under, in the lineage `names` keys.
pub fn root_key(root: &ObjectRef, names: &ObjectNameKey) -> Result<ObjectKey> {
    stored_key(&root.name, Some((names, &root.digest)))
}

fn stored_key(name: &ObjectName, digest: Option<(&ObjectNameKey, &[u8; 32])>) -> Result<ObjectKey> {
    use page_names_w43_step::{Key, select as key_kind};

    let (suffix, capacity) = match key_kind(is_top(name), digest) {
        Key::Direct => (None, address::CHILD_BYTES),
        Key::Root((names, digest)) => (Some(names.name(digest)), address::TOP_BYTES),
        Key::MissingDigest => return Err(Anomaly::from_code(crate::errors::TOP_PAGE_KEY, "A top page is stored under its digest")),
        Key::UnexpectedDigest => return Err(Anomaly::from_code(crate::errors::ROOT_NAME, "A catalog root is named in the top-page subspace")),
    };
    object_key(address::key(
        &name.space.bytes(), name.seq, suffix.as_ref(), String::with_capacity(capacity),
    ))
}

/// Encode a physical cut in the top-page subspace. The reader checks the inverse
/// against the full published cut before opening the object.
pub fn root_name(database_id: SpaceId, through: Lsn) -> ObjectName {
    ObjectName { space: database_id.into(), seq: readback::sequence(through.0) }
}

/// The database id a database's catalog pages are named under.
pub fn database_id(database: uuid::Uuid) -> SpaceId {
    rtdb_storage_encoding::coord::SpaceId::catalog(database.into())
}

/// The top page address and digest recorded for a database root.
pub fn root_ref(db_id: uuid::Uuid, through: Lsn, digest: [u8; 32]) -> ObjectRef {
    ObjectRef { name: root_name(database_id(db_id), through), digest }
}

#[test]
fn only_top_pages_take_a_digest_at_the_subspace_boundary() {
    let names = ObjectNameKey::derive(&[7; 32]).unwrap();
    let space = SpaceId([3; 32]);
    let mut page = ObjectRef {
        name: ObjectName { space: space.into(), seq: readback::TOP_PAGE_SEQ - 1 },
        digest: [5; 32],
    };
    assert_eq!(page_key(&page.name).unwrap().as_str().len(), address::CHILD_BYTES);
    assert_eq!(root_key(&page, &names).unwrap_err().code, crate::errors::ROOT_NAME);
    page.name.seq = readback::TOP_PAGE_SEQ;
    assert_eq!(page_key(&page.name).unwrap_err().code, crate::errors::TOP_PAGE_KEY);
    let key = root_key(&page, &names).unwrap();
    assert_eq!(key.as_str().len(), address::TOP_BYTES);
    page.digest[0] ^= 1;
    assert_ne!(root_key(&page, &names).unwrap(), key);
}
