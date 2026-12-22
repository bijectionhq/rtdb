use rtdb_blob::{error::Error, key::ObjectKey, error::Result};

use crate::page_view::PageView;

mod family;
pub use family::{Custody, FamilySpace, KeyFamily};

impl KeyFamily {
    pub fn of(key: &ObjectKey) -> Result<Self> {
        Self::classify(key.as_str().as_bytes()).ok_or_else(|| Error::UnsealedKeyFamily { key: key.to_string() })
    }

    /// A concrete family directory, including its root, can qualify children in one provider space.
    pub(crate) fn directory_space(directory: &ObjectKey) -> Option<FamilySpace> {
        if directory.as_str() == "db" || directory.as_str().starts_with("db/") {
            return Some(FamilySpace::Immutable);
        }
        Self::of(directory).or_else(|_| {
            let child = directory.join(&ObjectKey::new("entry")?)?;
            Self::of(&child)
        }).ok().map(Self::space)
    }

    /// The singleton register owned by this archive directory.
    pub(crate) fn archive_manifest_in(directory: &ObjectKey) -> Result<Option<ObjectKey>> {
        let mut parts = directory.as_str().split('/');
        if matches!((parts.next(), parts.next(), parts.next(), parts.next(), parts.next()),
            (Some("data"), Some(_), Some("adapter-seals"), Some(_), None))
        {
            return Ok(Some(directory.join(&ObjectKey::new("manifest")?)?));
        }
        Ok(None)
    }
}

impl FamilySpace {
    /// The top-level prefix a provider leaf stores this space's objects under, below its [`rtdb_blob::StorageRoot`].
    pub fn prefix(self) -> &'static str {
        match self {
            Self::Unit => rtdb_blob::UNIT_SPACE_PREFIX,
            Self::Immutable => rtdb_blob::IMMUTABLE_SPACE_PREFIX,
            Self::Register => rtdb_blob::REGISTER_SPACE_PREFIX,
            Self::Lease => rtdb_blob::LEASE_SPACE_PREFIX,
        }
    }
}

/// Where a provider leaf opened at [`rtdb_blob::StorageRoot::root`] stores `key`: below the prefix of its family's space.
pub fn stored_key(key: &ObjectKey) -> Result<ObjectKey> {
    ObjectKey::new(KeyFamily::of(key)?.space().prefix())?.join(key)
}

/// The name of a unit: a key of a sealed family. Only [`UnitName::new`] and [`UnitName::of`] make one, so nothing names
/// a plaintext family, or a key in no family, to be sealed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnitName(ObjectKey);

impl UnitName {
    /// `key` as a unit's name: `None` for a key of a plaintext family, and a key in no family, or a page view's, which
    /// is read and never stored, refused.
    pub fn of(key: &ObjectKey) -> Result<Option<Self>> {
        if PageView::parse(key)?.is_some() { return Err(Error::InvalidKey(key.to_string())) }
        Ok(KeyFamily::of(key)?.sealed().then(|| Self(key.clone())))
    }

    /// `key` as a unit's name, refusing a key of a plaintext family or of no family.
    pub fn new(key: ObjectKey) -> Result<Self> {
        Self::of(&key)?.ok_or_else(|| Error::InvalidKey(key.to_string()))
    }

    pub fn key(&self) -> &ObjectKey { &self.0 }
}

/// Whether a recognized key names a sealed unit eligible for cache and peer reads.
pub fn is_unit(key: &ObjectKey) -> bool { KeyFamily::of(key).is_ok_and(KeyFamily::sealed) }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_complete_component_selects_the_catalog_or_archive_manifest() {
        let family = |key| KeyFamily::of(&ObjectKey::new(key).unwrap());
        for key in ["catalog", "catalogue/x", "collection", "collection-a/x", "db/d/roots", "data/z/adapter-seals"] {
            assert!(matches!(family(key), Err(Error::UnsealedKeyFamily { .. })));
        }
        assert_eq!(family("catalog/ø/1").unwrap(), KeyFamily::CatalogPage);
        assert_eq!(family("collection/object-admission/catalog/ø/1").unwrap(), KeyFamily::CollectionOfNames);
        assert_eq!(family("data/δ/adapter-seals/db/manifest").unwrap(), KeyFamily::ManifestOfIds);
        for key in ["data/δ/adapter-seals/db/manifest/x", "data/δ/adapter-seals/manifest", "data/δ/adapter-seals/db/run"] {
            assert_eq!(family(key).unwrap(), KeyFamily::AdapterEvidence);
        }
    }

    #[test]
    fn a_key_is_stored_under_the_prefix_of_its_familys_space() {
        let stored = |key: &str| stored_key(&ObjectKey::new(key).unwrap()).unwrap().as_str().to_owned();
        assert_eq!(stored("~objects/a/0000"), "units/~objects/a/0000");
        assert_eq!(stored("db/a/roots/1"), "immutable/db/a/roots/1");
        assert_eq!(stored("collection/retired/a/1"), "registers/collection/retired/a/1");
        assert_eq!(stored("held-answers/a/0000000000000001/d"), "leases/held-answers/a/0000000000000001/d");
        assert_eq!(KeyFamily::HeldAnswer.custody(), Custody::Ephemeral, "a read witness is a lease's holding");
        for family in [KeyFamily::Object, KeyFamily::EraseLedger, KeyFamily::RootOfPositions, KeyFamily::CollectionOfNames] {
            assert_eq!(family.custody(), Custody::Durable, "a Settlement fact is barrier-synced");
        }
        assert!(stored_key(&ObjectKey::new("nowhere/a").unwrap()).is_err(), "a key in no family has no space");
    }
}

/// Returns the owning database UUID when `key` belongs to a per-database family that is never shared across a
/// lineage (`db/<db>/roots/...`, `data/<domain>/adapter-seals/<db>/...`, `data/<domain>/erase-ledger/[<kind>/]<db>/...`).
pub fn exclusive_database(key: &ObjectKey) -> Option<uuid::Uuid> {
    let raw = key.as_str();
    if let Some(rest) = raw.strip_prefix("db/")
        && let Some((db_seg, tail)) = rest.split_once('/')
        && tail.starts_with("roots/")
    {
        return uuid::Uuid::try_parse(db_seg).ok();
    }
    if let Some(rest) = raw.strip_prefix("data/")
        && let Some((_, tail)) = rest.split_once('/')
    {
        if let Some(after) = tail.strip_prefix("adapter-seals/")
            && let Some((db_seg, _)) = after.split_once('/')
        {
            return parse_simple_uuid(db_seg);
        }
        if let Some(after) = tail.strip_prefix("erase-ledger/") {
            let mut segments = after.split('/');
            if let Some(first) = segments.next() {
                if let Some(owner) = parse_simple_uuid(first) {
                    return Some(owner);
                }
                if let Some(second) = segments.next() {
                    return parse_simple_uuid(second);
                }
            }
        }
    }
    None
}

fn parse_simple_uuid(text: &str) -> Option<uuid::Uuid> {
    if text.len() != 32 || !text.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()) {
        return None;
    }
    uuid::Uuid::try_parse(text).ok()
}
