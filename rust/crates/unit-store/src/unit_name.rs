use rtdb_blob::{FamilySpace, error::Error, key::ObjectKey, error::Result};

use crate::page_view::PageView;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod family;
pub use family::{Custody, KeyFamily};

#[path = "unit_name_step.rs"]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unit_name_step;
use unit_name_step as step;

impl KeyFamily {
    pub fn of(key: &ObjectKey) -> Result<Self> {
        Self::classify(key.as_str().as_bytes()).ok_or_else(|| Error::UnsealedKeyFamily { key: key.to_string() })
    }

    /// A concrete family directory, including its root, can qualify children in one provider space.
    pub(crate) fn directory_space(directory: &ObjectKey) -> Option<FamilySpace> {
        if step::lies_in(directory.as_str().as_bytes(), b"db") {
            return Some(FamilySpace::Immutable);
        }
        Self::of(directory).or_else(|_| {
            let child = directory.join(&ObjectKey::new("entry")?)?;
            Self::of(&child)
        }).ok().map(Self::space)
    }

    /// The singleton register owned by this archive directory.
    pub(crate) fn archive_manifest_in(directory: &ObjectKey) -> Result<Option<ObjectKey>> {
        if step::is_archive(directory.as_str().as_bytes(), b"data/", b"adapter-seals/") {
            return Ok(Some(directory.join(&ObjectKey::new("manifest")?)?));
        }
        Ok(None)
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

    /// Unrun.
    #[test]
    fn only_the_whole_directory_of_an_archive_owns_a_manifest() {
        let manifest = |key: &str| KeyFamily::archive_manifest_in(&ObjectKey::new(key).unwrap()).unwrap();
        assert_eq!(manifest("data/z/adapter-seals/a").unwrap().as_str(), "data/z/adapter-seals/a/manifest");
        for key in ["data", "data/z", "data/z/adapter-seals", "data/z/adapter-seals/a/b", "data/z/patches/a", "db/z/adapter-seals/a"] {
            assert!(manifest(key).is_none(), "{key}");
        }
    }

    /// Unrun.
    #[test]
    fn a_key_names_the_one_database_that_owns_it() {
        let id = uuid::Uuid::from_u128(7);
        let (simple, dashed) = (id.simple().to_string(), id.to_string());
        let owner = |key: String| exclusive_database(&ObjectKey::new(key).unwrap());
        for key in [
            format!("db/{dashed}/roots/1"), format!("db/{simple}/roots/1"), format!("data/z/adapter-seals/{simple}/run"),
            format!("data/z/erase-ledger/{simple}"), format!("data/z/erase-ledger/{simple}/1"),
            format!("data/z/erase-ledger/jobs/{simple}"), format!("data/z/erase-ledger/jobs/{simple}/1"),
        ] {
            assert_eq!(owner(key.clone()), Some(id), "{key}");
        }
        for key in [
            format!("db/{simple}"), format!("db/{simple}/other/1"), "db/x/roots/1".into(), format!("data/z/adapter-seals/{simple}"),
            format!("data/z/adapter-seals/{dashed}/run"), format!("data/z/erase-ledger/a/b/{simple}"), "data/z/erase-ledger/a".into(),
            format!("data/z/patches/{simple}/1"), format!("catalog/{simple}/1"),
        ] {
            assert_eq!(owner(key.clone()), None, "{key}");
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
    if let Some((from, to)) = step::part_between(raw.as_bytes(), b"db/", b"roots/") {
        return uuid::Uuid::try_parse(raw.get(from..to)?).ok();
    }
    if let Some(from) = step::family_part(raw.as_bytes(), b"data/", b"adapter-seals/") {
        return simple_uuid(raw, step::closed_part(raw.as_bytes(), from)?);
    }
    ledger_database(raw, step::family_part(raw.as_bytes(), b"data/", b"erase-ledger/")?)
}

/// The database of an erase ledger's key, whose names begin at `from`: the first of them, or the one behind the kind.
fn ledger_database(raw: &str, from: usize) -> Option<uuid::Uuid> {
    let first = step::open_part(raw.as_bytes(), from);
    simple_uuid(raw, first).or_else(|| simple_uuid(raw, step::next_part(raw.as_bytes(), first.1)?))
}

fn simple_uuid(raw: &str, (from, to): (usize, usize)) -> Option<uuid::Uuid> {
    rtdb_storage_encoding::ordered_hex::parse_simple_uuid(raw.get(from..to)?)
}
