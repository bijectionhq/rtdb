use rtdb_blob::{error::Error, key::ObjectKey, error::Result};

use crate::page_view::PageView;

/// The families of key a storage domain holds.
/// Each family is either sealed, or plaintext with the reason it holds no data in its variant's name.
/// A key in no family is refused rather than passed through, so a new kind of object cannot reach the provider unsealed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyFamily {
    /// `~objects/`: data files, derived artefacts and directory pages, create-only.
    Object,
    /// `catalog/`: catalog pages and roots, create-only.
    CatalogPage,
    /// `data/<domain>/erase-ledger/`: a database's erase ledger, the subjects of each erase it admitted, create-only.
    EraseLedger,
    /// `data/<domain>/erase-progress/`: an erase job's closed, value-digest-named progress records, create-only.
    EraseProgress,
    /// `data/<domain>/patches/`: an erase's patch objects, each holding the descriptors successors replace files by,
    /// create-only.
    ErasurePatch,
    /// `data/<domain>/adapter-seals/`: sealed segment packs and restore retry receipts, create-only.
    AdapterEvidence,
    /// `~rtdb-v1/<db>/`: token keys wrapped by the key service.
    WrappedTokenKey,
    /// `db/<db>/roots/`: root objects, positions and the reference of a catalog top page.
    RootOfPositions,
    /// `held-answers/<db>/<cut>/<digest>`: digests and read ranges for answer replay.
    HeldAnswer,
    /// Lineage, family and evidence manifests containing identifiers and positions.
    ManifestOfIds,
    /// `collection/`: unified plaintext collection family (root register, retirements, final retirement, claims, tombstones).
    CollectionOfNames,
}

impl KeyFamily {
    pub(crate) fn ships_to_recovery(self) -> bool {
        matches!(self, Self::Object | Self::CatalogPage | Self::EraseLedger | Self::ErasurePatch | Self::RootOfPositions)
    }

    pub fn of(key: &ObjectKey) -> Result<Self> {
        let path = key.as_str();
        let (head, rest) = path.split_once('/').unwrap_or((path, ""));
        let family = match (head, rest) {
            (_, "") => None,
            ("~objects", _) => Some(Self::Object),
            ("catalog", _) => Some(Self::CatalogPage),
            ("~rtdb-v1", _) => Some(Self::WrappedTokenKey),
            ("db", rest) => rest.split_once('/').filter(|(_, path)| path.starts_with("roots/")).map(|_| Self::RootOfPositions),
            ("lineage" | "family", _) => Some(Self::ManifestOfIds),
            ("collection", _) => Some(Self::CollectionOfNames),
            ("held-answers", _) => Some(Self::HeldAnswer),
            ("data", rest) => match rest.split_once('/') {
                Some((_, path)) if path.starts_with("erase-ledger/") => Some(Self::EraseLedger),
                Some((_, path)) if path.starts_with("erase-progress/") => Some(Self::EraseProgress),
                Some((_, path)) if path.starts_with("patches/") => Some(Self::ErasurePatch),
                Some((_, path)) if path.strip_prefix("adapter-seals/")
                    .and_then(|path| path.split_once('/')).is_some_and(|(_, name)| name == "manifest") =>
                    Some(Self::ManifestOfIds),
                Some((_, path)) if path.starts_with("adapter-seals/") => Some(Self::AdapterEvidence),
                _ => None,
            },
            _ => None,
        };
        family.ok_or_else(|| Error::UnsealedKeyFamily { key: key.to_string() })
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

    /// Whether the family's objects are units, sealed under a publication keyring.
    pub fn sealed(self) -> bool {
        match self {
            Self::Object | Self::CatalogPage | Self::EraseLedger | Self::EraseProgress | Self::ErasurePatch | Self::AdapterEvidence => true,
            Self::WrappedTokenKey | Self::RootOfPositions | Self::HeldAnswer | Self::ManifestOfIds | Self::CollectionOfNames => false,
        }
    }

    /// Whether a copy of one of the family's objects may be read from a disk cache or a zone peer: only an object
    /// that never changes once written may, and every such family is sealed.
    pub fn cacheable(self) -> bool { self.sealed() }

    /// The provider space the family's objects live in (Pass L §3.1): sealed units in `UnitSpace`, create-only plain
    /// objects in `ImmutableSpace`, tag-CAS values in `RegisterSpace`. Exhaustive, so a new family names its space.
    pub fn space(self) -> FamilySpace {
        match self {
            Self::Object | Self::CatalogPage | Self::EraseLedger | Self::EraseProgress | Self::ErasurePatch | Self::AdapterEvidence => FamilySpace::Unit,
            Self::WrappedTokenKey | Self::RootOfPositions | Self::HeldAnswer => FamilySpace::Immutable,
            Self::ManifestOfIds | Self::CollectionOfNames => FamilySpace::Register,
        }
    }
}

/// The disjoint provider space a [`KeyFamily`] is stored in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FamilySpace {
    Unit,
    Immutable,
    Register,
}

impl FamilySpace {
    /// The top-level prefix a provider leaf stores this space's objects under, below its [`rtdb_blob::StorageRoot`].
    pub fn prefix(self) -> &'static str {
        match self {
            Self::Unit => rtdb_blob::UNIT_SPACE_PREFIX,
            Self::Immutable => rtdb_blob::IMMUTABLE_SPACE_PREFIX,
            Self::Register => rtdb_blob::REGISTER_SPACE_PREFIX,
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

/// Whether `key` names a unit: a published object, a catalog page, an erase ledger entry or an erasure patch.
/// A key in no family is not one.
pub fn is_unit(key: &ObjectKey) -> bool { KeyFamily::of(key).is_ok_and(KeyFamily::sealed) }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_is_stored_under_the_prefix_of_its_familys_space() {
        let stored = |key: &str| stored_key(&ObjectKey::new(key).unwrap()).unwrap().as_str().to_owned();
        assert_eq!(stored("~objects/a/0000"), "units/~objects/a/0000");
        assert_eq!(stored("db/a/roots/1"), "immutable/db/a/roots/1");
        assert_eq!(stored("collection/retired/a/1"), "registers/collection/retired/a/1");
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
