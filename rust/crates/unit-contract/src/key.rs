#[path = "key_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_step;
use key_step as step;

use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};

use crate::error::{Error, Result};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod order;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod path;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod space;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod prefix_step;
pub use space::FamilySpace;
pub use path::ObjectKey;

impl Error {
    pub fn invalid_object_size(key: &ObjectKey) -> Self {
        Self::Remote { key: key.to_string(), message: "Storage response lacks an exact nonnegative object size".into() }
    }
}

impl ObjectKey {
    pub fn new(key: impl rtdb_value::error::Wording) -> Result<Self> {
        Self::validated(key.worded()).map_err(Error::InvalidKey)
    }

    pub fn join(&self, suffix: &ObjectKey) -> Result<Self> {
        self.joined(suffix, String::with_capacity).ok_or_else(|| Error::MessageTooLarge {
            size: step::join_extent(self.as_str().len(), suffix.as_str().len()),
            maximum: isize::MAX as usize,
        })
    }

    /// Builds the physical directory prefix used by flat provider listings.
    pub fn provider_directory_prefix(base: Option<&Self>, directory: Option<&Self>) -> Result<Option<String>> {
        let Some(path) = step::directory(base, directory) else { return Ok(None) };
        let maximum = isize::MAX as usize;
        step::listed_directory(Self::materialize(path)?.listing(), maximum)
            .map_err(|size| Error::MessageTooLarge { size, maximum })
    }

    fn materialize(path: step::Path<&Self>) -> Result<Self> {
        match path {
            step::Path::Single(key) => Ok(key.clone()),
            step::Path::Join(base, suffix) => base.join(suffix),
        }
    }

    /// Projects a provider's listing key within the requested physical range into the data namespace.
    pub fn from_provider_listing(
        raw: Option<&str>, base: Option<&Self>, physical_prefix: Option<&str>, request: &Self,
    ) -> Result<Option<Self>> {
        Self::listed(raw, base, physical_prefix).map_err(|()| Error::Remote {
            key: request.to_string(),
            message: "Invalid object name in storage inventory".into(),
        })
    }
}

impl std::borrow::Borrow<str> for ObjectKey {
    fn borrow(&self) -> &str { self.as_str() }
}

impl std::fmt::Display for ObjectKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self.as_str(), f)
    }
}

impl Serialize for ObjectKey {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for ObjectKey {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        ObjectKey::new(raw).map_err(D::Error::custom)
    }
}

/// Provider-neutral key-prefix root supplied at provider open (Pass L §3.1).
/// `rtdb-unit-contract` holds no cell or deployment vocabulary: a cell root or terminal root is just a `StorageRoot`.
#[derive(Clone, Debug, Default, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
pub struct StorageRoot {
    prefix: Option<ObjectKey>,
}

impl StorageRoot {
    pub fn root() -> Self {
        Self { prefix: None }
    }

    pub fn prefixed(prefix: ObjectKey) -> Self {
        Self { prefix: Some(prefix) }
    }

    pub fn parse(raw: &str) -> Result<Self> {
        let trimmed = raw.trim_matches(step::is_separator);
        if step::is_root(trimmed.len()) {
            Ok(Self::root())
        } else {
            Ok(Self::prefixed(ObjectKey::new(trimmed)?))
        }
    }

    pub fn prefix(&self) -> Option<&ObjectKey> {
        self.prefix.as_ref()
    }

    /// Validate the provider prefix and place this root beneath it.
    pub fn object_prefix(&self, prefix: Option<&str>) -> Result<Option<ObjectKey>> {
        use prefix_step::Prefix;

        let configured = prefix.and_then(|p| prefix_step::configured(p, p.len()));
        let base = prefix_step::parsed(configured.map(ObjectKey::new))?;
        match prefix_step::plan(base, self.prefix()) {
            Prefix::Join(base, root) => prefix_step::present(base.join(root)),
            Prefix::Base(base) => Ok(Some(base)),
            Prefix::Root(root) => Ok(Some(root.clone())),
            Prefix::Bare => Ok(None),
        }
    }

    /// Construct a physical mount or its child using the exact byte extent.
    pub fn space_key(&self, space: FamilySpace, key: Option<&ObjectKey>) -> Result<ObjectKey> {
        ObjectKey::located(self.prefix(), space, key, String::with_capacity)
            .map_err(|size| Error::MessageTooLarge { size, maximum: isize::MAX as usize })
    }

    /// Qualifies `relative` under this storage root.
    pub fn qualify(&self, relative: &ObjectKey) -> Result<ObjectKey> {
        ObjectKey::materialize(step::qualify(self.prefix(), relative))
    }
}

impl std::fmt::Display for StorageRoot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.prefix {
            Some(prefix) => prefix.fmt(f),
            None => f.write_str("/"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{ObjectKey, StorageRoot};

    #[test]
    fn provider_prefix_validates_the_deployment_before_joining_the_root() {
        let root = StorageRoot::parse("/data/one/").unwrap();
        for absent in [None, Some("")] {
            assert_eq!(root.object_prefix(absent).unwrap().as_ref(), root.prefix());
        }
        for invalid in ["/base", "base/", "keys", "base/../other"] {
            assert!(root.object_prefix(Some(invalid)).is_err());
        }
        assert_eq!(StorageRoot::root().object_prefix(Some("base")).unwrap().unwrap().as_str(), "base");
        assert_eq!(root.object_prefix(Some("base")).unwrap().unwrap().as_str(), "base/data/one");
    }

    #[test]
    fn joining_reserves_the_exact_byte_extent_and_overwrites_the_buffer() {
        let mount = ObjectKey::new("realm/é").unwrap();
        let page = ObjectKey::new("pages/雪").unwrap();
        let expected = "realm/é/pages/雪";
        let mut requested = None;
        let key = mount.joined(&page, |size| {
            requested = Some(size);
            "unused".to_owned()
        }).unwrap();
        assert_eq!(requested, Some(expected.len()));
        assert_eq!(key.as_str(), expected);
        assert_eq!(mount.join(&page).unwrap(), key);
        assert_eq!(key.strip_prefix(&mount).unwrap(), page);
    }

    #[test]
    fn keys_are_relative_canonical_paths() {
        for key in ["", "/absolute", "../outside", "a/../b", "a//b", "a/./b", "a\\b", ".tmp/a", "a/.stage/b", "a/.config", "a/b:stream", "a\0b"] {
            assert!(ObjectKey::new(key).is_err(), "{key:?}");
        }
    }

    #[test]
    fn qualification_preserves_components_and_restores_only_public_roots() {
        let mount = ObjectKey::new("realm/é").unwrap();
        let prefix = ObjectKey::new("collection/object-admission").unwrap();
        let page = ObjectKey::new("catalog/space/8000000000000000").unwrap();
        let sibling = ObjectKey::new("catalog/spaces/8000000000000000").unwrap();
        let directory = ObjectKey::new("catalog/space").unwrap();
        let record = prefix.join(&page).unwrap();
        let physical = mount.join(&record).unwrap();
        assert!(physical.is_under(&mount.join(&prefix.join(&directory).unwrap()).unwrap()));
        assert_eq!(physical.strip_prefix(&mount).unwrap().strip_prefix(&prefix).unwrap(), page);
        assert!(directory.is_under(&directory));
        assert!(directory.strip_prefix(&directory).is_none());
        assert!(!sibling.is_under(&directory));
        assert!(sibling.strip_prefix(&directory).is_none());
        assert!(ObjectKey::new("keys").is_err());
        assert!(ObjectKey::new("keys/private").is_err());
        assert!(ObjectKey::new("realm/é/keys/private").unwrap().strip_prefix(&mount).is_none());
        assert_eq!(ObjectKey::new("realm/é/keys2").unwrap().strip_prefix(&mount).unwrap().as_str(), "keys2");
    }

    #[test]
    fn listing_at_a_unicode_mount_restores_only_the_requested_directory() {
        let base = ObjectKey::new("realm/é").unwrap();
        let directory = ObjectKey::new("collection/object-admission/catalog/λ").unwrap();
        let leaf = ObjectKey::new("8000000000000000").unwrap();
        let page = directory.join(&leaf).unwrap();
        for root in [None, Some(&base)] {
            let prefix = ObjectKey::provider_directory_prefix(root, Some(&directory)).unwrap().unwrap();
            let read = |raw: &str| ObjectKey::from_provider_listing(Some(raw), root, Some(&prefix), &directory);
            assert_eq!(read(&format!("{prefix}{leaf}")).unwrap().as_ref(), Some(&page));
            assert_eq!(read(&format!("{}2/{leaf}", prefix.trim_end_matches('/'))).unwrap(), None);
            assert!(read(&prefix).is_err());
            assert!(read(&format!("{prefix}bad//name")).is_err());
            assert!(read(&format!("{prefix}.private")).is_err());
        }
        assert_eq!(ObjectKey::provider_directory_prefix(None, None).unwrap(), None);
        assert!(ObjectKey::from_provider_listing(Some("realm/other/key"), Some(&base), None, &directory).is_err());
    }

    #[test]
    fn provider_listing_distinguishes_an_outside_name_from_invalid_inventory() {
        let base = ObjectKey::new("base").unwrap();
        let key = |raw| ObjectKey::from_provider_listing(raw, Some(&base), Some("base/"), &base);
        assert_eq!(key(Some("baseline//outside")).unwrap(), None);
        assert_eq!(key(Some("base/keys/private")).unwrap(), None);
        assert_eq!(key(Some("base/valid/path")).unwrap(), Some(ObjectKey::new("valid/path").unwrap()));
        assert!(key(Some("base/invalid//path")).is_err());
        assert!(key(None).is_err());
    }
}
