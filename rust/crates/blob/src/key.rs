use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};

use crate::error::{Error, Result};

mod path;
pub use path::{KEY_HOME_PREFIX, ObjectKey};

impl ObjectKey {
    pub fn new(key: impl Into<String>) -> Result<Self> {
        Self::validated(key.into()).map_err(Error::InvalidKey)
    }

    pub fn join(&self, suffix: &ObjectKey) -> Result<Self> {
        self.joined(suffix).ok_or_else(|| Error::MessageTooLarge {
            size: self.as_str().len().saturating_add(1).saturating_add(suffix.as_str().len()),
            maximum: isize::MAX as usize,
        })
    }

    /// Builds the physical directory prefix used by flat provider listings.
    pub fn provider_directory_prefix(base: Option<&Self>, directory: Option<&Self>) -> Result<Option<String>> {
        let prefix = match (base, directory) {
            (Some(base), Some(directory)) => Some(format!("{}/", base.join(directory)?)),
            (Some(key), None) | (None, Some(key)) => Some(format!("{key}/")),
            (None, None) => None,
        };
        Ok(prefix)
    }

    /// Projects a provider's listing key within the requested physical range into the data namespace.
    pub fn from_provider_listing(
        raw: Option<&str>, base: Option<&Self>, physical_prefix: Option<&str>, request: &Self,
    ) -> Result<Option<Self>> {
        let invalid = || Error::Remote { key: request.to_string(), message: "Invalid object name in storage inventory".into() };
        let raw = raw.ok_or_else(invalid)?;
        if physical_prefix.is_some_and(|prefix| !raw.starts_with(prefix)) {
            return Ok(None);
        }
        let logical = match base {
            Some(base) => raw.strip_prefix(base.as_str()).and_then(|rest| rest.strip_prefix('/')).ok_or_else(invalid)?,
            None => raw,
        };
        if path::reserved(logical.as_bytes()) {
            return Ok(None);
        }
        Self::new(logical).map(Some).map_err(|_| invalid())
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
/// `rtdb-blob` holds no cell or deployment vocabulary: a cell root or terminal root is just a `StorageRoot`.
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
        let trimmed = raw.trim_matches('/');
        if trimmed.is_empty() {
            Ok(Self::root())
        } else {
            Ok(Self::prefixed(ObjectKey::new(trimmed)?))
        }
    }

    pub fn prefix(&self) -> Option<&ObjectKey> {
        self.prefix.as_ref()
    }

    /// Qualifies `relative` under this storage root.
    pub fn qualify(&self, relative: &ObjectKey) -> Result<ObjectKey> {
        match &self.prefix {
            Some(prefix) => prefix.join(relative),
            None => Ok(relative.clone()),
        }
    }

    /// Strips this storage root from a full provider key, returning `None` if outside the root.
    pub fn unqualify(&self, full: &ObjectKey) -> Option<ObjectKey> {
        match &self.prefix {
            Some(prefix) => full.strip_prefix(prefix),
            None => Some(full.clone()),
        }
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
    use super::ObjectKey;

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
