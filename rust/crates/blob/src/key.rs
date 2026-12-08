use std::path::{Component, Path};

use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};

use crate::error::{Error, Result};

/// The key home's top-level directory. No data-store key names it, so no store, read tier, replica, peer or disk
/// cache can be handed key material.
pub const KEY_HOME_PREFIX: &str = "keys";

/// Validated relative object key within a provider namespace or disjoint space.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct ObjectKey(String);

impl ObjectKey {
    pub fn new(key: impl Into<String>) -> Result<Self> {
        let key = key.into();
        if key.is_empty()
            || key.contains('\\')
            || key.contains('\0')
            || key.split('/').any(|part| part.is_empty() || part == "." || part == "..")
            || Path::new(&key).components().any(|component| !matches!(component, Component::Normal(_)))
            || key.split('/').any(|part| part == ".tmp")
            || key.split('/').next() == Some(KEY_HOME_PREFIX)
        {
            return Err(Error::InvalidKey(key));
        }
        Ok(Self(key))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn is_under(&self, directory: &ObjectKey) -> bool {
        self == directory
            || self.0.strip_prefix(&directory.0).is_some_and(|suffix| suffix.starts_with('/'))
    }

    pub fn join(&self, suffix: &ObjectKey) -> Result<Self> {
        Self::new(format!("{}/{}", self.0, suffix.0))
    }

    pub fn strip_prefix(&self, prefix: &ObjectKey) -> Option<Self> {
        let rest = self.0.strip_prefix(&prefix.0)?.strip_prefix('/')?;
        Self::new(rest).ok()
    }
}

impl std::fmt::Display for ObjectKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl Serialize for ObjectKey {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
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
        for key in ["", "/absolute", "../outside", "a/../b", "a//b", "a/./b", "a\\b", ".tmp/a", "a\0b"] {
            assert!(ObjectKey::new(key).is_err(), "{key:?}");
        }
    }
}
