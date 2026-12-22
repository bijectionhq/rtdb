//! Canonical relative keys in a mounted object space.

use std::path::{Component, Path};

/// The key home's top-level directory. No data-store key names it, so no store, read tier, replica, peer or disk
/// cache can be handed key material.
pub const KEY_HOME_PREFIX: &str = "keys";

/// Validated relative object key within a provider namespace or disjoint space.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct ObjectKey(String);

impl ObjectKey {
    pub(super) fn validated(key: String) -> Result<Self, String> {
        if key.split('/').any(|part| !Self::valid_component(part))
            || Path::new(&key).components().any(|component| !matches!(component, Component::Normal(_)))
            || key.split('/').next() == Some(KEY_HOME_PREFIX)
        {
            return Err(key);
        }
        Ok(Self(key))
    }

    /// One object path component. Dot-prefixed names belong to the provider's control files.
    pub fn valid_component(component: &str) -> bool {
        !component.is_empty()
            && !component.starts_with('.')
            && !component.contains(['/', '\\', '\0', ':'])
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn is_under(&self, directory: &ObjectKey) -> bool {
        self == directory
            || self.0.strip_prefix(&directory.0).is_some_and(|suffix| suffix.starts_with('/'))
    }

    pub fn strip_prefix(&self, prefix: &ObjectKey) -> Option<Self> {
        let rest = self.0.strip_prefix(&prefix.0)?.strip_prefix('/')?;
        Self::validated(rest.to_owned()).ok()
    }
}
