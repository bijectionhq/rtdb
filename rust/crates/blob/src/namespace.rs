use serde::{Deserialize, Serialize};

#[path = "namespace_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod namespace_step;

/// Exact provider namespace identity minted by a leaf's probing open (Pass L §3.1, invariant 7).
/// Generic code treats it as opaque: no provider-specific type enters `rtdb-blob`.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
pub struct NamespaceId(String);

impl NamespaceId {
    /// Minted only by provider leaves from probed physical identity (e.g. probed bucket + region/account/root).
    pub fn from_probe(identity: impl Into<String>) -> Self {
        let identity = identity.into();
        assert!(namespace_step::names_something(identity.len()), "probed namespace identity must be non-empty");
        Self(identity)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for NamespaceId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}
