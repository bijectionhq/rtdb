//! What a key home's two buckets are, as the opened home itself knows it.

use serde::{Deserialize, Serialize};

/// Where the keys of a storage domain lie. A purge destroys a key's content only as far as this medium forgets it.
///
/// It is stated of the home as it was opened. It says nothing about a bucket whose settings are changed later.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub enum KeyHomeKind {
    /// Two object-store buckets in two regions, each read at open: never versioned, not replicated, not locked.
    AttestedBuckets,
    /// Directories on one disk. Nothing shows that a deleted key left no readable copy.
    LocalFiles,
}
