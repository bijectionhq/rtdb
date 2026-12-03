//! The key home: the one place key material exists (IDEAL L6, §6.1).
//!
//! - [`KeyHome`] keeps key objects in two unversioned buckets under `keys/<domain>/`; a write or tombstone is
//!   acknowledged only once both buckets acknowledge it, and nothing else holds a copy. Nothing is deleted: a tombstone
//!   overwrites retired key material and keeps the name from being created again.
//! - [`LineageSecrets`]: one key per fork family, wrapped by KMS and cached per process for at most [`L_KEY`], and the
//!   lineage secret derived from it.
//! - [`Keyring`]: one per publication, sealed under its lineage key: a GGM seed tree over `(object, page)` leaves, the
//!   successors that replace erased pages, and the punctures that make an erased page's key underivable.
//! - Custody group keys, stored under their fork family's lineage and sealed under its lineage key; revocation
//!   tombstones a group's key.
//! - [`KeyHomeEpochKeys`]: the keepers' daily epoch keys, wrapped under the domain key in the domain's key home.
//! - [`FileKeyBucket`] and [`FileKms`]: a key home on the local filesystem, for standalone and development use only.
//!
//! The crate depends on no RTDB crate: RTDB and Logkeeper reach it through their own adapters.

#[cfg(feature = "aws")]
mod aws_kms;
mod bucket;
mod clock;
mod custody;
mod epoch;
mod error;
mod files;
mod ggm;
mod home;
mod key;
mod keyring;
mod lineage;
mod page;
#[cfg(feature = "object-store")]
mod object_store_bucket;

#[cfg(feature = "aws")]
pub use aws_kms::AwsKms;
pub use bucket::{KeyBucket, MemoryKeyBucket, Precondition, Tag, Versioning};
pub use clock::{BootClock, LeaseClock};
pub use epoch::KeyHomeEpochKeys;
pub use error::{Error, Result};
pub use files::{FileKeyBucket, FileKms};
pub use ggm::{Leaf, OBJECT_BITS, PAGE_BITS};
pub use home::KeyHome;
pub use key::Key32;
pub use keyring::{KEYRING_FORMAT, Keyring, KeyringName, Keyrings, Successor};
pub use lineage::{Kms, LineageId, LineageSecrets, MemoryKms};
pub use page::{PageKey, open, seal};
#[cfg(feature = "object-store")]
pub use object_store_bucket::ObjectStoreBucket;

/// How long a process may use a key it unwrapped or derived before it must read the key home again. It bounds when a
/// puncture or tombstone becomes final on every node; no read's correctness depends on it.
pub const L_KEY: std::time::Duration = std::time::Duration::from_secs(30);
