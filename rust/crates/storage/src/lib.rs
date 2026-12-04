pub mod allocation;
pub mod spill;
pub mod cache;
pub mod catalog_authority;
pub mod disk_cache;
pub mod cache_metrics;
pub mod error;
mod io_lane;
pub mod io_region;
pub mod layout;
pub mod object_store;
pub mod pack;
pub mod peer_cache;
pub mod read_lease;
pub mod provider_publication;
pub mod raw_unit;
pub mod ledger;
pub mod retirement;
mod reserved_reads;
pub mod read_tiers;
pub mod sealing;
pub mod versioned;
pub mod unrooted;
pub mod retirements;
pub mod search_staging;
mod local_catalog;
mod remote_version_step;
mod durability;
mod publication_batch;
mod segments;
mod write_vectored;
pub use durability::{AppleSync, sync_directory, sync_file};
#[cfg(feature = "remote")]
pub mod remote;

pub use error::{Error, LeaseCutoff, Result};
pub use io_lane::{IoClass, IoLane};
pub use remote_version_step::valid_object_version;
pub use io_region::{HeldView, IoRegion};
pub use read_lease::ReadLease;
pub use reserved_reads::ReservedReads;
pub use publication_batch::{LocalPublicationBatch, PreparedLocalObject};
pub use object_store::{ExpectedObject, FrameRange, LocalFile, LocalFileReader, LocalStore, ObjectKey, ObjectObservation, ObjectRead, ObjectStore, ObjectVersionHold, ObservedRead, Precondition, ReadPriority, ReadReservation, RetainedBytes, SealedPages, StoredObject, StoredUnit, ObjectReadAllocation};

pub const CELL_STORAGE_NAMESPACE_MARKER: &str = "~cell-namespace";
pub use sealing::unit_store::UnitName;

#[cfg(test)]
extern crate self as rtdb_storage;
#[cfg(test)]
#[path = "../../testkit/src/memory_store.rs"]
mod memory_store;

#[cfg(test)]
#[path = "../../testkit/src/keyrings.rs"]
mod test_keyrings;
