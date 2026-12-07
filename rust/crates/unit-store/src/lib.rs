//! Admitted storage I/O, byte custody and read caching.

#[cfg(test)]
extern crate self as rtdb_unit_store;

pub mod crypt;
pub mod cache;
pub mod disk_cache;
pub mod peer_cache;
pub mod read_tiers;
pub mod plaintext_cache;
pub mod unit_store;

pub mod allocation;
pub mod artefact_io;
pub mod catalog_authority;
mod io_lane;
pub mod io_region;
pub mod layout;
pub mod object_store;
pub mod pack;
pub mod page_view;
pub(crate) mod read_lease;
pub mod provider_publication;
pub mod raw_unit;
pub mod ledger;
pub mod retirement;
mod reserved_reads;
pub mod sealing;
pub mod sealing_metrics;
pub mod versioned;
pub mod unrooted;
pub mod retirements;
pub mod upload_tags;
pub mod custody_due;
pub mod receipt_seals;
pub mod seal_archive;
pub mod search_staging;
mod remote_version_step;
pub mod durability;
mod write_vectored;
pub use durability::{AppleSync, sync_directory, sync_file};
#[cfg(feature = "remote")]
pub mod publication_log;
#[cfg(feature = "remote")]
pub mod remote;

pub use io_lane::{IoClass, IoLane};
pub use remote_version_step::valid_object_version;
pub use io_region::{HeldView, IoRegion};
pub use read_lease::ReadLease;
pub use reserved_reads::ReservedReads;
pub use object_store::{LocalFile, LocalFileReader, ObjectStore, ReadPriority, ReadReservation, RetainedBytes, SealedPages, StoredUnit, ObjectReadAllocation};

pub const CELL_STORAGE_NAMESPACE_MARKER: &str = "~cell-namespace";

#[cfg(test)]
mod memory_store {
    rtdb_testkit::memory_store_fixture!();
}


pub mod disposal;
pub mod root_registry;

pub mod cipher;
pub mod keyrings;
pub mod record_payload;
pub mod unit;
pub mod unit_name;

#[cfg(test)]
mod test_keyrings {
    rtdb_testkit::keyring_fixtures!(crate::keyrings);
}
