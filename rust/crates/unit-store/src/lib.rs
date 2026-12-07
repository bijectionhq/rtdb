//! Admitted storage I/O, byte custody and read caching.

#[cfg(test)]
extern crate self as rtdb_unit_store;

pub mod crypt;
pub mod cache;
pub mod delivery;
pub mod plaintext_cache;
pub mod unit_store;

pub mod allocation;
pub mod artefact_io;
pub mod layout;
pub mod object_store;
pub mod page_view;
pub mod passthrough;
pub mod publication;
pub mod provider_publication;
mod reserved_reads;
pub mod versioned;
pub mod collection;
pub mod receipt_seals;
pub mod seal_archive;

pub use rtdb_blob::io_region;
pub use rtdb_blob::{
    HeldView, IoClass, IoLane, IoRegion, ReadContext, ReadContextGuard, ReadContextSlot,
    ReadContextSource, ReadLease,
};
pub use reserved_reads::ReservedReads;
pub use object_store::{
    ForkStagedObjectStore, LocalFile, LocalFileReader, ObjectReadAllocation, ObjectStore,
    ReadPriority, ReadReservation, RetainedBytes, SealedPages, StoredUnit, with_read_context,
    with_read_context_source,
};

pub const CELL_STORAGE_NAMESPACE_MARKER: &str = "~cell-namespace";

#[cfg(test)]
mod memory_store {
    rtdb_testkit::memory_store_fixture!();
}


pub use rtdb_keys::keyrings;
pub mod record_payload;
pub mod unit;
pub mod unit_name;

#[cfg(test)]
mod test_keyrings {
    rtdb_testkit::keyring_fixtures!(crate::keyrings);
}
