pub mod attestation;
pub mod cow_pages;
pub mod cache;
pub mod disk_cache;
pub mod error;
mod io_lane;
pub mod io_region;
pub mod log;
pub mod object_store;
pub mod pack;
pub mod ranked_admission;
pub mod read_lease;
pub mod release;
pub mod sealing;
mod lease_decision;
mod local_catalog;
mod local_erasure;
mod classic_retirement;
mod repair_anchor_decision;
mod remote_version_step;
pub use local_catalog::LocalRepairAnchor;
pub use local_erasure::LocalErasureRecovery;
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
pub use publication_batch::{LocalPublicationBatch, PreparedLocalObject};
pub use object_store::{ColumnNullness, FrameRange, LocalFile, LocalFileReader, LocalStore, MemoryStore, ObjectKey, ObjectObservation, ObjectStore, ObjectVersionHold, PointProjection, ReadPriority, ReadReservation, RetainedBytes, ScanProjection, StoredObject, ObjectReadAllocation};

pub const CELL_STORAGE_NAMESPACE_MARKER: &str = "~cell-namespace";
