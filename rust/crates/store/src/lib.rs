//! Immutable database objects, writer garbage collection and generation erasure.

mod erasure;
mod gc;
mod objects;
mod replica_binding;
mod token_keys;
mod page_keys;

pub use erasure::{ErasurePlan, PreparedErasure, Retirement};
pub use gc::{GcPlan, Reachability};
pub use objects::{PreparedObject, ReservedFile, ReservedManifest, VerifiedManifest, WriterObjects, read_file, read_file_bounded, read_fresh_manifest, read_manifest, read_observed_file, read_versioned_file, read_versioned_manifest};
pub use token_keys::StoredTokenKeys;
pub use page_keys::StoredPageKeys;
pub use replica_binding::ProtectedStorage;
pub use rtdb_storage::{LocalStore, MemoryStore, ObjectKey, ObjectStore, ObjectVersionHold, StoredObject};
