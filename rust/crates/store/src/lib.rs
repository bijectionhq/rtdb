//! Immutable database objects, writer garbage collection and generation erasure.

mod erasure;
mod gc;
mod keys;
mod objects;
mod replica_binding;
mod token_keys;

pub use erasure::{ErasurePlan, KeyTableReference, Retirement, VerifiedKeyTableBytes};
pub use gc::{GcPlan, Reachability};
pub use keys::{DatabaseKeys, retirement_unsupported};
pub use objects::{PreparedObject, ReservedFile, WriterObjects, read_file, read_file_bounded, read_observed_file, read_versioned_file};
pub use token_keys::StoredTokenKeys;
pub use replica_binding::ProtectedStorage;
pub use rtdb_storage::{LocalStore, MemoryStore, ObjectKey, ObjectStore, ObjectVersionHold, StoredObject};
