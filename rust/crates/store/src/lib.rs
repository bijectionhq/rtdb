//! Immutable database objects and writer garbage collection.

mod gc;
mod keys;
mod objects;
mod replica_binding;
mod token_keys;

pub use gc::{GcPlan, Reachability};
pub use keys::DatabaseKeys;
pub use objects::{PreparedObject, ReservedFile, WriterObjects, read_file, read_file_bounded, read_observed_file, read_versioned_file};
pub use token_keys::StoredTokenKeys;
pub use replica_binding::ProtectedStorage;
pub use rtdb_storage::{LocalStore, MemoryStore, ObjectKey, ObjectStore, ObjectVersionHold, StoredObject};
