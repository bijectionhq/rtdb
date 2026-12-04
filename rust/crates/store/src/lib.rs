//! Byte-level object names, reads, observations, and storage errors.

mod directory_io;
mod error;
mod object;
mod io;

pub use directory_io::open_for_sync;
pub use error::{Error, LeaseCutoff, Result, SUCCESSOR_MOVED};
pub use io::{ObjectStore, read_expecting, read_fresh_exact, unobserved};
pub use object::{
    ExpectedObject, FrameRange, KEY_HOME_PREFIX, ObjectKey, ObjectObservation, ObjectRead,
    ObjectVersionHold, ObservedRead, Precondition, StoredObject, digest_mismatch, file_sha256,
    sha256, strong_entity_tag, wrong_size,
};
