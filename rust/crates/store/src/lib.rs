//! Byte-level object names, reads, observations, and storage errors.

mod error;
mod object;

pub use error::{Error, LeaseCutoff, Result, SUCCESSOR_MOVED};
pub use object::{
    ExpectedObject, FrameRange, KEY_HOME_PREFIX, ObjectKey, ObjectObservation, ObjectRead,
    ObjectVersionHold, ObservedRead, Precondition, StoredObject, digest_mismatch, file_sha256,
    sha256, strong_entity_tag, wrong_size,
};
