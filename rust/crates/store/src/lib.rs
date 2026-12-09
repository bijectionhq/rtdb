//! Byte-level object storage and conditional registers.

pub mod directory;
pub mod register;
pub mod fork_upload;

mod directory_io;
pub mod errors;
mod object;

pub use fork_upload::staging::UploadStaging;
pub use directory_io::open_for_sync;
pub use object::{
    ExpectedObject, ObjectObservation, ObjectRead, ObjectVersionHold, ObservedRead, StoredObject,
    digest_mismatch, file_sha256, reader_sha256, sha256, strong_entity_tag, wrong_size,
};

