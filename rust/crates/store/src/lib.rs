//! Byte-level object storage and conditional registers.

pub mod directory;
pub mod memory;
pub mod register;
pub mod fork_upload;

mod directory_io;
mod object;
mod io;

pub use fork_upload::staging::UploadStaging;
pub use directory_io::open_for_sync;
pub use io::{ObjectStore, read_expecting, read_fresh_exact, unobserved};
pub use object::{
    DeleteOutcome, ExpectedObject, FrameRange, ObjectObservation, ObjectRead,
    ObjectVersionHold, ObservedRead, Condition, PutOutcome, Tag, StoredObject, digest_mismatch, file_sha256,
    reader_sha256, sha256, strong_entity_tag, wrong_size,
};

