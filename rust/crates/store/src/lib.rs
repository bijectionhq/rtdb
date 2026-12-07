//! Byte-level object storage and conditional registers.

pub mod contract;
pub mod directory;
pub mod faulty;
pub mod memory;
pub mod register;
pub mod fork_upload;

mod directory_io;
mod object;
mod io;

pub use directory::registers::fork_staging::UploadStaging;
pub use directory_io::open_for_sync;
pub use io::{ObjectStore, OpaqueUnitWriter, read_expecting, read_fresh_exact, unobserved};
pub use object::{
    DeleteOutcome, ExpectedObject, FrameRange, ObjectObservation, ObjectRead,
    ObjectVersionHold, ObservedRead, Condition, PutOutcome, Tag, TaggedRead, StoredObject, digest_mismatch, file_sha256,
    reader_sha256, sha256, strong_entity_tag, wrong_size,
};

