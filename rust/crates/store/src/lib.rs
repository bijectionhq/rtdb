//! Byte-level object storage and conditional registers.

pub mod directory;
pub mod register;
pub mod fork_upload;

mod directory_io;
mod object;
mod io;

pub use directory_io::open_for_sync;
pub use io::{ObjectStore, OpaqueUnitWriter, read_expecting, read_fresh_exact, unobserved};
pub use object::{
    DeleteOutcome, ExpectedObject, FrameRange, ObjectObservation, ObjectRead,
    ObjectVersionHold, ObservedRead, Condition, PutOutcome, Tag, TaggedRead, StoredObject, digest_mismatch, file_sha256,
    reader_sha256, sha256, strong_entity_tag, wrong_size,
};

pub mod store_watch_drain;

pub mod append;

pub mod error;

pub mod key;

pub mod hold;

pub mod page_view;

pub mod read;

pub mod scope;

pub mod writer;
