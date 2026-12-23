//! Byte-level object storage and conditional registers.
#![forbid(unsafe_code)]

pub mod register;
pub mod value_envelope;
pub mod fork_upload;

pub mod errors;
mod object;

pub use fork_upload::staging::UploadStaging;
pub use object::{ObjectRead, StoredObject};
pub use rtdb_blob::{ExpectedObject, digest_mismatch, file_sha256, reader_sha256, sha256, wrong_size};
