//! Byte-level object storage and conditional registers.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod register;
pub mod value_envelope;
pub mod fork_upload;

pub mod errors;
mod object;

pub use fork_upload::staging::UploadStaging;
pub use object::{ObjectRead, StoredObject};
pub use rtdb_blob::{ExpectedObject, digest_mismatch, file_sha256, reader_sha256, sha256, wrong_size};
