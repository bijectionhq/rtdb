//! Immutable byte-key tables built and read entirely in memory.
#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    deny(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::indexing_slicing,
        clippy::panic,
        clippy::unreachable,
        clippy::todo,
        clippy::unimplemented
    )
)]

use sha2::{Digest, Sha256};

pub mod block;
mod bloom;
pub mod table;

pub use block::{BlockBuilder, BlockReader, BLOCK_SIZE, RESTART_INTERVAL};
pub use table::{SstBuilder, SstRange, SstReader};

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum SstError {
    #[error("keys must be strictly increasing in byte order")]
    KeyOrder,
    #[error("entry does not fit in the remaining data block space")]
    BlockFull,
    #[error("table exceeds the 32-bit file size limit")]
    TableTooLarge,
    #[error("SHA-256 checksum mismatch")]
    ChecksumMismatch,
    #[error("invalid data block")]
    InvalidBlock,
    #[error("invalid SSTable footer")]
    InvalidFooter,
    #[error("invalid sparse index")]
    InvalidIndex,
    #[error("invalid blocked Bloom filter")]
    InvalidFilter,
}

pub type Result<T> = std::result::Result<T, SstError>;

const DIGEST_SIZE: usize = 32;

fn verify_checksum(bytes: &[u8]) -> Result<&[u8]> {
    let (body, stored) = bytes
        .split_last_chunk::<DIGEST_SIZE>()
        .ok_or(SstError::ChecksumMismatch)?;
    let computed: [u8; DIGEST_SIZE] = Sha256::digest(body).into();
    if &computed != stored {
        return Err(SstError::ChecksumMismatch);
    }
    Ok(body)
}
