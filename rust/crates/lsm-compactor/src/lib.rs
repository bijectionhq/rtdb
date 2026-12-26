//! LSM metadata, crash recovery and compaction policy for caller-owned sorted tables.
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

pub mod manifest;
pub mod scheduler;

pub use manifest::{
    EditBatch, FileMeta, Level, ManifestLog, ManifestStorage, Version, VersionEdit,
};
pub use scheduler::{
    pick_next_compaction, Compaction, CompactionConfig, CompactionStyle, KeyVersion, WriteStall,
};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("manifest I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("replay required after an uncertain manifest write")]
    RecoveryRequired,
    #[error("invalid manifest frame at byte {0}")]
    CorruptFrame(u64),
    #[error("invalid manifest payload: {0}")]
    Codec(#[from] serde_json::Error),
    #[error("manifest edit exceeds 16 MiB")]
    EditTooLarge,
    #[error("edit for revision {base} cannot update revision {current}")]
    StaleEdit { base: u64, current: u64 },
    #[error("invalid version edit: {0}")]
    InvalidEdit(&'static str),
    #[error("invalid compaction: {0}")]
    InvalidCompaction(&'static str),
}

pub type Result<T> = std::result::Result<T, Error>;
