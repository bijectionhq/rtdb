//! A single-writer shadow pager for opaque 4 KiB pages.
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

mod device;
mod format;
pub mod pager;

#[cfg(any(unix, windows))]
pub use device::FilePageDevice;
pub use device::{MemoryPageDevice, Page, PageDevice, PAGE_SIZE};
pub use pager::{ReadSnapshot, ShadowPager, SnapshotTxId, WriteTransaction, MAX_READERS};
