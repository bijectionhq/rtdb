//! A bounded cache of immutable 4 KiB pages for index lookups and table scans.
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
        clippy::unimplemented,
    )
)]

mod cms;
pub mod pool;

pub use pool::{Page, PagePin, PoolError, PoolStats, S3FifoBufferPool, PAGE_SIZE};
