//! Append-only storage for the large values of a caller-owned LSM tree.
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

pub mod gc;
mod manifest;
mod record;
pub mod vlog;

pub use gc::{GcStats, LiveChecker, Relocation};
pub use vlog::{Config, StoredValue, UnitId, ValueKey, ValueLog, ValuePtr};
