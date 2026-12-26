//! Single-owner storage completions for sans-I/O engines.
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

#[cfg(unix)]
pub mod os_backend;
pub mod ring;
pub mod sim_backend;
pub mod slab;
pub mod wal_driver;

#[cfg(unix)]
pub use os_backend::PosixRingBackend;
pub use ring::{CompletionBackend, CompletionEntry, IoErr, IoRing, SqeOp, SubmissionEntry};
pub use sim_backend::{Faults, SimIoRingBackend};
pub use slab::{BufferId, BufferLease, BufferSlice, FixedBufferSlab, SlabError, PAGE_SIZE};
pub use wal_driver::{CompletionWalDriver, WalError, WalEvent};
