//! RTDB inside one process, over Logkeeper's local log.
//!
//! [`EmbeddedDatabase`] combines an opening, its writer and its clock. [`EmbeddedDatabase::open`] needs a directory and a key.
//! [`Standalone`] uses the signed decision log. [`Registered`] binds one
//! host projection to a group-capable writer. [`Linked`] publishes a whole
//! family and its projection under one directory barrier. Each uses the
//! existing typed judge and recovery fold in `rtdb-typed-memory`.
//! [`EmbeddedDatabase::bind`] puts one under an authority. It then answers the interface that `rtdb-client` answers for a hosted database.
//! It also lends its archive, and [`DirectoryJournal`] keeps the image of a copy.
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(
    not(test),
    deny(
        clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo,
        clippy::unimplemented
    )
)]

mod archive;
pub mod capability;
mod database;
mod inline;
pub mod maintenance;
mod registered;
pub mod replica;
mod session;
mod upkeep;

pub use archive::DirectoryJournal;
pub use database::{Decided, EmbeddedConfig, EmbeddedDatabase, Lifetime, OpenError, Standalone, SubmitError, WhenAbsent};
pub use inline::{Suspended, run_inline};
pub use registered::{Linked, Registered, RegisteredOpening};
pub use rtdb_local_log::{AlreadyOpen, ClockReading, Directory, Disk, InstallationId, NodePorts, SimFile, Simulated, sim_fs};
#[cfg(feature = "sim")]
pub use rtdb_local_log::{Idle, LocalMemory, Simulation};
/// What a caller of [`EmbeddedDatabase`] names of its store: the limits of an opening, how to read and why a sweep failed.
pub use rtdb_typed_memory::{durable::{MAX_IMAGE_LIMIT, SweepFailure}, memory::ReadOptions};
pub use session::Bound;
