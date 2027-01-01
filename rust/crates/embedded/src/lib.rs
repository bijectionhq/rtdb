//! RTDB inside one process, over Logkeeper's local log.
//!
//! [`EmbeddedDatabase::open`] opens one database for the owner of its directory and key.
//! [`EmbeddedDatabase::open_local`] takes the authority, clocks and limits of its host.
//! Both return the same [`rtdb_client_api::Database`] that a hosted caller uses.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![recursion_limit = "256"]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(
    not(test),
    deny(
        clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo,
        clippy::unimplemented
    )
)]

pub mod capability;
#[cfg(test)]
mod conformance;
mod database;
pub mod decision_log;
mod directory;
mod images;
mod log;
mod record;
mod site;
#[cfg(feature = "sim")]
mod simulation;
mod checkpoint;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod checkpoint_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod turn_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod storage_step;
mod engine;
mod declared;
mod erased;
mod local;
mod feeds;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fold_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod limits_step;
#[cfg(any(test, feature = "test-support"))]
pub mod reference;
mod inline;
mod maintenance;
mod registered;
mod journal;
pub mod replica;
mod scrub;
mod session;
mod submission;
mod upkeep;

use database::{Decided, Standalone};
#[cfg(test)]
use local::SubmitError;
pub use database::{EmbeddedConfig, Lifetime, OpenError, WhenAbsent};
pub use inline::{Suspended, run_inline};
pub use registered::{HostProjection, Linked, Registered, RegisteredOpening};
pub use scrub::offline::{ScrubFinding, ScrubIssue, ScrubReport, ScrubSeverity, is_store_directory, scrub_directory};
pub use rtdb_local_log::{ClockReading, InstallationId};
#[cfg(feature = "sim")]
pub use rtdb_local_log::{DiskFaults, Idle};
#[cfg(feature = "sim")]
pub use simulation::{FaultDisk, NvmeCache, NvmeFault, Simulation};
#[cfg(all(feature = "sim", feature = "test-support"))]
pub use simulation::sealed_fixture;
pub use session::{DriveError, DriveReport, EmbeddedDatabase, EmbeddedFork};

pub use rtdb_client_api::{Database, Pin, PinClass, PinLease, RetryKey, STORAGE_CONTRACT_VERSION, storage_fingerprint};
