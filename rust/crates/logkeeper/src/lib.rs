//! The logkeeper: a log server holding many named streams, and a quorum client presenting one stream as an `rtdb_storage::log::Log`.
//!
//! A stream's writer holds an epoch.
//! It seals a write quorum of the stream's servers at that epoch, recovers the committed history onto them, and only then appends; a server accepts an append only from the writer it is synced to at its promised epoch, so a deposed writer cannot commit.
//! An entry is committed once a write quorum holds it durably; readers see committed entries only.

mod client;
mod history;
mod protocol;
mod local;
mod server;
#[cfg(feature = "simulation")]
#[path = "simulation.rs"]
mod simulation_driver;

pub use client::{CopyFrom, Loglet, QuorumLog, RetainedAudit, StreamConfig, audit_retained, certify_committed_prefix, certify_committed_range, copy_certified_range, copy_retained, drop_stream, open_reader, open_reader_on, open_writer, open_writer_on, retire, seal, trim, verify_certified_range};
pub use protocol::Entry as ArchivedReplicaEntry;
pub use local::LocalListener;
pub use rtdb_types::JournalEndpoint;
pub use server::{JournalDigest, PreparedJournal, ServerOptions, inspect_retained, inspect_retained_with_prefix, serve};

/// Internal entry points used by the production recovery scenarios, journal fuzzer, and protocol model.
#[cfg(feature = "simulation")]
pub mod simulation {
    pub use crate::client::recovery::{Holding, RepairPlan, plan_repair, winner};
    pub use crate::protocol::{Accepted, Entries, Entry, EpochRun, Failed, Refused, ResponseBody, Sealed};
    pub use crate::server::check_journal_decoders;
    pub use crate::server::state::{Decision, Event, Held, StreamState};
    pub use crate::simulation_driver::{Fault, Observation, Replica, Scenario, SimulationFailure, simulate};
}
