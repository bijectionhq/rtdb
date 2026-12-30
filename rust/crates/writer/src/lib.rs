#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![recursion_limit = "256"]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod acknowledged;
mod applied_watch;
mod cell_fence;
pub mod erasure_time;
pub mod errors;
pub mod exact_mirror;
mod flush_cut;
#[cfg(feature = "test-support")]
pub use flush_cut::flush_cut;
mod home_log;
pub mod incidents;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod log_end;
#[cfg(test)]
mod image_export_tests;
pub mod opener;
#[cfg(test)]
mod parked_floor_tests;
pub mod policy;
pub mod root_sizes;
pub mod runtime;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod submitted;
mod pipeline;
pub mod speculation;
pub mod token_keys;
mod witnessed_time;

pub use opener::{DatabaseOpener, DatabaseSettings, OpenerInterpreters, OpenerParts, PoolPorts};
pub use policy::{RestoreTimeFenceReader, ReservationLimitsReader, ReservationPolicy};
pub use pipeline::{
    Drained, FollowerSeed, Narrowing, SeatGrant, WriterAdmission, DEFAULT_ADAPTER_RECEIPT_RETENTION, DEFAULT_ERASE_AUDIT_PAGES, DEFAULT_ERASE_LEDGER_BYTES, DEFAULT_LEGAL_ERASURE_BOUND, EraseSite, WriterOptions, retired_suspension, Parked, PlannedPublisher, RegionExposure, Role, WriterHandle, WriterStatus,
};
pub use pipeline::page_cache;
pub use pipeline::ReadIndex;
pub use pipeline::fork::{ChildBasis, PinnedRoot};
pub use pipeline::seat::{SeatOccupancy, SeatStatus};
pub use pipeline::PrincipalRevocationReader;
pub use pipeline::{ColdParked, Opened, ParkedEnd, WriterCore};
pub use {applied_watch::AppliedWatch, home_log::{AppendAuthority, HomeLog}};
pub use pipeline::{adapter_submit, cut_evidence, erasure, expiry, flush, read_pins, turns, writer};
#[cfg(test)]
use pipeline::test_support;
#[cfg(test)]
extern crate self as rtdb_writer;
#[cfg(test)]
use pipeline::test_support::cell_logs;
pub use pipeline::restore::{BIRTH_EVIDENCE_MISSING, RecordedRestore, Restored};

mod record_payload;
mod restore_plan;
pub mod record_protection;
pub use record_protection::DomainRecordKeys;
pub mod recovery;
