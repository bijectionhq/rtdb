#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![recursion_limit = "256"]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod acknowledged;
pub mod erasure_time;
pub mod errors;
pub mod exact_mirror;
pub mod incidents;
pub mod flush_cut;
pub mod image_export;
pub mod opener;
pub mod parked_floor;
mod index_stages;
mod retention;
pub mod policy;
pub mod publication;
pub mod root_sizes;
pub mod runtime;
mod pipeline;
pub mod speculation;

pub use opener::{DatabaseOpener, DatabaseSettings, OpenerInterpreters, OpenerParts, PoolPorts};
pub use parked_floor::{ParkedFloor, ParkedFloorParts};
pub use policy::{CensusFenceReader, ReservationLimitsReader, ReservationPolicy};
pub use pipeline::{
    Drained, EquivocationRecorder, EquivocationReport, FollowerSeed, Narrowing, SeatGrant, WriterAdmission, DEFAULT_ADAPTER_RECEIPT_RETENTION, DEFAULT_ERASE_AUDIT_PAGES, DEFAULT_ERASE_LEDGER_BYTES, DEFAULT_LEGAL_ERASURE_BOUND, EraseSite, WriterOptions, retired_suspension, Parked, PlannedPublisher, RegionExposure, Role, WriterHandle, WriterStatus,
};
pub use pipeline::page_cache;
pub use pipeline::ReadIndex;
pub use pipeline::fork::{ChildBasis, PinnedRoot};
pub use pipeline::seat::{SeatOccupancy, SeatStatus};
pub use pipeline::fences::{FenceRegisters, PrincipalRevocationReader};
pub use pipeline::{CertifyPark, ColdParked, FencedForMove, MoveBasis, MoveCut, ParkControl, ParkImage, Roll};
pub use pipeline::{AppendAuthority, WriterCore};
pub use pipeline::{adapter_submit, cut_evidence, erasure, expiry, flush, read_pins, turns, writer};
#[cfg(test)]
use pipeline::test_support;
#[cfg(test)]
extern crate self as rtdb_writer;
#[cfg(test)]
use pipeline::test_support::cell_logs;
pub use pipeline::restore::{BIRTH_EVIDENCE_MISSING, HiddenReceipt, JudgedStanding, RecordedHeadRestore, RecordedRestore, Restored};

pub mod record_protection;
pub use record_protection::DomainRecordKeys;
pub mod reclaim;
pub mod recovery;
