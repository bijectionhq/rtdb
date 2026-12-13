#![recursion_limit = "256"]

mod acknowledged;
pub mod due;
pub mod errors;
pub mod incidents;
pub mod flush_cut;
pub mod opener;
pub mod publication;
pub mod runtime;
mod pipeline;
pub mod speculation;

pub use opener::{CensusFenceReader, DatabaseOpener, DatabaseSettings, OpenerParts, OwnerPoolResolver, PoolPorts, ReservationLimitsReader, ReservationPolicy};
pub use pipeline::{
    CommittedErase, Drained, EquivocationReport, FollowerSeed, Narrowing, ScopeRef, SeatGrant, WriterAdmission, DEFAULT_ADAPTER_RECEIPT_RETENTION, DEFAULT_ERASE_AUDIT_PAGES, DEFAULT_ERASE_BACKLOG, DEFAULT_ERASE_LEDGER_BYTES, DEFAULT_LEGAL_ERASURE_BOUND, EraseSite, WriterOptions, Parked, PlannedPublisher, Role, WriterHandle, WriterStatus,
};
pub use pipeline::page_cache;
pub use pipeline::ReadIndex;
pub use pipeline::fork::{FORK_UNCHECKPOINTED, ChildBasis, PinnedRoot};
pub use pipeline::fork::placed::{ComposedChild, ShardedPoint};
pub use pipeline::seat::SeatStatus;
pub use pipeline::suspension::{ReadTo, SegmentReading, UnreadSegment};
pub use pipeline::fences::{FenceRegisters, FounderAuthorityReader, PrincipalRevocationReader};
pub use pipeline::{ColdParked, Roll};
pub use pipeline::{AppendAuthority, WriterCore};
pub use pipeline::{adapter_submit, cut_evidence, erasure, expiry, flush, plane, read_pins, sequencer, turns, writer};
#[cfg(test)]
use pipeline::test_support;
#[cfg(test)]
extern crate self as rtdb_writer;
#[cfg(test)]
use pipeline::test_support::cell_logs;
pub use pipeline::cut_evidence::read_kept_cut;
pub use pipeline::restore::{BIRTH_EVIDENCE_MISSING, RecordedHeadRestore, RecordedRestore, Restored, kept_fork_at};

pub mod record_protection;
pub use record_protection::DomainRecordKeys;
pub mod reclaim;
