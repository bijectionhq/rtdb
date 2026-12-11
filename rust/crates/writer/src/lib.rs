#![recursion_limit = "256"]

mod acknowledged;
pub mod due;
pub mod errors;
pub mod incidents;
pub mod flush_cut;
pub mod opener;
pub mod publication;
mod multi;
mod source_ingest;
pub mod speculation;
pub use source_ingest::start_source_ingest;
pub use multi::BindSourceRequest;

pub use opener::{CensusFenceReader, DatabaseOpener, DatabaseSettings, OpenerParts, OwnerPoolResolver, PoolPorts, ReservationLimitsReader, ReservationPolicy};
pub use multi::{
    CommittedErase, Drained, EquivocationReport, FollowerSeed, Narrowing, ScopeRef, SeatGrant, WriterAdmission, DEFAULT_ADAPTER_RECEIPT_RETENTION, DEFAULT_ERASE_AUDIT_PAGES, DEFAULT_ERASE_BACKLOG, DEFAULT_ERASE_LEDGER_BYTES, DEFAULT_LEGAL_ERASURE_BOUND, EraseSite, MultiOptions, Parked, PlannedPublisher, Role, WriterHandle, WriterStatus,
};
pub use multi::page_cache;
pub use multi::{ReadIndex, ReadIndexScope};
pub use multi::fork::{FORK_UNCHECKPOINTED, ChildBasis, ComposedChild, PinnedRoot, ShardedPoint};
pub use multi::seat::SeatStatus;
pub use multi::suspension::{ReadTo, SegmentReading, UnreadSegment};
pub use multi::fences::FenceRegisters;
pub use multi::{ColdParked, Roll};
pub use multi::{AppendAuthority, WriterCore};
pub use multi::{adapter_submit, cut_evidence, erasure, expiry, flush, plane, read_pins, sequencer, turns, writer};
#[cfg(test)]
use multi::test_support;
#[cfg(test)]
extern crate self as rtdb_writer;
#[cfg(test)]
use multi::test_support::cell_logs;
pub use multi::cut_evidence::read_kept_cut;
pub use multi::restore::{BIRTH_EVIDENCE_MISSING, RecordedRestore, Restored, kept_fork_at};

mod record_protection;
pub use record_protection::DomainRecordKeys;
pub mod reclaim;
