mod acknowledged;
pub mod due;
pub mod flush_cut;
pub mod domain;
mod multi;
pub mod parent_roots;
mod source_ingest;
pub(crate) mod speculation;
pub use source_ingest::start_source_ingest;
pub use multi::BindSourceRequest;

pub use domain::{
    CensusFenceReader, Collection, DomainId, DomainOptions, DomainStorage, JobDispatcher, JobPacing,
    WorkerDirectory,
};
pub use multi::{
    Drained, EquivocationReport, FORMAT_GATE_CLOSED, FormatGate, Narrowing, SeatGrant, DEFAULT_ADAPTER_RECEIPT_RETENTION, DEFAULT_ERASE_AUDIT_PAGES, DEFAULT_ERASE_BACKLOG, DEFAULT_ERASE_LEDGER_BYTES, EraseSite, MultiOptions, Parked, PlannedPublisher, Role, WriterHandle, WriterStatus,
};
pub use multi::{PREDICATE_READ_BYTES, page_cache};
pub use multi::fork::{FORK_UNCHECKPOINTED, ForkOrigin, ForkPoint};
pub use multi::seat::SeatStatus;
pub use multi::suspension::{ReadTo, SUSPENSION_NON_ERASE_RECORD, SegmentReading, UnreadSegment};
pub use multi::{ColdParked, Roll};
pub use multi::shard;
#[cfg(test)]
use multi::test_support;
#[cfg(test)]
extern crate self as rtdb_writer;
#[cfg(test)]
use multi::test_support::log_cell;
pub use multi::cut_evidence::read_kept_cut;
pub use multi::flush::Publication;
pub use multi::restore::{BIRTH_EVIDENCE_MISSING, RecordedRestore, Restored};

mod record_protection;
