mod acknowledged;
pub mod flush_cut;
pub mod domain;
mod multi;
pub mod parent_roots;
mod source_ingest;
pub use source_ingest::{IngestActivity, run_source_ingest};
mod work_gate;
pub use work_gate::WriterWorkGate;

pub use domain::{
    Collection, DomainId, DomainOptions, DomainStorage, JobDispatcher, JobPacing,
    WorkerDirectory,
};
pub use multi::{
    FORMAT_GATE_CLOSED, FormatGate, DEFAULT_ADAPTER_RECEIPT_RETENTION, DEFAULT_ERASE_AUDIT_PAGES, DEFAULT_ERASE_BACKLOG, DEFAULT_ERASE_LEDGER_BYTES, EraseSite, MultiDatabase, MultiOptions, Parked, PlannedPublisher, ReclaimedKeys, Role, WritePipeline,
};
pub use multi::{PREDICATE_READ_BYTES, page_cache};
pub use multi::fork::{FORK_UNCHECKPOINTED, ForkOrigin, ForkHistory, ForkPoint, Forks};
pub use multi::seat::{SeatLifecycle, SeatStatus};
pub use multi::suspension::{ReadTo, SUSPENSION_NON_ERASE_RECORD, SegmentReading, UnreadSegment};
pub use multi::{ColdParked, Roll};
#[cfg(test)]
use multi::test_support;
#[cfg(test)]
extern crate self as rtdb_writer;
#[cfg(test)]
mod log_cell {
    rtdb_testkit::log_cell_fixture!();
}
pub use multi::erasure::{ErasureView, ErasureWork};
pub use multi::cut_evidence::read_kept_cut;
pub use multi::flush::{FlushRead, FlushWriter};
pub use multi::pipeline::{WriteView, Writes};
pub use multi::restore::Restored;
pub use multi::store_hold::StoreRetention;
pub use multi::StoreReadTurn;
pub use multi::{TimedStoreAppend, TimedStoreAuthorizer, TimedStoreCommitment, TimedStoreReceipt};

// These white-box tests use the same writer types as the rest of the db unit tests.
#[cfg(test)]
use crate as erasure_writer;
#[cfg(test)]
#[path = "../../erasure/src/passes/mod.rs"]
mod erasure_test;
