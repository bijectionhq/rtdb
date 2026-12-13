//! The owned inputs for a runtime that composes a seated base stream.

use std::{sync::Arc, time::Duration};

use logkeeper_contract::Lsn;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{catalog::UnpublishedBudget, ledger::erase_ledger::ErasureReader};
use rtdb_history::frame_header::FrameCoordinates;
use rtdb_keys::tokens::TokenKeyRing;
use rtdb_log::segment_log::SegmentLog;
use rtdb_store::register::RegisterStore;
use rtdb_tx::transact::TransactState;
use rtdb_unit_store::{cache::BufferPool, crypt::lineage::hold_fence::HoldGate, unit_store::UnitStore};
use rtdb_value::coord::{Version, WriterEpoch};

use crate::{CensusFenceReader, cut_evidence::ArchiveSource, due::DueReporter};

/// A checked prefix and the services a runtime uses when it takes over the seated log.
/// The seat's existing serialized owner commits the transfer after construction succeeds.
pub struct SeatedStream {
    pub log: SegmentLog,
    pub epoch: WriterEpoch,
    pub prefix: SeatedPrefix,
    pub archive: ArchiveSource,
    pub hold_gate: Option<Arc<HoldGate>>,
    pub census_fence_reader: Option<Arc<dyn CensusFenceReader>>,
    pub deadline_store: Option<RegisterStore>,
    pub due_reporter: Option<Arc<dyn DueReporter>>,
    pub memory: Arc<MemoryBudget>,
    pub tokens: Arc<dyn TokenKeyRing>,
    pub buffers: Arc<BufferPool>,
    pub unpublished: Arc<UnpublishedBudget>,
    pub erasure_reader: Arc<ErasureReader>,
    pub domain_objects: Arc<UnitStore>,
    pub erase_ledger_bytes: u64,
    pub legal_erasure_bound: Duration,
}

/// The seated stream's authenticated coordinates and matching durable fold.
pub struct SeatedPrefix {
    pub through: Lsn,
    pub coordinates: FrameCoordinates,
    pub last_version: Version,
    pub home_version: Option<Version>,
    pub control_tail: Option<(Version, u32)>,
    pub durable: TransactState,
}
