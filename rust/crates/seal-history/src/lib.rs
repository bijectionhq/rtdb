//! Read access to a verified seal chain and its restore boundaries.
#![forbid(unsafe_code)]

use logkeeper_contract::{Digest32, Lsn, SegmentId};
use rtdb_log::{DatabaseLog, restorable_floor::RestorableFloor, writer_seal::WriterSeal};
use rtdb_log::sealed_frame::{SealedBirth, SealedFrames, SealedRestore, SignedHomeBoundary};
use rtdb_value::{coord::Version, error::Anomaly};

pub enum FloorEvidence {
    Exact { floor: RestorableFloor, boundary: SignedHomeBoundary },
    Genesis(Option<SegmentId>),
    Fork(SealedBirth),
}

pub enum HistoryStart {
    After(WriterSeal),
    Genesis { segment: SegmentId, chain: Digest32, position: Lsn },
}

#[derive(Debug)]
pub enum HistoryError {
    Retired(u64),
    Undone(rtdb_history::lineage::RestoreMark),
    /// The database left the pool read: the route's pool and generation (round 28 G3).
    Moved { pool: rtdb_store::register::Pool, route_generation: rtdb_cell_registers::records::RouteGeneration },
    Unsealable,
    Discontinuous,
    Read(Anomaly),
}

pub enum ChainEnd {
    More(Version),
    Birth,
    Floor(FloorEvidence),
}

pub struct RestoreChainPage {
    pub entries: Vec<SealedRestore>,
    pub end: ChainEnd,
}

impl From<Anomaly> for HistoryError {
    fn from(error: Anomaly) -> Self { Self::Read(error) }
}

#[async_trait::async_trait]
pub trait SealHistory: Send + Sync {
    async fn page(
        &self, log: &DatabaseLog, start: HistoryStart, through: Lsn, max: usize,
    ) -> Result<Vec<SealedFrames>, HistoryError>;
    async fn restore_chain(
        &self, log: &DatabaseLog, registers: &rtdb_cell_registers::registers::Registers, here: (&rtdb_store::register::Cell, &rtdb_store::register::Pool),
        from_marker: Option<u64>, max: usize,
    ) -> Result<RestoreChainPage, HistoryError>;
    /// The signed opening of the `Restored` that `version`, a restore's predecessor, names (engine audit A9), at its own home LSN,
    /// resolved through the retained restore index. Anything else is unsealable.
    async fn predecessor(&self, log: &DatabaseLog, version: Version) -> Result<SealedRestore, HistoryError>;
}
