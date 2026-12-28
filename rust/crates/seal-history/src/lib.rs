//! Read access to a verified seal chain and its restore boundaries.
#![forbid(unsafe_code)]

use logkeeper_contract::{Digest32, Lsn, SegmentId};
use rtdb_storage_encoding::coord::Version;
use rtdb_value::error::Anomaly;

pub enum HistoryStart<Seal> {
    After(Seal),
    Genesis { segment: SegmentId, chain: Digest32, position: Lsn },
}

#[derive(Debug)]
pub enum HistoryError<Generation> {
    Retired(u64),
    Undone(rtdb_storage_encoding::restore_interval::RestoreMark),
    /// The database left the pool read: the route's pool and generation (round 28 G3).
    Moved { pool: rtdb_register_schema::register::Pool, route_generation: Generation },
    Unsealable,
    Discontinuous,
    Read(Anomaly),
}

pub enum ChainEnd<Boundary> {
    More(Version),
    Birth,
    Floor(Boundary),
}

pub struct RestoreChainPage<Restore, Boundary> {
    pub entries: Vec<Restore>,
    pub end: ChainEnd<Boundary>,
}

impl<G> From<Anomaly> for HistoryError<G> {
    fn from(error: Anomaly) -> Self { Self::Read(error) }
}

#[async_trait::async_trait]
pub trait SealHistory: Send + Sync {
    type Log: Sync;
    type Registers: Sync;
    type Generation: Send;
    type Seal: Send;
    type Frames: Send;
    type Restore: Send;
    type Boundary: Send;

    async fn page(
        &self, log: &Self::Log, start: HistoryStart<Self::Seal>, through: Lsn, max: usize,
    ) -> Result<Vec<Self::Frames>, HistoryError<Self::Generation>>;
    async fn restore_chain(
        &self, log: &Self::Log, registers: &Self::Registers, here: (&rtdb_register_schema::register::Cell, &rtdb_register_schema::register::Pool),
        from_marker: Option<u64>, max: usize,
    ) -> Result<RestoreChainPage<Self::Restore, Self::Boundary>, HistoryError<Self::Generation>>;
    /// The signed opening of the `Restored` that `version`, a restore's predecessor, names (engine audit A9), at its own home LSN,
    /// resolved through the retained restore index. Anything else is unsealable.
    async fn predecessor(&self, log: &Self::Log, version: Version) -> Result<Self::Restore, HistoryError<Self::Generation>>;
}
