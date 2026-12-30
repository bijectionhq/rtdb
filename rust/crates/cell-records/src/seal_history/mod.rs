//! What a page of the kept history of a database answers.
#![forbid(unsafe_code)]

use rtdb_storage_encoding::coord::Version;
use rtdb_value::error::Anomaly;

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
