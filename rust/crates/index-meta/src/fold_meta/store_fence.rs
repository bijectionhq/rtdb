//! What a database's fold holds of the Store it serves: the history floor, the writer's clock readings, the
//! store-writer fences and the admitted holds.

use rtdb_types::Timestamp;

use super::{Map, StoreHeld};
use rtdb_fold::store_writer::WriterHistory;

#[derive(Clone, Debug, Default)]
pub struct StoreFence {
    pub(super) history_floor: Option<u64>,
    pub(super) last_reading: Option<Timestamp>,
    pub(super) writers: WriterHistory,
    pub(super) holds: Map<[u8; 16], StoreHeld>,
}

impl StoreFence {
    pub fn history_floor(&self) -> u64 { self.history_floor.unwrap_or(0) }

    pub fn last_reading(&self) -> Option<Timestamp> { self.last_reading }

    pub fn writers(&self) -> &WriterHistory { &self.writers }
}
