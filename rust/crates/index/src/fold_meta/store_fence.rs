//! What a database's fold holds of the Store it serves: the history floor, the writer's clock readings, the
//! store-writer fences and the admitted holds.

use rtdb_types::Timestamp;

use super::{Map, StoreHeld};
use crate::store::StoreWriterState;

#[derive(Clone, Debug, Default)]
pub struct StoreFence {
    pub(super) history_floor: Option<u64>,
    pub(super) last_reading: Option<Timestamp>,
    pub(crate) writer_fences: Map<u64, StoreWriterState>,
    pub(super) holds: Map<[u8; 16], StoreHeld>,
}

impl StoreFence {
    pub fn history_floor(&self) -> u64 { self.history_floor.unwrap_or(0) }

    pub fn last_reading(&self) -> Option<Timestamp> { self.last_reading }

    pub fn has_writer_fence(&self) -> bool { !self.writer_fences.is_empty() }

    pub fn has_writer_generations(&self) -> bool {
        self.writer_fences.values().any(|state| state.claim.is_some())
    }
}
