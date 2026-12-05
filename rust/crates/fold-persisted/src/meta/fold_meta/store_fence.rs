//! What a database's fold holds of the Store it serves: the history floor, the writer's clock readings, the
//! and store-writer fences.

use rtdb_value::timestamp::Timestamp;

use rtdb_fold_core::store_writer::WriterHistory;

#[derive(Clone, Debug, Default)]
pub(crate) struct StoreFence {
    pub(super) history_floor: Option<u64>,
    pub(super) last_reading: Option<Timestamp>,
    pub(super) writers: WriterHistory,
}

impl StoreFence {
    pub fn history_floor(&self) -> u64 { self.history_floor.unwrap_or(0) }

    pub fn last_reading(&self) -> Option<Timestamp> { self.last_reading }

    pub fn writers(&self) -> &WriterHistory { &self.writers }
}
