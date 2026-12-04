//! What a database's fold holds of the Store it serves: the history floor, the writer's clock readings, the
//! store-writer fences and the admitted holds.

use rtdb_types::Timestamp;

use super::{Map, StoreHeld};
use crate::store::StoreWriterState;

#[derive(Clone, Debug, Default)]
pub(crate) struct StoreFence {
    pub(super) history_floor: Option<u64>,
    pub(super) last_reading: Option<Timestamp>,
    pub(crate) writer_fences: Map<u64, StoreWriterState>,
    pub(super) holds: Map<[u8; 16], StoreHeld>,
}
