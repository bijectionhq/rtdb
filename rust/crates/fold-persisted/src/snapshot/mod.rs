mod basis;
mod event_masks;
mod hold;
mod snapshot;

pub use hold::{ReadHolds, SnapshotMemos};
pub use snapshot::{CatalogPublication, Snapshot};
pub use basis::ReadBasis;
pub use event_masks::{hides_stored_event, mask_page_for_compaction, masked_batch_write, masked_event_op, masked_stored_event, project_read_event, project_read_op, stored_event_slot, unit_mask_columns};
pub(crate) use event_masks::{EventMask, stored_event_mask};

use rtdb_value::{error::Anomaly, timestamp::Timestamp};

pub(crate) fn history_window(floor: Timestamp) -> Anomaly {
    Anomaly::from_code(crate::errors::RTDB_HISTORY_WINDOW,
        format!("The read's system time is before the database's retained history; the earliest readable system time is {} microseconds since the epoch", floor.0))
        .with_context("earliest-system-time", floor.0.into())
}
