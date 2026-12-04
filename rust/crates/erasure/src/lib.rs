use rtdb_db as erasure_writer;

mod passes;

pub use passes::adapter_erase::{EraseKey, EraseReach, EraseRows, EraseSeal, EraseSelector, ErasedRows, erase_rows};
pub use passes::collection::{Audit, ByReachability, Collected, DisposalProgress, LOSS_SUCCESSOR_UNROOTED, Reclamation};
pub use passes::collector::Collector;
pub use passes::erasure::{DISPOSAL_AWAITS_DESTROY, DISPOSAL_AWAITS_RESOLUTION, raise_if_suspended_segment_late};
