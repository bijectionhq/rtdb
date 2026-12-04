use rtdb_writer as erasure_writer;

pub mod custody_retirement;
pub mod footprint;
mod passes;

pub use passes::adapter_erase::{OrderedAdapterErasure, erase_rows};
pub use passes::collection::{Audit, ByReachability, Collected, DisposalProgress, LOSS_SUCCESSOR_UNROOTED, Reclamation};
pub use passes::collector::Collector;
pub use passes::erasure::{DISPOSAL_AWAITS_DESTROY, DISPOSAL_AWAITS_RESOLUTION, raise_if_suspended_segment_late};
