use rtdb_writer as erasure_writer;

pub mod footprint;
mod passes;
pub mod progress;

pub use passes::adapter_erase::{EraseRecall, erase_rows, recall_settled};
pub use passes::collection::{Audit, ByReachability, Collected, DisposalProgress, LOSS_SUCCESSOR_UNROOTED, Reclamation};
pub use passes::collector::Collector;
pub use passes::erasure::DISPOSAL_AWAITS_RESOLUTION;
pub use rtdb_reclaim::CondemnedSeries;

#[cfg(test)]
mod tests;
