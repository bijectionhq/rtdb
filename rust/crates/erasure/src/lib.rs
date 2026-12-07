pub mod footprint;
mod passes;
pub mod progress;
mod storage;

pub use passes::collection::{Audit, ByReachability, Collected, DisposalProgress, LOSS_SUCCESSOR_UNROOTED, Reclamation};
pub use passes::collector::Collector;
pub use passes::erasure::{DISPOSAL_AWAITS_RESOLUTION, EraseOutcome, audit::EraseAudit};
pub use rtdb_reclaim::CondemnedSeries;
pub use storage::{DisposalStep, ErasureOptions, ErasureStorage, ParkedFloorReader};

#[cfg(test)]
mod tests;
