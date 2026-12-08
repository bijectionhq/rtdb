pub mod footprint;
mod passes;
pub mod progress;
mod storage;

pub use passes::collection::{Audit, ByReachability, Collected, DisposalProgress, LossReleaseRefusal, Reclamation};
pub use passes::collector::Collector;
pub use passes::erasure::{EraseOutcome, audit::EraseAudit};
pub use storage::{DisposalStep, ErasureOptions, ErasureStorage, ParkedFloorReader};

#[cfg(test)]
mod tests;
