pub mod incidents;
pub mod errors;
pub mod footprint;
mod passes;
pub mod progress;
pub mod receipt;
mod storage;

pub use passes::collection::{Audit, ByReachability, Collected, DisposalProgress, LossReleaseRefusal, Reclamation};
pub use passes::collector::Collector;
pub use passes::erasure::{CondemnedRewriteDues, EraseOutcome, RewriteCondemned, audit::EraseAudit};
pub use passes::collection::SignedLineageFloor;
pub use storage::{DisposalStep, ErasureOptions, ErasureStorage, ParkedFloorReader};

#[cfg(feature = "test-support")]
#[doc(hidden)]
pub use passes::erasure::{
    DEADLINE_MARGIN, data_object,
    audit::ErasureAudit,
    patch::{derived_objects, put_metadata_patch},
    plan::{ErasePlan, Unrouted},
};
