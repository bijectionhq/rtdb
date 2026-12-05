use std::num::NonZeroUsize;

use rtdb_budget::kernel::DatabaseId;

mod authenticated;
pub mod allocate;
pub mod deletion;
pub mod erasure;
pub mod history;
mod image;
mod names;
#[cfg(test)]
mod allocated_pages;
pub mod roots;
mod trace;
pub mod trie_allocation;

pub use authenticated::{
    AppliedHoldChange, AppliedHoldChanges, CommittedGrant, CommittedReplicaTrim, CommittedSourceTrim,
    GrantOutcome, InstalledEpoch, ReclamationLedger, ReclamationSnapshot, RecoveryCheckpoint,
    RecordedArm, ReplicaTrimOutcome, SessionRenewal,
};

struct ErasureKeyBirth {
    producer: DatabaseId,
    generation: u64,
}

pub const DEFAULT_RECOVERY_ROOTS: NonZeroUsize = NonZeroUsize::new(2).unwrap();
