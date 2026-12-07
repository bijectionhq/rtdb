#![recursion_limit = "256"]

pub mod cell;
mod collection_fixture;
pub use rtdb_cell::{DomainCollection, erasure_storage};
pub use collection_fixture::{
    Audit, AwaitReason, Collected, DisposalProgress, EraseOutcome, FixtureCollector, FixtureDisposal,
    FixtureReclamation, LossReleaseRefusal, WriterCollectionStorage, collection_fixture,
    erase_rows, erase_selection, erase_selection_key,
};
pub mod filesystem;
pub mod log_cell;
pub mod memory_store;
pub mod node;
pub mod placed;
pub mod shard;
pub mod snapshot;
pub mod visible_rows;
mod writer_cell;
mod writer_cases;
