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

pub fn effects() -> rtdb_effects::Effects {
    rtdb_effects::system::effects()
}

pub fn monotonic() -> std::sync::Arc<dyn rtdb_effects::Monotonic> {
    std::sync::Arc::new(rtdb_effects::system::SystemEffects::new())
}

pub fn wall() -> std::sync::Arc<dyn rtdb_effects::WallClock> {
    std::sync::Arc::new(rtdb_effects::system::SystemEffects::new())
}

pub fn entropy() -> std::sync::Arc<dyn rtdb_effects::Entropy> {
    std::sync::Arc::new(rtdb_effects::system::SystemEffects::new())
}

pub fn wall_millis() -> i64 {
    rtdb_effects::WallClock::now(&rtdb_effects::system::SystemEffects::new()).as_millis().max(0)
}

pub fn atomic_wall(micros: std::sync::Arc<std::sync::atomic::AtomicI64>) -> std::sync::Arc<dyn rtdb_effects::WallClock> {
    struct AtomicWall(std::sync::Arc<std::sync::atomic::AtomicI64>);
    impl rtdb_effects::WallClock for AtomicWall {
        fn now(&self) -> rtdb_effects::WallTime {
            rtdb_effects::WallTime::from_micros(self.0.load(std::sync::atomic::Ordering::SeqCst))
        }
    }
    std::sync::Arc::new(AtomicWall(micros))
}

pub fn fixed_wall(micros: i64) -> std::sync::Arc<dyn rtdb_effects::WallClock> {
    struct FixedWall(i64);
    impl rtdb_effects::WallClock for FixedWall {
        fn now(&self) -> rtdb_effects::WallTime {
            rtdb_effects::WallTime::from_micros(self.0)
        }
    }
    std::sync::Arc::new(FixedWall(micros))
}
