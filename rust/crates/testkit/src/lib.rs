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
pub mod identity;
pub mod keyrings;
pub mod keys;
pub mod local_key_service;
pub mod log_cell;
pub mod memory_store;
pub mod node;
pub mod placed;
pub mod shard;
pub mod snapshot;
pub mod visible_rows;
mod writer_cell;
mod writer_cases;

/// Live OS-backed effects for dev-only non-paused tests running on a standard Tokio runtime.
/// Tests that control or advance virtual time use [`rtdb_effects::deterministic::DeterministicEffects`].
struct LiveTestEffects;

impl rtdb_effects::Monotonic for LiveTestEffects {
    fn now(&self) -> rtdb_effects::Tick {
        rtdb_effects::Tick::from_tokio(tokio::time::Instant::now())
    }

    fn sleep_until(&self, deadline: rtdb_effects::Tick) -> rtdb_effects::Pause<'_> {
        Box::pin(tokio::time::sleep_until(deadline.into_tokio()))
    }

    fn yield_now(&self) -> rtdb_effects::Pause<'_> {
        Box::pin(tokio::task::yield_now())
    }

    fn cooperate(&self) -> rtdb_effects::Pause<'_> {
        Box::pin(tokio::task::consume_budget())
    }
}

impl rtdb_effects::WallClock for LiveTestEffects {
    fn now(&self) -> rtdb_effects::WallTime {
        rtdb_effects::WallTime::from_system_time(std::time::SystemTime::now())
    }
}

impl rtdb_effects::Entropy for LiveTestEffects {
    fn fill_bytes(&self, dest: &mut [u8]) -> rtdb_value::error::Result<()> {
        for chunk in dest.chunks_mut(16) {
            let bytes = uuid::Uuid::new_v4().into_bytes();
            chunk.copy_from_slice(&bytes[..chunk.len()]);
        }
        Ok(())
    }

    fn draw_u64(&self) -> rtdb_value::error::Result<u64> {
        let mut buf = [0u8; 8];
        self.fill_bytes(&mut buf)?;
        Ok(u64::from_le_bytes(buf))
    }
}

pub fn effects() -> rtdb_effects::Effects {
    let host = std::sync::Arc::new(LiveTestEffects);
    rtdb_effects::Effects::new(
        std::sync::Arc::clone(&host) as std::sync::Arc<dyn rtdb_effects::Monotonic>,
        std::sync::Arc::clone(&host) as std::sync::Arc<dyn rtdb_effects::WallClock>,
        host as std::sync::Arc<dyn rtdb_effects::Entropy>,
        None,
    )
}

pub fn monotonic() -> std::sync::Arc<dyn rtdb_effects::Monotonic> {
    std::sync::Arc::new(LiveTestEffects)
}

pub fn wall() -> std::sync::Arc<dyn rtdb_effects::WallClock> {
    std::sync::Arc::new(LiveTestEffects)
}

pub fn entropy() -> std::sync::Arc<dyn rtdb_effects::Entropy> {
    std::sync::Arc::new(LiveTestEffects)
}

pub fn wall_millis() -> i64 {
    rtdb_effects::WallClock::now(&LiveTestEffects).as_millis().max(0)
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
