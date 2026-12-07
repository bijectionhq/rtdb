#![recursion_limit = "256"]

pub mod cell;
mod collection_fixture;
pub use collection_fixture::{FixtureDisposal, WriterCollectionStorage, collection_fixture};
/// The search audit [`writer_cell_fixture`] wires in, reachable from crates without their own dependency on it.
#[doc(hidden)]
pub use rtdb_search as __search;
pub mod filesystem;
pub mod identity;
pub mod keyrings;
pub mod keys;
pub mod local_key_service;
pub mod log_cell;
pub mod memory_store;
pub mod node;
pub mod placed;
mod placed_attempt;
pub mod replica;
pub mod snapshot;
pub mod visible_rows;
mod writer_cell;
mod writer_cases;

pub struct TestHostClock;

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

impl TestHostClock {
    pub fn wall_millis(&self) -> i64 {
        rtdb_effects::WallClock::now(self).as_millis().max(0)
    }
}

impl rtdb_budget::runtime::HostClock for TestHostClock {
    fn runtime_now(&self) -> std::time::Instant { tokio::time::Instant::now().into_std() }
    fn steady_now(&self) -> std::time::Instant { std::time::Instant::now() }
    fn wall_now(&self) -> std::time::SystemTime { std::time::SystemTime::now() }
}

impl rtdb_effects::Monotonic for TestHostClock {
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

impl rtdb_effects::WallClock for TestHostClock {
    fn now(&self) -> rtdb_effects::WallTime {
        rtdb_effects::WallTime::from_system_time(std::time::SystemTime::now())
    }
}

impl rtdb_effects::Entropy for TestHostClock {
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
