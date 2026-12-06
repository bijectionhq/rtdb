#![recursion_limit = "256"]

pub mod cell;
mod collection_fixture;
pub use collection_fixture::{WriterCollectionStorage, collection_fixture};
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
pub mod shard;
pub mod snapshot;
pub mod visible_rows;
mod writer_cell;
mod writer_cases;

pub struct TestHostClock;

impl rtdb_budget::runtime::HostClock for TestHostClock {
    fn runtime_now(&self) -> std::time::Instant { tokio::time::Instant::now().into_std() }
    fn steady_now(&self) -> std::time::Instant { std::time::Instant::now() }
    fn wall_now(&self) -> std::time::SystemTime { std::time::SystemTime::now() }
}

#[cfg(feature = "kafka-tls")]
pub mod kafka_tls;
#[cfg(feature = "kafka-connect")]
pub mod kafka_connect;
