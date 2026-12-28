//! One SQL database that lives in the memory of this process and ends with it.
//!
//! It has the parts that a served database has: in-process keepers with their log, sealed units, one writer, and what its
//! erases, collection and compaction owe afterwards. No cell places it, no account opens it and nothing listens for it.
//!
//! [`MemoryDriver`] is the Active Object that runs it, and [`MemoryDatabase`] is what callers hold.

#![forbid(unsafe_code)]
#![recursion_limit = "256"]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_effects::Effects;
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_session::node_runtime::{Node, NodeDriver, NodeOptions};
use rtdb_value::error::{Anomaly, Result};
use tokio::{sync::watch, task::JoinSet};
use tokio_util::sync::CancellationToken;

mod dues;
mod duties;
mod seat;
mod storage;

use dues::Dues;
use duties::DutyRunner;
use seat::{Held, SeatKeeper};
use storage::{Keepers, Storage};

#[derive(Clone, Debug)]
enum Life {
    Opening,
    Serving,
    /// Why it never served or stopped, where that was no shutdown.
    Ended(Option<Anomaly>),
}

/// The database as its callers reach it.
#[derive(Clone)]
pub struct MemoryDatabase {
    node: Node,
    catalog: Arc<str>,
    life: watch::Receiver<Life>,
}

impl MemoryDatabase {
    pub fn node(&self) -> &Node { &self.node }

    /// The catalog name that sessions on this database open under.
    pub fn catalog(&self) -> &str { &self.catalog }

    /// Waits until the database takes sessions. The driver has to run meanwhile.
    pub async fn serving(&self) -> Result<()> {
        let mut life = self.life.clone();
        let reached = life.wait_for(|life| !matches!(life, Life::Opening)).await.map(|life| life.clone());
        match reached {
            Ok(Life::Serving) => Ok(()),
            Ok(Life::Ended(Some(error))) => Err(error),
            Ok(Life::Opening | Life::Ended(None)) | Err(_) => Err(ended()),
        }
    }

    /// Cancels what runs on the database. The driver then ends, and the database with it.
    pub fn shutdown(&self) { self.node.shutdown(); }
}

fn ended() -> Anomaly { Anomaly::from_code(rtdb_session::errors::NODE_CLOSED, "The database in memory has ended") }

/// Runs one [`MemoryDatabase`] from its birth to its end. Nothing serves before [`Self::run`].
pub struct MemoryDriver {
    node: Node,
    nodes: NodeDriver,
    storage: Arc<Storage>,
    dues: Arc<Dues>,
    catalog: Arc<str>,
    told: watch::Sender<Life>,
}

/// Prepares an empty database that may use `memory_bytes`, half of it for the work of its sessions.
/// The caller keeps `scratch` available for the keepers, unit store and merges until the driver ends.
pub async fn open(effects: Effects, memory_bytes: usize, scratch: &std::path::Path) -> Result<(MemoryDatabase, MemoryDriver)> {
    open_on(effects, memory_bytes, scratch, Keepers::OnDisk).await
}

/// [`open`] over keepers on the virtual clock of `effects`, for deterministic simulation.
#[cfg(feature = "sim")]
pub async fn open_simulated(effects: Effects, memory_bytes: usize, scratch: &std::path::Path) -> Result<(MemoryDatabase, MemoryDriver)> {
    open_on(effects, memory_bytes, scratch, Keepers::Simulated).await
}

async fn open_on(effects: Effects, memory_bytes: usize, scratch: &std::path::Path, keepers: Keepers) -> Result<(MemoryDatabase, MemoryDriver)> {
    let memory = execution_memory(memory_bytes)?;
    let storage_bytes = storage_memory(memory_bytes);
    let options = NodeOptions { execution_memory_bytes: memory.limit_bytes(), ..NodeOptions::default() };
    let services = rtdb_engine::node_assembly::local_services(&effects, Arc::new(Unmetered));
    let (node, nodes) = rtdb_engine::node_assembly::open_with_memory(options, services, Arc::clone(&memory)).await?;
    let dues = Arc::new(Dues::new(Arc::clone(effects.wall())));
    let storage = Arc::new(Storage::open(&effects, &memory, storage_bytes, keepers, &dues, scratch).await?);
    let catalog: Arc<str> = storage.database.simple().to_string().into();
    let (told, life) = watch::channel(Life::Opening);
    let database = MemoryDatabase { node: node.clone(), catalog: Arc::clone(&catalog), life };
    Ok((database, MemoryDriver { node, nodes, storage, dues, catalog, told }))
}

/// The half of `memory_bytes` that in-memory object storage reserves from.
fn storage_memory(memory_bytes: usize) -> usize {
    memory_bytes / 2
}

/// The half of `memory_bytes` that queries and writes reserve from. One page schema has to fit into it.
fn execution_memory(memory_bytes: usize) -> Result<Arc<MemoryBudget>> {
    let bytes = memory_bytes - memory_bytes / 2;
    let least = rtdb_format::batch::MAX_LAYOUT_BYTES;
    if bytes < least {
        return Err(Anomaly::from_code(rtdb_session::errors::INVALID_MEMORY_BUDGET, format!(
            "A database in memory needs at least {} bytes, because one page schema may need half of them", least.saturating_mul(2)
        )));
    }
    Ok(MemoryBudget::new(bytes))
}

/// Nothing exports the metrics of an embedded database.
struct Unmetered;

#[async_trait::async_trait]
impl CatalogMetrics for Unmetered {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> { Ok(CatalogRows::new(Vec::new(), Arc::new(()))) }
}

impl MemoryDriver {
    /// Bears the database, serves it until its shutdown, and then gives up its writer.
    pub async fn run(self) -> Result<()> {
        let Self { node, nodes, storage, dues, catalog, told } = self;
        let serve = async {
            let served = serve(&node, storage, dues, catalog, &told).await;
            node.shutdown();
            served
        };
        // The catalog of the node attaches the database only while its own driver runs.
        let (ran, served) = tokio::join!(nodes.run(), serve);
        let end = served.and(ran);
        told.send_replace(Life::Ended(end.as_ref().err().cloned()));
        end
    }
}

async fn serve(
    node: &Node, storage: Arc<Storage>, dues: Arc<Dues>, catalog: Arc<str>, told: &watch::Sender<Life>,
) -> Result<()> {
    let held = Arc::new(Held::default());
    let keeper = SeatKeeper::new(node.clone(), Arc::clone(&storage), Arc::clone(&dues), Arc::clone(&held), catalog);
    let opened = tokio::select! {
        biased;
        () = node.cancellation().cancelled() => Err(ended()),
        opened = keeper.bear() => opened,
    };
    let served = match opened {
        Ok(()) => {
            told.send_replace(Life::Serving);
            keep(node, keeper, DutyRunner::new(Arc::clone(&storage), dues, Arc::clone(&held)), storage).await
        }
        Err(error) => Err(error),
    };
    node.shutdown();
    let closed = held.close().await;
    served.and(closed)
}

/// Keeps the writer, its duties and the served claims going until the node shuts down or one of the three stops.
async fn keep(node: &Node, keeper: SeatKeeper, duties: DutyRunner, storage: Arc<Storage>) -> Result<()> {
    let stop: CancellationToken = node.cancellation().child_token();
    let mut tasks = JoinSet::new();
    let token = stop.clone();
    tasks.spawn(async move { keeper.run(&token).await });
    let token = stop.clone();
    tasks.spawn(async move { duties.run(&token).await; Ok(()) });
    let token = stop.clone();
    tasks.spawn(async move { storage.settle_claims(&token).await; Ok(()) });
    let mut end = Ok(());
    while let Some(joined) = tasks.join_next().await {
        stop.cancel();
        let ran = joined.unwrap_or_else(|error| {
            Err(Anomaly::from_code(rtdb_session::errors::NODE_CLOSED, rtdb_effects::task_stopped(&error)))
        });
        end = end.and(ran);
    }
    end
}

#[cfg(test)]
mod tests;
