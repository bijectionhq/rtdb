#![forbid(unsafe_code)]

use std::{future::Future, sync::{Arc, atomic::{AtomicBool, Ordering}}};
use parking_lot::{Mutex, RwLock, RwLockReadGuard};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_engine::memory::MemoryDatabase;
use rtdb_session::node_runtime::Node;
use rtdb_value::error::{Anomaly, Result};
use tokio::{runtime::Runtime, task::JoinHandle};
use crate::{calls::Calls, fault::{Answer, Effect, Fault, Standing}, held::HeldReads};

struct Admission { closing: AtomicBool, calls: RwLock<()> }

pub(crate) struct EmbeddedRegion {
    database: MemoryDatabase,
    /// The name that the caller gave the database, and the only one its sessions open.
    name: String,
    runtime: Runtime,
    /// The reads that the region's sessions and cursors keep, which one task of `runtime` judges.
    pub(crate) held: Arc<HeldReads>,
    standing: Arc<Standing>,
    calls: Arc<Calls>,
    /// The task that runs the database, until closed.
    driver: Mutex<Option<JoinHandle<Result<()>>>>,
    admission: Admission,
    _reservation: Arc<MemoryReservation>,
}

impl EmbeddedRegion {
    /// Bears a fresh database in memory on the system's clock, and serves it under `name`.
    pub(crate) fn open_ephemeral(name: &str, memory_bytes: usize) -> Result<Arc<Self>> {
        blocking_caller()?;
        keep_memory_out_of_dumps()?;
        if !is_database_name(name) { return Err(super::invalid("A database name has 1 to 255 bytes and no control character, '#' or '/'")); }
        if memory_bytes == 0 { return Err(super::invalid("A positive allocation limit is required")); }
        rtdb_engine::process_runtime::remove_abandoned_files();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .thread_stack_size(rtdb_engine::process_runtime::WORKER_STACK_BYTES)
            .enable_all()
            .build()
            .map_err(|error| Anomaly::from_code(crate::errors::RUNTIME, error.to_string()))?;
        let (database, driver, reservation) = Self::run_on(&runtime, move || async move {
            let (database, driver) = rtdb_engine::memory::open(rtdb_effects::system::effects(), memory_bytes).await?;
            let driver = tokio::spawn(driver.run());
            let served = database.serving().await
                .and_then(|()| database.node().memory().reserve(std::mem::size_of::<Self>() + 8192));
            match served {
                Ok(reservation) => Ok((database, driver, reservation)),
                Err(error) => {
                    database.shutdown();
                    let _ = driver.await;
                    Err(error)
                }
            }
        })?;
        let held = Arc::new(HeldReads::default());
        let judged = Arc::clone(&held);
        // It ends with the runtime.
        drop(runtime.spawn(rtdb_session::judge_in_rounds(database.node().monotonic(), move || judged.judgements())));
        Ok(Arc::new(Self {
            database, name: name.to_owned(), runtime, held, standing: Arc::default(), calls: Arc::default(),
            driver: Mutex::new(Some(driver)),
            admission: Admission { closing: AtomicBool::new(false), calls: RwLock::new(()) },
            _reservation: reservation,
        }))
    }
    pub(crate) fn node(&self) -> &Node { self.database.node() }
    pub(crate) fn memory(&self) -> &Arc<MemoryBudget> { self.node().memory() }
    pub(crate) fn standing(&self) -> &Arc<Standing> { &self.standing }
    /// The calls that run under an operation.
    pub(crate) fn calls(&self) -> &Arc<Calls> { &self.calls }
    /// Runs a call that writes nothing which outlives its session.
    pub(crate) fn reads<T>(&self, act: impl FnOnce() -> Answer<T>) -> Answer<T> { self.admit(Effect::Reads, act) }
    /// Runs a call that may commit. A commit in doubt stops the database.
    pub(crate) fn writes<T>(&self, act: impl FnOnce() -> Result<T>) -> Answer<T> {
        self.admit(Effect::Writes, || act().map_err(Fault::of_write))
    }
    fn admit<T>(&self, effect: Effect, act: impl FnOnce() -> Answer<T>) -> Answer<T> {
        self.standing.guard(effect, || {
            let _admitted = self.enter()?;
            act()
        })
    }
    /// The catalog name a session opens `name` under: the region serves one database.
    pub(crate) fn catalog(&self, name: &str) -> Result<&str> {
        if name == self.name { Ok(self.database.catalog()) }
        else { Err(rtdb_session::catalog_not_admitted()) }
    }
    /// Where every database of the region stands, and what its memory holds.
    pub(crate) fn status(&self) -> Result<crate::wire::DatabaseStatus> {
        let memory = self.memory();
        let node = self.node().clone();
        let snapshot = node.catalog().open_database_map();
        let bound = snapshot.keys().try_fold(4096, |size, name| super::add(size, super::add(1024, super::mul(16, name.len())?)?))?;
        let _names = memory.reserve(bound)?;
        let databases = self.run(move || async move {
            let mut databases = Vec::with_capacity(snapshot.len());
            for (name, attached) in snapshot.iter() {
                let head = attached.serving().query().applied_head(node.cancellation()).await?;
                let cut = rtdb_adapter_api::typed::table_versions::cut_to_wire(head.cut());
                databases.push(crate::wire::database_status::Database { name: name.to_string(), cut: Some(cut) });
            }
            Ok(databases)
        })?;
        Ok(crate::wire::DatabaseStatus {
            databases, memory_used_bytes: memory.used_bytes() as u64, memory_limit_bytes: memory.limit_bytes() as u64,
            ..Default::default()
        })
    }
    pub(crate) fn enter(&self) -> Result<RwLockReadGuard<'_, ()>> {
        let guard = self.admission.calls.read();
        if self.admission.closing.load(Ordering::Acquire) { return Err(super::closed()); }
        Ok(guard)
    }
    /// Runs an async operation on a Tokio worker thread (`rtdb_engine::process_runtime::WORKER_STACK_BYTES`
    /// stack) so large debug futures and deep planner/query recursion never overflow a
    /// host thread's smaller stack or run JNI/FFM callbacks on a switched `stacker` stack.
    pub(crate) fn run<F, Fut, T>(&self, work: F) -> Result<T>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + Send + 'static,
        T: Send + 'static,
    {
        Self::run_on(&self.runtime, work)
    }
    fn run_on<F, Fut, T>(runtime: &Runtime, work: F) -> Result<T>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + Send + 'static,
        T: Send + 'static,
    {
        blocking_caller()?;
        let task = runtime.spawn(async move { Box::pin(work()).await });
        runtime.block_on(task).map_err(|error| {
            if error.is_panic() { Anomaly::from_code(crate::errors::PANIC, "A native call panicked") }
            else { Anomaly::from_code(crate::errors::TASK, rtdb_effects::task_stopped(&error)) }
        })?
    }
    /// Cancels admitted work and waits for it, then for the end of the database.
    pub(crate) fn close(&self) -> Result<()> {
        blocking_caller()?;
        self.admission.closing.store(true, Ordering::Release);
        self.database.shutdown();
        let _drained = self.admission.calls.write();
        if let Some(driver) = self.driver.lock().take() {
            self.run(move || async move {
                driver.await.map_err(|error| Anomaly::from_code(crate::errors::TASK, rtdb_effects::task_stopped(&error)))?
            })?;
        }
        Ok(())
    }
}
impl Drop for EmbeddedRegion { fn drop(&mut self) { let _ = self.close(); } }

/// Whether a database can have this name. A hosted database takes the same ones.
fn is_database_name(name: &str) -> bool {
    (1..=255).contains(&name.len()) && !name.chars().any(|letter| letter.is_control() || matches!(letter, '#' | '/'))
}

pub(crate) struct DatabaseHandle(pub Arc<EmbeddedRegion>);
impl Drop for DatabaseHandle { fn drop(&mut self) { let _ = self.0.close(); } }
/// The rows of the embedded engine lie in the memory of the calling process, so that process writes no core dump from
/// the first open on. A process where dumps cannot be turned off opens no database.
pub(crate) fn keep_memory_out_of_dumps() -> Result<()> {
    rtdb_effects::core_dumps::disable()
        .map_err(|error| Anomaly::from_code(crate::errors::RUNTIME, format!("Core dumps cannot be turned off: {error}")))
}
pub(crate) fn blocking_caller() -> Result<()> {
    if tokio::runtime::Handle::try_current().is_ok() { return Err(super::invalid("Blocking FFI calls must originate outside a Tokio runtime")); }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::is_database_name;

    #[test]
    fn a_database_name_is_short_and_has_no_separator() {
        assert!(is_database_name("orders") && is_database_name("Grüße") && is_database_name(&"a".repeat(255)));
        for name in ["", "a/b", "a#b", "a\nb", &"a".repeat(256)] { assert!(!is_database_name(name), "{name:?}"); }
    }
}
