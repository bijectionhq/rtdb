#![forbid(unsafe_code)]

use std::{future::Future, sync::{Arc, atomic::{AtomicBool, Ordering}}};
use parking_lot::{Mutex, RwLock, RwLockReadGuard};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_host::handle::{Attachment, HostHandle};
use rtdb_host::memory::MemoryMedia;
use rtdb_host::ServerHandle;
use rtdb_scratch::LocalDirectory;
use rtdb_value::error::{Anomaly, Result};
use tokio::runtime::Runtime;
use crate::{fault::{Answer, Effect, Fault, Standing}, held::HeldReads};

struct EphemeralResources {
    control: HostHandle,
    control_driver: tokio::task::JoinHandle<Result<()>>,
    _media: MemoryMedia,
    _cache_dir: LocalDirectory,
}

impl EphemeralResources {
    async fn close(self) -> Result<()> {
        self.control.shutdown();
        self.control_driver.await.map_err(|error| Anomaly::from_code(crate::errors::TASK, rtdb_effects::task_stopped(&error)))?
    }
}

struct RunningNode {
    attachment: Attachment,
    driver: tokio::task::JoinHandle<Result<()>>,
    ephemeral: EphemeralResources,
}

struct Admission { closing: AtomicBool, calls: RwLock<()> }

pub(crate) struct EmbeddedRegion {
    pub server: ServerHandle,
    /// The attached database's name in the cell, and the catalog name its sessions open under.
    name: String,
    catalog: String,
    runtime: Runtime,
    handle: HostHandle,
    /// The reads that the region's sessions and cursors keep, which one task of `runtime` judges.
    pub(crate) held: Arc<HeldReads>,
    standing: Arc<Standing>,
    /// The attached database, the node's running driver, and its memory media, until closed.
    node: Mutex<Option<RunningNode>>,
    admission: Admission,
    _reservation: Arc<MemoryReservation>,
}

impl EmbeddedRegion {
    /// Takes no configuration document and assembles a cell of one over a
    /// fresh, undecorated [`MemoryMedia::new`] on system effects, attaching `name` in-process.
    pub(crate) fn open_ephemeral(name: &str, memory_bytes: usize) -> Result<Arc<Self>> {
        blocking_caller()?;
        keep_memory_out_of_dumps()?;
        if memory_bytes == 0 { return Err(super::invalid("A positive allocation limit is required")); }
        rtdb_engine::process_runtime::remove_abandoned_files();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .thread_stack_size(rtdb_engine::process_runtime::WORKER_STACK_BYTES)
            .enable_all()
            .build()
            .map_err(|error| Anomaly::from_code(crate::errors::RUNTIME, error.to_string()))?;
        let name = name.to_owned();
        let (handle, attachment, driver, ephemeral) = Self::run_on(&runtime, move || async move {
            let effects = rtdb_effects::system::effects();
            let now = effects.wall().now().to_system_time().unwrap_or(std::time::SystemTime::UNIX_EPOCH);
            let media = MemoryMedia::new(effects)?;
            let cache_dir = LocalDirectory::create()
                .map_err(|error| Anomaly::from_code(crate::errors::TEMPDIR, error.to_string()))?;
            let spec = media.embedded_node_spec(cache_dir.path(), memory_bytes, now)?;
            let providers = media.providers("local").await?;
            let control_providers = media.control_providers().await?;
            let (control, control_driver) = rtdb_host::assemble::assemble(media.embedded_control_spec(), control_providers).await?;
            let control_driver = tokio::spawn(control_driver.run());
            let started = async {
                control.lifecycle().serving().await?;
                let (handle, driver) = rtdb_host::assemble::assemble(spec, providers).await?;
                let driver = tokio::spawn(driver.run());
                match handle.attach(&name).await {
                    Ok(attachment) => Ok((handle, attachment, driver)),
                    Err(error) => {
                        handle.kill();
                        let _ = driver.await;
                        Err(error)
                    }
                }
            }.await;
            let ephemeral = EphemeralResources { control, control_driver, _media: media, _cache_dir: cache_dir };
            match started {
                Ok((handle, attachment, driver)) => Ok((handle, attachment, driver, ephemeral)),
                Err(error) => {
                    let _ = ephemeral.close().await;
                    Err(error)
                }
            }
        })?;
        Self::finish_open(runtime, handle, attachment, driver, ephemeral)
    }

    fn finish_open(
        runtime: Runtime,
        handle: HostHandle,
        attachment: Attachment,
        driver: tokio::task::JoinHandle<Result<()>>,
        ephemeral: EphemeralResources,
    ) -> Result<Arc<Self>> {
        let server = attachment.session().clone();
        let served = runtime.block_on(handle.lifecycle().serving()).and_then(|_| {
            server.node().memory().reserve(std::mem::size_of::<Self>() + 8192)
        });
        let reservation = match served {
            Ok(reservation) => reservation,
            Err(error) => {
                drop(attachment);
                handle.shutdown();
                let _ = runtime.block_on(driver);
                let _ = runtime.block_on(ephemeral.close());
                return Err(error);
            }
        };
        let (name, catalog) = (attachment.name().to_owned(), attachment.catalog().to_owned());
        let held = Arc::new(HeldReads::default());
        let judged = Arc::clone(&held);
        // It ends with the runtime.
        drop(runtime.spawn(rtdb_session::judge_in_rounds(server.node().monotonic(), move || judged.judgements())));
        Ok(Arc::new(Self {
            server, name, catalog, runtime, handle, held, standing: Arc::default(),
            node: Mutex::new(Some(RunningNode { attachment, driver, ephemeral })),
            admission: Admission { closing: AtomicBool::new(false), calls: RwLock::new(()) },
            _reservation: reservation,
        }))
    }
    pub(crate) fn memory(&self) -> &Arc<MemoryBudget> { self.server.node().memory() }
    pub(crate) fn standing(&self) -> &Arc<Standing> { &self.standing }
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
    /// The catalog name a session opens `name` under: only the attached database is served.
    pub(crate) fn catalog(&self, name: &str) -> Result<&str> {
        if name == self.name { Ok(&self.catalog) }
        else { Err(rtdb_session::catalog_not_admitted()) }
    }
    /// Where every database of the region stands, and what its memory holds.
    pub(crate) fn status(&self) -> Result<crate::wire::DatabaseStatus> {
        let memory = self.memory();
        let node = self.server.node().clone();
        let snapshot = node.catalog().open_database_map();
        let bound = snapshot.keys().try_fold(4096, |size, name| super::add(size, super::add(1024, super::mul(16, name.len())?)?))?;
        let _names = memory.reserve(bound)?;
        let databases = self.run(move || async move {
            let mut databases = Vec::with_capacity(snapshot.len());
            for (name, attached) in snapshot.iter() {
                let head = attached.serving().query().applied_head(node.cancellation()).await?;
                let cut = rtdb_adapter_api::typed::epochs::cut_to_wire(head.cut());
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
    /// Cancels admitted work and waits for it, then releases the database and drains the node.
    pub(crate) fn close(&self) -> Result<()> {
        blocking_caller()?;
        self.admission.closing.store(true, Ordering::Release);
        self.server.shutdown();
        let _drained = self.admission.calls.write();
        if let Some(RunningNode { attachment, driver, ephemeral }) = self.node.lock().take() {
            drop(attachment);
            self.handle.shutdown();
            self.run(move || async move {
                let node_result = driver.await.map_err(|error| Anomaly::from_code(crate::errors::TASK, rtdb_effects::task_stopped(&error))).and_then(|result| result);
                let control_result = ephemeral.close().await;
                node_result.and(control_result)
            })?;
        }
        Ok(())
    }
}
impl Drop for EmbeddedRegion { fn drop(&mut self) { let _ = self.close(); } }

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
