use std::{future::Future, sync::{Arc, atomic::{AtomicBool, Ordering}}};
use parking_lot::{Mutex, RwLock, RwLockReadGuard};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_deploy::config::{Config, NodeProcess, Process};
use rtdb_host::handle::{Attachment, HostHandle};
use rtdb_host::ServerHandle;
use rtdb_value::error::{Anomaly, Result};
use tokio::runtime::Runtime;

struct Admission { closing: AtomicBool, calls: RwLock<()> }

pub(crate) struct EmbeddedRegion {
    pub server: ServerHandle,
    /// The attached database's name in the cell, and the catalog name its sessions open under.
    name: String,
    catalog: String,
    runtime: Runtime,
    handle: HostHandle,
    /// The attached database and the node's running driver, until closed.
    node: Mutex<Option<(Attachment, tokio::task::JoinHandle<Result<()>>)>>,
    admission: Admission,
    _reservation: Arc<MemoryReservation>,
}

impl EmbeddedRegion {
    /// `config` is a configuration document (`rtdb_deploy::config::Config`) whose process is a node; `memory_bytes` is
    /// the node's allocation limit, which the open call owns.
    pub(crate) fn open(config: &str, name: &str, memory_bytes: usize, properties: &str) -> Result<Arc<Self>> {
        blocking_caller()?;
        if memory_bytes == 0 { return Err(super::invalid("A positive allocation limit is required")); }
        validate_empty_properties(properties)?;
        let (config, node) = node_config(config, memory_bytes)?;
        let runtime = tokio::runtime::Builder::new_multi_thread().thread_stack_size(rtdb_host::process_runtime::WORKER_STACK_BYTES).enable_all().build().map_err(|error| Anomaly::fault("rtdb.ffi/runtime", error.to_string()))?;
        let name = name.to_owned();
        let (handle, attachment, driver) = Self::run_on(&runtime, move || async move {
            let effects = rtdb_effects::system::effects();
            let now = effects.wall().now().to_system_time().unwrap_or(std::time::SystemTime::UNIX_EPOCH);
            let spec = node.spec(&config.deployment, now)?;
            let providers = rtdb_deploy::providers::node_providers(&config.deployment, node.scale()?, effects).await?;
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
        })?;
        let server = attachment.session().clone();
        let reservation = match server.node().memory().reserve(std::mem::size_of::<Self>() + 8192) {
            Ok(reservation) => reservation,
            Err(error) => {
                drop(attachment);
                handle.shutdown();
                let _ = runtime.block_on(driver);
                return Err(error);
            }
        };
        let (name, catalog) = (attachment.name().to_owned(), attachment.catalog().to_owned());
        Ok(Arc::new(Self {
            server, name, catalog, runtime, handle, node: Mutex::new(Some((attachment, driver))),
            admission: Admission { closing: AtomicBool::new(false), calls: RwLock::new(()) }, _reservation: reservation,
        }))
    }
    pub(crate) fn memory(&self) -> &Arc<MemoryBudget> { self.server.node().memory() }
    pub(crate) fn serving_scope_json(&self) -> Result<Vec<u8>> {
        let node = self.node.lock();
        let scope = node.as_ref().ok_or_else(super::closed)?.0.serving_scope();
        serde_json::to_vec(scope).map_err(|error| Anomaly::fault("rtdb.ffi/serving-scope", error.to_string()))
    }
    /// The catalog name a session opens `name` under: only the attached database is served.
    pub(crate) fn catalog(&self, name: &str) -> Result<&str> {
        if name == self.name { Ok(&self.catalog) }
        else { Err(Anomaly::incorrect("rtdb.ffi/not-attached", format!("This region serves {}, not {name}", self.name))) }
    }
    pub(crate) fn enter(&self) -> Result<RwLockReadGuard<'_, ()>> {
        let guard = self.admission.calls.read();
        if self.admission.closing.load(Ordering::Acquire) { return Err(super::closed()); }
        Ok(guard)
    }
    /// Runs an async operation on a Tokio worker thread (`rtdb_host::process_runtime::WORKER_STACK_BYTES`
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
            if error.is_panic() { Anomaly::fault("rtdb.ffi/panic", "A native call panicked") }
            else { Anomaly::fault("rtdb.ffi/task", error.to_string()) }
        })?
    }
    /// Cancels admitted work and waits for it, then releases the database and drains the node.
    pub(crate) fn close(&self) -> Result<()> {
        blocking_caller()?;
        self.admission.closing.store(true, Ordering::Release);
        self.server.node().shutdown();
        let _drained = self.admission.calls.write();
        if let Some((attachment, driver)) = self.node.lock().take() {
            drop(attachment);
            self.handle.shutdown();
            self.run(move || async move { driver.await.map_err(|error| Anomaly::fault("rtdb.ffi/task", error.to_string()))? })?;
        }
        Ok(())
    }
}
impl Drop for EmbeddedRegion { fn drop(&mut self) { let _ = self.close(); } }

/// The node a region opens: a configuration document naming a node, whose allocation limit is the open call's.
fn node_config(config: &str, memory_bytes: usize) -> Result<(Config, NodeProcess)> {
    let config = Config::decode(config)
        .map_err(|error| super::invalid(format!("Not a node configuration document: {}", error.message.unwrap_or_default())))?;
    let Process::Node(node) = &config.process else {
        return Err(super::invalid("An embedded region's configuration document names a node process"));
    };
    if node.memory_limit_bytes.is_some() {
        return Err(super::invalid("memoryLimitBytes is the open call's allocation limit, not the document's"));
    }
    let node = NodeProcess { memory_limit_bytes: Some(memory_bytes), ..node.clone() };
    Ok((config, node))
}

fn validate_empty_properties(properties: &str) -> Result<()> {
    if properties.len() > 4096 {
        return Err(Anomaly::incorrect("rtdb.host/invalid-node-config", "Native system properties exceed 4096 bytes"));
    }
    let parsed: std::collections::BTreeMap<String, String> = serde_json::from_str(properties)
        .map_err(|_| Anomaly::incorrect("rtdb.host/invalid-node-config", "Native system properties must be a JSON object of string values"))?;
    if !parsed.is_empty() {
        return Err(Anomaly::incorrect("rtdb.host/invalid-node-config", "Unsupported native system property"));
    }
    Ok(())
}

pub(crate) struct DatabaseHandle(pub Arc<EmbeddedRegion>);
impl Drop for DatabaseHandle { fn drop(&mut self) { let _ = self.0.close(); } }
pub(crate) fn blocking_caller() -> Result<()> {
    if tokio::runtime::Handle::try_current().is_ok() { return Err(super::invalid("Blocking FFI calls must originate outside a Tokio runtime")); }
    Ok(())
}
