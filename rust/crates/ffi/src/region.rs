use std::{future::Future, sync::{Arc, atomic::{AtomicBool, Ordering}}};
use parking_lot::{Mutex, RwLock, RwLockReadGuard};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_host::command::{self, Arguments};
use rtdb_host::handle::{Attachment, HostHandle};
use rtdb_host::ServerHandle;
use rtdb_value::error::{Anomaly, Result};
use tokio::runtime::Runtime;

struct Admission { closing: AtomicBool, calls: RwLock<()> }

/// `rtdb node`'s flags the open call owns, or that only a process of its own has.
const HOST_FLAGS: [&str; 3] = ["--memory-limit", "--ready-file", "--parent-stdin"];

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
    /// `arguments` is a JSON array of `rtdb node`'s arguments, after `node`; `memory_bytes` is the node's
    /// allocation limit, its `--memory-limit`.
    pub(crate) fn open(arguments: &str, name: &str, memory_bytes: usize, properties: &str) -> Result<Arc<Self>> {
        blocking_caller()?;
        if memory_bytes == 0 { return Err(super::invalid("A positive allocation limit is required")); }
        validate_empty_properties(properties)?;
        let arguments = node_arguments(arguments, memory_bytes)?;
        let runtime = tokio::runtime::Builder::new_multi_thread().thread_stack_size(rtdb_host::process_runtime::WORKER_STACK_BYTES).enable_all().build().map_err(|error| Anomaly::fault("rtdb.ffi/runtime", error.to_string()))?;
        let name = name.to_owned();
        let (handle, attachment, driver) = Self::run_on(&runtime, move || async move {
            let effects = rtdb_effects::system::effects();
            let configuration = command::configuration(&arguments, "peer", effects.wall().as_ref())?;
            let (handle, driver) = command::start_node(&arguments, configuration, effects).await?;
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

/// `arguments` as `rtdb node` parses them, with `memory_bytes` as their `--memory-limit`.
fn node_arguments(arguments: &str, memory_bytes: usize) -> Result<Arguments> {
    let mut arguments: Vec<String> = serde_json::from_str(arguments)
        .map_err(|error| super::invalid(format!("Node arguments are not a JSON array of strings: {error}")))?;
    if let Some(flag) = arguments.iter().find(|argument| HOST_FLAGS.contains(&argument.as_str())) {
        return Err(super::invalid(format!("{flag} is not a node argument of an embedded region")));
    }
    arguments.extend(["--memory-limit".to_owned(), memory_bytes.to_string()]);
    Arguments::parse("node", &arguments)
}

fn validate_empty_properties(properties: &str) -> Result<()> {
    if properties.len() > 4096 {
        return Err(Anomaly::incorrect("xtdb/invalid-node-config", "Native system properties exceed 4096 bytes"));
    }
    let parsed: std::collections::BTreeMap<String, String> = serde_json::from_str(properties)
        .map_err(|_| Anomaly::incorrect("xtdb/invalid-node-config", "Native system properties must be a JSON object of string values"))?;
    if !parsed.is_empty() {
        return Err(Anomaly::incorrect("xtdb/invalid-node-config", "Unsupported native system property"));
    }
    Ok(())
}

pub(crate) struct DatabaseHandle(pub Arc<EmbeddedRegion>);
impl Drop for DatabaseHandle { fn drop(&mut self) { let _ = self.0.close(); } }
pub(crate) fn blocking_caller() -> Result<()> {
    if tokio::runtime::Handle::try_current().is_ok() { return Err(super::invalid("Blocking FFI calls must originate outside a Tokio runtime")); }
    Ok(())
}
