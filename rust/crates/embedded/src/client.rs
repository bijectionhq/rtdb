//! The client of one local log, on a runtime of its own.
//!
//! The caller's thread waits for each call, also inside another runtime. The log's own tasks never run there, so a caller that
//! blocks its runtime cannot stop them.
use std::{future::Future, io, sync::{Arc, mpsc}, time::Duration};

use bijection_effects::{Monotonic, Tick, WallTime};
use logkeeper::{LogConfig, NodePorts};
use logkeeper_contract::{CellId, Clock as _, DomainId, Key32, PoolId, PoolName, Scope};
use logkeeper_local::{InstallationId, LocalConfig, LocalLog};
use rtdb_history::frame_header::LOCAL_CELL;
use rtdb_value::timestamp::Timestamp;
use tokio::runtime::{Builder, Runtime};

use crate::{images::Roots, site::Medium};

mod client_w33_step;
use client_w33_step::{binds_host_clock, counted_on};

/// How long the last writer of a database has to be silent before another opening fences it. Must exceed
/// `logkeeper-local`'s handover poll interval (`20 ms`) so a live holder can yield the keeper cleanly.
const QUIET: Duration = Duration::from_millis(50);

struct Worker(Option<Runtime>);

impl Worker {
    fn start() -> io::Result<Self> {
        Builder::new_multi_thread().worker_threads(2).thread_name("rtdb-embedded").enable_all().build().map(Some).map(Self)
    }

    fn run<T: Send + 'static, F: Future<Output = T>>(&self, work: impl FnOnce() -> F + Send + 'static) -> io::Result<T> {
        let stopped = || io::Error::other("the log's runtime stopped");
        let runtime = self.0.as_ref().ok_or_else(stopped)?;
        let handle = runtime.handle().clone();
        let (reply, answer) = mpsc::sync_channel(1);
        runtime.spawn_blocking(move || {
            // Nobody waits any more if this fails.
            let _ = reply.send(handle.block_on(work()));
        });
        answer.recv().map_err(|_| stopped())
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() { runtime.shutdown_background(); }
    }
}

/// The time that the log goes by.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClockReading {
    /// The time that the keeper signs. It never goes back, also not across openings.
    pub now: Timestamp,
    /// What the host's clock reads, if that is more than 24 hours ahead of `now` and of what was measured since. The clock is
    /// wrong, or the database was closed for that long. Nothing in the process can tell which.
    pub withheld: Option<Timestamp>,
}

/// Counts on from one reading without asking the log again.
pub(crate) struct Stopwatch {
    from: Timestamp,
    started: Tick,
    monotonic: Arc<dyn Monotonic>,
}

impl Stopwatch {
    pub(crate) fn now(&self) -> Timestamp {
        let elapsed = self.monotonic.now().saturating_duration_since(self.started);
        Timestamp(counted_on(self.from.0, elapsed.as_micros()))
    }
}

#[derive(Clone)]
pub(crate) struct Client {
    worker: Arc<Worker>,
    pub(crate) log: LocalLog,
    monotonic: Arc<dyn Monotonic>,
}

impl Client {
    pub(crate) fn open(
        medium: &Medium, key: Key32, installation: InstallationId, roots: Arc<Roots>, mut effects: NodePorts,
    ) -> io::Result<Self> {
        let worker = Arc::new(Worker::start()?);
        if binds_host_clock(matches!(medium, Medium::Directory(_)), effects.monotonic.parallel()) {
            // `EmbeddedConfig::new` may run outside a Tokio runtime, leaving `Host`'s handle unset so
            // `logkeeper-local`'s handover watcher cannot spawn. Bind the host monotonic clock inside
            // the worker's multi-threaded runtime.
            effects.monotonic = worker.run(|| async { NodePorts::host().monotonic })?;
        }
        let monotonic = effects.monotonic.clone();
        let mut config = LocalConfig::new(key, installation, scope()?);
        config.log = LogConfig::new(QUIET);
        config.roots = roots;
        config.ports = effects;
        let log = match medium {
            Medium::Directory(path) => {
                let path = path.clone();
                worker.run(move || async move { LocalLog::open(&path, config).await })?
            }
            #[cfg(feature = "sim")]
            Medium::Memory(memory) => {
                let memory = memory.clone();
                worker.run(move || async move { LocalLog::open_memory(&memory, config).await })?
            }
        };
        Ok(Self { worker, log: log.map_err(io::Error::other)?, monotonic })
    }

    /// Runs one call of the log and waits for it.
    pub(crate) fn run<T: Send + 'static, F: Future<Output = T>>(
        &self, work: impl FnOnce(LocalLog) -> F + Send + 'static,
    ) -> io::Result<T> {
        let log = self.log.clone();
        self.worker.run(move || work(log))
    }

    pub(crate) fn monotonic(&self) -> Arc<dyn Monotonic> { self.monotonic.clone() }

    pub(crate) fn clock(&self) -> io::Result<ClockReading> {
        let (signed, withheld) = self.run(|log| async move {
            let signed = log.witness(log.scope()).await;
            (signed, log.withheld_clock())
        })?;
        let time = signed.map_err(io::Error::other)?.time;
        Ok(ClockReading { now: Timestamp(time.lo), withheld: withheld.map(|at| Timestamp(at.as_micros())) })
    }

    pub(crate) fn stopwatch(&self) -> io::Result<Stopwatch> {
        let started = self.monotonic.now();
        Ok(Stopwatch { from: self.clock()?.now, started, monotonic: self.monotonic.clone() })
    }

    pub(crate) fn confirm_clock(&self, about: Timestamp) -> bool { self.log.confirm_clock(WallTime::from_micros(about.0)) }

    /// Closes the keeper's files, so that the next opening need not ask for them.
    pub(crate) fn close(&self) {
        // The next opening asks for them if this fails.
        let _ = self.run(|log| async move { log.yield_keeper().await });
    }
}

/// Every embedded database is in the one cell that no hosted database may name.
fn scope() -> io::Result<Scope> {
    let named = || {
        Some(Scope {
            cell: CellId::new(LOCAL_CELL)?,
            pool: PoolId::new(DomainId::new("local")?, PoolName::new("main")?),
        })
    };
    named().ok_or_else(|| io::ErrorKind::InvalidInput.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_call_ends_on_the_callers_thread_also_inside_a_runtime() {
        let worker = Worker::start().unwrap();
        assert_eq!(worker.run(|| async { 7 }).unwrap(), 7);
        let outer = Builder::new_current_thread().build().unwrap();
        assert_eq!(outer.block_on(async { worker.run(|| async { tokio::task::yield_now().await; 8 }) }).unwrap(), 8);
        assert!(worker.run(|| async { assert!(std::hint::black_box(false), "the call fails") }).is_err());
        assert_eq!(worker.run(|| async { 9 }).unwrap(), 9);
    }
}
