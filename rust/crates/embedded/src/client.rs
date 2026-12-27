//! The client of one local log, on a runtime of its own.
//!
//! The caller's thread waits for each call, also inside another runtime. The log's own tasks never run there, so a caller that
//! blocks its runtime cannot stop them.
use std::{future::Future, io, sync::{Arc, mpsc}};

use bijection_effects::{Monotonic, Pause, Spawned, Task, Tick, WallTime, Work};
use logkeeper::NodePorts;
use logkeeper_contract::{CellId, Clock as _, DomainId, Key32, PoolId, PoolName, Scope};
use logkeeper_local::{InstallationId, LocalConfig, LocalLog};
use rtdb_history::frame_header::LOCAL_CELL;
use rtdb_value::timestamp::Timestamp;
use tokio::runtime::{Builder, Runtime};

use crate::{images::Roots, site::Medium};

mod client_w33_step;
use client_w33_step::counted_on;

struct Worker {
    runtime: Option<Runtime>,
    /// One thread at a time runs the caller, a call of the log or the tasks that the log left behind.
    #[cfg(feature = "sim")]
    alone: bool,
}

impl Worker {
    fn start() -> io::Result<Self> {
        let runtime = Builder::new_multi_thread().worker_threads(2).thread_name("rtdb-embedded").enable_all().build()?;
        Ok(Self {
            runtime: Some(runtime),
            #[cfg(feature = "sim")]
            alone: false,
        })
    }

    /// A log whose every wait ends by `idle`, so that the same calls take the same turns.
    #[cfg(feature = "sim")]
    fn alone(idle: crate::Idle) -> io::Result<Self> {
        let runtime = Builder::new_current_thread().on_thread_park(move || idle()).enable_all().build()?;
        Ok(Self { runtime: Some(runtime), alone: true })
    }

    fn run<T: Send + 'static, F: Future<Output = T>>(&self, work: impl FnOnce() -> F + Send + 'static) -> io::Result<T> {
        let stopped = || io::Error::other("the log's runtime stopped");
        let runtime = self.runtime.as_ref().ok_or_else(stopped)?;
        #[cfg(feature = "sim")]
        if self.alone {
            // The caller can be inside a runtime, which refuses to block on another one. It waits here for the whole call.
            return std::thread::scope(|scope| {
                let call = std::thread::Builder::new().name("rtdb-embedded".into())
                    .spawn_scoped(scope, move || runtime.block_on(work()))?;
                call.join().map_err(|_| stopped())
            });
        }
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
        if let Some(runtime) = self.runtime.take() { runtime.shutdown_background(); }
    }
}

/// Directory storage keeps the caller's timeline. Its keeper offloads and
/// handover watcher belong to the worker, even when the caller can spawn.
struct DirectoryRuntime {
    timeline: Arc<dyn Monotonic>,
    executor: Arc<dyn Monotonic>,
}

impl Monotonic for DirectoryRuntime {
    fn now(&self) -> Tick { self.timeline.now() }
    fn sleep_until(&self, deadline: Tick) -> Pause<'_> { self.timeline.sleep_until(deadline) }
    fn sleep(&self, duration: std::time::Duration) -> Pause<'_> { self.timeline.sleep(duration) }
    fn yield_now(&self) -> Pause<'_> { self.timeline.yield_now() }
    fn cooperate(&self) -> Pause<'_> { self.timeline.cooperate() }
    fn through_suspend(&self) -> Option<std::time::Duration> { self.timeline.through_suspend() }

    fn offload(&self, work: Work) -> Pause<'_> { self.executor.offload(work) }
    fn spawn(&self, task: Task) -> Result<Spawned, Task> { self.executor.spawn(task) }
    fn parallel(&self) -> bool { self.executor.parallel() }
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
    pub(crate) log: LocalLog,
    monotonic: Arc<dyn Monotonic>,
    // Drop the keeper and its watcher before shutting down their executor.
    worker: Arc<Worker>,
}

#[derive(Clone, Copy)]
pub(crate) enum Opening { Create, Existing }

impl Client {
    pub(crate) fn open(
        medium: &Medium, key: Key32, installation: InstallationId, roots: Arc<Roots>, effects: NodePorts, opening: Opening,
    ) -> io::Result<Self> {
        let worker = Arc::new(match medium {
            #[cfg(feature = "sim")]
            Medium::Memory(_, Some(idle)) => Worker::alone(idle.clone())?,
            _ => Worker::start()?,
        });
        let mut config = LocalConfig::new(key, installation, scope()?);
        config.roots = roots;
        config.ports = effects;
        let (log, monotonic) = match medium {
            Medium::Directory(path) => {
                let path = path.clone();
                worker.run(move || async move {
                    config.ports.monotonic = Arc::new(DirectoryRuntime {
                        timeline: config.ports.monotonic, executor: rtdb_effects::system::monotonic(),
                    });
                    let clock = config.ports.monotonic.clone();
                    let log = match opening {
                        Opening::Create => LocalLog::create(&path, config).await,
                        Opening::Existing => LocalLog::open(&path, config).await,
                    };
                    (log, clock)
                })?
            }
            #[cfg(feature = "sim")]
            Medium::Memory(memory, _) => {
                let memory = memory.clone();
                worker.run(move || async move {
                    if let Some(bound) = config.ports.monotonic.on_current_runtime() {
                        config.ports.monotonic = bound;
                    }
                    let clock = config.ports.monotonic.clone();
                    let log = match opening {
                        Opening::Create => LocalLog::create_memory(&memory, config).await,
                        Opening::Existing => LocalLog::open_memory(&memory, config).await,
                    };
                    (log, clock)
                })?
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

    pub(crate) fn confirm_clock(&self, about: Timestamp) -> io::Result<bool> {
        let at = WallTime::from_micros(about.0);
        self.run(move |log| async move { log.confirm_clock(at).await })?
            .map_err(|error| io::Error::other(format!("the log could not confirm the clock: {error:?}")))
    }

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
    fn directory_keeper_uses_the_supplied_timeline_even_when_it_has_no_executor() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct Clock(Arc<dyn Monotonic>, AtomicUsize);
        impl Monotonic for Clock {
            fn now(&self) -> Tick {
                self.1.fetch_add(1, Ordering::Relaxed);
                self.0.now()
            }
            fn sleep_until(&self, deadline: Tick) -> Pause<'_> { self.0.sleep_until(deadline) }
            fn yield_now(&self) -> Pause<'_> { self.0.yield_now() }
            fn cooperate(&self) -> Pause<'_> { self.0.cooperate() }
            fn through_suspend(&self) -> Option<std::time::Duration> { self.0.through_suspend() }
        }
        let parent = tempfile::tempdir().unwrap();
        let timeline = Arc::new(Clock(rtdb_effects::system::monotonic(), AtomicUsize::new(0)));
        let mut config = crate::EmbeddedConfig::new([1; 16], [2; 32]);
        config.effects.monotonic = timeline.clone();
        let database = crate::EmbeddedDatabase::open_local(parent.path().join("db"), config).unwrap();
        assert!(timeline.1.load(Ordering::Relaxed) > 0);
        drop(database);
    }

    #[test]
    fn keeper_work_outlives_the_runtime_that_created_the_config() {
        let parent = tempfile::tempdir().unwrap();
        let path = parent.path().join("db");
        let outer = Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        let config = outer.block_on(async { crate::EmbeddedConfig::new([1; 16], [2; 32]) });
        assert!(config.effects.monotonic.parallel());
        drop(outer);
        let mut database = crate::EmbeddedDatabase::open_local(&path, config.clone()).unwrap();
        database.checkpoint().unwrap();
        let cut = database.cut().unwrap();
        drop(database);
        let reopened = crate::EmbeddedDatabase::open_local(&path, config).unwrap();
        assert_eq!(reopened.cut().unwrap(), cut);
    }

    #[cfg(feature = "sim")]
    #[test]
    fn simulated_keeper_outlives_the_runtime_that_created_the_config() {
        let simulation = crate::Simulation::over(crate::LocalMemory::new(1, logkeeper_keeper::SimDiskFaults::calm()));
        let outer = Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        let config = outer.block_on(async { crate::EmbeddedConfig::new([1; 16], [2; 32]) });
        assert!(config.effects.monotonic.parallel());
        drop(outer);
        let mut database = crate::EmbeddedDatabase::open_memory(&simulation, config.clone()).unwrap();
        database.checkpoint().unwrap();
        let cut = database.cut().unwrap();
        drop(database);
        let reopened = crate::EmbeddedDatabase::open_memory(&simulation, config).unwrap();
        assert_eq!(reopened.cut().unwrap(), cut);
    }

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
