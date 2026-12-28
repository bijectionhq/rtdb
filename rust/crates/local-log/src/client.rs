//! The client of one local log, on the runtime that drives it.
//!
//! The log needs no runtime around its calls, but its writers, its timers and its keeper are tasks that somebody drives. This
//! crate is synchronous, so it owns that runtime. The caller's thread waits for each call and never polls it: inside another
//! runtime a yield there would wake only once the caller returned. So a caller that blocks its runtime stops nothing here.
use std::{future::Future, io, sync::{Arc, mpsc}};

use bijection_effects::{Monotonic, Pause, Spawned, Task, Tick, WallTime, Work};
use logkeeper::{Clock as _, ClusterId, GroupId, GroupRef, OwnerGroup};
use logkeeper_local::{Key32, LocalConfig, LocalError, LocalLog};
use crate::InstallationId;
use rtdb_value::timestamp::Timestamp;
use tokio::runtime::{Builder, Runtime};

use crate::Medium;

mod client_w33_step;
use client_w33_step::counted_on;

/// The synchronous API can be called from inside another runtime. Dispatch
/// through the log's own blocking port so that waiting never nests block_on.
struct Worker {
    executor: Arc<dyn Monotonic>,
    runtime: Option<Runtime>,
    #[cfg(feature = "sim")]
    stepped: Option<Arc<Runtime>>,
}

impl Worker {
    fn for_medium(medium: &Medium) -> io::Result<Self> {
        match medium {
            #[cfg(feature = "sim")]
            Medium::Memory(_, idle) => match idle {
                Some(idle) => Self::alone(idle.clone()),
                None => Self::start(),
            },
            _ => Self::start(),
        }
    }

    fn start() -> io::Result<Self> {
        let runtime = Builder::new_multi_thread().worker_threads(2).thread_name("rtdb-embedded").enable_all().build()?;
        let executor = {
            let _entered = runtime.enter();
            rtdb_effects::system::monotonic()
        };
        Ok(Self {
            runtime: Some(runtime),
            executor,
            #[cfg(feature = "sim")]
            stepped: None,
        })
    }

    /// The dispatch port only drives the call. All keeper tasks and idle
    /// advances stay on the same single-thread timeline between calls.
    #[cfg(feature = "sim")]
    fn alone(idle: crate::Idle) -> io::Result<Self> {
        let mut worker = Self::start()?;
        let stepped = Builder::new_current_thread().on_thread_park(move || idle()).enable_all().build()?;
        worker.stepped = Some(Arc::new(stepped));
        Ok(worker)
    }

    fn run<T: Send + 'static, F: Future<Output = T>>(&self, work: impl FnOnce() -> F + Send + 'static) -> io::Result<T> {
        let stopped = || io::Error::other("the log's runtime stopped");
        let handle = self.runtime.as_ref().ok_or_else(stopped)?.handle().clone();
        #[cfg(feature = "sim")]
        let stepped = self.stepped.clone();
        let (reply, answer) = mpsc::sync_channel(1);
        // Submission is synchronous. The reply channel joins the work even
        // when this caller cannot poll a future. A panic closes the channel.
        drop(self.executor.offload(Box::new(move || {
            #[cfg(feature = "sim")]
            if let Some(runtime) = stepped {
                let result = runtime.block_on(work());
                drop(runtime);
                let _ = reply.send(result);
                return;
            }
            let _ = reply.send(handle.block_on(work()));
        })));
        answer.recv().map_err(|_| stopped())
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        #[cfg(feature = "sim")]
        if let Some(runtime) = self.stepped.take().and_then(Arc::into_inner) { runtime.shutdown_background(); }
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
pub struct Stopwatch {
    from: Timestamp,
    started: Tick,
    monotonic: Arc<dyn Monotonic>,
}

impl Stopwatch {
    pub fn now(&self) -> Timestamp {
        let elapsed = self.monotonic.now().saturating_duration_since(self.started);
        Timestamp(counted_on(self.from.0, elapsed.as_micros()))
    }
}

/// Calls the local log from a thread of the caller.
#[derive(Clone)]
pub struct Client {
    pub(crate) log: LocalLog,
    monotonic: Arc<dyn Monotonic>,
    // Drop the keeper and its watcher before shutting down their executor.
    worker: Arc<Worker>,
}

#[derive(Clone, Copy)]
pub enum Opening { Create, Existing }

impl Client {
    pub fn open(
        medium: &Medium, key: Key32, installation: InstallationId, effects: rtdb_effects::Effects, opening: Opening,
    ) -> io::Result<Self> {
        let worker = Arc::new(Worker::for_medium(medium)?);
        let mut config = LocalConfig::new(key, group(installation)?);
        config.ports = logkeeper::NodePorts {
            monotonic: effects.monotonic().clone(), entropy: effects.entropy().clone(), wall: effects.wall().clone(),
        };
        let (log, monotonic) = match medium {
            Medium::Directory(path) => {
                let path = path.clone();
                let executor = worker.executor.clone();
                worker.run(move || async move {
                    config.ports.monotonic = Arc::new(DirectoryRuntime {
                        timeline: config.ports.monotonic, executor,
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
                let memory = logkeeper_local::LocalMemory::on(memory.0.clone());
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
        let log = log.map_err(unopened)?;
        Ok(Self { worker, log, monotonic })
    }

    /// Runs one call of the log and waits for it.
    pub(crate) fn run<T: Send + 'static, F: Future<Output = T>>(
        &self, work: impl FnOnce(LocalLog) -> F + Send + 'static,
    ) -> io::Result<T> {
        let log = self.log.clone();
        self.worker.run(move || work(log))
    }

    pub fn backend(&self) -> impl rtdb_log::RtdbLog + use<> {
        rtdb_log::Adapter::bind(self.log.clone(), 0)
    }

    pub fn execute<T: Send + 'static, F: Future<Output = T>>(
        &self, work: impl FnOnce(rtdb_log::Adapter) -> F + Send + 'static,
    ) -> io::Result<T> {
        self.run(move |log| work(rtdb_log::Adapter::bind(log, 0)))
    }

    pub fn clock(&self) -> io::Result<ClockReading> {
        let (signed, withheld) = self.run(|log| async move {
            let signed = log.witness(log.group_ref()).await;
            (signed, log.withheld_clock())
        })?;
        let time = signed.map_err(io::Error::other)?.time;
        Ok(ClockReading { now: Timestamp(time.lo), withheld: withheld.map(|at| Timestamp(at.as_micros())) })
    }

    pub fn stopwatch(&self) -> io::Result<Stopwatch> {
        let started = self.monotonic.now();
        Ok(Stopwatch { from: self.clock()?.now, started, monotonic: self.monotonic.clone() })
    }

    pub fn confirm_clock(&self, about: Timestamp) -> io::Result<bool> {
        let at = WallTime::from_micros(about.0);
        self.run(move |log| async move { log.confirm_clock(at).await })?
            .map_err(|error| io::Error::other(format!("the log could not confirm the clock: {error:?}")))
    }

    /// Closes the keeper's files, so that the next opening need not ask for them.
    pub fn close(&self) {
        // The next opening asks for them if this fails.
        let _ = self.run(|log| async move { log.yield_keeper().await });
    }
}

/// A full disk keeps its kind, as the host can free space and open again.
fn unopened(error: LocalError) -> io::Error {
    let kind = if matches!(error, LocalError::NoSpace { .. }) { io::ErrorKind::StorageFull } else { io::ErrorKind::Other };
    io::Error::new(kind, error)
}

/// The log of every embedded database is in the one cluster that no hosted database may name.
fn group(installation: InstallationId) -> io::Result<GroupRef> {
    let named = || {
        Some(GroupRef {
            cluster: ClusterId::new("rtdb-embedded")?,
            owner: GroupId::new(installation.0, OwnerGroup::new("main")?),
        })
    };
    named().ok_or_else(|| io::ErrorKind::InvalidInput.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn directory_tasks_run_on_the_worker_even_outside_the_callers_runtime() {
        let worker = Worker::start().unwrap();
        let clock = DirectoryRuntime {
            timeline: rtdb_effects::system::monotonic(),
            executor: worker.executor.clone(),
        };
        let (done, answer) = mpsc::sync_channel(1);
        let _task = clock.spawn(Box::pin(async move {
            done.send(tokio::runtime::Handle::current().id()).unwrap();
        })).ok().unwrap();
        assert_eq!(answer.recv().unwrap(), worker.runtime.as_ref().unwrap().handle().id());
    }

    #[test]
    fn only_a_full_disk_is_told_as_one() {
        let full = unopened(LocalError::NoSpace { required: 2, available: 1 });
        assert_eq!(full.kind(), io::ErrorKind::StorageFull);
        assert!(full.to_string().contains("1 too few"), "{full}");
        assert_eq!(unopened(LocalError::KeeperHeld).kind(), io::ErrorKind::Other);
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
