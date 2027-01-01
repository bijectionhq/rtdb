//! The client of one local log, on the runtime that drives it.
//!
//! The log needs no runtime around its calls, but its writers, its timers and its keeper are tasks that somebody drives. This
//! client is synchronous, so it owns that runtime. The caller's thread waits for each call and never polls it: inside another
//! runtime a yield there would wake only once the caller returned. So a caller that blocks its runtime stops nothing here.
use std::{future::Future, io, path::PathBuf, sync::{Arc, mpsc}};

use bijection_effects::{Key32, Monotonic, Pause, Spawned, Task, Tick, WallTime, Work};
use logkeeper::LogBackend as _;
use logkeeper_local::{LocalConfig, LocalError, LocalLog};
use rtdb_value::timestamp::Timestamp;
use tokio::runtime::{Builder, Runtime};

use crate::{InstallationId, Medium};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod client_w33_step;
use client_w33_step::counted_on;

/// The synchronous API can be called from inside another runtime. Dispatch
/// through the log's own blocking port so that waiting never nests block_on.
struct Worker {
    executor: Arc<dyn Monotonic>,
    runtime: Option<Runtime>,
    #[cfg(feature = "sim")]
    stepped: Option<SteppedWorker>,
}

#[cfg(feature = "sim")]
type SteppedJob = Box<dyn FnOnce(&Runtime) + Send>;

#[cfg(feature = "sim")]
struct SteppedWorker {
    tx: Option<mpsc::Sender<SteppedJob>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

#[cfg(feature = "sim")]
impl SteppedWorker {
    fn start(idle: crate::Idle) -> io::Result<Self> {
        let (tx, rx) = mpsc::channel::<SteppedJob>();
        let (ready_tx, ready_rx) = mpsc::sync_channel::<io::Result<()>>(1);
        let thread = std::thread::Builder::new()
            .name("rtdb-embedded-sim".into())
            .spawn(move || drive(idle, ready_tx, rx))?;
        ready_rx.recv().map_err(|_| io::Error::other("the stepped log thread stopped"))??;
        Ok(Self { tx: Some(tx), thread: Some(thread) })
    }

    /// Runs the call on the one stepped thread, so that every call stays on the same timeline without a blocking task of its own.
    fn run<T: Send + 'static, F: Future<Output = T> + Send + 'static>(
        &self, work: impl FnOnce() -> F + Send + 'static,
    ) -> io::Result<T> {
        let (reply, answer) = mpsc::sync_channel(1);
        let job: SteppedJob = Box::new(move |runtime: &Runtime| {
            let _ = reply.send(runtime.block_on(work()));
        });
        self.tx.as_ref().ok_or_else(stopped)?.send(job).map_err(|_| stopped())?;
        answer.recv().map_err(|_| stopped())
    }
}

/// The life of the stepped thread: it tells whether its runtime stands, then runs each job on it until the last sender is gone.
#[cfg(feature = "sim")]
fn drive(idle: crate::Idle, ready: mpsc::SyncSender<io::Result<()>>, jobs: mpsc::Receiver<SteppedJob>) {
    let built = Builder::new_current_thread().on_thread_park(move || idle()).enable_all().build();
    let (runtime, told) = client_w33_step::reported(built);
    let _ = ready.send(told);
    let Some(runtime) = runtime else { return };
    while let Ok(job) = jobs.recv() {
        job(&runtime);
    }
    runtime.shutdown_background();
}

#[cfg(feature = "sim")]
impl Drop for SteppedWorker {
    fn drop(&mut self) {
        self.tx.take();
        if let Some(thread) = self.thread.take()
            && std::thread::current().id() != thread.thread().id()
        {
            let _ = thread.join();
        }
    }
}

fn stopped() -> io::Error {
    io::Error::other("the log's runtime stopped")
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
        #[cfg(target_arch = "wasm32")]
        let runtime = Builder::new_current_thread().enable_all().build()?;
        #[cfg(not(target_arch = "wasm32"))]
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
        worker.stepped = Some(SteppedWorker::start(idle)?);
        Ok(worker)
    }

    /// Poll a read-only future once inline under the worker runtime context when
    /// running outside deterministic stepped simulation. Avoids allocating a
    /// tokio task, sync_channel, and cross-thread wakeup when the future completes
    /// synchronously (e.g. local head-register reads).
    fn try_run_inline<T, F: Future<Output = T>>(&self, work: impl FnOnce() -> F) -> Option<T> {
        #[cfg(feature = "sim")]
        if self.stepped.is_some() {
            return None;
        }
        let runtime = self.runtime.as_ref()?;
        let _entered = runtime.enter();
        let fut = std::pin::pin!(work());
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        match fut.poll(&mut cx) {
            std::task::Poll::Ready(value) => Some(value),
            std::task::Poll::Pending => None,
        }
    }

    fn run<T: Send + 'static, F: Future<Output = T> + Send + 'static>(
        &self, work: impl FnOnce() -> F + Send + 'static,
    ) -> io::Result<T> {
        #[cfg(target_arch = "wasm32")]
        {
            return Ok(self.runtime.as_ref().ok_or_else(stopped)?.block_on(work()));
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            #[cfg(feature = "sim")]
            if let Some(stepped) = &self.stepped {
                return stepped.run(work);
            }
            let handle = self.runtime.as_ref().ok_or_else(stopped)?.handle().clone();
            let (reply, answer) = mpsc::sync_channel(1);
            // Spawn directly onto the worker's async runtime to avoid waking a
            // blocking-pool thread and creating a nested block_on parker per call.
            // A panic drops `reply`, closing the channel and returning Err.
            handle.spawn(async move {
                let _ = reply.send(work().await);
            });
            answer.recv().map_err(|_| stopped())
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        #[cfg(feature = "sim")]
        self.stepped.take();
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

/// The log as the store answered it, and the timeline that it goes by.
type Opened = (Result<LocalLog, LocalError>, Arc<dyn Monotonic>);

fn open_directory(worker: &Worker, path: PathBuf, mut config: LocalConfig, opening: Opening) -> io::Result<Opened> {
    let executor = worker.executor.clone();
    worker.run(move || async move {
        config.ports.monotonic = Arc::new(DirectoryRuntime { timeline: config.ports.monotonic, executor });
        let clock = config.ports.monotonic.clone();
        let log = match opening {
            Opening::Create => LocalLog::create(&path, config).await,
            Opening::Existing => LocalLog::open(&path, config).await,
        };
        (log, clock)
    })
}

/// A simulated log keeps the timeline of its simulation, bound to the runtime that drives it.
#[cfg(feature = "sim")]
fn open_memory(
    worker: &Worker, memory: logkeeper_local::LocalMemory, mut config: LocalConfig, opening: Opening,
) -> io::Result<Opened> {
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
    })
}

impl Client {
    pub fn open(
        medium: &Medium, key: Key32, installation: InstallationId, effects: rtdb_effects::Effects, opening: Opening,
    ) -> io::Result<Self> {
        let worker = Arc::new(Worker::for_medium(medium)?);
        // The embedded cluster is reserved and cannot name a hosted database.
        let group = crate::group("rtdb-embedded", installation, "main").ok_or(io::ErrorKind::InvalidInput)?;
        let config = crate::config(key, group, &effects);
        let (log, monotonic) = match medium {
            Medium::Directory(path) => open_directory(&worker, path.clone(), config, opening)?,
            #[cfg(feature = "sim")]
            Medium::Memory(memory, _) => open_memory(&worker, logkeeper_local::LocalMemory::on(memory.0.clone()), config, opening)?,
        };
        let log = log.map_err(unopened)?;
        Ok(Self { worker, log, monotonic })
    }

    /// Runs one call of the log and waits for it.
    pub(crate) fn run<T: Send + 'static, F: Future<Output = T> + Send + 'static>(
        &self, work: impl FnOnce(LocalLog) -> F + Send + 'static,
    ) -> io::Result<T> {
        let log = self.log.clone();
        self.worker.run(move || work(log))
    }

    pub fn backend(&self) -> impl rtdb_log::RtdbLog + use<> {
        rtdb_log::Adapter::bind(self.log.clone())
    }

    pub fn adapter(&self) -> rtdb_log::Adapter {
        rtdb_log::Adapter::bind(self.log.clone())
    }

    pub fn check_state(&self, probe: &rtdb_log::StateProbe) -> io::Result<Result<Option<rtdb_log::State>, rtdb_log::StorageRefusal>> {
        if let Some(result) = self.worker.try_run_inline(|| probe.state()) {
            return Ok(result);
        }
        let probe = probe.clone();
        self.worker.run(move || async move { probe.state().await })
    }

    pub fn clock_and_state(
        &self, probe: &rtdb_log::StateProbe,
    ) -> io::Result<(ClockReading, Result<Option<rtdb_log::State>, rtdb_log::StorageRefusal>)> {
        if let Some((time, withheld, state)) = self.worker.try_run_inline(|| async {
            let time = self.log.trusted_time().await;
            let withheld = self.log.withheld_clock();
            let state = probe.state().await;
            (time, withheld, state)
        }) {
            let now = i64::try_from(time.map_err(io::Error::other)?.bound_us).map_err(io::Error::other)?;
            return Ok((ClockReading { now: Timestamp(now), withheld: withheld.map(|at| Timestamp(at.as_micros())) }, state));
        }
        let probe = probe.clone();
        let (time, withheld, state) = self.run(move |log| async move {
            let time = log.trusted_time().await;
            let withheld = log.withheld_clock();
            let state = probe.state().await;
            (time, withheld, state)
        })?;
        let now = i64::try_from(time.map_err(io::Error::other)?.bound_us).map_err(io::Error::other)?;
        Ok((ClockReading { now: Timestamp(now), withheld: withheld.map(|at| Timestamp(at.as_micros())) }, state))
    }

    pub fn execute<T: Send + 'static, F: Future<Output = T> + Send + 'static>(
        &self, work: impl FnOnce(rtdb_log::Adapter) -> F + Send + 'static,
    ) -> io::Result<T> {
        self.run(move |log| work(rtdb_log::Adapter::bind(log)))
    }

    pub fn clock(&self) -> io::Result<ClockReading> {
        if let Some((time, withheld)) = self.worker.try_run_inline(|| async {
            (self.log.trusted_time().await, self.log.withheld_clock())
        }) {
            let now = i64::try_from(time.map_err(io::Error::other)?.bound_us).map_err(io::Error::other)?;
            return Ok(ClockReading { now: Timestamp(now), withheld: withheld.map(|at| Timestamp(at.as_micros())) });
        }
        let (time, withheld) = self.run(|log| async move { (log.trusted_time().await, log.withheld_clock()) })?;
        let now = i64::try_from(time.map_err(io::Error::other)?.bound_us).map_err(io::Error::other)?;
        Ok(ClockReading { now: Timestamp(now), withheld: withheld.map(|at| Timestamp(at.as_micros())) })
    }

    /// Reads the keeper clock and runs one adapter check inside a single
    /// cross-runtime dispatch on the local log.
    pub fn clock_with<T: Send + 'static, F: Future<Output = T> + Send + 'static>(
        &self, work: impl FnOnce(rtdb_log::Adapter) -> F + Send + 'static,
    ) -> io::Result<(ClockReading, T)> {
        let (time, withheld, extra) = self.run(move |log| async move {
            let time = log.trusted_time().await;
            let withheld = log.withheld_clock();
            let extra = work(rtdb_log::Adapter::bind(log)).await;
            (time, withheld, extra)
        })?;
        let now = i64::try_from(time.map_err(io::Error::other)?.bound_us).map_err(io::Error::other)?;
        Ok((ClockReading { now: Timestamp(now), withheld: withheld.map(|at| Timestamp(at.as_micros())) }, extra))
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

    #[test]
    fn an_inline_call_answers_only_from_its_first_poll_and_is_dropped_otherwise() {
        let worker = Worker::start().unwrap();
        let runtime = worker.runtime.as_ref().unwrap().handle().id();
        assert_eq!(worker.try_run_inline(|| async { tokio::runtime::Handle::current().id() }), Some(runtime));
        let held = Arc::new(());
        let kept = held.clone();
        let unfinished = worker.try_run_inline(move || async move {
            std::future::pending::<()>().await;
            drop(kept);
        });
        assert!(unfinished.is_none());
        assert_eq!(Arc::strong_count(&held), 1);
        assert_eq!(worker.run(|| async { 7 }).unwrap(), 7);
    }

    #[cfg(feature = "sim")]
    #[test]
    fn a_stepped_worker_runs_every_call_on_its_own_thread_and_none_inline() {
        let worker = Worker::alone(Arc::new(|| ())).unwrap();
        assert_eq!(worker.try_run_inline(|| async { 7 }), None);
        let first = worker.run(|| async { std::thread::current().id() }).unwrap();
        assert_ne!(first, std::thread::current().id());
        assert_eq!(worker.run(|| async { std::thread::current().id() }).unwrap(), first);
    }
}
