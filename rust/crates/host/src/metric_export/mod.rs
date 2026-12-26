mod otlp;
#[cfg(feature = "cloudwatch")]
mod cloudwatch;
#[cfg(any(feature = "cloudwatch", test))]
mod points;

use std::{sync::Arc, time::Duration};
use futures::{FutureExt, StreamExt, future::BoxFuture, stream::FuturesUnordered};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use logkeeper_contract::effects::{Monotonic, Tick, WallClock};
use rtdb_effects::Effects;
use rtdb_effects::actor::{Desk, Sources, drive_exclusive};
use rtdb_net::Network;
use crate::metrics::{MetricRegistration, MetricScope, ObservedSeries, Registry};
use rtdb_observe::{CatalogMetric, CatalogMetrics};
use rtdb_value::error::{Anomaly, Result};
use tokio_util::sync::CancellationToken;
use crate::config::ModuleSettings;
use stepping::{Stepping, SteppingAct, SteppingEvent, SteppingSource};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stepping;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod export_step;

/// The incident lines of the process's log ([`crate::logging::incident_lines`]). Every process that exports metrics reports
/// it, so an incident reaches an operator whatever part of the process found it.
const INCIDENT_LINES_TOTAL: &str = "rtdb_incident_lines_total";

/// The records of the logs that hold a change which no operation explains, by the kind of the change.
const UNEXPLAINED_CHANGES_TOTAL: &str = "rtdb_unexplained_changes_total";

fn incident_series() -> Vec<ObservedSeries> {
    let lines = ObservedSeries { name: INCIDENT_LINES_TOTAL, tags: Default::default() };
    let kinds = rtdb_tx::unexplained::totals().map(|(kind, _)| ObservedSeries {
        name: UNEXPLAINED_CHANGES_TOTAL, tags: std::collections::BTreeMap::from([("kind".into(), kind.into())]),
    });
    [lines].into_iter().chain(kinds).collect()
}

pub(crate) enum Role { Node, Follower, AnalyticalReader, Worker, Control }
impl Role {
    fn name(&self) -> &'static str {
        match self {
            Self::Node => "node",
            Self::Follower => "follower",
            Self::AnalyticalReader => "analytical_reader",
            Self::Worker => "worker",
            Self::Control => "control",
        }
    }
}

pub(crate) struct Process {
    pub(crate) instance: String,
    role: Role,
    cell: String,
    pool: String,
}
impl Process {
    pub(crate) fn placed(role: Role, identity: &rtdb_identity::NodeIdentity) -> Self {
        let scope = identity.scope();
        Self { instance: identity.node().to_string(), role, cell: scope.cell.to_string(), pool: scope.pool().to_owned() }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn fixture(role: Role, instance: &str) -> Self {
        Self { instance: instance.into(), role, cell: "test".into(), pool: "test".into() }
    }
}

const STEP_DURATION: Duration = Duration::from_secs(60);

#[async_trait::async_trait]
trait MetricPublisher: Send + Sync {
    async fn publish(&self, metrics: &[CatalogMetric], timestamp: i64) -> Result<()>;
}
struct Publisher { value: Arc<dyn MetricPublisher>, next: Tick, busy: bool, last_published_step: i64 }
type Publications = FuturesUnordered<BoxFuture<'static, Published>>;

#[derive(Clone)]
pub struct MetricExportHandle { stop: CancellationToken }
impl MetricExportHandle {
    /// Requests the bounded shutdown drain; its owner must still await `MetricsExporter::run`.
    pub fn close(&self) { self.stop.cancel(); }
}

pub struct MetricsExporter {
    monotonic: Arc<dyn Monotonic>,
    origin: Tick,
    wall: Arc<dyn WallClock>,
    handle: MetricExportHandle, metrics: Arc<dyn CatalogMetrics>, publishers: Vec<Publisher>,
    cumulative: Vec<otlp::Publisher>,
    _incidents: Option<MetricRegistration>,
    _reservation: Arc<MemoryReservation>,
}
impl MetricsExporter {
    /// Initializes configured clients without starting a task; the server owns and joins `run`.
    pub(crate) fn open(
        modules: &[ModuleSettings],
        cloudwatch: Option<&rtdb_outbound::AwsScope>,
        metrics: Arc<Registry>,
        process: Process,
        effects: &Effects,
        network: &Arc<dyn Network>,
    ) -> Result<Option<(MetricExportHandle, Self)>> {
        let memory = metrics.memory();
        let monotonic = Arc::clone(effects.monotonic());
        let wall = Arc::clone(effects.wall());
        if !export_step::exports(modules.len()) { return Ok(None); }
        let reservation = memory.reserve(export_step::reserved_bytes(modules.len())
            .ok_or_else(|| invalid("Metric publisher allocation size overflow"))?)?;
        let incidents = metrics.register_observed_counters(
            incident_series(),
            Arc::new(|| [crate::logging::incident_lines()].into_iter()
                .chain(rtdb_tx::unexplained::totals().map(|(_, total)| total)).collect()),
            MetricScope::Process,
        )?;
        let origin = monotonic.now();
        let mut publishers = Vec::with_capacity(modules.len());
        let mut cumulative = Vec::new();
        for (index, module) in modules.iter().enumerate() {
            let value = match module {
                ModuleSettings::CloudWatch { namespace } => open_cloudwatch(namespace, memory, cloudwatch)?,
                ModuleSettings::Otlp(settings) => {
                    let endpoint = settings.endpoint();
                    let lease = memory.reserve(stream_bytes(endpoint.url.len(), &metrics, &process)?)?;
                    let export = rtdb_outbound::binding::bind(endpoint, network, memory)?;
                    cumulative.push(otlp::Publisher::new(export, settings.interval(), &process, &metrics, index,
                        crate::metrics::trace::nanos(wall.now()), lease)?);
                    continue;
                }
            };
            let random = effects.entropy().draw_u64().map_err(rtdb_effects::entropy_failed)?;
            let delay = Duration::from_millis(export_step::first_delay_ms(random));
            publishers.push(Publisher { value, next: monotonic.now().saturating_add(delay), busy: false, last_published_step: 0 });
        }
        let handle = MetricExportHandle { stop: CancellationToken::new() };
        Ok(Some((handle.clone(), Self { handle, metrics, publishers, cumulative, monotonic, origin, wall, _incidents: Some(incidents), _reservation: reservation })))
    }

    fn step_ms(&self) -> i64 {
        export_step::elapsed_ms(self.monotonic.now().saturating_duration_since(self.origin).as_millis())
    }

    /// Drives rollover and publication until the handle closes, then joins sends and exports the final partial step.
    pub async fn run(mut self) {
        let streams = std::mem::take(&mut self.cumulative);
        let metrics = self.metrics.clone();
        let clock = self.monotonic.clone();
        let wall = self.wall.clone();
        let stop = self.handle.stop.clone();
        let cumulative = futures::future::join_all(streams.into_iter().map(|stream|
            stream.run(metrics.clone(), clock.clone(), wall.clone(), stop.clone())
        ));
        tokio::join!(self.run_steps(), cumulative);
    }

    /// Runs until `cancellation`, then drains as [`Self::run`] does.
    pub(crate) async fn run_until(self, cancellation: CancellationToken) {
        let handle = self.handle.clone();
        let run = self.run();
        tokio::pin!(run);
        tokio::select! {
            biased;
            () = &mut run => {}
            () = cancellation.cancelled() => {
                handle.close();
                run.await;
            }
        }
    }

    async fn run_steps(&mut self) {
        if !export_step::exports(self.publishers.len()) { return; }
        let mut close = CloseLimit { handle: self.handle.clone(), monotonic: Arc::clone(&self.monotonic), until: None };
        let next_roll = self.monotonic.now().saturating_add(STEP_DURATION + Duration::from_millis(1));
        let mut desk = StepDesk { exporter: self, running: Publications::new(), next_roll, rolled: None };
        drive_exclusive(Stepping::Exporting, &mut desk, &mut close).await;
    }
}

type Published = (usize, Result<()>);

enum StepNews {
    Told(SteppingEvent),
    Published(Published),
}

/// The destinations and the publications that run.
struct StepDesk<'a> {
    exporter: &'a mut MetricsExporter,
    running: Publications,
    next_roll: Tick,
    /// The step that the last roll ended at.
    rolled: Option<i64>,
}

#[allow(clippy::indexing_slicing, reason = "Every index comes from the list of destinations, which never changes while the desk holds it.")]
impl StepDesk<'_> {
    fn start(&self, index: usize) {
        let MetricsExporter { publishers, metrics, monotonic, wall, .. } = &*self.exporter;
        self.running.push(publish(index, Arc::clone(&publishers[index].value), Arc::clone(metrics), Arc::clone(monotonic), Arc::clone(wall)));
    }

    fn ended(&mut self, (index, result): Published) {
        self.exporter.publishers[index].busy = false;
        report(result);
    }

    async fn join(&mut self) {
        while let Some(published) = self.running.next().await { self.ended(published); }
    }

    fn roll(&mut self) {
        let now = self.exporter.monotonic.now();
        while self.next_roll <= now { self.next_roll = self.next_roll.saturating_add(STEP_DURATION); }
        let now_ms = self.exporter.step_ms();
        self.exporter.metrics.roll_step(now_ms, false);
        self.rolled = Some(export_step::step_of(now_ms));
    }

    fn publish_due(&mut self) {
        let now = self.exporter.monotonic.now();
        let current_step = export_step::step_of(self.exporter.step_ms());
        for index in 0..self.exporter.publishers.len() {
            if self.takes_turn(index, now, current_step) { self.start(index); }
        }
    }

    /// Moves the next turn of a destination past `now`, and says whether it samples the step now.
    fn takes_turn(&mut self, index: usize, now: Tick, step: i64) -> bool {
        let publisher = &mut self.exporter.publishers[index];
        let samples = export_step::samples_now(publisher.next <= now, publisher.busy);
        while publisher.next <= now { publisher.next = publisher.next.saturating_add(STEP_DURATION); }
        if samples {
            publisher.busy = true;
            publisher.last_published_step = step;
        }
        samples
    }

    /// A destination that samples now takes the rolled step with it, so only the idle ones still owe it.
    async fn finish_step(&mut self) {
        let owing: Vec<_> = self.exporter.publishers.iter().enumerate()
            .filter(|(_, publisher)| export_step::owes_step(publisher.busy, self.rolled, publisher.last_published_step))
            .map(|(index, _)| index).collect();
        self.join().await;
        for index in owing { self.start(index); }
        self.join().await;
    }

    async fn close_registry(&mut self) {
        self.exporter.metrics.roll_step(self.exporter.step_ms(), true);
        for index in 0..self.exporter.publishers.len() { self.start(index); }
        self.join().await;
    }
}

/// Tells of the event at the instant, or never where there is none.
async fn told_at(monotonic: &Arc<dyn Monotonic>, at: Option<Tick>, event: SteppingEvent) -> StepNews {
    match at {
        Some(at) => monotonic.sleep_until(at).await,
        None => std::future::pending().await,
    }
    StepNews::Told(event)
}

impl Sources<Stepping, StepNews> for StepDesk<'_> {
    fn sources(&mut self, _: &Stepping) -> Vec<(SteppingSource, BoxFuture<'_, StepNews>)> {
        let monotonic = &self.exporter.monotonic;
        let next_publish = self.exporter.publishers.iter().map(|publisher| publisher.next).min();
        let next_roll = self.next_roll;
        let running = &mut self.running;
        vec![
            (SteppingSource::Roll, told_at(monotonic, Some(next_roll), SteppingEvent::RollDue).boxed()),
            (SteppingSource::Published, async move {
                match running.next().await {
                    Some(published) => StepNews::Published(published),
                    None => std::future::pending().await,
                }
            }.boxed()),
            (SteppingSource::Due, told_at(monotonic, next_publish, SteppingEvent::PublicationDue).boxed()),
        ]
    }
}

impl Desk<Stepping, StepNews> for StepDesk<'_> {
    fn hear(&mut self, news: StepNews) -> SteppingEvent {
        match news {
            StepNews::Told(event) => {
                if event == SteppingEvent::Deadline { ::tracing::warn!("Metric export drain timed out"); }
                event
            }
            StepNews::Published(published) => {
                self.ended(published);
                SteppingEvent::Published
            }
        }
    }

    async fn carry_out(&mut self, act: SteppingAct) -> SteppingEvent {
        match act {
            SteppingAct::Roll => self.roll(),
            SteppingAct::Publish => self.publish_due(),
            SteppingAct::FinishStep => self.finish_step().await,
            SteppingAct::CloseRegistry => self.close_registry().await,
        }
        SteppingEvent::Done
    }
}

/// The request to close, and the time that the close then has.
struct CloseLimit {
    handle: MetricExportHandle,
    monotonic: Arc<dyn Monotonic>,
    until: Option<Tick>,
}

impl CloseLimit {
    /// It ends before the process gives up on its components (`driver::STOP_WITHIN`).
    const DRAIN: Duration = Duration::from_secs(5);
}

impl Sources<Stepping, StepNews> for CloseLimit {
    fn sources(&mut self, core: &Stepping) -> Vec<(SteppingSource, BoxFuture<'_, StepNews>)> {
        if !core.is_closing() {
            return vec![(SteppingSource::Close, self.handle.stop.cancelled().map(|()| StepNews::Told(SteppingEvent::Close)).boxed())];
        }
        let until = *self.until.get_or_insert_with(|| self.monotonic.now().saturating_add(Self::DRAIN));
        vec![(SteppingSource::Deadline, told_at(&self.monotonic, Some(until), SteppingEvent::Deadline).boxed())]
    }
}
impl Drop for MetricsExporter { fn drop(&mut self) { self.handle.close(); } }

/// The bytes to reserve for the stream to an endpoint whose address has `url` bytes.
fn stream_bytes(url: usize, metrics: &Registry, process: &Process) -> Result<usize> {
    let names = [metrics.node_id().len(), process.instance.len(), process.cell.len(), process.pool.len()];
    export_step::stream_bytes(names.into_iter().fold(Some(url), export_step::lengthened)).ok_or_else(crate::metrics::overflow)
}

/// A CloudWatch module publishes only through the AWS use its process's providers bound for it.
fn open_cloudwatch(
    namespace: &str,
    memory: &Arc<MemoryBudget>,
    scope: Option<&rtdb_outbound::AwsScope>,
) -> Result<Arc<dyn MetricPublisher>> {
    #[cfg(feature = "cloudwatch")]
    {
        let scope = scope.ok_or_else(|| invalid("A CloudWatch module is missing its bound AWS use"))?;
        Ok(Arc::new(cloudwatch::CloudWatch::open(namespace, Arc::clone(memory), scope)?))
    }
    #[cfg(not(feature = "cloudwatch"))]
    {
        let _ = (namespace, memory, scope);
        Err(Anomaly::from_code(crate::errors::CLOUDWATCH_NOT_COMPILED, "CloudWatch metrics require the cloudwatch server feature"))
    }
}

fn publish(
    index: usize,
    publisher: Arc<dyn MetricPublisher>,
    metrics: Arc<dyn CatalogMetrics>,
    monotonic: Arc<dyn Monotonic>,
    wall: Arc<dyn WallClock>,
) -> BoxFuture<'static, (usize, Result<()>)> {
    async move {
        let deadline = monotonic.now().saturating_add(Duration::from_secs(60));
        let work = async { let rows = metrics.sample_step().await?; publisher.publish(rows.rows(), wall.now().as_millis()).await };
        let result = tokio::select! {
            biased;
            res = work => res,
            _ = monotonic.sleep_until(deadline) => Err(invalid("Metric publication deadline expired")),
        };
        (index, result)
    }.boxed()
}
fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly { Anomaly::from_code(crate::errors::METRICS_EXPORT, message) }
fn report(result: Result<()>) { if let Err(error) = result { ::tracing::warn!(code = %error.code.name, "Metric export failed"); } }

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
    use rtdb_observe::{CatalogRows, ExecutionError, ExecutionObserver};
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Sink { samples: std::sync::Mutex<Vec<f64>> }
    #[async_trait::async_trait]
    impl MetricPublisher for Sink {
        async fn publish(&self, metrics: &[CatalogMetric], _: i64) -> Result<()> {
            for metric in metrics { if let CatalogMetric::Counter { name, count, .. } = metric { if name == "tx.error" { self.samples.lock().unwrap().push(*count); } } }
            Ok(())
        }
    }
    #[cfg(not(feature = "cloudwatch"))]
    #[test]
    fn configured_cloudwatch_requires_its_compiled_backend() {
        let det = DeterministicEffects::new(Seed(21), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        det.block_on(async move {
            let memory = MemoryBudget::new(1 << 22);
            let registry = crate::metrics::Registry::new("fixture", Arc::clone(&memory), Arc::clone(effects.monotonic())).unwrap();
            let result = MetricsExporter::open(
                &[ModuleSettings::CloudWatch { namespace: "fixture".into() }],
                None,
                registry, Process::fixture(Role::Node, "fixture"), &effects,
                &(Arc::new(rtdb_net::MemoryNetwork::new(effects.monotonic().clone())) as Arc<dyn Network>),
            );
            assert!(matches!(result, Err(error) if error.code.name == "rtdb.metrics/cloudwatch-not-compiled"));
        });
    }
    #[cfg(feature = "cloudwatch")]
    #[test]
    fn a_cloudwatch_module_without_its_bound_aws_use_refuses_to_start() {
        let det = DeterministicEffects::new(Seed(23), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        det.block_on(async move {
            let memory = MemoryBudget::new(1 << 22);
            let registry = crate::metrics::Registry::new("fixture", Arc::clone(&memory), Arc::clone(effects.monotonic())).unwrap();
            let result = MetricsExporter::open(
                &[ModuleSettings::CloudWatch { namespace: "fixture".into() }],
                None,
                registry, Process::fixture(Role::Node, "fixture"), &effects,
                &(Arc::new(rtdb_net::MemoryNetwork::new(effects.monotonic().clone())) as Arc<dyn Network>),
            );
            assert!(matches!(result, Err(error) if error.code == crate::errors::METRICS_EXPORT));
        });
    }
    #[test]
    fn step_meter_registry_close_publishes_partial_step_to_each_destination_once() {
        let det = DeterministicEffects::new(Seed(22), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        det.block_on(async move {
            let memory = MemoryBudget::new(1 << 22);
            let registry = crate::metrics::Registry::new("fixture", Arc::clone(&memory), Arc::clone(effects.monotonic())).unwrap();
            registry.record_error(ExecutionError::Transaction);
            let sink = Arc::new(Sink { samples: std::sync::Mutex::new(Vec::new()) });
            let handle = MetricExportHandle { stop: CancellationToken::new() };
            let origin = effects.monotonic().now();
            let exporter = MetricsExporter {
                monotonic: Arc::clone(effects.monotonic()),
                origin,
                wall: Arc::clone(effects.wall()),
                handle: handle.clone(),
                metrics: registry.clone(),
                cumulative: Vec::new(),
                publishers: vec![Publisher { value: sink.clone(), next: origin.saturating_add(Duration::from_secs(60)), busy: false, last_published_step: i64::MAX }],
                _incidents: None,
                _reservation: memory.reserve(4096).unwrap(),
            };
            handle.close(); exporter.run().await;
            assert_eq!(*sink.samples.lock().unwrap(), vec![1.0]);
            assert!(registry.metrics().unwrap().rows().iter().any(|row| matches!(row, CatalogMetric::Counter { name, count, .. } if name == "tx.error" && *count == 1.0)));
        });
    }
    struct StepFixture { step: AtomicUsize, memory: Arc<MemoryBudget> }
    #[async_trait::async_trait]
    impl CatalogMetrics for StepFixture {
        fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> { let reservation = self.memory.reserve(1024)?; Ok(CatalogRows::new(vec![CatalogMetric::Counter { name: "tx.error".into(), tags: Default::default(), count: self.step.load(Ordering::SeqCst) as f64 }], reservation)) }
        async fn sample_step(&self) -> Result<CatalogRows<CatalogMetric>> { tokio::task::yield_now().await; self.metrics() }
        fn roll_step(&self, _: i64, closing: bool) { if closing { self.step.store(2, Ordering::SeqCst); } }
    }
    #[test]
    fn step_meter_registry_close_waits_for_inflight_sampling_across_rollover_without_republishing_that_step() {
        let det = DeterministicEffects::new(Seed(23), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        det.block_on(async move {
            let memory = MemoryBudget::new(1 << 20);
            let metrics: Arc<dyn CatalogMetrics> = Arc::new(StepFixture { step: AtomicUsize::new(1), memory: Arc::clone(&memory) });
            let sink = Arc::new(Sink { samples: std::sync::Mutex::new(Vec::new()) });
            let handle = MetricExportHandle { stop: CancellationToken::new() };
            let origin = effects.monotonic().now();
            let mut exporter = MetricsExporter {
                monotonic: Arc::clone(effects.monotonic()),
                origin,
                wall: Arc::clone(effects.wall()),
                handle,
                metrics,
                cumulative: Vec::new(),
                publishers: vec![Publisher { value: sink.clone(), next: origin, busy: true, last_published_step: 0 }],
                _incidents: None,
                _reservation: memory.reserve(4096).unwrap(),
            };
            let mut close = CloseLimit { handle: exporter.handle.clone(), monotonic: Arc::clone(effects.monotonic()), until: None };
            let desk = &mut StepDesk { exporter: &mut exporter, running: Publications::new(), next_roll: origin, rolled: Some(1) };
            desk.start(0);
            assert_eq!(drive_exclusive(Stepping::Finishing, desk, &mut close).await, Stepping::Ended);
            assert_eq!(*sink.samples.lock().unwrap(), vec![1.0, 2.0]);
        });
    }
    struct Pending { memory: Arc<MemoryBudget>, drops: Arc<AtomicUsize> }
    struct Guard(Arc<AtomicUsize>);
    impl Drop for Guard { fn drop(&mut self) { self.0.fetch_add(1, Ordering::SeqCst); } }
    #[async_trait::async_trait]
    impl CatalogMetrics for Pending {
        fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> { Ok(CatalogRows::new(Vec::new(), self.memory.reserve(0)?)) }
        async fn sample_step(&self) -> Result<CatalogRows<CatalogMetric>> { let _guard = Guard(Arc::clone(&self.drops)); let _reservation = self.memory.reserve(1024)?; std::future::pending().await }
    }
    #[test]
    fn dropping_publication_cancels_provider_sampling_and_releases_its_memory() {
        let det = DeterministicEffects::new(Seed(24), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        det.block_on(async move {
            let memory = MemoryBudget::new(1 << 20); let drops = Arc::new(AtomicUsize::new(0));
            let mut future = publish(
                0,
                Arc::new(Sink { samples: std::sync::Mutex::new(Vec::new()) }),
                Arc::new(Pending { memory: Arc::clone(&memory), drops: Arc::clone(&drops) }),
                Arc::clone(effects.monotonic()),
                Arc::clone(effects.wall()),
            );
            tokio::select! { biased; _ = &mut future => panic!("sampling unexpectedly completed"), _ = std::future::ready(()) => {} }
            assert_eq!(memory.used_bytes(), 1024); drop(future); assert_eq!(memory.used_bytes(), 0); assert_eq!(drops.load(Ordering::SeqCst), 1);
        });
    }
}
