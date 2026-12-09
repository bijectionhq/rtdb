use std::{
    collections::HashMap,
    fmt,
    sync::{Arc, Mutex},
    time::Duration,
};
#[cfg(any(test, feature = "deterministic"))]
use std::future::Future;

use rtdb_value::error::{Anomaly, Result};

use crate::{Monotonic, WallTime};
#[cfg(any(test, feature = "deterministic"))]
use crate::{Effects, Entropy, Pause, Tick, WallClock};

/// Default wall epoch for deterministic runs (2023-11-14T22:13:20Z).
pub const DEFAULT_EPOCH: WallTime = WallTime::from_micros(1_700_000_000_000_000);

/// Deterministic seed driving virtual entropy, component derivation, and fault selection.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Seed(pub u64);

impl Seed {
    /// Derives an independent child seed for a numbered subsystem or actor.
    pub fn component(self, component: u64) -> Self {
        let seed = self.0.wrapping_add(component.wrapping_mul(0xA24B_AED4_963E_E407));
        let mixed = (seed ^ 0x5DEE_CE66_D1CE_4E5B).wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        let mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        Self(mixed ^ (mixed >> 31))
    }
}

/// Identifies a process in a deterministic run for per-process fault consultation.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ProcessIdentity(String);

impl ProcessIdentity {
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<&str> for ProcessIdentity {
    fn from(value: &str) -> Self {
        Self::new(value)
    }
}

impl fmt::Display for ProcessIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Opaque port-minted site for request/reply port calls (store, registers, keys, keepers, sources).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct CallSite {
    domain: &'static str,
    operation: &'static str,
    detail: String,
}

impl CallSite {
    pub fn new(domain: &'static str, operation: &'static str, detail: impl Into<String>) -> Self {
        Self {
            domain,
            operation,
            detail: detail.into(),
        }
    }

    pub fn domain(&self) -> &'static str {
        self.domain
    }

    pub fn operation(&self) -> &'static str {
        self.operation
    }

    pub fn detail(&self) -> &str {
        &self.detail
    }
}

/// Opaque port-minted site for network stream operations (`rtdb-net` only).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct StreamSite {
    domain: &'static str,
    operation: &'static str,
    detail: String,
}

impl StreamSite {
    pub fn new(domain: &'static str, operation: &'static str, detail: impl Into<String>) -> Self {
        Self {
            domain,
            operation,
            detail: detail.into(),
        }
    }

    pub fn domain(&self) -> &'static str {
        self.domain
    }

    pub fn operation(&self) -> &'static str {
        self.operation
    }

    pub fn detail(&self) -> &str {
        &self.detail
    }
}

/// Which occurrence(s) of a matching `(process, domain, operation)` a fault rule fires on.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Occurrence {
    #[default]
    Every,
    /// Fires on the 0-based occurrence index `n` for that `(process, domain, operation)`.
    At(usize),
}

impl Occurrence {
    fn matches(self, seen: usize) -> bool {
        match self {
            Self::Every => true,
            Self::At(target) => seen == target,
        }
    }
}

/// Fault injectable at a [`CallSite`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CallFault {
    Refuse(Anomaly),
    Delay(Duration),
    LoseAck,
}

/// Fault injectable at a [`StreamSite`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StreamFault {
    Delay(Duration),
    Sever,
}

/// Decision returned by [`Consultation::consult_call`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CallDecision {
    Proceed,
    Delay(Duration),
    Refuse(Anomaly),
    LoseAck,
}

/// Decision returned by [`Consultation::consult_stream`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StreamDecision {
    Proceed,
    Delay(Duration),
    Sever,
}

/// Scheduled fault injection rule for request/reply [`CallSite`]s.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CallRule {
    pub process: Option<ProcessIdentity>,
    pub domain: String,
    pub operation: Option<String>,
    /// The site's detail (for example the keeper a keeper call reaches); `None` matches every detail.
    pub detail: Option<String>,
    pub occurrence: Occurrence,
    pub fault: CallFault,
}

/// Scheduled fault injection rule for [`StreamSite`]s.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamRule {
    pub process: Option<ProcessIdentity>,
    pub domain: String,
    pub operation: Option<String>,
    /// The site's detail; `None` matches every detail.
    pub detail: Option<String>,
    pub occurrence: Occurrence,
    pub fault: StreamFault,
}

/// Fault plan handed to [`DeterministicEffects`] at construction.
///
/// Separates call rules from stream rules so an inapplicable fault cannot be written into a plan.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FaultPlan {
    call_rules: Vec<CallRule>,
    stream_rules: Vec<StreamRule>,
}

impl FaultPlan {
    pub fn empty() -> Self {
        Self::default()
    }

    pub fn with_call_rule(mut self, rule: CallRule) -> Self {
        self.call_rules.push(rule);
        self
    }

    pub fn with_stream_rule(mut self, rule: StreamRule) -> Self {
        self.stream_rules.push(rule);
        self
    }

    pub fn is_empty(&self) -> bool {
        self.call_rules.is_empty() && self.stream_rules.is_empty()
    }
}

/// Whether a recorded trace entry came from a call boundary or a stream boundary.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TraceKind {
    Call,
    Stream,
}

/// Recorded outcome of one consulted port boundary decision.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TraceOutcome {
    Proceed,
    Delay(Duration),
    Refuse(String),
    LoseAck,
    Sever,
}

/// One recorded decision in the deterministic replay trace owned by [`DeterministicEffects`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TraceEntry {
    pub tick_micros: u128,
    pub process: ProcessIdentity,
    pub kind: TraceKind,
    pub domain: &'static str,
    pub operation: &'static str,
    pub detail: String,
    pub occurrence: usize,
    pub outcome: TraceOutcome,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct OccurrenceKey {
    kind: TraceKind,
    process: ProcessIdentity,
    domain: &'static str,
    operation: &'static str,
}

struct SchedulerState {
    plan: FaultPlan,
    counts: HashMap<OccurrenceKey, usize>,
    trace: Vec<TraceEntry>,
}

impl SchedulerState {
    #[cfg(any(test, feature = "deterministic"))]
    fn new(plan: FaultPlan) -> Self {
        Self {
            plan,
            counts: HashMap::new(),
            trace: Vec::new(),
        }
    }

    fn next_occurrence(
        &mut self,
        kind: TraceKind,
        process: &ProcessIdentity,
        domain: &'static str,
        operation: &'static str,
    ) -> usize {
        let key = OccurrenceKey {
            kind,
            process: process.clone(),
            domain,
            operation,
        };
        let slot = self.counts.entry(key).or_insert(0);
        let current = *slot;
        *slot += 1;
        current
    }
}

/// Passive handle through which deterministic per-port decorators consult [`DeterministicEffects`].
///
/// Constructible only via [`DeterministicEffects::consultation`], so no production or FFI process
/// can construct a fault decorator.
#[derive(Clone)]
pub struct Consultation {
    state: Arc<Mutex<SchedulerState>>,
    origin: tokio::time::Instant,
    monotonic: Arc<dyn Monotonic>,
}

impl Consultation {
    /// Synchronously consults the fault plan for a port call site, increments its occurrence count,
    /// and appends the decision to the replay trace.
    pub fn consult_call(&self, process: &ProcessIdentity, site: &CallSite) -> CallDecision {
        let tick_micros = self.elapsed_micros();
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let occurrence =
            state.next_occurrence(TraceKind::Call, process, site.domain(), site.operation());
        let mut decision = CallDecision::Proceed;
        for rule in &state.plan.call_rules {
            let process_ok = rule.process.as_ref().is_none_or(|p| p == process);
            let domain_ok = rule.domain == site.domain();
            let op_ok = rule
                .operation
                .as_deref()
                .is_none_or(|op| op == site.operation());
            let detail_ok = rule.detail.as_deref().is_none_or(|detail| detail == site.detail());
            if process_ok && domain_ok && op_ok && detail_ok && rule.occurrence.matches(occurrence) {
                decision = match &rule.fault {
                    CallFault::Refuse(anomaly) => CallDecision::Refuse(anomaly.clone()),
                    CallFault::Delay(duration) => CallDecision::Delay(*duration),
                    CallFault::LoseAck => CallDecision::LoseAck,
                };
                break;
            }
        }
        let outcome = match &decision {
            CallDecision::Proceed => TraceOutcome::Proceed,
            CallDecision::Delay(d) => TraceOutcome::Delay(*d),
            CallDecision::Refuse(a) => TraceOutcome::Refuse(a.code.name.to_owned()),
            CallDecision::LoseAck => TraceOutcome::LoseAck,
        };
        state.trace.push(TraceEntry {
            tick_micros,
            process: process.clone(),
            kind: TraceKind::Call,
            domain: site.domain(),
            operation: site.operation(),
            detail: site.detail().to_owned(),
            occurrence,
            outcome,
        });
        decision
    }

    /// Consults a call site and awaits any [`CallDecision::Delay`] on the deterministic monotonic clock,
    /// returning `Ok(true)` if the caller should drop the acknowledgement after executing the call (`LoseAck`),
    /// `Ok(false)` to proceed normally, or `Err(anomaly)` on [`CallDecision::Refuse`].
    pub async fn consult_call_async(
        &self,
        process: &ProcessIdentity,
        site: &CallSite,
    ) -> Result<bool> {
        match self.consult_call(process, site) {
            CallDecision::Proceed => Ok(false),
            CallDecision::Delay(duration) => {
                self.monotonic.sleep(duration).await;
                Ok(false)
            }
            CallDecision::Refuse(anomaly) => Err(anomaly),
            CallDecision::LoseAck => Ok(true),
        }
    }

    /// Synchronously consults the fault plan for a network stream site, increments its occurrence count,
    /// and appends the decision to the replay trace.
    pub fn consult_stream(&self, process: &ProcessIdentity, site: &StreamSite) -> StreamDecision {
        let tick_micros = self.elapsed_micros();
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let occurrence =
            state.next_occurrence(TraceKind::Stream, process, site.domain(), site.operation());
        let mut decision = StreamDecision::Proceed;
        for rule in &state.plan.stream_rules {
            let process_ok = rule.process.as_ref().is_none_or(|p| p == process);
            let domain_ok = rule.domain == site.domain();
            let op_ok = rule
                .operation
                .as_deref()
                .is_none_or(|op| op == site.operation());
            let detail_ok = rule.detail.as_deref().is_none_or(|detail| detail == site.detail());
            if process_ok && domain_ok && op_ok && detail_ok && rule.occurrence.matches(occurrence) {
                decision = match &rule.fault {
                    StreamFault::Delay(duration) => StreamDecision::Delay(*duration),
                    StreamFault::Sever => StreamDecision::Sever,
                };
                break;
            }
        }
        let outcome = match &decision {
            StreamDecision::Proceed => TraceOutcome::Proceed,
            StreamDecision::Delay(d) => TraceOutcome::Delay(*d),
            StreamDecision::Sever => TraceOutcome::Sever,
        };
        state.trace.push(TraceEntry {
            tick_micros,
            process: process.clone(),
            kind: TraceKind::Stream,
            domain: site.domain(),
            operation: site.operation(),
            detail: site.detail().to_owned(),
            occurrence,
            outcome,
        });
        decision
    }

    /// Consults a stream site and awaits any [`StreamDecision::Delay`] on the deterministic monotonic clock,
    /// returning `true` if the stream should be severed and `false` to proceed.
    pub async fn consult_stream_async(
        &self,
        process: &ProcessIdentity,
        site: &StreamSite,
    ) -> bool {
        match self.consult_stream(process, site) {
            StreamDecision::Proceed => false,
            StreamDecision::Delay(duration) => {
                self.monotonic.sleep(duration).await;
                false
            }
            StreamDecision::Sever => true,
        }
    }

    /// Returns a snapshot of the recorded port-boundary replay trace.
    pub fn trace(&self) -> Vec<TraceEntry> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .trace
            .clone()
    }

    fn elapsed_micros(&self) -> u128 {
        self.monotonic
            .now()
            .into_tokio()
            .saturating_duration_since(self.origin)
            .as_micros()
    }
}

/// Generic sequence reduction for shrinking failing deterministic scenarios (Pass O §2, N10(a)).
pub mod replay {
    /// Shrinks `plan` by repeatedly removing any step whose removal still reproduces `first_failure`.
    pub fn reduce<Step, Failure: PartialEq, Error>(
        mut plan: Vec<Step>,
        first_failure: &Failure,
        mut replay: impl FnMut(&[Step]) -> std::result::Result<Option<Failure>, Error>,
    ) -> std::result::Result<Vec<Step>, Error> {
        loop {
            let previous_len = plan.len();
            let mut index = 0;
            while index < plan.len() {
                let step = plan.remove(index);
                let outcome = replay(&plan)?;
                if outcome.as_ref() != Some(first_failure) {
                    plan.insert(index, step);
                    index += 1;
                }
            }
            if plan.len() == previous_len {
                return Ok(plan);
            }
        }
    }
}

#[cfg(any(test, feature = "deterministic"))]
/// Passive virtual time source deriving every reading from the paused runtime owned by [`DeterministicEffects`].
/// Has neither a setter nor a public constructor.
struct VirtualTime {
    origin: tokio::time::Instant,
    epoch: WallTime,
}

#[cfg(any(test, feature = "deterministic"))]
impl Monotonic for VirtualTime {
    fn now(&self) -> Tick {
        Tick::from_tokio(tokio::time::Instant::now())
    }

    fn sleep_until(&self, deadline: Tick) -> Pause<'_> {
        Box::pin(tokio::time::sleep_until(deadline.into_tokio()))
    }

    fn yield_now(&self) -> Pause<'_> {
        Box::pin(tokio::task::yield_now())
    }

    fn cooperate(&self) -> Pause<'_> {
        Box::pin(tokio::task::consume_budget())
    }
}

#[cfg(any(test, feature = "deterministic"))]
impl WallClock for VirtualTime {
    fn now(&self) -> WallTime {
        let elapsed = tokio::time::Instant::now().saturating_duration_since(self.origin);
        self.epoch.saturating_add(elapsed)
    }
}

#[cfg(any(test, feature = "deterministic"))]
/// Passive deterministic PRNG (SplitMix64) seeded from [`Seed`].
struct SeededEntropy {
    state: Mutex<u64>,
}

#[cfg(any(test, feature = "deterministic"))]
impl SeededEntropy {
    fn new(seed: Seed) -> Self {
        Self {
            state: Mutex::new(seed.0),
        }
    }

    fn next_u64(&self) -> u64 {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = *state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

#[cfg(any(test, feature = "deterministic"))]
impl Entropy for SeededEntropy {
    fn fill_bytes(&self, dest: &mut [u8]) -> Result<()> {
        let mut chunks = dest.chunks_exact_mut(8);
        for chunk in &mut chunks {
            chunk.copy_from_slice(&self.next_u64().to_le_bytes());
        }
        let remainder = chunks.into_remainder();
        if !remainder.is_empty() {
            let tail = self.next_u64().to_le_bytes();
            remainder.copy_from_slice(&tail[..remainder.len()]);
        }
        Ok(())
    }

    fn draw_u64(&self) -> Result<u64> {
        Ok(self.next_u64())
    }
}

#[cfg(any(test, feature = "deterministic"))]
/// Active Object owning the sole paused single-threaded Tokio runtime, the [`FaultPlan`],
/// per-site occurrence counts, and the replay trace, and handing out a coherent virtual [`Effects`].
/// Virtual time advances only through that runtime's auto-advance while futures sleep on [`Monotonic::sleep_until`].
/// Deterministic effects carry no [`CpuMeter`](crate::CpuMeter).
pub struct DeterministicEffects {
    runtime: tokio::runtime::Runtime,
    seed: Seed,
    origin: tokio::time::Instant,
    state: Arc<Mutex<SchedulerState>>,
    effects: Effects,
}

#[cfg(any(test, feature = "deterministic"))]
impl DeterministicEffects {
    pub fn new(seed: Seed, faults: FaultPlan) -> Result<Self> {
        Self::with_epoch(seed, DEFAULT_EPOCH, faults)
    }

    pub fn with_epoch(seed: Seed, epoch: WallTime, faults: FaultPlan) -> Result<Self> {
        Self::build(seed, epoch, faults, None)
    }

    pub fn with_on_park(
        seed: Seed,
        epoch: WallTime,
        faults: FaultPlan,
        on_park: impl Fn() + Send + Sync + 'static,
    ) -> Result<Self> {
        Self::build(seed, epoch, faults, Some(Box::new(on_park)))
    }

    fn build(
        seed: Seed,
        epoch: WallTime,
        faults: FaultPlan,
        on_park: Option<Box<dyn Fn() + Send + Sync + 'static>>,
    ) -> Result<Self> {
        let mut builder = tokio::runtime::Builder::new_current_thread();
        builder
            .enable_all()
            .start_paused(true)
            .rng_seed(tokio::runtime::RngSeed::from_bytes(&seed.0.to_le_bytes()));
        if let Some(on_park) = on_park {
            builder.on_thread_park(on_park);
        }
        let runtime = builder.build().map_err(|error| {
            Anomaly::from_code(crate::errors::DETERMINISTIC_RUNTIME, format!("Could not build paused deterministic runtime: {error}"))
        })?;
        let origin = runtime.block_on(async { tokio::time::Instant::now() });
        let time = Arc::new(VirtualTime { origin, epoch });
        let entropy: Arc<dyn Entropy> = Arc::new(SeededEntropy::new(seed));
        let effects = Effects::new(
            Arc::clone(&time) as Arc<dyn Monotonic>,
            time as Arc<dyn WallClock>,
            entropy,
            None,
        );
        Ok(Self {
            runtime,
            seed,
            origin,
            state: Arc::new(Mutex::new(SchedulerState::new(faults))),
            effects,
        })
    }

    pub fn effects(&self) -> Effects {
        self.effects.clone()
    }

    pub fn seed(&self) -> Seed {
        self.seed
    }

    /// Returns a snapshot of the recorded port-boundary replay trace.
    pub fn trace(&self) -> Vec<TraceEntry> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .trace
            .clone()
    }

    /// Returns the sole fault-consultation handle for deterministic per-port decorators.
    pub fn consultation(&self) -> Consultation {
        Consultation {
            state: Arc::clone(&self.state),
            origin: self.origin,
            monotonic: Arc::clone(self.effects.monotonic()),
        }
    }

    pub fn handle(&self) -> &tokio::runtime::Handle {
        self.runtime.handle()
    }

    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.runtime.block_on(future)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seed_component_derivation_is_deterministic_and_distinct() {
        let base = Seed(42);
        assert_eq!(base.component(0), base.component(0));
        assert_ne!(base.component(0), base.component(1));
        assert_ne!(Seed(42).component(1), Seed(43).component(1));
    }

    #[test]
    fn call_and_stream_rules_fire_on_matching_occurrences_and_record_trace() {
        let fault = Anomaly::from_code(rtdb_value::error::Code::new("rtdb.crypt/key-media-fault", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable)), "injected key media outage");
        let plan = FaultPlan::empty()
            .with_call_rule(CallRule {
                process: Some(ProcessIdentity::new("node-a")),
                domain: "key-service".into(),
                operation: Some("state".into()),
                detail: None,
                occurrence: Occurrence::At(1),
                fault: CallFault::Refuse(fault.clone()),
            })
            .with_call_rule(CallRule {
                process: Some(ProcessIdentity::new("node-a")),
                domain: "store".into(),
                operation: Some("put".into()),
                detail: None,
                occurrence: Occurrence::Every,
                fault: CallFault::LoseAck,
            })
            .with_stream_rule(StreamRule {
                process: Some(ProcessIdentity::new("node-a")),
                domain: "network".into(),
                operation: Some("write".into()),
                detail: None,
                occurrence: Occurrence::At(0),
                fault: StreamFault::Sever,
            });
        let det = DeterministicEffects::new(Seed(7), plan).unwrap();
        let consultation = det.consultation();
        let node_a = ProcessIdentity::new("node-a");
        let node_b = ProcessIdentity::new("node-b");

        let state_site = CallSite::new("key-service", "state", "gen-1");
        let put_site = CallSite::new("store", "put", "k");
        let stream_site = StreamSite::new("network", "write", "peer-1");

        // Occurrence 0 proceeds; occurrence 1 fires Refuse.
        assert_eq!(
            consultation.consult_call(&node_a, &state_site),
            CallDecision::Proceed
        );
        assert_eq!(
            consultation.consult_call(&node_a, &state_site),
            CallDecision::Refuse(fault)
        );
        // Other process unaffected.
        assert_eq!(
            consultation.consult_call(&node_b, &state_site),
            CallDecision::Proceed
        );
        // LoseAck fires on every matching put.
        assert_eq!(
            consultation.consult_call(&node_a, &put_site),
            CallDecision::LoseAck
        );
        // Stream sever fires on occurrence 0, then proceeds.
        assert_eq!(
            consultation.consult_stream(&node_a, &stream_site),
            StreamDecision::Sever
        );
        assert_eq!(
            consultation.consult_stream(&node_a, &stream_site),
            StreamDecision::Proceed
        );

        let trace = det.trace();
        assert_eq!(trace.len(), 6);
        assert_eq!(trace[0].outcome, TraceOutcome::Proceed);
        assert_eq!(trace[0].occurrence, 0);
        assert_eq!(
            trace[1].outcome,
            TraceOutcome::Refuse("rtdb.crypt/key-media-fault".into())
        );
        assert_eq!(trace[1].occurrence, 1);
        assert_eq!(trace[3].outcome, TraceOutcome::LoseAck);
        assert_eq!(trace[4].kind, TraceKind::Stream);
        assert_eq!(trace[4].outcome, TraceOutcome::Sever);
        assert_eq!(trace[5].outcome, TraceOutcome::Proceed);
    }

    #[test]
    fn a_rule_naming_a_detail_fires_only_at_sites_with_that_detail() {
        let fault = Anomaly::from_code(rtdb_value::error::Code::new("rtdb.log/keeper-partitioned", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable)), "injected keeper partition");
        let plan = FaultPlan::empty().with_call_rule(CallRule {
            process: Some(ProcessIdentity::new("node-a")),
            domain: "keeper".into(),
            operation: Some("append".into()),
            detail: Some("keeper/2".into()),
            occurrence: Occurrence::Every,
            fault: CallFault::Refuse(fault.clone()),
        });
        let det = DeterministicEffects::new(Seed(3), plan).unwrap();
        let consultation = det.consultation();
        let node_a = ProcessIdentity::new("node-a");
        assert_eq!(consultation.consult_call(&node_a, &CallSite::new("keeper", "append", "keeper/1")), CallDecision::Proceed);
        assert_eq!(consultation.consult_call(&node_a, &CallSite::new("keeper", "append", "keeper/2")), CallDecision::Refuse(fault));
        assert_eq!(consultation.consult_call(&node_a, &CallSite::new("keeper", "append", "keeper/3")), CallDecision::Proceed);
    }

    #[test]
    fn consult_async_delay_advances_virtual_time() {
        let plan = FaultPlan::empty()
            .with_call_rule(CallRule {
                process: None,
                domain: "store".into(),
                operation: Some("get".into()),
                detail: None,
                occurrence: Occurrence::At(0),
                fault: CallFault::Delay(Duration::from_millis(30)),
            })
            .with_stream_rule(StreamRule {
                process: None,
                domain: "network".into(),
                operation: Some("dial".into()),
                detail: None,
                occurrence: Occurrence::At(0),
                fault: StreamFault::Delay(Duration::from_millis(20)),
            });
        let det = DeterministicEffects::new(Seed(11), plan).unwrap();
        let consultation = det.consultation();
        let effects = det.effects();
        det.block_on(async move {
            let start = effects.wall().now();
            let lose_ack = consultation
                .consult_call_async(
                    &ProcessIdentity::new("n1"),
                    &CallSite::new("store", "get", "obj"),
                )
                .await
                .unwrap();
            assert!(!lose_ack);
            assert_eq!(effects.wall().now().as_micros(), start.as_micros() + 30_000);

            let sever = consultation
                .consult_stream_async(
                    &ProcessIdentity::new("n1"),
                    &StreamSite::new("network", "dial", "n2"),
                )
                .await;
            assert!(!sever);
            assert_eq!(effects.wall().now().as_micros(), start.as_micros() + 50_000);
        });
    }

    #[test]
    fn replay_reduce_shrinks_any_step_type_to_minimal_reproducer() {
        let plan = vec!["a", "b", "c", "d", "e"];
        let reduced = replay::reduce::<&str, &'static str, ()>(plan, &"boom", |steps| {
            if steps.contains(&"b") && steps.contains(&"d") {
                Ok(Some("boom"))
            } else {
                Ok(None)
            }
        })
        .unwrap();
        assert_eq!(reduced, vec!["b", "d"]);
    }

    #[test]
    fn with_on_park_signals_park_and_advances_virtual_time() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let parks = Arc::new(AtomicUsize::new(0));
        let det = DeterministicEffects::with_on_park(
            Seed(9),
            DEFAULT_EPOCH,
            FaultPlan::empty(),
            {
                let parks = Arc::clone(&parks);
                move || {
                    parks.fetch_add(1, Ordering::Relaxed);
                }
            },
        )
        .unwrap();
        let effects = det.effects();
        det.block_on(async move {
            let start = effects.wall().now();
            effects.monotonic().sleep(Duration::from_millis(25)).await;
            assert_eq!(
                effects.wall().now().as_micros(),
                start.as_micros() + 25_000
            );
        });
        assert!(parks.load(Ordering::Relaxed) >= 1);
    }
}
