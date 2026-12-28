use std::{
    collections::HashMap,
    fmt,
    sync::{Arc, Mutex},
    time::Duration,
};
#[cfg(any(test, feature = "deterministic"))]
use std::future::Future;

use crate::deterministic_step::{self, SampledCallKind, SampledStreamKind};
use rtdb_value::error::{Anomaly, Result};

use bijection_effects::{Monotonic, WallTime};
#[cfg(any(test, feature = "deterministic"))]
use crate::Effects;
#[cfg(any(test, feature = "deterministic"))]
use bijection_effects::{Entropy, EntropyFailed, Pause, Tick, WallClock};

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
    pub fn new(id: impl rtdb_value::error::Wording) -> Self {
        Self(id.worded())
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
    pub fn new(domain: &'static str, operation: &'static str, detail: impl rtdb_value::error::Wording) -> Self {
        Self {
            domain,
            operation,
            detail: detail.worded(),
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
    pub fn new(domain: &'static str, operation: &'static str, detail: impl rtdb_value::error::Wording) -> Self {
        Self {
            domain,
            operation,
            detail: detail.worded(),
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
        let target = match self {
            Self::Every => None,
            Self::At(n) => Some(n),
        };
        deterministic_step::occurrence_matches(target, seen)
    }
}

/// Fault injectable at a [`CallSite`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CallFault {
    Refuse(Anomaly),
    Delay(Duration),
    LoseAck,
    /// Corrupts returned payload bytes (negative control verifying cryptographic fail-closed checks).
    CorruptBytes,
}

/// Fault injectable at a [`StreamSite`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StreamFault {
    Delay(Duration),
    Sever,
    /// Caps a single read or write poll to at most `usize` bytes (e.g. `1` for 1-byte fragmentation).
    Fragment(usize),
}

/// Decision returned by [`Consultation::consult_call`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CallDecision {
    Proceed,
    Delay(Duration),
    Refuse(Anomaly),
    LoseAck,
    CorruptBytes,
}

/// Post-delay effect returned by [`Consultation::consult_call_effect_async`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallEffect {
    Proceed,
    LoseAck,
    CorruptBytes,
}

/// Decision returned by [`Consultation::consult_stream`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StreamDecision {
    Proceed,
    Delay(Duration),
    Sever,
    Fragment(usize),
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

/// Matches a port boundary by process, domain, operation, and optional detail.
/// `None` in any field acts as a wildcard matching all values for that dimension.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct SiteFilter {
    pub process: Option<ProcessIdentity>,
    pub domain: Option<String>,
    pub operation: Option<String>,
    pub detail: Option<String>,
}

impl SiteFilter {
    pub fn any() -> Self {
        Self::default()
    }

    pub fn for_domain(domain: impl rtdb_value::error::Wording) -> Self {
        Self {
            domain: Some(domain.worded()),
            ..Self::default()
        }
    }

    pub fn for_call(process: ProcessIdentity, site: &CallSite) -> Self {
        Self {
            process: Some(process),
            domain: Some(site.domain().to_owned()),
            operation: Some(site.operation().to_owned()),
            detail: Some(site.detail().to_owned()),
        }
    }

    pub fn for_stream(process: ProcessIdentity, site: &StreamSite) -> Self {
        Self {
            process: Some(process),
            domain: Some(site.domain().to_owned()),
            operation: Some(site.operation().to_owned()),
            detail: Some(site.detail().to_owned()),
        }
    }

    pub fn with_process(mut self, process: ProcessIdentity) -> Self {
        self.process = Some(process);
        self
    }

    pub fn with_operation(mut self, operation: impl rtdb_value::error::Wording) -> Self {
        self.operation = Some(operation.worded());
        self
    }

    pub fn with_detail(mut self, detail: impl rtdb_value::error::Wording) -> Self {
        self.detail = Some(detail.worded());
        self
    }

    fn matches(&self, process: &ProcessIdentity, domain: &str, operation: &str, detail: &str) -> bool {
        let process_ok = self.process.as_ref().is_none_or(|p| p == process);
        let domain_ok = self.domain.as_deref().is_none_or(|d| d == domain);
        let operation_ok = self.operation.as_deref().is_none_or(|op| op == operation);
        let detail_ok = self.detail.as_deref().is_none_or(|dt| dt == detail);
        deterministic_step::site_filter_matches(process_ok, domain_ok, operation_ok, detail_ok)
    }
}

/// Scale for parts-per-million fault probabilities (`1_000_000` = 100%).
pub const PPM_SCALE: u32 = 1_000_000;

/// Probabilistic fault policy evaluated against matching request/reply [`CallSite`]s using the scheduler's PRNG.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CallPolicy {
    pub filter: SiteFilter,
    pub delay_ppm: u32,
    pub delay_min: Duration,
    pub delay_max: Duration,
    /// Rare tail / gray-latency spike window (e.g. slow S3/register/keeper stalls racing timeouts & leases).
    pub gray_delay_ppm: u32,
    pub gray_delay_min: Duration,
    pub gray_delay_max: Duration,
    pub refuse_ppm: u32,
    pub refuse_anomaly: Option<Anomaly>,
    pub lose_ack_ppm: u32,
    pub corrupt_ppm: u32,
}

impl CallPolicy {
    pub fn new(filter: SiteFilter) -> Self {
        Self {
            filter,
            delay_ppm: 0,
            delay_min: Duration::ZERO,
            delay_max: Duration::ZERO,
            gray_delay_ppm: 0,
            gray_delay_min: Duration::ZERO,
            gray_delay_max: Duration::ZERO,
            refuse_ppm: 0,
            refuse_anomaly: None,
            lose_ack_ppm: 0,
            corrupt_ppm: 0,
        }
    }

    pub fn with_delay(mut self, rate_ppm: u32, min: Duration, max: Duration) -> Self {
        self.delay_ppm = rate_ppm;
        self.delay_min = min;
        self.delay_max = max.max(min);
        self
    }

    pub fn with_gray_delay(mut self, rate_ppm: u32, min: Duration, max: Duration) -> Self {
        self.gray_delay_ppm = rate_ppm;
        self.gray_delay_min = min;
        self.gray_delay_max = max.max(min);
        self
    }

    pub fn with_refuse(mut self, rate_ppm: u32, anomaly: Anomaly) -> Self {
        self.refuse_ppm = rate_ppm;
        self.refuse_anomaly = Some(anomaly);
        self
    }

    pub fn with_lose_ack(mut self, rate_ppm: u32) -> Self {
        self.lose_ack_ppm = rate_ppm;
        self
    }

    pub fn with_corrupt(mut self, rate_ppm: u32) -> Self {
        self.corrupt_ppm = rate_ppm;
        self
    }

    fn sample(&self, rng: &mut FaultRng) -> CallDecision {
        let roll = (rng.next_u64() % u64::from(PPM_SCALE)) as u32;
        match deterministic_step::sample_call_policy(
            roll,
            self.refuse_anomaly.is_some(),
            self.refuse_ppm,
            self.lose_ack_ppm,
            self.corrupt_ppm,
            self.gray_delay_ppm,
            self.delay_ppm,
        ) {
            SampledCallKind::Refuse => match &self.refuse_anomaly {
                Some(anomaly) => CallDecision::Refuse(anomaly.clone()),
                None => CallDecision::Proceed,
            },
            SampledCallKind::LoseAck => CallDecision::LoseAck,
            SampledCallKind::CorruptBytes => CallDecision::CorruptBytes,
            SampledCallKind::GrayDelay => CallDecision::Delay(rng.duration_in(self.gray_delay_min, self.gray_delay_max)),
            SampledCallKind::Delay => CallDecision::Delay(rng.duration_in(self.delay_min, self.delay_max)),
            SampledCallKind::Proceed => CallDecision::Proceed,
        }
    }
}

/// Probabilistic fault policy evaluated against matching [`StreamSite`]s using the scheduler's PRNG.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamPolicy {
    pub filter: SiteFilter,
    pub delay_ppm: u32,
    pub delay_min: Duration,
    pub delay_max: Duration,
    pub sever_ppm: u32,
    pub fragment_ppm: u32,
    pub fragment_min: usize,
    pub fragment_max: usize,
}

impl StreamPolicy {
    pub fn new(filter: SiteFilter) -> Self {
        Self {
            filter,
            delay_ppm: 0,
            delay_min: Duration::ZERO,
            delay_max: Duration::ZERO,
            sever_ppm: 0,
            fragment_ppm: 0,
            fragment_min: 1,
            fragment_max: 1,
        }
    }

    pub fn with_delay(mut self, rate_ppm: u32, min: Duration, max: Duration) -> Self {
        self.delay_ppm = rate_ppm;
        self.delay_min = min;
        self.delay_max = max.max(min);
        self
    }

    pub fn with_sever(mut self, rate_ppm: u32) -> Self {
        self.sever_ppm = rate_ppm;
        self
    }

    pub fn with_fragment(mut self, rate_ppm: u32, min_bytes: usize, max_bytes: usize) -> Self {
        let (lo, hi) = deterministic_step::clamp_fragment_bounds(min_bytes, max_bytes);
        self.fragment_ppm = rate_ppm;
        self.fragment_min = lo;
        self.fragment_max = hi;
        self
    }

    fn sample(&self, rng: &mut FaultRng) -> StreamDecision {
        let roll = (rng.next_u64() % u64::from(PPM_SCALE)) as u32;
        match deterministic_step::sample_stream_policy(roll, self.sever_ppm, self.delay_ppm, self.fragment_ppm) {
            SampledStreamKind::Sever => StreamDecision::Sever,
            SampledStreamKind::Delay => StreamDecision::Delay(rng.duration_in(self.delay_min, self.delay_max)),
            SampledStreamKind::Fragment => {
                let span = (self.fragment_max - self.fragment_min) as u64;
                let bytes = self.fragment_min + if span == 0 { 0 } else { (rng.next_u64() % (span + 1)) as usize };
                StreamDecision::Fragment(bytes.max(1))
            }
            SampledStreamKind::Proceed => StreamDecision::Proceed,
        }
    }
}

/// Virtual-time partition/fault window `[start, end)` for matching [`CallSite`]s.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CallWindow {
    pub filter: SiteFilter,
    pub start: Duration,
    pub end: Duration,
    pub fault: CallFault,
}

impl CallWindow {
    fn active_at(&self, tick_micros: u128) -> bool {
        deterministic_step::window_active_at(tick_micros, self.start.as_micros(), self.end.as_micros())
    }
}

/// Virtual-time partition/fault window `[start, end)` for matching [`StreamSite`]s.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamWindow {
    pub filter: SiteFilter,
    pub start: Duration,
    pub end: Duration,
    pub fault: StreamFault,
}

impl StreamWindow {
    fn active_at(&self, tick_micros: u128) -> bool {
        deterministic_step::window_active_at(tick_micros, self.start.as_micros(), self.end.as_micros())
    }
}

/// Dynamic seeded fault configuration: probabilistic policies and virtual-time partition/heal windows.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DynamicFaults {
    call_policies: Vec<CallPolicy>,
    stream_policies: Vec<StreamPolicy>,
    call_windows: Vec<CallWindow>,
    stream_windows: Vec<StreamWindow>,
}

impl DynamicFaults {
    pub fn empty() -> Self {
        Self::default()
    }

    pub fn with_call_policy(mut self, policy: CallPolicy) -> Self {
        self.call_policies.push(policy);
        self
    }

    pub fn with_stream_policy(mut self, policy: StreamPolicy) -> Self {
        self.stream_policies.push(policy);
        self
    }

    pub fn with_call_window(mut self, window: CallWindow) -> Self {
        self.call_windows.push(window);
        self
    }

    pub fn with_stream_window(mut self, window: StreamWindow) -> Self {
        self.stream_windows.push(window);
        self
    }

    pub fn is_empty(&self) -> bool {
        deterministic_step::dynamic_faults_is_empty(
            self.call_policies.len(),
            self.stream_policies.len(),
            self.call_windows.len(),
            self.stream_windows.len(),
        )
    }
}

/// Fault plan handed to [`DeterministicEffects`] at construction.
///
/// Separates call rules from stream rules so an inapplicable fault cannot be written into a plan,
/// and optionally attaches seeded [`DynamicFaults`] (probabilistic policies and virtual-time windows).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FaultPlan {
    call_rules: Vec<CallRule>,
    stream_rules: Vec<StreamRule>,
    dynamic: DynamicFaults,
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

    pub fn with_dynamic_faults(mut self, dynamic: DynamicFaults) -> Self {
        self.dynamic = dynamic;
        self
    }

    pub fn with_call_policy(mut self, policy: CallPolicy) -> Self {
        self.dynamic.call_policies.push(policy);
        self
    }

    pub fn with_stream_policy(mut self, policy: StreamPolicy) -> Self {
        self.dynamic.stream_policies.push(policy);
        self
    }

    pub fn with_call_window(mut self, window: CallWindow) -> Self {
        self.dynamic.call_windows.push(window);
        self
    }

    pub fn with_stream_window(mut self, window: StreamWindow) -> Self {
        self.dynamic.stream_windows.push(window);
        self
    }

    fn call_rule_from_trace(
        entry: &TraceEntry,
        refuse_anomaly: &mut impl FnMut(&str) -> Anomaly,
    ) -> Option<CallRule> {
        let fault = match &entry.outcome {
            TraceOutcome::Delay(d) => CallFault::Delay(*d),
            TraceOutcome::Refuse(code) => CallFault::Refuse(refuse_anomaly(code)),
            TraceOutcome::LoseAck => CallFault::LoseAck,
            TraceOutcome::CorruptBytes => CallFault::CorruptBytes,
            TraceOutcome::Proceed | TraceOutcome::Sever | TraceOutcome::Fragment(_) => return None,
        };
        Some(CallRule {
            process: Some(entry.process.clone()),
            domain: entry.domain.to_owned(),
            operation: Some(entry.operation.to_owned()),
            detail: Some(entry.detail.clone()),
            occurrence: Occurrence::At(entry.occurrence),
            fault,
        })
    }

    fn stream_rule_from_trace(entry: &TraceEntry) -> Option<StreamRule> {
        let fault = match &entry.outcome {
            TraceOutcome::Delay(d) => StreamFault::Delay(*d),
            TraceOutcome::Sever => StreamFault::Sever,
            TraceOutcome::Fragment(n) => StreamFault::Fragment(*n),
            TraceOutcome::Proceed | TraceOutcome::Refuse(_) | TraceOutcome::LoseAck | TraceOutcome::CorruptBytes => {
                return None;
            }
        };
        Some(StreamRule {
            process: Some(entry.process.clone()),
            domain: entry.domain.to_owned(),
            operation: Some(entry.operation.to_owned()),
            detail: Some(entry.detail.clone()),
            occurrence: Occurrence::At(entry.occurrence),
            fault,
        })
    }

    /// Reconstructs an explicit static [`FaultPlan`] from recorded [`TraceEntry`] verdicts so any
    /// dynamic failure can be replayed deterministically and shrunk with [`replay::reduce`].
    pub fn from_trace(
        entries: &[TraceEntry],
        mut refuse_anomaly: impl FnMut(&str) -> Anomaly,
    ) -> Self {
        let mut plan = Self::empty();
        for entry in entries {
            match entry.kind {
                TraceKind::Call => plan.call_rules.extend(Self::call_rule_from_trace(entry, &mut refuse_anomaly)),
                TraceKind::Stream => plan.stream_rules.extend(Self::stream_rule_from_trace(entry)),
            }
        }
        plan
    }

    pub fn is_empty(&self) -> bool {
        deterministic_step::fault_plan_is_empty(
            self.call_rules.len(),
            self.stream_rules.len(),
            self.dynamic.is_empty(),
        )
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
    CorruptBytes,
    Sever,
    Fragment(usize),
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

#[cfg(any(test, feature = "deterministic"))]
/// Domain-separation component index for the scheduler's dynamic fault PRNG, keeping
/// fault sampling independent from application [`Entropy`].
const FAULT_RNG_COMPONENT: u64 = 0xFA01_7000_0000_0001;

/// Deterministic SplitMix64 PRNG owned by [`SchedulerState`] for seeded dynamic fault selection.
struct FaultRng {
    state: u64,
}

impl FaultRng {
    #[cfg(any(test, feature = "deterministic"))]
    fn new(seed: Seed) -> Self {
        Self {
            state: seed.component(FAULT_RNG_COMPONENT).0,
        }
    }

    fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn duration_in(&mut self, min: Duration, max: Duration) -> Duration {
        let lo = min.as_micros();
        let hi = max.as_micros().max(lo);
        let span = hi - lo;
        if span == 0 {
            return min;
        }
        let offset = u128::from(self.next_u64()) % (span + 1);
        Duration::from_micros((lo + offset).min(u128::from(u64::MAX)) as u64)
    }
}

struct SchedulerState {
    plan: FaultPlan,
    rng: FaultRng,
    dynamic_enabled: bool,
    call_partitions: Vec<(SiteFilter, CallFault)>,
    stream_partitions: Vec<(SiteFilter, StreamFault)>,
    counts: HashMap<OccurrenceKey, usize>,
    trace: Vec<TraceEntry>,
}

impl SchedulerState {
    #[cfg(any(test, feature = "deterministic"))]
    fn new(seed: Seed, plan: FaultPlan) -> Self {
        Self {
            plan,
            rng: FaultRng::new(seed),
            dynamic_enabled: true,
            call_partitions: Vec::new(),
            stream_partitions: Vec::new(),
            counts: HashMap::new(),
            trace: Vec::new(),
        }
    }

    fn call_fault_decision(fault: &CallFault) -> CallDecision {
        match fault {
            CallFault::Refuse(anomaly) => CallDecision::Refuse(anomaly.clone()),
            CallFault::Delay(duration) => CallDecision::Delay(*duration),
            CallFault::LoseAck => CallDecision::LoseAck,
            CallFault::CorruptBytes => CallDecision::CorruptBytes,
        }
    }

    fn stream_fault_decision(fault: &StreamFault) -> StreamDecision {
        match fault {
            StreamFault::Delay(duration) => StreamDecision::Delay(*duration),
            StreamFault::Sever => StreamDecision::Sever,
            StreamFault::Fragment(bytes) => StreamDecision::Fragment(*bytes),
        }
    }

    fn call_rule_matches(
        rule: &CallRule,
        process: &ProcessIdentity,
        site: &CallSite,
        occurrence: usize,
    ) -> bool {
        let process_ok = rule.process.as_ref().is_none_or(|p| p == process);
        let domain_ok = rule.domain == site.domain();
        let op_ok = rule.operation.as_deref().is_none_or(|op| op == site.operation());
        let detail_ok = rule.detail.as_deref().is_none_or(|detail| detail == site.detail());
        deterministic_step::site_filter_matches(process_ok, domain_ok, op_ok, detail_ok)
            && rule.occurrence.matches(occurrence)
    }

    fn stream_rule_matches(
        rule: &StreamRule,
        process: &ProcessIdentity,
        site: &StreamSite,
        occurrence: usize,
    ) -> bool {
        let process_ok = rule.process.as_ref().is_none_or(|p| p == process);
        let domain_ok = rule.domain == site.domain();
        let op_ok = rule.operation.as_deref().is_none_or(|op| op == site.operation());
        let detail_ok = rule.detail.as_deref().is_none_or(|detail| detail == site.detail());
        deterministic_step::site_filter_matches(process_ok, domain_ok, op_ok, detail_ok)
            && rule.occurrence.matches(occurrence)
    }

    fn match_call_static(&self, process: &ProcessIdentity, site: &CallSite, occurrence: usize) -> Option<CallDecision> {
        for rule in &self.plan.call_rules {
            if Self::call_rule_matches(rule, process, site, occurrence) {
                return Some(Self::call_fault_decision(&rule.fault));
            }
        }
        for (filter, fault) in &self.call_partitions {
            if filter.matches(process, site.domain(), site.operation(), site.detail()) {
                return Some(Self::call_fault_decision(fault));
            }
        }
        None
    }

    fn match_call_dynamic(&mut self, tick_micros: u128, process: &ProcessIdentity, site: &CallSite) -> CallDecision {
        for window in &self.plan.dynamic.call_windows {
            if window.active_at(tick_micros) && window.filter.matches(process, site.domain(), site.operation(), site.detail()) {
                return Self::call_fault_decision(&window.fault);
            }
        }
        for policy in &self.plan.dynamic.call_policies {
            if policy.filter.matches(process, site.domain(), site.operation(), site.detail()) {
                let sampled = policy.sample(&mut self.rng);
                if sampled != CallDecision::Proceed {
                    return sampled;
                }
            }
        }
        CallDecision::Proceed
    }

    fn decide_call(
        &mut self,
        tick_micros: u128,
        process: &ProcessIdentity,
        site: &CallSite,
        occurrence: usize,
    ) -> CallDecision {
        if let Some(decision) = self.match_call_static(process, site, occurrence) {
            return decision;
        }
        if !self.dynamic_enabled {
            return CallDecision::Proceed;
        }
        self.match_call_dynamic(tick_micros, process, site)
    }

    fn match_stream_static(&self, process: &ProcessIdentity, site: &StreamSite, occurrence: usize) -> Option<StreamDecision> {
        for rule in &self.plan.stream_rules {
            if Self::stream_rule_matches(rule, process, site, occurrence) {
                return Some(Self::stream_fault_decision(&rule.fault));
            }
        }
        for (filter, fault) in &self.stream_partitions {
            if filter.matches(process, site.domain(), site.operation(), site.detail()) {
                return Some(Self::stream_fault_decision(fault));
            }
        }
        None
    }

    fn match_stream_dynamic(&mut self, tick_micros: u128, process: &ProcessIdentity, site: &StreamSite) -> StreamDecision {
        for window in &self.plan.dynamic.stream_windows {
            if window.active_at(tick_micros) && window.filter.matches(process, site.domain(), site.operation(), site.detail()) {
                return Self::stream_fault_decision(&window.fault);
            }
        }
        for policy in &self.plan.dynamic.stream_policies {
            if policy.filter.matches(process, site.domain(), site.operation(), site.detail()) {
                let sampled = policy.sample(&mut self.rng);
                if sampled != StreamDecision::Proceed {
                    return sampled;
                }
            }
        }
        StreamDecision::Proceed
    }

    fn decide_stream(
        &mut self,
        tick_micros: u128,
        process: &ProcessIdentity,
        site: &StreamSite,
        occurrence: usize,
    ) -> StreamDecision {
        if let Some(decision) = self.match_stream_static(process, site, occurrence) {
            return decision;
        }
        if !self.dynamic_enabled {
            return StreamDecision::Proceed;
        }
        self.match_stream_dynamic(tick_micros, process, site)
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
    origin: std::time::Instant,
    base_elapsed: Duration,
    monotonic: Arc<dyn Monotonic>,
}

impl Consultation {
    /// Installs or replaces a runtime call partition for all sites matching `filter`.
    pub fn partition_call(&self, filter: SiteFilter, fault: CallFault) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some((_, existing)) = state.call_partitions.iter_mut().find(|(f, _)| f == &filter) {
            *existing = fault;
        } else {
            state.call_partitions.push((filter, fault));
        }
    }

    /// Removes a runtime call partition matching `filter`; returns `true` if one was active.
    pub fn heal_call(&self, filter: &SiteFilter) -> bool {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let before = state.call_partitions.len();
        state.call_partitions.retain(|(f, _)| f != filter);
        state.call_partitions.len() != before
    }

    /// Installs or replaces a runtime stream partition for all sites matching `filter`.
    pub fn partition_stream(&self, filter: SiteFilter, fault: StreamFault) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some((_, existing)) = state.stream_partitions.iter_mut().find(|(f, _)| f == &filter) {
            *existing = fault;
        } else {
            state.stream_partitions.push((filter, fault));
        }
    }

    /// Removes a runtime stream partition matching `filter`; returns `true` if one was active.
    pub fn heal_stream(&self, filter: &SiteFilter) -> bool {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let before = state.stream_partitions.len();
        state.stream_partitions.retain(|(f, _)| f != filter);
        state.stream_partitions.len() != before
    }

    /// Clears all active runtime call and stream partitions.
    pub fn heal_all(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.call_partitions.clear();
        state.stream_partitions.clear();
    }

    /// Enables or pauses dynamic probabilistic policies and time windows without dropping trace history.
    pub fn set_dynamic_enabled(&self, enabled: bool) {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .dynamic_enabled = enabled;
    }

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
        let decision = state.decide_call(tick_micros, process, site, occurrence);
        let outcome = match &decision {
            CallDecision::Proceed => TraceOutcome::Proceed,
            CallDecision::Delay(d) => TraceOutcome::Delay(*d),
            CallDecision::Refuse(a) => TraceOutcome::Refuse(a.code.name.to_owned()),
            CallDecision::LoseAck => TraceOutcome::LoseAck,
            CallDecision::CorruptBytes => TraceOutcome::CorruptBytes,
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
        Ok(matches!(
            self.consult_call_effect_async(process, site).await?,
            CallEffect::LoseAck
        ))
    }

    /// Consults a call site, awaits any [`CallDecision::Delay`], and returns the post-call [`CallEffect`]
    /// (`Proceed`, `LoseAck`, or `CorruptBytes`).
    pub async fn consult_call_effect_async(
        &self,
        process: &ProcessIdentity,
        site: &CallSite,
    ) -> Result<CallEffect> {
        match self.consult_call(process, site) {
            CallDecision::Proceed => Ok(CallEffect::Proceed),
            CallDecision::Delay(duration) => {
                self.monotonic.sleep(duration).await;
                Ok(CallEffect::Proceed)
            }
            CallDecision::Refuse(anomaly) => Err(anomaly),
            CallDecision::LoseAck => Ok(CallEffect::LoseAck),
            CallDecision::CorruptBytes => Ok(CallEffect::CorruptBytes),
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
        let decision = state.decide_stream(tick_micros, process, site, occurrence);
        let outcome = match &decision {
            StreamDecision::Proceed => TraceOutcome::Proceed,
            StreamDecision::Delay(d) => TraceOutcome::Delay(*d),
            StreamDecision::Sever => TraceOutcome::Sever,
            StreamDecision::Fragment(bytes) => TraceOutcome::Fragment(*bytes),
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
            StreamDecision::Fragment(_) => false,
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
        self.base_elapsed.as_micros().saturating_add(
            self.monotonic.now().into_std()
                .saturating_duration_since(self.origin)
                .as_micros(),
        )
    }
}

/// Generic sequence reduction for shrinking failing deterministic scenarios (Pass O §2, N10(a)).
pub mod replay {
    use crate::deterministic_step;

    #[allow(clippy::indexing_slicing, reason = "Verus proves `ddmin_boundary` stays within `plan.len()`.")]
    fn try_chunks<Step, Error>(
        plan: &mut Vec<Step>,
        parts: usize,
        reproduces: &mut impl FnMut(&[Step]) -> std::result::Result<bool, Error>,
    ) -> std::result::Result<bool, Error> {
        let len = plan.len();
        for i in 0..parts {
            let start = deterministic_step::ddmin_boundary(len, parts, i);
            let end = deterministic_step::ddmin_boundary(len, parts, i + 1);
            if reproduces(&plan[start..end])? {
                plan.truncate(end);
                plan.drain(..start);
                return Ok(true);
            }
        }
        Ok(false)
    }

    #[allow(clippy::indexing_slicing, reason = "Verus proves `ddmin_boundary` stays within `plan.len()`.")]
    fn try_complements<Step, Error>(
        plan: &mut Vec<Step>,
        parts: usize,
        reproduces: &mut impl FnMut(&[Step]) -> std::result::Result<bool, Error>,
    ) -> std::result::Result<bool, Error> {
        let len = plan.len();
        for i in 0..parts {
            let start = deterministic_step::ddmin_boundary(len, parts, i);
            let end = deterministic_step::ddmin_boundary(len, parts, i + 1);
            let kept = len - (end - start);
            plan[start..].rotate_left(end - start);
            if reproduces(&plan[..kept])? {
                plan.truncate(kept);
                return Ok(true);
            }
            plan[start..].rotate_right(end - start);
        }
        Ok(false)
    }

    fn reduce_step<Step, Error>(
        plan: &mut Vec<Step>,
        parts: &mut usize,
        reproduces: &mut impl FnMut(&[Step]) -> std::result::Result<bool, Error>,
    ) -> std::result::Result<bool, Error> {
        if try_chunks(plan, *parts, reproduces)? {
            *parts = 2;
            return Ok(true);
        }
        if *parts > 2 && try_complements(plan, *parts, reproduces)? {
            *parts -= 1;
            return Ok(true);
        }
        if *parts == plan.len() {
            return Ok(false);
        }
        *parts = deterministic_step::ddmin_next_parts(*parts, plan.len());
        Ok(true)
    }

    /// Zeller's ddmin, preserving order and returning a 1-minimal reproducer of `first_failure`.
    /// A single isolated cause takes logarithmically many trials, though arbitrary predicates can be quadratic.
    pub fn reduce<Step, Failure: PartialEq, Error>(
        mut plan: Vec<Step>,
        first_failure: &Failure,
        mut replay: impl FnMut(&[Step]) -> std::result::Result<Option<Failure>, Error>,
    ) -> std::result::Result<Vec<Step>, Error> {
        let mut reproduces = |steps: &[Step]| -> std::result::Result<bool, Error> {
            Ok(replay(steps)?.as_ref() == Some(first_failure))
        };
        if plan.is_empty() || reproduces(&[])? {
            return Ok(Vec::new());
        }
        let mut parts = 2;
        while plan.len() > 1 && reduce_step(&mut plan, &mut parts, &mut reproduces)? {}
        Ok(plan)
    }

    struct HierarchicalState<'a, Failure, F> {
        first_failure: &'a Failure,
        max_trials: usize,
        trials: usize,
        rejected: std::collections::HashSet<(usize, usize)>,
        replay: F,
    }

    impl<'a, Failure: PartialEq, F> HierarchicalState<'a, Failure, F> {
        #[allow(clippy::indexing_slicing, reason = "Partition widths always sum to `plan.len()`.")]
        fn discard<Step, Error>(
            &mut self,
            plan: &mut Vec<Step>,
            start: usize,
            width: usize,
        ) -> std::result::Result<Option<bool>, Error>
        where
            F: FnMut(&[Step]) -> std::result::Result<Option<Failure>, Error>,
        {
            if self.rejected.contains(&(start, width)) {
                return Ok(Some(false));
            }
            if deterministic_step::ddmin_trials_exhausted(self.max_trials, self.trials) {
                return Ok(None);
            }
            self.trials += 1;
            let kept = plan.len() - width;
            plan[start..].rotate_left(width);
            if (self.replay)(&plan[..kept])?.as_ref() == Some(self.first_failure) {
                plan.truncate(kept);
                self.rejected.clear();
                Ok(Some(true))
            } else {
                plan[start..].rotate_right(width);
                self.rejected.insert((start, width));
                Ok(Some(false))
            }
        }

        fn bisect_width<Step, Error>(
            &mut self,
            plan: &mut Vec<Step>,
            start: &mut usize,
            width: usize,
            next: &mut Vec<usize>,
        ) -> std::result::Result<bool, Error>
        where
            F: FnMut(&[Step]) -> std::result::Result<Option<Failure>, Error>,
        {
            if width == 1 {
                next.push(1);
                *start += 1;
                return Ok(true);
            }
            let (left, right) = deterministic_step::ddmin_bisect(width);
            let Some(drop_right) = self.discard(plan, *start + left, right)? else { return Ok(false) };
            if drop_right {
                next.push(left);
                *start += left;
                return Ok(true);
            }
            let Some(drop_left) = self.discard(plan, *start, left)? else { return Ok(false) };
            if !drop_left {
                next.push(left);
                *start += left;
            }
            next.push(right);
            *start += right;
            Ok(true)
        }

        fn bisect_rounds<Step, Error>(
            &mut self,
            plan: &mut Vec<Step>,
            widths: &mut Vec<usize>,
            rounds: u32,
        ) -> std::result::Result<bool, Error>
        where
            F: FnMut(&[Step]) -> std::result::Result<Option<Failure>, Error>,
        {
            for _ in 0..rounds {
                if widths.len() == plan.len() {
                    break;
                }
                let mut next = Vec::new();
                let mut start = 0;
                for &width in widths.iter() {
                    if !self.bisect_width(plan, &mut start, width, &mut next)? {
                        return Ok(false);
                    }
                }
                *widths = next;
            }
            Ok(true)
        }

        #[allow(clippy::indexing_slicing, reason = "`index < widths.len()` is checked by the loop condition.")]
        fn sweep_stage<Step, Error>(
            &mut self,
            plan: &mut Vec<Step>,
            widths: &mut Vec<usize>,
        ) -> std::result::Result<bool, Error>
        where
            F: FnMut(&[Step]) -> std::result::Result<Option<Failure>, Error>,
        {
            let mut index = 0;
            let mut start = 0;
            while widths.len() > 1 && index < widths.len() {
                match self.discard(plan, start, widths[index])? {
                    None => return Ok(false),
                    Some(true) => {
                        widths.remove(index);
                        index = 0;
                        start = 0;
                    }
                    Some(false) => {
                        start += widths[index];
                        index += 1;
                    }
                }
            }
            Ok(true)
        }
    }

    /// Two-stage, complement-first ddmin for an ordered plan known to reproduce `first_failure`.
    /// First minimize up to eight contiguous buckets, then refine only survivors down to steps.
    /// Zero allows unlimited trials and yields a 1-minimal plan for deterministic replays.
    /// A positive cap counts every replay, including the empty plan, and returns the smallest
    /// reproducing plan found so far, which may still contain removable steps.
    pub fn reduce_hierarchical<Step, Failure: PartialEq, Error>(
        mut plan: Vec<Step>,
        first_failure: &Failure,
        max_trials: usize,
        mut replay: impl FnMut(&[Step]) -> std::result::Result<Option<Failure>, Error>,
    ) -> std::result::Result<Vec<Step>, Error> {
        let len = plan.len();
        if len == 0 || replay(&[])?.as_ref() == Some(first_failure) {
            return Ok(Vec::new());
        }
        let mut state = HierarchicalState {
            first_failure,
            max_trials,
            trials: 1,
            rejected: std::collections::HashSet::new(),
            replay,
        };
        let mut widths = vec![len];
        for rounds in [3, usize::BITS] {
            if !state.bisect_rounds(&mut plan, &mut widths, rounds)? || !state.sweep_stage(&mut plan, &mut widths)? {
                return Ok(plan);
            }
            if widths.len() == plan.len() {
                break;
            }
        }
        Ok(plan)
    }
}

#[cfg(any(test, feature = "deterministic"))]
/// Passive virtual time source deriving every reading from the paused runtime owned by [`DeterministicEffects`].
/// Has neither a setter nor a public constructor.
struct VirtualTime {
    executor: tokio::runtime::Handle,
    origin: tokio::time::Instant,
    epoch: WallTime,
    base_elapsed: Duration,
}

#[cfg(any(test, feature = "deterministic"))]
impl Monotonic for VirtualTime {
    // Owned lease workers run on this same paused thread. Offload remains inline.
    fn spawn(
        &self, task: bijection_effects::Task,
    ) -> std::result::Result<bijection_effects::Spawned, bijection_effects::Task> {
        let running = self.executor.spawn(task);
        Ok(bijection_effects::Spawned::aborting(move || running.abort()))
    }

    fn now(&self) -> Tick {
        Tick::from_std(tokio::time::Instant::now().into_std())
    }

    /// Virtual time never suspends: elapsed virtual time since this port's origin (including any
    /// inherited parent duration after [`DeterministicEffects::fork_snapshot`]).
    fn through_suspend(&self) -> Option<Duration> {
        Some(
            self.base_elapsed
                .saturating_add(tokio::time::Instant::now().saturating_duration_since(self.origin)),
        )
    }

    fn sleep_until(&self, deadline: Tick) -> Pause<'_> {
        Box::pin(tokio::time::sleep_until(tokio::time::Instant::from_std(deadline.into_std())))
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
        let elapsed = self
            .base_elapsed
            .saturating_add(tokio::time::Instant::now().saturating_duration_since(self.origin));
        self.epoch.saturating_add(elapsed)
    }
}

#[cfg(any(test, feature = "deterministic"))]
/// Passive deterministic PRNG (SplitMix64) seeded from [`Seed`].
pub struct SeededEntropy {
    state: Mutex<u64>,
}

#[cfg(any(test, feature = "deterministic"))]
impl SeededEntropy {
    pub fn new(seed: Seed) -> Self {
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
    fn fill_bytes(&self, dest: &mut [u8]) -> std::result::Result<(), EntropyFailed> {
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

    fn draw_u64(&self) -> std::result::Result<u64, EntropyFailed> {
        Ok(self.next_u64())
    }
}

#[cfg(any(test, feature = "deterministic"))]
/// Domain-separation component index for thread-scoped deterministic UUID/random-byte calls inside
/// [`DeterministicEffects::block_on`].
const THREAD_ENTROPY_COMPONENT: u64 = 0xE470_0000_0000_0002;

#[cfg(any(test, feature = "deterministic"))]
/// Whether tasks of a deterministic runtime may open sockets of the host.
enum Sockets {
    Refused,
    Host,
}

#[cfg(any(test, feature = "deterministic"))]
/// Active Object owning the sole paused single-threaded Tokio runtime, the [`FaultPlan`],
/// per-site occurrence counts, and the replay trace, and handing out a coherent virtual [`Effects`].
/// Virtual time advances only through that runtime's auto-advance while futures sleep on [`Monotonic::sleep_until`].
/// Deterministic effects carry no [`CpuMeter`](crate::CpuMeter).
pub struct DeterministicEffects {
    runtime: tokio::runtime::Runtime,
    seed: Seed,
    epoch: WallTime,
    origin: tokio::time::Instant,
    base_elapsed: Duration,
    state: Arc<Mutex<SchedulerState>>,
    effects: Effects,
    thread_entropy: Arc<SeededEntropy>,
}

#[cfg(any(test, feature = "deterministic"))]
impl DeterministicEffects {
    pub fn new(seed: Seed, faults: FaultPlan) -> Result<Self> {
        Self::with_epoch(seed, DEFAULT_EPOCH, faults)
    }

    pub fn with_epoch(seed: Seed, epoch: WallTime, faults: FaultPlan) -> Result<Self> {
        Self::build(seed, epoch, Duration::ZERO, SchedulerState::new(seed, faults), None, Sockets::Refused)
    }

    /// [`Self::with_epoch`] for a test on virtual time whose fixtures open real loopback sockets. When their bytes
    /// arrive is up to the host, so a run does not replay from its seed.
    pub fn with_host_sockets(seed: Seed, epoch: WallTime, faults: FaultPlan) -> Result<Self> {
        Self::build(seed, epoch, Duration::ZERO, SchedulerState::new(seed, faults), None, Sockets::Host)
    }

    pub fn with_on_park(
        seed: Seed,
        epoch: WallTime,
        faults: FaultPlan,
        on_park: impl Fn() + Send + Sync + 'static,
    ) -> Result<Self> {
        Self::build(
            seed,
            epoch,
            Duration::ZERO,
            SchedulerState::new(seed, faults),
            Some(Box::new(on_park)),
            Sockets::Refused,
        )
    }

    /// Forks a fresh paused deterministic runtime at the exact virtual clock instant of `self`,
    /// preserving `through_suspend()` and `wall().now()` continuity while re-seeding entropy and
    /// fault sampling with `branch_seed`. When `faults` is `None`, inherits the parent's current
    /// [`FaultPlan`] and active runtime partitions.
    pub fn fork_snapshot(&self, branch_seed: Seed, faults: Option<FaultPlan>) -> Result<Self> {
        let parent_elapsed = self.elapsed();
        let next_state = {
            let guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match faults {
                Some(plan) => SchedulerState::new(branch_seed, plan),
                None => SchedulerState {
                    plan: guard.plan.clone(),
                    rng: FaultRng::new(branch_seed),
                    dynamic_enabled: guard.dynamic_enabled,
                    call_partitions: guard.call_partitions.clone(),
                    stream_partitions: guard.stream_partitions.clone(),
                    counts: guard.counts.clone(),
                    trace: Vec::new(),
                },
            }
        };
        Self::build(branch_seed, self.epoch, parent_elapsed, next_state, None, Sockets::Refused)
    }

    /// Total virtual duration elapsed since the root epoch (including inherited parent elapsed
    /// time after [`Self::fork_snapshot`]).
    pub fn elapsed(&self) -> Duration {
        let local = self.runtime.block_on(async {
            tokio::time::Instant::now().saturating_duration_since(self.origin)
        });
        self.base_elapsed.saturating_add(local)
    }

    fn build(
        seed: Seed,
        epoch: WallTime,
        base_elapsed: Duration,
        scheduler_state: SchedulerState,
        on_park: Option<Box<dyn Fn() + Send + Sync + 'static>>,
        sockets: Sockets,
    ) -> Result<Self> {
        let mut builder = tokio::runtime::Builder::new_current_thread();
        // The I/O driver asks the host for events at every yield and at every step of the paused clock.
        if let Sockets::Host = sockets {
            builder.enable_io();
        }
        builder
            .enable_time()
            .start_paused(true)
            .rng_seed(tokio::runtime::RngSeed::from_bytes(&seed.0.to_le_bytes()));
        if let Some(on_park) = on_park {
            builder.on_thread_park(on_park);
        }
        let runtime = builder.build().map_err(|error| {
            Anomaly::from_code(crate::errors::DETERMINISTIC_RUNTIME, format!("Could not build paused deterministic runtime: {error}"))
        })?;
        let origin = runtime.block_on(async { tokio::time::Instant::now() });
        let time = Arc::new(VirtualTime {
            origin,
            epoch,
            base_elapsed,
            executor: runtime.handle().clone(),
        });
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
            epoch,
            origin,
            base_elapsed,
            state: Arc::new(Mutex::new(scheduler_state)),
            effects,
            thread_entropy: Arc::new(SeededEntropy::new(seed.component(THREAD_ENTROPY_COMPONENT))),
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
            origin: self.origin.into_std(),
            base_elapsed: self.base_elapsed,
            monotonic: Arc::clone(self.effects.monotonic()),
        }
    }

    pub fn handle(&self) -> &tokio::runtime::Handle {
        self.runtime.handle()
    }

    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        let entropy = Arc::clone(&self.thread_entropy);
        rtdb_buggify::determinism::with_entropy(move |dest| {
            let _ = entropy.fill_bytes(dest);
        }, || self.runtime.block_on(future))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn suspends_accumulate_in_the_boot_reading_without_advancing_ticks() {
        let clock = SuspendClock::default();
        let start = clock.now();
        assert_eq!(clock.through_suspend(), Some(Duration::ZERO));

        clock.suspend(Duration::from_secs(2));
        assert_eq!(clock.now(), start);
        assert_eq!(clock.through_suspend(), Some(Duration::from_secs(2)));

        tokio::time::advance(Duration::from_secs(3)).await;
        clock.suspend(Duration::from_secs(7));
        assert_eq!(clock.now().saturating_duration_since(start), Duration::from_secs(3));
        assert_eq!(clock.through_suspend(), Some(Duration::from_secs(12)));
    }

    #[test]
    fn owned_tasks_share_the_paused_clock_and_abort_on_drop() {
        let driver = DeterministicEffects::new(Seed(23), FaultPlan::empty()).unwrap();
        let effects = driver.effects();
        let clock = effects.monotonic();
        assert!(!clock.parallel());
        let (send, receive) = std::sync::mpsc::channel();
        let wall = effects.wall().clone();
        let worker = clock.spawn(Box::pin(async move {
            send.send(wall.now()).unwrap();
            tokio::time::sleep(Duration::from_secs(2)).await;
            send.send(wall.now()).unwrap();
        })).unwrap_or_else(|_| panic!("the paused runtime accepts a lease worker"));
        driver.block_on(async {
            clock.sleep(Duration::from_secs(1)).await;
            assert_eq!(receive.try_recv().unwrap(), DEFAULT_EPOCH);
            drop(worker);
            clock.sleep(Duration::from_secs(2)).await;
            assert_eq!(receive.try_recv(), Err(std::sync::mpsc::TryRecvError::Disconnected));
        });
    }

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
    fn replay_reduce_bisects_non_clone_steps_and_rejects_other_failures() {
        struct Step(usize);
        let mut trials = 0;
        let reduced = replay::reduce((0..1024).map(Step).collect(), &true, |steps| {
            trials += 1;
            Ok::<_, ()>(Some(steps.iter().any(|step| step.0 == 1023)))
        })
        .unwrap();
        assert_eq!(reduced.len(), 1);
        assert_eq!(reduced[0].0, 1023);
        assert!(trials <= 21);
    }

    #[test]
    fn replay_reduce_restores_order_between_complements_and_propagates_errors() {
        let plan: Vec<_> = (0..11).collect();
        let reduced = replay::reduce(plan.clone(), &(), |steps| {
            assert!(steps.windows(2).all(|pair| pair[0] < pair[1]));
            Ok::<_, ()>((steps.contains(&0) && steps.contains(&10)).then_some(()))
        })
        .unwrap();
        assert_eq!(reduced, [0, 10]);
        let error = replay::reduce(plan, &(), |steps| {
            if steps.len() == 8 { Err("replay") } else { Ok(None) }
        });
        assert_eq!(error, Err("replay"));
    }

    #[test]
    fn replay_reduce_handles_empty_and_singleton_reproducers() {
        for plan in [vec![], vec![1], vec![1, 2]] {
            let reduced = replay::reduce(plan, &(), |_| Ok::<_, ()>(Some(()))).unwrap();
            assert!(reduced.is_empty());
        }
        assert_eq!(replay::reduce(vec![1], &(), |_| Ok::<_, ()>(None)), Ok(vec![1]));
    }

    #[test]
    fn hierarchical_ddmin_isolates_two_distant_steps_in_under_25_trials() {
        let plan: Vec<_> = (0..128).collect();
        let failure = |ids: &[usize]| {
            Ok::<_, ()>((ids.contains(&19) && ids.contains(&100)).then_some(()))
        };
        let mut flat_trials = 0;
        let flat = replay::reduce(plan.clone(), &(), |ids| {
            flat_trials += 1;
            failure(ids)
        })
        .unwrap();
        let mut trials = 0;
        let reduced = replay::reduce_hierarchical(plan, &(), 0, |ids| {
            trials += 1;
            assert!(ids.windows(2).all(|pair| pair[0] < pair[1]));
            failure(ids)
        })
        .unwrap();
        assert_eq!(reduced, [19, 100]);
        assert_eq!(reduced, flat);
        assert!(trials < 25 && trials < flat_trials, "{trials} hierarchical, {flat_trials} flat");
    }

    #[test]
    fn hierarchical_ddmin_shares_one_budget_and_keeps_the_last_matching_plan() {
        for (limit, expected) in [(1, 128), (2, 64), (4, 16), (5, 8), (6, 8)] {
            let mut trials = 0;
            let reduced = replay::reduce_hierarchical((0..128).collect(), &true, limit, |ids| {
                trials += 1;
                Ok::<_, ()>(Some(ids.contains(&7)))
            })
            .unwrap();
            assert_eq!(trials, limit);
            assert_eq!(reduced, (0..expected).collect::<Vec<_>>());
        }
    }

    #[test]
    fn hierarchical_ddmin_revisits_rejected_deletions_after_the_context_changes() {
        let reduced = replay::reduce_hierarchical(vec![0, 1, 2, 3], &(), 0, |ids| {
            Ok::<_, ()>(matches!(ids, [0, 1, 2, 3] | [0, 1, 2] | [1, 2]).then_some(()))
        })
        .unwrap();
        assert_eq!(reduced, [1, 2]);
    }

    #[test]
    fn hierarchical_ddmin_handles_empty_reproducers_and_propagates_errors() {
        for plan in [vec![], vec![1], vec![1, 2]] {
            let reduced = replay::reduce_hierarchical(plan, &(), 1, |_| Ok::<_, ()>(Some(()))).unwrap();
            assert!(reduced.is_empty());
        }
        let error = replay::reduce_hierarchical(vec![0, 1, 2], &(), 2, |ids| {
            if ids.is_empty() { Ok(None) } else { Err("replay") }
        });
        assert_eq!(error, Err("replay"));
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

    #[test]
    fn dynamic_fault_policies_are_seeded_reproducible_and_logged_to_trace() {
        let fault = Anomaly::from_code(
            rtdb_value::error::Code::new(
                "rtdb.test/dynamic-refuse",
                rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable),
            ),
            "dynamic refuse",
        );
        let plan = FaultPlan::empty()
            .with_call_policy(
                CallPolicy::new(SiteFilter::for_domain("keeper"))
                    .with_refuse(250_000, fault.clone())
                    .with_lose_ack(250_000)
                    .with_delay(250_000, Duration::from_millis(2), Duration::from_millis(10)),
            )
            .with_stream_policy(
                StreamPolicy::new(SiteFilter::for_domain("network"))
                    .with_sever(300_000)
                    .with_delay(300_000, Duration::from_millis(1), Duration::from_millis(5)),
            );

        let run = |seed: Seed| {
            let det = DeterministicEffects::new(seed, plan.clone()).unwrap();
            let c = det.consultation();
            let p = ProcessIdentity::new("node-1");
            det.block_on(async move {
                for i in 0..40 {
                    let _ = c.consult_call(&p, &CallSite::new("keeper", "append", format!("k/{i}")));
                    let _ = c.consult_stream(&p, &StreamSite::new("network", "write", format!("p/{i}")));
                }
            });
            det.trace()
        };

        let trace_a = run(Seed(12345));
        let trace_b = run(Seed(12345));
        let trace_c = run(Seed(99999));

        assert_eq!(trace_a, trace_b);
        assert_ne!(trace_a, trace_c);
        assert_eq!(trace_a.len(), 80);
        assert!(trace_a.iter().any(|e| matches!(e.outcome, TraceOutcome::Refuse(_))));
        assert!(trace_a.iter().any(|e| e.outcome == TraceOutcome::LoseAck));
        assert!(trace_a.iter().any(|e| matches!(e.outcome, TraceOutcome::Delay(_))));
        assert!(trace_a.iter().any(|e| e.outcome == TraceOutcome::Sever));
        assert!(trace_a.iter().any(|e| e.outcome == TraceOutcome::Proceed));
    }

    #[test]
    fn runtime_and_time_window_partitions_fire_heal_and_log_every_verdict() {
        let fault = Anomaly::from_code(
            rtdb_value::error::Code::new(
                "rtdb.test/partitioned",
                rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable),
            ),
            "partitioned",
        );
        let node = ProcessIdentity::new("node-1");
        let site = CallSite::new("keeper", "append", "keeper/1");
        let stream_site = StreamSite::new("network", "write", "peer/2");

        let plan = FaultPlan::empty()
            .with_call_window(CallWindow {
                filter: SiteFilter::for_call(node.clone(), &site),
                start: Duration::from_millis(10),
                end: Duration::from_millis(30),
                fault: CallFault::Refuse(fault.clone()),
            })
            .with_stream_window(StreamWindow {
                filter: SiteFilter::for_stream(node.clone(), &stream_site),
                start: Duration::from_millis(10),
                end: Duration::from_millis(30),
                fault: StreamFault::Sever,
            });

        let det = DeterministicEffects::new(Seed(7), plan).unwrap();
        let c = det.consultation();
        let effects = det.effects();
        det.block_on(async move {
            // t = 0ms: before window
            assert_eq!(c.consult_call(&node, &site), CallDecision::Proceed);
            assert_eq!(c.consult_stream(&node, &stream_site), StreamDecision::Proceed);

            // t = 15ms: inside window
            effects.monotonic().sleep(Duration::from_millis(15)).await;
            assert_eq!(c.consult_call(&node, &site), CallDecision::Refuse(fault.clone()));
            assert_eq!(c.consult_stream(&node, &stream_site), StreamDecision::Sever);

            // t = 35ms: after window healed
            effects.monotonic().sleep(Duration::from_millis(20)).await;
            assert_eq!(c.consult_call(&node, &site), CallDecision::Proceed);
            assert_eq!(c.consult_stream(&node, &stream_site), StreamDecision::Proceed);

            // Runtime partition + heal
            let call_filter = SiteFilter::for_call(node.clone(), &site);
            let stream_filter = SiteFilter::for_stream(node.clone(), &stream_site);
            c.partition_call(call_filter.clone(), CallFault::LoseAck);
            c.partition_stream(stream_filter.clone(), StreamFault::Sever);
            assert_eq!(c.consult_call(&node, &site), CallDecision::LoseAck);
            assert_eq!(c.consult_stream(&node, &stream_site), StreamDecision::Sever);

            assert!(c.heal_call(&call_filter));
            assert!(c.heal_stream(&stream_filter));
            assert_eq!(c.consult_call(&node, &site), CallDecision::Proceed);
            assert_eq!(c.consult_stream(&node, &stream_site), StreamDecision::Proceed);
        });

        let trace = det.trace();
        assert_eq!(trace.len(), 10);
        assert_eq!(trace[2].outcome, TraceOutcome::Refuse("rtdb.test/partitioned".into()));
        assert_eq!(trace[3].outcome, TraceOutcome::Sever);
        assert_eq!(trace[6].outcome, TraceOutcome::LoseAck);
        assert_eq!(trace[7].outcome, TraceOutcome::Sever);
        assert_eq!(trace[8].outcome, TraceOutcome::Proceed);
        assert_eq!(trace[9].outcome, TraceOutcome::Proceed);
    }

    #[test]
    fn dynamic_trace_replays_as_static_plan_and_shrinks_via_replay_reduce() {
        let fault = Anomaly::from_code(
            rtdb_value::error::Code::new(
                "rtdb.test/shrink-refuse",
                rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable),
            ),
            "injected refusal",
        );
        let dynamic_plan = FaultPlan::empty().with_call_policy(
            CallPolicy::new(SiteFilter::for_domain("keeper"))
                .with_refuse(350_000, fault.clone())
                .with_lose_ack(350_000),
        );

        let scenario = |plan: FaultPlan| -> (Vec<TraceEntry>, Option<&'static str>) {
            let det = DeterministicEffects::new(Seed(42), plan).unwrap();
            let c = det.consultation();
            let p = ProcessIdentity::new("writer-1");
            let mut saw_refuse = false;
            let mut saw_lose_ack = false;
            for i in 0..20 {
                match c.consult_call(&p, &CallSite::new("keeper", "append", format!("seg-{i}"))) {
                    CallDecision::Refuse(_) => saw_refuse = true,
                    CallDecision::LoseAck => saw_lose_ack = true,
                    CallDecision::Proceed | CallDecision::Delay(_) | CallDecision::CorruptBytes => {}
                }
            }
            let failure = (saw_refuse && saw_lose_ack).then_some("double-fault");
            (det.trace(), failure)
        };

        let (trace, failure) = scenario(dynamic_plan);
        assert_eq!(failure, Some("double-fault"));

        // Extract non-Proceed trace entries and replay them as a static plan.
        let injected: Vec<TraceEntry> = trace
            .into_iter()
            .filter(|e| e.outcome != TraceOutcome::Proceed)
            .collect();
        assert!(injected.len() > 2);

        let static_plan = FaultPlan::from_trace(&injected, |_| fault.clone());
        let (_, replayed) = scenario(static_plan);
        assert_eq!(replayed, Some("double-fault"));

        // Shrink down to the minimal 2-fault reproducer via replay::reduce.
        let reduced = replay::reduce(injected, &"double-fault", |subset| {
            let plan = FaultPlan::from_trace(subset, |_| fault.clone());
            Ok::<_, std::convert::Infallible>(scenario(plan).1)
        })
        .unwrap();

        assert_eq!(reduced.len(), 2);
        assert!(reduced.iter().any(|e| matches!(e.outcome, TraceOutcome::Refuse(_))));
        assert!(reduced.iter().any(|e| e.outcome == TraceOutcome::LoseAck));
    }

    #[test]
    fn fork_snapshot_preserves_virtual_time_continuity_and_isolates_branches() {
        let parent = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
        let parent_effects = parent.effects();
        parent.block_on(async {
            parent_effects.monotonic().sleep(Duration::from_secs(12)).await;
        });
        let parent_wall = parent.block_on(async { parent_effects.wall().now() });
        let parent_elapsed = parent.elapsed();
        assert_eq!(parent_elapsed, Duration::from_secs(12));

        let branch_a = parent.fork_snapshot(Seed(101), None).unwrap();
        let branch_b = parent.fork_snapshot(Seed(202), None).unwrap();

        let wall_a0 = branch_a.block_on(async { branch_a.effects().wall().now() });
        let wall_b0 = branch_b.block_on(async { branch_b.effects().wall().now() });
        assert_eq!(wall_a0, parent_wall);
        assert_eq!(wall_b0, parent_wall);
        assert_eq!(
            branch_a.block_on(async { branch_a.effects().monotonic().through_suspend() }),
            Some(Duration::from_secs(12))
        );

        branch_a.block_on(async {
            branch_a.effects().monotonic().sleep(Duration::from_secs(5)).await;
        });
        assert_eq!(branch_a.elapsed(), Duration::from_secs(17));
        assert_eq!(branch_b.elapsed(), Duration::from_secs(12));
        assert_ne!(
            branch_a.effects().entropy().draw_u64().unwrap(),
            branch_b.effects().entropy().draw_u64().unwrap()
        );
    }
}

/// Test clock whose timers follow paused Tokio time and whose boot reading also counts explicit host suspends.
#[cfg(any(test, feature = "deterministic"))]
pub struct SuspendClock {
    origin: tokio::time::Instant,
    suspended: Mutex<Duration>,
}

#[cfg(any(test, feature = "deterministic"))]
impl Default for SuspendClock {
    fn default() -> Self {
        Self { origin: tokio::time::Instant::now(), suspended: Default::default() }
    }
}

#[cfg(any(test, feature = "deterministic"))]
impl SuspendClock {
    pub fn suspend(&self, span: Duration) {
        *self.suspended.lock().unwrap_or_else(std::sync::PoisonError::into_inner) += span;
    }
}

#[cfg(any(test, feature = "deterministic"))]
impl Monotonic for SuspendClock {
    fn now(&self) -> Tick { Tick::from_std(tokio::time::Instant::now().into_std()) }
    fn through_suspend(&self) -> Option<Duration> { Some(self.origin.elapsed() + *self.suspended.lock().unwrap_or_else(std::sync::PoisonError::into_inner)) }
    fn sleep_until(&self, deadline: Tick) -> Pause<'_> {
        Box::pin(tokio::time::sleep_until(tokio::time::Instant::from_std(deadline.into_std())))
    }
    fn yield_now(&self) -> Pause<'_> { Box::pin(tokio::task::yield_now()) }
    fn cooperate(&self) -> Pause<'_> { Box::pin(tokio::task::consume_budget()) }
}
