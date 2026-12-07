use std::{
    fmt,
    future::Future,
    sync::{Arc, Mutex},
};

use rtdb_value::error::{Anomaly, Result};

use crate::{Effects, Entropy, Monotonic, Pause, Tick, WallClock, WallTime};

/// Default wall epoch for deterministic runs (2023-11-14T22:13:20Z).
pub const DEFAULT_EPOCH: WallTime = WallTime::from_micros(1_700_000_000_000_000);

/// Deterministic seed driving virtual entropy and fault selection.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Seed(pub u64);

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

/// Identifies one port fault site consulted by a deterministic decorator.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct FaultSite {
    pub domain: &'static str,
    pub operation: &'static str,
    pub detail: String,
}

impl FaultSite {
    pub fn new(domain: &'static str, operation: &'static str, detail: impl Into<String>) -> Self {
        Self {
            domain,
            operation,
            detail: detail.into(),
        }
    }
}

/// Decision returned by [`Consultation::consult`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FaultDecision {
    Proceed,
    Fail(Anomaly),
}

/// One scheduled fault injection rule in a [`FaultPlan`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FaultRule {
    pub process: Option<ProcessIdentity>,
    pub domain: String,
    pub operation: Option<String>,
    pub anomaly: Anomaly,
}

/// Fault plan handed to [`DeterministicEffects`] at construction.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FaultPlan {
    entries: Vec<FaultRule>,
}

impl FaultPlan {
    pub fn empty() -> Self {
        Self::default()
    }

    pub fn with_rule(mut self, rule: FaultRule) -> Self {
        self.entries.push(rule);
        self
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

/// Passive handle through which deterministic per-port decorators consult [`DeterministicEffects`].
///
/// Constructible only via [`DeterministicEffects::consultation`], so no production or FFI process
/// can construct a fault decorator.
#[derive(Clone)]
pub struct Consultation {
    plan: Arc<FaultPlan>,
}

impl Consultation {
    pub fn consult(&self, process: &ProcessIdentity, site: &FaultSite) -> FaultDecision {
        for rule in &self.plan.entries {
            let process_ok = rule.process.as_ref().is_none_or(|p| p == process);
            let domain_ok = rule.domain == site.domain;
            let op_ok = rule
                .operation
                .as_deref()
                .is_none_or(|op| op == site.operation);
            if process_ok && domain_ok && op_ok {
                return FaultDecision::Fail(rule.anomaly.clone());
            }
        }
        FaultDecision::Proceed
    }
}

/// Passive virtual time source deriving every reading from the paused runtime owned by [`DeterministicEffects`].
/// Has neither a setter nor a public constructor.
struct VirtualTime {
    origin: tokio::time::Instant,
    epoch: WallTime,
}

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

impl WallClock for VirtualTime {
    fn now(&self) -> WallTime {
        let elapsed = tokio::time::Instant::now().saturating_duration_since(self.origin);
        self.epoch.saturating_add(elapsed)
    }
}

/// Passive deterministic PRNG (SplitMix64) seeded from [`Seed`].
struct SeededEntropy {
    state: Mutex<u64>,
}

impl SeededEntropy {
    fn new(seed: Seed) -> Self {
        Self {
            state: Mutex::new(seed.0),
        }
    }

    fn next_u64(&self) -> u64 {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = *state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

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

/// Active Object owning the sole paused single-threaded Tokio runtime and handing out a coherent virtual [`Effects`].
/// Virtual time advances only through that runtime's auto-advance while futures sleep on [`Monotonic::sleep_until`].
/// Deterministic effects carry no [`CpuMeter`](crate::CpuMeter).
pub struct DeterministicEffects {
    runtime: tokio::runtime::Runtime,
    seed: Seed,
    faults: Arc<FaultPlan>,
    effects: Effects,
}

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
            Anomaly::fault(
                "rtdb.effects/deterministic-runtime",
                format!("Could not build paused deterministic runtime: {error}"),
            )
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
            faults: Arc::new(faults),
            effects,
        })
    }

    pub fn effects(&self) -> Effects {
        self.effects.clone()
    }

    pub fn seed(&self) -> Seed {
        self.seed
    }

    pub fn faults(&self) -> &FaultPlan {
        self.faults.as_ref()
    }

    /// Returns the sole fault-consultation handle for deterministic per-port decorators.
    pub fn consultation(&self) -> Consultation {
        Consultation {
            plan: Arc::clone(&self.faults),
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
    use rtdb_value::error::AnomalyCategory;

    #[test]
    fn consultation_fires_matching_process_and_site_rules() {
        let fault = Anomaly::new(
            AnomalyCategory::Unavailable,
            "rtdb.crypt/key-media-fault",
            "injected key media outage",
        );
        let plan = FaultPlan::empty().with_rule(FaultRule {
            process: Some(ProcessIdentity::new("node-a")),
            domain: "key-service".into(),
            operation: Some("state".into()),
            anomaly: fault.clone(),
        });
        let det = DeterministicEffects::new(Seed(7), plan).unwrap();
        let consultation = det.consultation();

        let state_site = FaultSite::new("key-service", "state", "gen-1");
        let wrap_site = FaultSite::new("key-service", "wrap", "gen-1");
        assert_eq!(
            consultation.consult(&ProcessIdentity::new("node-a"), &state_site),
            FaultDecision::Fail(fault)
        );
        assert_eq!(
            consultation.consult(&ProcessIdentity::new("node-b"), &state_site),
            FaultDecision::Proceed
        );
        assert_eq!(
            consultation.consult(&ProcessIdentity::new("node-a"), &wrap_site),
            FaultDecision::Proceed
        );
    }

    #[test]
    fn with_on_park_signals_park_and_advances_virtual_time() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;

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
