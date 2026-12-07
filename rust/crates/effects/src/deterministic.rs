use std::{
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

/// Fault plan handed to [`DeterministicEffects`] at construction.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FaultPlan {
    entries: Vec<String>,
}

impl FaultPlan {
    pub fn empty() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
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
    faults: FaultPlan,
    effects: Effects,
}

impl DeterministicEffects {
    pub fn new(seed: Seed, faults: FaultPlan) -> Result<Self> {
        Self::with_epoch(seed, DEFAULT_EPOCH, faults)
    }

    pub fn with_epoch(seed: Seed, epoch: WallTime, faults: FaultPlan) -> Result<Self> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .map_err(|error| {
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
            faults,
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
        &self.faults
    }

    pub fn handle(&self) -> &tokio::runtime::Handle {
        self.runtime.handle()
    }

    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.runtime.block_on(future)
    }
}
