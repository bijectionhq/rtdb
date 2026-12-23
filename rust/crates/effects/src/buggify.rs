//! Zero-cost deterministic `BUGGIFY` framework for FoundationDB / TigerBeetle-style swarm testing.
//!
//! When compiled WITHOUT the `buggify` Cargo feature (default and production builds), the
//! [`crate::buggify!`] macro expands to literal `false` so every site is dead-code-eliminated
//! with zero runtime overhead.
//!
//! When compiled WITH `--features rtdb-effects/buggify`, [`BuggifyGuard::enter`] installs a
//! thread-local deterministic swarm configuration for the current seed:
//! - Each named site is activated **independently of hit order** by hashing `(seed, site_name)`
//!   against `activation_ppm` (e.g., 25% of sites activated per seed).
//! - Each hit on an active site draws from the thread's deterministic SplitMix64 PRNG against
//!   the site's firing probability (scaled by `fire_scale_ppm`).
//! - Thread-local isolation allows multiple single-threaded `current_thread` simulation seeds to
//!   execute in parallel across OS worker threads without cross-seed interference or lock contention.

use std::{
    collections::BTreeMap,
    fmt::Write as _,
    sync::{Arc, Mutex},
};

#[cfg(feature = "buggify")]
use std::cell::RefCell;

/// Parts-per-million scale (`1_000_000` = 100%).
pub const BUGGIFY_PPM_SCALE: u32 = 1_000_000;

/// Per-seed swarm configuration for [`BuggifyGuard`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BuggifyConfig {
    /// Probability (ppm) that any given site is activated for this seed (swarm subset).
    pub activation_ppm: u32,
    /// Default firing probability (ppm) when a site does not specify an explicit rate.
    pub default_fire_ppm: u32,
    /// Global multiplier (ppm, `1_000_000` = 1.0x) applied to per-site firing rates.
    pub fire_scale_ppm: u32,
}

impl Default for BuggifyConfig {
    fn default() -> Self {
        Self {
            activation_ppm: 250_000,
            default_fire_ppm: 50_000,
            fire_scale_ppm: BUGGIFY_PPM_SCALE,
        }
    }
}

impl BuggifyConfig {
    /// Activates every site for deterministic targeted tests that need guaranteed firing.
    pub const fn always_active(fire_ppm: u32) -> Self {
        Self {
            activation_ppm: BUGGIFY_PPM_SCALE,
            default_fire_ppm: fire_ppm,
            fire_scale_ppm: BUGGIFY_PPM_SCALE,
        }
    }

    /// Derives a randomized per-seed swarm configuration (varying activation density and firing scale).
    pub fn swarm_for_seed(seed: u64) -> Self {
        let mut s = mix64(seed ^ 0xB066_1F1E_0000_0001);
        let activation_ppm = 150_000 + ((s % 350_001) as u32); // 15%..50% of sites active
        s = mix64(s);
        let fire_scale_ppm = 500_000 + ((s % 1_500_001) as u32); // 0.5x..2.0x fire rate
        Self {
            activation_ppm,
            default_fire_ppm: 60_000,
            fire_scale_ppm,
        }
    }
}

/// Per-site telemetry collected during a single seed run.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SiteStats {
    pub active: bool,
    pub hits: u64,
    pub fires: u64,
}

/// Telemetry report returned when a [`BuggifyGuard`] finishes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BuggifyReport {
    pub seed: u64,
    pub sites: BTreeMap<&'static str, SiteStats>,
}

impl BuggifyReport {
    pub fn total_hits(&self) -> u64 {
        self.sites.values().map(|s| s.hits).sum()
    }

    pub fn total_fires(&self) -> u64 {
        self.sites.values().map(|s| s.fires).sum()
    }

    pub fn active_sites(&self) -> usize {
        self.sites.values().filter(|s| s.active).count()
    }

    pub fn fired_sites(&self) -> usize {
        self.sites.values().filter(|s| s.fires > 0).count()
    }
}

/// Aggregated per-site telemetry across a multi-seed simulation sweep.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SweepSiteStats {
    pub active_seeds: u64,
    pub hits: u64,
    pub fires: u64,
}

/// Thread-safe accumulator aggregating [`BuggifyReport`]s across parallel simulation seeds.
#[derive(Clone, Default)]
pub struct BuggifySweepStats {
    sites: Arc<Mutex<BTreeMap<&'static str, SweepSiteStats>>>,
}

impl BuggifySweepStats {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn merge(&self, report: &BuggifyReport) {
        let mut map = self
            .sites
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (&site, stats) in &report.sites {
            let entry = map.entry(site).or_default();
            if stats.active {
                entry.active_seeds += 1;
            }
            entry.hits += stats.hits;
            entry.fires += stats.fires;
        }
    }

    pub fn snapshot(&self) -> BTreeMap<&'static str, SweepSiteStats> {
        self.sites
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub fn total_fires(&self) -> u64 {
        self.snapshot().values().map(|s| s.fires).sum()
    }

    pub fn format_summary(&self) -> String {
        let snap = self.snapshot();
        let mut out = String::new();
        for (site, s) in &snap {
            let _ = writeln!(
                out,
                "  {site:<48} active_seeds={:<4} hits={:<7} fires={}",
                s.active_seeds, s.hits, s.fires
            );
        }
        out
    }
}

/// Returns `true` if the `rtdb-effects/buggify` Cargo feature was enabled at compile time.
pub const fn is_compiled() -> bool {
    cfg!(feature = "buggify")
}

#[cfg(feature = "buggify")]
struct BuggifyState {
    seed: u64,
    config: BuggifyConfig,
    enabled: bool,
    rng: u64,
    sites: BTreeMap<&'static str, SiteStats>,
}

#[cfg(feature = "buggify")]
impl BuggifyState {
    fn new(seed: u64, config: BuggifyConfig) -> Self {
        Self {
            seed,
            config,
            enabled: true,
            rng: mix64(seed ^ 0xB066_1F1E_5EED_0001),
            sites: BTreeMap::new(),
        }
    }

    fn next_u64(&mut self) -> u64 {
        self.rng = self.rng.wrapping_add(0x9E37_79B9_7F4A_7C15);
        mix64(self.rng)
    }

    fn check(&mut self, site: &'static str, prob_ppm: Option<u32>) -> bool {
        if !self.enabled {
            return false;
        }
        let seed = self.seed;
        let activation_ppm = self.config.activation_ppm;
        let stats = self.sites.entry(site).or_insert_with(|| {
            let hash = mix64(seed ^ fnv1a64(site.as_bytes()));
            let active = (hash % u64::from(BUGGIFY_PPM_SCALE)) < u64::from(activation_ppm);
            SiteStats {
                active,
                hits: 0,
                fires: 0,
            }
        });
        stats.hits += 1;
        if !stats.active {
            return false;
        }
        let base_ppm = prob_ppm.unwrap_or(self.config.default_fire_ppm);
        if base_ppm == 0 || self.config.fire_scale_ppm == 0 {
            return false;
        }
        let scaled = (u64::from(base_ppm) * u64::from(self.config.fire_scale_ppm))
            / u64::from(BUGGIFY_PPM_SCALE);
        let effective_ppm = scaled.clamp(1, u64::from(BUGGIFY_PPM_SCALE));
        let roll = self.next_u64() % u64::from(BUGGIFY_PPM_SCALE);
        if roll < effective_ppm {
            // Re-fetch after `next_u64` borrow.
            if let Some(entry) = self.sites.get_mut(site) {
                entry.fires += 1;
            }
            true
        } else {
            false
        }
    }
}

#[cfg(feature = "buggify")]
thread_local! {
    static BUGGIFY_STATE: RefCell<Option<BuggifyState>> = const { RefCell::new(None) };
}

/// Evaluates one `BUGGIFY` site against the active thread-local simulation seed.
#[cfg(feature = "buggify")]
#[inline]
pub fn check(site: &'static str, prob_ppm: Option<u32>) -> bool {
    BUGGIFY_STATE.with(|cell| {
        let mut borrow = cell.borrow_mut();
        let Some(state) = borrow.as_mut() else {
            return false;
        };
        state.check(site, prob_ppm)
    })
}

/// Enables or pauses `BUGGIFY` firing on the current simulation thread without discarding stats.
pub fn set_enabled(_enabled: bool) {
    #[cfg(feature = "buggify")]
    BUGGIFY_STATE.with(|cell| {
        if let Some(state) = cell.borrow_mut().as_mut() {
            state.enabled = _enabled;
        }
    });
}

/// RAII scope guard binding a deterministic per-seed `BUGGIFY` state to the current OS thread.
pub struct BuggifyGuard {
    seed: u64,
    #[cfg(feature = "buggify")]
    previous: Option<BuggifyState>,
    finished: bool,
}

impl BuggifyGuard {
    /// Installs a deterministic `BUGGIFY` state for `seed` under `config` on the current thread.
    pub fn enter(seed: u64, _config: BuggifyConfig) -> Self {
        #[cfg(feature = "buggify")]
        let previous = BUGGIFY_STATE.with(|cell| cell.borrow_mut().replace(BuggifyState::new(seed, _config)));
        Self {
            seed,
            #[cfg(feature = "buggify")]
            previous,
            finished: false,
        }
    }

    /// Consumes the guard, restores any outer scope, and returns the collected per-site stats.
    pub fn finish(mut self) -> BuggifyReport {
        self.finished = true;
        #[cfg(feature = "buggify")]
        {
            let previous = self.previous.take();
            let current = BUGGIFY_STATE.with(|cell| {
                let mut borrow = cell.borrow_mut();
                let current = borrow.take();
                *borrow = previous;
                current
            });
            match current {
                Some(state) => BuggifyReport {
                    seed: state.seed,
                    sites: state.sites,
                },
                None => BuggifyReport {
                    seed: self.seed,
                    sites: BTreeMap::new(),
                },
            }
        }
        #[cfg(not(feature = "buggify"))]
        {
            BuggifyReport {
                seed: self.seed,
                sites: BTreeMap::new(),
            }
        }
    }
}

impl Drop for BuggifyGuard {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        #[cfg(feature = "buggify")]
        {
            let previous = self.previous.take();
            BUGGIFY_STATE.with(|cell| {
                *cell.borrow_mut() = previous;
            });
        }
    }
}

const fn mix64(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

#[cfg(feature = "buggify")]
#[allow(clippy::indexing_slicing, reason = "The loop condition bounds the index. A `const fn` has no iterator.")]
const fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    let mut i = 0;
    while i < bytes.len() {
        hash ^= bytes[i] as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        i += 1;
    }
    hash
}

/// Evaluates a deterministic `BUGGIFY` site.
///
/// Compiles to literal `false` with zero runtime overhead unless `rtdb-effects/buggify` is enabled.
#[cfg(feature = "buggify")]
#[macro_export]
macro_rules! buggify {
    ($site:expr) => {
        $crate::buggify::check($site, None)
    };
    ($site:expr, $prob_ppm:expr) => {
        $crate::buggify::check($site, Some($prob_ppm))
    };
}

/// Evaluates a deterministic `BUGGIFY` site (compiled out to `false` without feature `buggify`).
#[cfg(not(feature = "buggify"))]
#[macro_export]
macro_rules! buggify {
    ($site:expr) => {
        false
    };
    ($site:expr, $prob_ppm:expr) => {
        false
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buggify_macro_is_deterministic_and_zero_cost_when_disabled() {
        let guard_a = BuggifyGuard::enter(42, BuggifyConfig::always_active(250_000));
        let mut seq_a = Vec::new();
        for _ in 0..32 {
            seq_a.push(crate::buggify!("test.site_a"));
            seq_a.push(crate::buggify!("test.site_b", 500_000));
        }
        let report_a = guard_a.finish();

        let guard_b = BuggifyGuard::enter(42, BuggifyConfig::always_active(250_000));
        let mut seq_b = Vec::new();
        for _ in 0..32 {
            seq_b.push(crate::buggify!("test.site_a"));
            seq_b.push(crate::buggify!("test.site_b", 500_000));
        }
        let report_b = guard_b.finish();

        assert_eq!(seq_a, seq_b);
        assert_eq!(report_a, report_b);
        if is_compiled() {
            assert!(report_a.total_fires() > 0);
        } else {
            assert!(seq_a.iter().all(|&b| !b));
            assert_eq!(report_a.total_fires(), 0);
        }
    }
}
