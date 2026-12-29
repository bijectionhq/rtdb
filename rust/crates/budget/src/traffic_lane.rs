//! Traffic-lane classification and concurrency admission with reserved interactive headroom.
//!
//! Requests arriving over the adapter boundary carry an explicit [`TrafficLane`] (`interactive`,
//! `bulk`, or `background`). [`LaneConcurrencyGate`] guarantees that [`TrafficLane::Bulk`] and
//! [`TrafficLane::Background`] work combined can never consume [`TrafficLane::Interactive`]'s
//! reserved concurrency headroom, while letting interactive work burst into idle capacity. A gate made with
//! [`LaneConcurrencyGate::with_total`] keeps one place that interactive work cannot take. [`lanes`] decides.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lanes;

use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use rtdb_value::error::{Anomaly, Overload, Result};

use lanes::{Exhausted, Lanes};
pub use lanes::{LaneConcurrencyLimits, LaneConcurrencySnapshot, TrafficLane};

use rtdb_domain::traffic_lane::{BACKGROUND, BULK, INTERACTIVE};

/// Default total concurrent scan budget per host when no tighter limit is configured.
pub const DEFAULT_MAX_CONCURRENT_SCANS: usize = 64;

impl TrafficLane {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Interactive => INTERACTIVE,
            Self::Bulk => BULK,
            Self::Background => BACKGROUND,
        }
    }

    /// Parses the canonical wire label (`interactive`, `bulk`, `background`) case-insensitively
    /// without accepting surrounding whitespace or unknown tokens.
    pub fn parse(raw: &str) -> Option<Self> {
        lanes::parse_label(raw.as_bytes(), INTERACTIVE.as_bytes(), BULK.as_bytes(), BACKGROUND.as_bytes())
    }
}

impl fmt::Display for TrafficLane {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Passive concurrency gate isolating [`TrafficLane::Interactive`] headroom from
/// [`TrafficLane::Bulk`] and [`TrafficLane::Background`] saturation.
#[derive(Debug)]
pub struct LaneConcurrencyGate {
    lanes: Mutex<Lanes>,
}

/// RAII concurrency permit released on drop.
#[derive(Debug)]
pub struct LanePermit {
    gate: Arc<LaneConcurrencyGate>,
    lane: TrafficLane,
}

impl Drop for LanePermit {
    fn drop(&mut self) { self.gate.lanes().give_back(self.lane); }
}

impl LaneConcurrencyGate {
    pub fn new(limits: LaneConcurrencyLimits) -> Arc<Self> { Arc::new(Self { lanes: Mutex::new(Lanes::new(limits)) }) }

    /// A gate of `total` places, of which interactive work leaves one to bulk and background work if there are three.
    pub fn with_total(total: usize) -> Arc<Self> { Self::new(LaneConcurrencyLimits::from_total_keeping_one(total)) }

    fn lanes(&self) -> MutexGuard<'_, Lanes> { self.lanes.lock().unwrap_or_else(PoisonError::into_inner) }

    /// Attempts to acquire one concurrency permit in `lane`, refusing immediately with
    /// [`Overload::IoLane`] when `lane` or the shared non-interactive cap is saturated.
    pub fn try_acquire(self: &Arc<Self>, lane: TrafficLane) -> Result<LanePermit> {
        match self.lanes().take(lane) {
            Ok(()) => Ok(LanePermit { gate: Arc::clone(self), lane }),
            Err(exhausted) => Err(Anomaly::overloaded(Overload::IoLane, match exhausted {
                Exhausted::Gate => format!("The {lane} concurrency budget is exhausted"),
                Exhausted::Lane => format!("The {lane} traffic lane concurrency budget is exhausted"),
            })),
        }
    }

    pub fn snapshot(&self) -> LaneConcurrencySnapshot { self.lanes().used() }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_lane_spends_the_interactive_reserve() {
        let gate = LaneConcurrencyGate::new(LaneConcurrencyLimits::new(1, 1, 0, 0));
        let permit = gate.try_acquire(TrafficLane::default()).unwrap();
        assert_eq!(gate.snapshot().active_interactive, 1);
        drop(permit);
        assert_eq!(gate.snapshot().active_total(), 0);
    }

    #[test]
    fn traffic_lane_parsing_is_case_insensitive_and_rejects_unknown_or_padded_labels() {
        assert_eq!(TrafficLane::parse("interactive"), Some(TrafficLane::Interactive));
        assert_eq!(TrafficLane::parse("INTERACTIVE"), Some(TrafficLane::Interactive));
        assert_eq!(TrafficLane::parse("bulk"), Some(TrafficLane::Bulk));
        assert_eq!(TrafficLane::parse("Bulk"), Some(TrafficLane::Bulk));
        assert_eq!(TrafficLane::parse("background"), Some(TrafficLane::Background));
        assert_eq!(TrafficLane::parse(""), None);
        assert_eq!(TrafficLane::parse(" bulk "), None);
        assert_eq!(TrafficLane::parse("urgent"), None);
        for lane in [TrafficLane::Interactive, TrafficLane::Bulk, TrafficLane::Background] {
            assert_eq!(TrafficLane::parse(lane.as_str()), Some(lane));
            assert_eq!(TrafficLane::parse(&lane.as_str().to_ascii_uppercase()), Some(lane));
        }
        assert_eq!(TrafficLane::parse("BaCkGrOuNd"), Some(TrafficLane::Background));
        assert_eq!(TrafficLane::parse("bulK"), None);
        assert_eq!(TrafficLane::parse("bül"), None);
        assert_eq!(TrafficLane::parse("bulk\0"), None);
        assert_eq!(TrafficLane::parse("bul"), None);
        assert_eq!(TrafficLane::parse("bul["), None);
    }

    #[test]
    fn a_mixed_case_request_spends_only_the_place_its_label_names() {
        let gate = LaneConcurrencyGate::new(LaneConcurrencyLimits::new(4, 1, 1, 2));
        let bulk = gate.try_acquire(TrafficLane::parse("bUlK").unwrap()).unwrap();
        let background = gate.try_acquire(TrafficLane::parse("BaCkGrOuNd").unwrap()).unwrap();
        let before = gate.snapshot();
        assert_eq!(before, LaneConcurrencySnapshot { active_interactive: 0, active_bulk: 1, active_background: 1 });
        assert!(gate.try_acquire(TrafficLane::parse("BULK").unwrap()).is_err());
        assert_eq!(gate.snapshot(), before);
        drop(bulk);
        assert_eq!(gate.snapshot(), LaneConcurrencySnapshot { active_interactive: 0, active_bulk: 0, active_background: 1 });
        drop(background);
        assert_eq!(gate.snapshot().active_total(), 0);
    }

    #[test]
    fn default_lane_limits_round_only_after_scaling() {
        for total in [2, 3, 64, 99, 100, 101, usize::MAX / 60 + 1, usize::MAX] {
            let limits = LaneConcurrencyLimits::from_total(total);
            let floor = |rate: u128| ((total as u128 * rate / 100) as usize).max(1);
            assert_eq!(limits.interactive_reserve, floor(60));
            assert_eq!(limits.bulk_max, floor(30));
            assert_eq!(limits.background_max, floor(15));
            assert_eq!(limits.interactive_max, total);
            let keeping = LaneConcurrencyLimits::from_total_keeping_one(total);
            assert_eq!(keeping, LaneConcurrencyLimits { interactive_max: if total < 3 { total } else { total - 1 }, ..limits });
        }
    }

    #[test]
    fn interactive_work_that_fills_the_gate_leaves_a_place_to_the_others() {
        for lane in [TrafficLane::Bulk, TrafficLane::Background] {
            let gate = LaneConcurrencyGate::with_total(64);
            let interactive: Vec<_> = (0..63).map(|_| gate.try_acquire(TrafficLane::Interactive).unwrap()).collect();
            assert_eq!(gate.try_acquire(TrafficLane::Interactive).unwrap_err().overload(), Some(Overload::IoLane));
            let kept = gate.try_acquire(lane).unwrap();
            assert_eq!(gate.try_acquire(lane).unwrap_err().overload(), Some(Overload::IoLane));
            drop(kept);
            assert!(gate.try_acquire(TrafficLane::Interactive).is_err());
            drop(gate.try_acquire(lane).unwrap());
            drop(interactive);
            assert_eq!(gate.snapshot().active_total(), 0);
        }
    }

    #[test]
    fn a_refusal_leaves_the_snapshot_and_names_the_saturated_limit() {
        let gate = LaneConcurrencyGate::new(LaneConcurrencyLimits::new(4, 1, 1, 2));
        let bulk = gate.try_acquire(TrafficLane::Bulk).unwrap();
        let background = gate.try_acquire(TrafficLane::Background).unwrap();
        let interactive = gate.try_acquire(TrafficLane::Interactive).unwrap();
        let before = gate.snapshot();
        assert_eq!(before.active_total(), 3);
        assert_eq!(gate.lanes().take(TrafficLane::Bulk), Err(Exhausted::Lane));
        assert_eq!(gate.snapshot(), before);
        let last = gate.try_acquire(TrafficLane::Background).unwrap();
        assert_eq!(gate.lanes().take(TrafficLane::Bulk), Err(Exhausted::Gate));
        assert_eq!(gate.snapshot().active_background, 2);
        assert_eq!(gate.snapshot().active_total(), 4);
        drop((bulk, background, interactive, last));
        assert_eq!(gate.snapshot().active_total(), 0);
    }

    #[test]
    fn bulk_and_background_saturation_preserve_interactive_headroom() {
        let gate = LaneConcurrencyGate::new(LaneConcurrencyLimits::new(5, 3, 2, 2));
        let b1 = gate.try_acquire(TrafficLane::Bulk).unwrap();
        let bg1 = gate.try_acquire(TrafficLane::Background).unwrap();

        // Combined non-interactive ceiling (5 - 3 = 2) is reached.
        assert_eq!(
            gate.try_acquire(TrafficLane::Bulk).unwrap_err().overload(),
            Some(Overload::IoLane),
        );
        assert_eq!(
            gate.try_acquire(TrafficLane::Background).unwrap_err().overload(),
            Some(Overload::IoLane),
        );

        // Interactive still has all 3 reserved slots available.
        let i1 = gate.try_acquire(TrafficLane::Interactive).unwrap();
        let i2 = gate.try_acquire(TrafficLane::Interactive).unwrap();
        let i3 = gate.try_acquire(TrafficLane::Interactive).unwrap();
        assert_eq!(
            gate.try_acquire(TrafficLane::Interactive).unwrap_err().overload(),
            Some(Overload::IoLane),
        );

        drop((b1, bg1));
        // Interactive can burst into idle capacity up to total=5.
        let i4 = gate.try_acquire(TrafficLane::Interactive).unwrap();
        let i5 = gate.try_acquire(TrafficLane::Interactive).unwrap();
        assert_eq!(gate.snapshot().active_interactive, 5);
        drop((i1, i2, i3, i4, i5));
        assert_eq!(gate.snapshot().active_total(), 0);
    }
}
