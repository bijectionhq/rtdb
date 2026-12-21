//! Traffic-lane classification and concurrency admission with reserved interactive headroom.
//!
//! Requests arriving over the adapter boundary carry an explicit [`TrafficLane`] (`interactive`,
//! `bulk`, or `background`). [`LaneConcurrencyGate`] guarantees that [`TrafficLane::Bulk`] and
//! [`TrafficLane::Background`] work combined can never consume [`TrafficLane::Interactive`]'s
//! reserved concurrency headroom, while letting interactive work burst into idle capacity.

use std::fmt;
use std::sync::{Arc, Mutex};

use rtdb_value::{budget::count_admits_one, error::{Anomaly, Overload, Result}};

/// gRPC metadata header carrying the caller's traffic lane across the Bijection <-> RTDB boundary.
pub const TRAFFIC_LANE_HEADER: &str = "x-bijection-traffic-lane";

/// Latency isolation class for incoming requests and scan admission.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TrafficLane {
    /// Low-latency point reads, mutations, and reactive watch steps.
    #[default]
    Interactive,
    /// Large range scans, columnar exports, and bulk replay transfers.
    Bulk,
    /// Maintenance, recovery, and asynchronous background refreshes.
    Background,
}

impl TrafficLane {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Interactive => "interactive",
            Self::Bulk => "bulk",
            Self::Background => "background",
        }
    }

    /// Parses the canonical wire label (`interactive`, `bulk`, `background`) case-insensitively
    /// without accepting surrounding whitespace or unknown tokens.
    pub fn parse(raw: &str) -> Option<Self> {
        if raw.eq_ignore_ascii_case("interactive") {
            Some(Self::Interactive)
        } else if raw.eq_ignore_ascii_case("bulk") {
            Some(Self::Bulk)
        } else if raw.eq_ignore_ascii_case("background") {
            Some(Self::Background)
        } else {
            None
        }
    }

    /// Lower numeric rank means higher scheduling priority.
    pub const fn priority_rank(self) -> u8 {
        match self {
            Self::Interactive => 0,
            Self::Bulk => 1,
            Self::Background => 2,
        }
    }
}

impl fmt::Display for TrafficLane {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Concurrency partition across [`TrafficLane`] values with strict interactive headroom reservation.
///
/// A Logkeeper `Budget.slots` at three levels, each admitting by [`count_admits_one`]: the installed `total`; inside it the
/// non-interactive quota `total - interactive_reserve`; inside that the `bulk_max` and `background_max` quotas. Interactive
/// work has no quota of its own and is admitted by the total alone, so the reserve is what the non-interactive quota
/// leaves (`Budget.quotas_compose`: non-interactive work within its quota never takes the reserve).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LaneConcurrencyLimits {
    total: usize,
    interactive_reserve: usize,
    bulk_max: usize,
    background_max: usize,
}

impl LaneConcurrencyLimits {
    /// Constructs normalized concurrency limits enforcing that `Bulk + Background` combined can
    /// never exceed `total - interactive_reserve`.
    pub fn new(
        total: usize,
        interactive_reserve: usize,
        bulk_max: usize,
        background_max: usize,
    ) -> Self {
        let total = total.max(1);
        let interactive_reserve = interactive_reserve.min(total);
        let non_interactive_max = total.saturating_sub(interactive_reserve);
        Self {
            total,
            interactive_reserve,
            bulk_max: bulk_max.min(non_interactive_max),
            background_max: background_max.min(non_interactive_max),
        }
    }

    /// Derives default lane limits from a total concurrency ceiling, reserving 60% for
    /// [`TrafficLane::Interactive`] whenever `total >= 2`.
    pub fn from_total(total: usize) -> Self {
        let total = total.max(1);
        if total == 1 {
            return Self::new(1, 0, 1, 1);
        }
        // Divide whole hundreds first so even usize::MAX has exact floor percentages.
        let percent = |rate: usize| (total / 100) * rate + (total % 100) * rate / 100;
        let interactive_reserve = percent(60).max(1).min(total - 1);
        let non_interactive_max = total - interactive_reserve;
        let bulk_max = percent(30).max(1).min(non_interactive_max);
        let background_max = percent(15).max(1).min(non_interactive_max);
        Self::new(total, interactive_reserve, bulk_max, background_max)
    }

    pub const fn total(self) -> usize {
        self.total
    }

    pub const fn interactive_reserve(self) -> usize {
        self.interactive_reserve
    }

    pub const fn non_interactive_max(self) -> usize {
        self.total.saturating_sub(self.interactive_reserve)
    }

    pub const fn bulk_max(self) -> usize {
        self.bulk_max
    }

    pub const fn background_max(self) -> usize {
        self.background_max
    }
}

/// Point-in-time occupancy snapshot of a [`LaneConcurrencyGate`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LaneConcurrencySnapshot {
    pub limits: LaneConcurrencyLimits,
    pub active_interactive: usize,
    pub active_bulk: usize,
    pub active_background: usize,
}

impl LaneConcurrencySnapshot {
    pub const fn active_total(self) -> usize {
        self.active_interactive + self.active_bulk + self.active_background
    }
}

#[derive(Debug, Default)]
struct ActiveCounts {
    interactive: usize,
    bulk: usize,
    background: usize,
}

impl ActiveCounts {
    fn total(&self) -> usize {
        self.interactive + self.bulk + self.background
    }

    fn non_interactive(&self) -> usize {
        self.bulk + self.background
    }
}

/// Passive concurrency gate isolating [`TrafficLane::Interactive`] headroom from
/// [`TrafficLane::Bulk`] and [`TrafficLane::Background`] saturation.
#[derive(Debug)]
pub struct LaneConcurrencyGate {
    limits: LaneConcurrencyLimits,
    counts: Mutex<ActiveCounts>,
}

/// RAII concurrency permit released on drop.
#[derive(Debug)]
pub struct LanePermit {
    gate: Arc<LaneConcurrencyGate>,
    lane: TrafficLane,
}

impl LanePermit {
    pub const fn lane(&self) -> TrafficLane {
        self.lane
    }
}

impl Drop for LanePermit {
    fn drop(&mut self) {
        let mut counts = self.gate.counts.lock().unwrap_or_else(|p| p.into_inner());
        match self.lane {
            TrafficLane::Interactive => counts.interactive = counts.interactive.saturating_sub(1),
            TrafficLane::Bulk => counts.bulk = counts.bulk.saturating_sub(1),
            TrafficLane::Background => counts.background = counts.background.saturating_sub(1),
        }
    }
}

impl LaneConcurrencyGate {
    pub fn new(limits: LaneConcurrencyLimits) -> Arc<Self> {
        Arc::new(Self {
            limits,
            counts: Mutex::new(ActiveCounts::default()),
        })
    }

    pub fn with_total(total: usize) -> Arc<Self> {
        Self::new(LaneConcurrencyLimits::from_total(total))
    }

    pub const fn limits(&self) -> LaneConcurrencyLimits {
        self.limits
    }

    /// Attempts to acquire one concurrency permit in `lane`, refusing immediately with
    /// [`Overload::IoLane`] when `lane` or the shared non-interactive cap is saturated.
    pub fn try_acquire(self: &Arc<Self>, lane: TrafficLane) -> Result<LanePermit> {
        let mut counts = self.counts.lock().unwrap_or_else(|p| p.into_inner());
        if !count_admits_one(counts.total(), self.limits.total) {
            return Err(Anomaly::overloaded(
                Overload::IoLane,
                format!("The {lane} concurrency budget is exhausted"),
            ));
        }
        match lane {
            TrafficLane::Interactive => {
                counts.interactive += 1;
            }
            TrafficLane::Bulk => {
                if !count_admits_one(counts.bulk, self.limits.bulk_max)
                    || !count_admits_one(counts.non_interactive(), self.limits.non_interactive_max())
                {
                    return Err(Anomaly::overloaded(
                        Overload::IoLane,
                        "The bulk traffic lane concurrency budget is exhausted",
                    ));
                }
                counts.bulk += 1;
            }
            TrafficLane::Background => {
                if !count_admits_one(counts.background, self.limits.background_max)
                    || !count_admits_one(counts.non_interactive(), self.limits.non_interactive_max())
                {
                    return Err(Anomaly::overloaded(
                        Overload::IoLane,
                        "The background traffic lane concurrency budget is exhausted",
                    ));
                }
                counts.background += 1;
            }
        }
        Ok(LanePermit {
            gate: Arc::clone(self),
            lane,
        })
    }

    pub fn snapshot(&self) -> LaneConcurrencySnapshot {
        let counts = self.counts.lock().unwrap_or_else(|p| p.into_inner());
        LaneConcurrencySnapshot {
            limits: self.limits,
            active_interactive: counts.interactive,
            active_bulk: counts.bulk,
            active_background: counts.background,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
    }

    #[test]
    fn default_lane_limits_round_only_after_scaling() {
        for total in [2, 3, 64, 99, 100, 101, usize::MAX / 60 + 1, usize::MAX] {
            let limits = LaneConcurrencyLimits::from_total(total);
            let floor = |rate: u128| ((total as u128 * rate / 100) as usize).max(1);
            assert_eq!(limits.interactive_reserve(), floor(60));
            assert_eq!(limits.bulk_max(), floor(30));
            assert_eq!(limits.background_max(), floor(15));
        }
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
