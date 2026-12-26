use rtdb_value::{error::{Anomaly, Result}, time::{Interval, TemporalBounds}, timestamp::Timestamp};

use crate::temporal::{basis_step, event_step, row_step::Reads};

use event_step::Horizon;
pub use event_step::Admission;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Basis {
    horizon: Horizon,
    cap: Timestamp,
}

impl Basis {
    pub fn new(cut: Timestamp, seen: Timestamp, cap: Timestamp) -> Result<Self> {
        if !basis_step::addresses(cut.0, seen.0, cap.0) {
            return Err(Anomaly::from_code(
                crate::errors::INVALID_TEMPORAL_BASIS,
                "The temporal basis requires an addressable cut and admission head, with the cap at or below the cut successor",
            ));
        }
        Ok(Self {
            horizon: Horizon::Applied { cut: cut.0, seen: seen.0 },
            cap,
        })
    }

    /// Selects the empty prefix and retains any applied batch visible at admission.
    pub fn at_genesis(seen: Option<Timestamp>) -> Result<Self> {
        let Some(horizon) = event_step::genesis(seen.map(|head| head.0)) else {
            return Err(Anomaly::from_code(
                crate::errors::INVALID_TEMPORAL_BASIS,
                "The admission head must be an addressable batch time",
            ));
        };
        Ok(Self {
            horizon,
            cap: Timestamp::MIN,
        })
    }

    pub fn cut(self) -> Option<Timestamp> {
        event_step::coordinates(self.horizon).0.map(Timestamp)
    }

    /// Inclusive SQL limit. A cap cannot give an untimed prefix a data time.
    pub fn system_limit(self, cap: Option<Timestamp>) -> Option<Timestamp> {
        self.cut().map(|cut| Timestamp(basis_step::limit(cut.0, cap.map(|cap| cap.0))))
    }

    pub fn seen(self) -> Option<Timestamp> {
        event_step::coordinates(self.horizon).1.map(Timestamp)
    }

    pub fn cap(self) -> Timestamp {
        self.cap
    }

    /// Which events a read at this basis takes.
    pub(super) fn reads(self) -> Reads { Reads::Basis { horizon: self.horizon, cap: self.cap.0 } }

    /// Classifies an event for an IID in the read domain.
    pub fn admit(self, time: Timestamp, erase: bool, already_erased: bool) -> Admission {
        event_step::admit_at(self.horizon, self.cap.0, time.0, erase, already_erased)
    }
}

/// A temporal selector whose expressions have been evaluated and floored to whole chronons.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Selector {
    Default,
    All,
    At(Timestamp),
    FromTo { from: Timestamp, to: Timestamp },
    Between { from: Timestamp, to: Timestamp },
}

impl Selector {
    pub fn interval(self, default: Timestamp) -> Result<Interval> {
        let (lo, hi) = match self {
            Self::Default => return Interval::at(default),
            Self::All => return Ok(Interval::ALL),
            Self::At(at) => return Interval::at(at),
            Self::FromTo { from, to } => basis_step::from_to(from.0, to.0),
            Self::Between { from, to } => basis_step::between(from.0, to.0),
        };
        Interval::from_micros(lo, hi)
    }
}

pub fn query_clock(observed: Timestamp, cut: Timestamp) -> Timestamp {
    Timestamp(basis_step::query_clock(observed.0, cut.0))
}

/// Resolves read selectors at a captured cut. Its system upper endpoint is the exclusive cap.
pub fn window(
    cut: Timestamp,
    clock: Timestamp,
    system: Selector,
    valid: Selector,
) -> Result<TemporalBounds> {
    let valid_time = valid.interval(clock)?;
    let system = system.interval(cut)?;
    let cutoff = cut.next()?;
    let (lo, hi) = basis_step::cap_system(cut.0, cutoff.0, system.lower().0, system.upper().0);
    let system_time = Interval::from_micros(lo, hi)?;
    Ok(TemporalBounds {
        valid_time,
        system_time,
    })
}

/// The part of a system `window` at or after the history `floor`, `None` where the window lies below it entirely.
/// A version that ended at or below the floor is in no such part, whether or not a file still holds it.
pub fn from_floor(floor: Timestamp, window: Interval) -> Result<Option<Interval>> {
    basis_step::from_floor(floor.0, window.lower().0, window.upper().0).map(|(lo, hi)| Interval::from_micros(lo, hi)).transpose()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_system_window_starts_at_the_history_floor() {
        let span = |lo, hi| Interval::from_micros(lo, hi).unwrap();
        let part = |lo, hi| from_floor(Timestamp(20), span(lo, hi)).unwrap();
        assert_eq!(part(i64::MIN, 41), Some(span(20, 41)), "all system time starts at the floor");
        assert_eq!(part(20, 21), Some(span(20, 21)), "the floor itself is readable");
        assert_eq!(part(30, 41), Some(span(30, 41)));
        assert_eq!(part(19, 20), None, "a window that ends at the floor holds no readable instant");
        assert_eq!(part(10, 10), Some(span(10, 10)), "a window of no instant stays empty");
        assert_eq!(from_floor(Timestamp::MIN, Interval::ALL).unwrap(), Some(Interval::ALL));
    }

    #[test]
    fn a_future_system_window_uses_the_captured_cut() {
        let cut = Timestamp(20);
        let bounds = window(
            cut,
            Timestamp(25),
            Selector::FromTo {
                from: Timestamp(30),
                to: Timestamp(40),
            },
            Selector::Default,
        )
        .unwrap();
        assert_eq!(bounds.system_time, Interval::at(cut).unwrap());
        assert_eq!(bounds.valid_time, Interval::at(Timestamp(25)).unwrap());
    }

    #[test]
    fn a_basis_applies_later_erases_only_through_its_admission_head() {
        let basis = Basis::new(Timestamp(20), Timestamp(30), Timestamp(15)).unwrap();
        assert_eq!(basis.admit(Timestamp(14), false, false), Admission::Apply);
        assert_eq!(basis.admit(Timestamp(30), true, false), Admission::Apply);
        assert_eq!(basis.admit(Timestamp(15), false, false), Admission::Skip);
        assert_eq!(basis.admit(Timestamp(15), true, false), Admission::Apply);
        assert_eq!(basis.admit(Timestamp(20), true, false), Admission::Apply);
        assert_eq!(basis.admit(Timestamp(21), true, false), Admission::Apply);
        assert_eq!(basis.admit(Timestamp(21), true, true), Admission::Skip);
        assert_eq!(basis.admit(Timestamp(30), false, false), Admission::Skip);
        assert_eq!(basis.admit(Timestamp(31), true, false), Admission::Skip);
    }

    #[test]
    fn genesis_is_distinct_from_the_first_addressable_batch_time() {
        let first = Timestamp::MIN;
        let unseen = Basis::at_genesis(None).unwrap();
        let prior = Basis::at_genesis(Some(first)).unwrap();
        let applied = Basis::new(first, first, first.next().unwrap()).unwrap();
        assert!(Basis::at_genesis(Some(Timestamp::MAX)).is_err());
        assert_eq!(unseen.seen(), None);
        assert_eq!(prior.seen(), Some(first));
        assert_eq!(prior.system_limit(Some(first)), None);
        assert_eq!(applied.seen(), Some(first));
        assert_eq!(prior.cut(), None);
        assert_eq!(applied.cut(), Some(first));
        assert_eq!(unseen.admit(first, true, false), Admission::Skip);
        assert_eq!(prior.admit(first, true, false), Admission::Apply);
        assert_eq!(prior.admit(first, false, false), Admission::Skip);
        assert_eq!(applied.admit(first, false, false), Admission::Apply);
        assert_eq!(applied.admit(first, true, false), Admission::Apply);
    }

    #[test]
    fn a_reversed_system_range_stays_empty_and_open_is_no_point() {
        let bounds = window(
            Timestamp(20),
            Timestamp(20),
            Selector::Between {
                from: Timestamp(30),
                to: Timestamp(10),
            },
            Selector::All,
        )
        .unwrap();
        assert!(bounds.system_time.is_empty());
        assert!(Selector::At(Timestamp::MAX).interval(Timestamp(0)).is_err());
    }
}
