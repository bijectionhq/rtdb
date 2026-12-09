//! Deployment-wide erasure policy: legal deadline bound, rewrite bound, in-flight read bound,
//! and the deployment-wide valid-time grain equal to the longest history window (35 days).

use std::{sync::Arc, time::Duration};

use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp};

use super::LineageErasures;

/// The legal deadline bound from an erase's admission to physical unreadability (30 days).
pub const LEGAL_ERASURE_BOUND: Duration = Duration::from_secs(30 * 24 * 60 * 60);

/// Computes an erase's legal physical-unreadability deadline from its committed system time.
pub fn legal_erase_by(system_time: Timestamp) -> Timestamp {
    Timestamp(
        system_time
            .0
            .saturating_add(i64::try_from(LEGAL_ERASURE_BOUND.as_micros()).unwrap_or(i64::MAX)),
    )
}

/// The operational target from an erase's admission to its physical purge, past which the store alerts (24 hours).
pub const PURGE_TARGET: Duration = Duration::from_secs(24 * 60 * 60);

/// Computes an erase's operational purge target from its committed system time.
pub fn purge_target(system_time: Timestamp) -> Timestamp {
    Timestamp(system_time.0.saturating_add(i64::try_from(PURGE_TARGET.as_micros()).unwrap_or(i64::MAX)))
}

/// What the erase job is given past an erase's in-flight deadline to land its rewrite and its punctures.
pub const ERASE_REWRITE_BOUND: Duration = Duration::from_secs(28 * 24 * 60 * 60);

/// The deployment-wide valid-time grain held outside a sealed unit: equal to the longest history window (35 days).
pub const VALID_TIME_GRAIN_MICROS: i64 = 35 * 86_400_000_000;

/// Retryable: a re-opened read holds every erase acknowledged so far.
pub const ERASED_SINCE_BASIS: &str = "rtdb/erased-since-basis";

/// Deployment-wide erasure policy fixed per storage root.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ErasurePolicy {
    pub legal_bound: Duration,
    pub rewrite_bound: Duration,
    pub inflight: EraseInflight,
    pub valid_time_grain_micros: i64,
}

impl ErasurePolicy {
    pub fn new(inflight: EraseInflight) -> Self {
        Self {
            legal_bound: LEGAL_ERASURE_BOUND,
            rewrite_bound: ERASE_REWRITE_BOUND,
            inflight,
            valid_time_grain_micros: VALID_TIME_GRAIN_MICROS,
        }
    }

    pub fn valid_time_grain_micros(&self) -> i64 {
        self.valid_time_grain_micros
    }
}

impl Default for ErasurePolicy {
    fn default() -> Self {
        Self::new(EraseInflight::DEFAULT)
    }
}

/// `T_INFLIGHT`: a cell's bound on how long after an erase's admission work opened before it may still read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EraseInflight(Duration);

impl EraseInflight {
    pub const DEFAULT: Self = Self(Duration::from_secs(60 * 60));
    pub const MIN: Duration = Duration::from_secs(60);
    pub const MAX: Duration = Duration::from_secs(24 * 60 * 60);

    /// Refuses [`crate::errors::INVALID_ERASE_INFLIGHT`] outside [`Self::MIN`]..=[`Self::MAX`], and where `inflight` and `rewrite`
    /// together pass [`LEGAL_ERASURE_BOUND`].
    pub fn new(inflight: Duration, rewrite: Duration) -> Result<Self> {
        if !(Self::MIN..=Self::MAX).contains(&inflight) {
            return Err(Anomaly::from_code(crate::errors::INVALID_ERASE_INFLIGHT,
                format!("T_INFLIGHT is {inflight:?}; it lies between {:?} and {:?}", Self::MIN, Self::MAX)));
        }
        if inflight.checked_add(rewrite).is_none_or(|total| total > LEGAL_ERASURE_BOUND) {
            return Err(Anomaly::from_code(crate::errors::INVALID_ERASE_INFLIGHT, format!(
                "T_INFLIGHT {inflight:?} and the rewrite bound {rewrite:?} together pass the legal erasure bound {LEGAL_ERASURE_BOUND:?}")));
        }
        Ok(Self(inflight))
    }

    /// The bound an erase recorded when it was admitted, read back: it held then, whatever the cell's bound is now.
    /// Refuses [`crate::errors::RECORDED_ERASE_INFLIGHT`] outside [`Self::MIN`]..=[`Self::MAX`].
    pub fn recorded(inflight: Duration) -> Result<Self> {
        if !(Self::MIN..=Self::MAX).contains(&inflight) {
            return Err(Anomaly::from_code(crate::errors::RECORDED_ERASE_INFLIGHT, format!("An erase recorded T_INFLIGHT {inflight:?}, outside its bounds")));
        }
        Ok(Self(inflight))
    }

    pub fn duration(self) -> Duration { self.0 }

    /// The latest keeper-witnessed time at which work whose masks miss the erase admitted at `t_e` is still served.
    pub fn deadline(self, t_e: Timestamp) -> Timestamp {
        Timestamp(t_e.0.saturating_add(i64::try_from(self.0.as_micros()).unwrap_or(i64::MAX)))
    }
}

/// Refuses [`ERASED_SINCE_BASIS`] once `witnessed_lower`, the lower bound of a fresh keeper witness, is past
/// `deadline`, the earliest in-flight deadline of an erase the work's masks miss.
pub fn require_within(deadline: Timestamp, witnessed_lower: Timestamp) -> Result<()> {
    if witnessed_lower <= deadline { return Ok(()); }
    Err(Anomaly::from_code(crate::errors::ERASED_SINCE_BASIS, format!(
        "This work's basis predates an acknowledged erase whose in-flight deadline {} has passed: re-open it", deadline.0)))
}

impl Default for EraseInflight {
    fn default() -> Self { Self::DEFAULT }
}

/// The applied position and masks captured by work in flight.
pub trait EraseBasis {
    fn erase_position(&self) -> u64;
    fn erase_masks(&self) -> Arc<LineageErasures>;
}

/// Supplies the current ledger masks and local erase history when work is delivered.
pub trait EraseHead: EraseBasis {
    fn erases_above(&self, position: u64) -> Vec<(u64, Timestamp)>;
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use rtdb_value::id::{Iid, TableRef};

    use super::*;
    use crate::erasure::ErasedSubjects;

    const HOUR: Duration = Duration::from_secs(60 * 60);

    fn erased(t_e: i64, iids: &[u8]) -> ErasedSubjects {
        let table = TableRef::new("public", "docs");
        ErasedSubjects { t_e: Timestamp(t_e), tables: BTreeMap::from([(table, iids.iter().map(|byte| (Iid([*byte; 16]), u64::MAX)).collect())]), versions: BTreeMap::new() }
    }

    #[test]
    fn t_inflight_lies_between_a_minute_and_a_day_and_is_an_hour_unless_a_cell_names_one() {
        assert_eq!(EraseInflight::default().duration(), HOUR);
        assert!(EraseInflight::new(Duration::from_secs(60), ERASE_REWRITE_BOUND).is_ok());
        assert!(EraseInflight::new(24 * HOUR, ERASE_REWRITE_BOUND).is_ok());
        assert_eq!(EraseInflight::new(Duration::from_secs(59), ERASE_REWRITE_BOUND).unwrap_err().code, crate::errors::INVALID_ERASE_INFLIGHT.name);
        assert_eq!(EraseInflight::new(24 * HOUR + Duration::from_secs(1), ERASE_REWRITE_BOUND).unwrap_err().code, crate::errors::INVALID_ERASE_INFLIGHT.name);
    }

    #[test]
    fn a_config_whose_in_flight_and_rewrite_bounds_pass_the_legal_bound_is_refused() {
        let rewrite = LEGAL_ERASURE_BOUND - 12 * HOUR;
        assert!(EraseInflight::new(12 * HOUR, rewrite).is_ok());
        assert_eq!(EraseInflight::new(12 * HOUR + Duration::from_secs(1), rewrite).unwrap_err().code, crate::errors::INVALID_ERASE_INFLIGHT.name);
        assert_eq!(EraseInflight::new(HOUR, Duration::MAX).unwrap_err().code, crate::errors::INVALID_ERASE_INFLIGHT.name);
    }

    #[test]
    fn a_read_finishing_within_the_deadline_is_served_and_one_past_it_is_refused_retryably() {
        let inflight = EraseInflight::new(HOUR, ERASE_REWRITE_BOUND).unwrap();
        let hour = i64::try_from(HOUR.as_micros()).unwrap();
        let t_e = Timestamp(1_000);
        assert!(require_within(inflight.deadline(t_e), Timestamp(1_000 + hour)).is_ok());
        let refused = require_within(inflight.deadline(t_e), Timestamp(1_000 + hour + 1)).unwrap_err();
        assert_eq!((refused.code.as_str(), refused.category()), (ERASED_SINCE_BASIS, AnomalyCategory::Busy));
    }

    #[test]
    fn masks_miss_an_erase_they_hold_through_an_earlier_admission_or_not_at_all() {
        let unrecorded = |t_e: Timestamp| Timestamp(t_e.0 + 1_000);
        let mut held = LineageErasures::default();
        held.add(&erased(10, &[1]));
        let mut current = held.clone();
        assert_eq!(current.earliest_unheld_deadline(&held, unrecorded), None);
        current.add(&erased(30, &[1]));
        current.add(&erased(20, &[2]));
        current.read_own_through(Some(9));
        assert_eq!(current.earliest_unheld_deadline(&held, unrecorded), Some(Timestamp(1_020)));
        assert_eq!(held.earliest_unheld_deadline(&current, unrecorded), None);
    }

    #[test]
    fn a_read_missing_two_erases_of_one_iid_is_held_to_the_earlier_ones_shorter_bound() {
        let (hour, day) = (i64::try_from(HOUR.as_micros()).unwrap(), i64::try_from((24 * HOUR).as_micros()).unwrap());
        let mut held = LineageErasures::default();
        held.read_own_through(Some(1));
        let mut current = LineageErasures::default();
        current.add(&erased(100, &[1]));
        current.record_inflight_until(Timestamp(100), Timestamp(100 + hour));
        current.add(&erased(200, &[1]));
        current.record_inflight_until(Timestamp(200), Timestamp(200 + day));
        current.read_own_through(Some(3));
        let unrecorded = |t_e: Timestamp| Timestamp(t_e.0 + day);
        assert_eq!(current.earliest_unheld_deadline(&held, unrecorded), Some(Timestamp(100 + hour)));
        assert_eq!(require_within(Timestamp(100 + hour), Timestamp(100 + hour + 1)).unwrap_err().code, ERASED_SINCE_BASIS);

        let mut through_first = held.clone();
        through_first.add(&erased(100, &[1]));
        assert_eq!(current.earliest_unheld_deadline(&through_first, unrecorded), Some(Timestamp(200 + day)));
    }

    #[test]
    fn each_missed_erase_is_held_to_the_bound_it_recorded_not_the_cells_bound_now() {
        let hour = i64::try_from(HOUR.as_micros()).unwrap();
        let mut held = LineageErasures::default();
        held.read_own_through(Some(1));
        let mut current = LineageErasures::default();
        current.add(&erased(100, &[1]));
        current.record_inflight_until(Timestamp(100), Timestamp(100 + hour));
        current.read_own_through(Some(2));
        let raised = EraseInflight::new(24 * HOUR, ERASE_REWRITE_BOUND).unwrap();
        let deadline = current.earliest_unheld_deadline(&held, |t_e| raised.deadline(t_e)).unwrap();
        assert_eq!(deadline, Timestamp(100 + hour));
        assert_eq!(require_within(deadline, Timestamp(100 + hour + 1)).unwrap_err().code, ERASED_SINCE_BASIS);
    }
}
