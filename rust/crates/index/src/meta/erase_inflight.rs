//! How long work in flight goes on reading under masks from before an erase (rtdb-multi `ErasedWorkInFlightIsBounded`).
//! A read, stream or cursor holds the masks its snapshot was opened with; once keeper-witnessed time passes an erase's
//! admission time plus `T_INFLIGHT`, work whose masks do not hold that erase is refused `rtdb/erased-since-basis` and
//! re-bases.

use std::{sync::Arc, time::Duration};

use rtdb_types::{Anomaly, AnomalyCategory, Result, Timestamp};

use crate::meta::LEGAL_ERASURE_BOUND;
use rtdb_fold::erase_mask::LineageErasures;

/// Retryable: a re-opened read holds every erase acknowledged so far.
pub const ERASED_SINCE_BASIS: &str = "rtdb/erased-since-basis";

pub const INVALID_ERASE_INFLIGHT: &str = "rtdb/invalid-erase-inflight";

/// What the erase job is given past an erase's in-flight deadline to land its rewrite and its punctures.
pub const ERASE_REWRITE_BOUND: Duration = Duration::from_secs(28 * 24 * 60 * 60);

/// `T_INFLIGHT`: a cell's bound on how long after an erase's admission work opened before it may still read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EraseInflight(Duration);

impl EraseInflight {
    pub const DEFAULT: Self = Self(Duration::from_secs(60 * 60));
    pub const MIN: Duration = Duration::from_secs(60);
    pub const MAX: Duration = Duration::from_secs(24 * 60 * 60);

    /// Refuses [`INVALID_ERASE_INFLIGHT`] outside [`Self::MIN`]..=[`Self::MAX`], and where `inflight` and `rewrite`
    /// together pass [`LEGAL_ERASURE_BOUND`].
    pub fn new(inflight: Duration, rewrite: Duration) -> Result<Self> {
        if !(Self::MIN..=Self::MAX).contains(&inflight) {
            return Err(Anomaly::incorrect(INVALID_ERASE_INFLIGHT,
                format!("T_INFLIGHT is {inflight:?}; it lies between {:?} and {:?}", Self::MIN, Self::MAX)));
        }
        if inflight.checked_add(rewrite).is_none_or(|total| total > LEGAL_ERASURE_BOUND) {
            return Err(Anomaly::incorrect(INVALID_ERASE_INFLIGHT, format!(
                "T_INFLIGHT {inflight:?} and the rewrite bound {rewrite:?} together pass the legal erasure bound {LEGAL_ERASURE_BOUND:?}")));
        }
        Ok(Self(inflight))
    }

    /// The bound an erase recorded when it was admitted, read back: it held then, whatever the cell's bound is now.
    /// Refuses [`INVALID_ERASE_INFLIGHT`] outside [`Self::MIN`]..=[`Self::MAX`].
    pub fn recorded(inflight: Duration) -> Result<Self> {
        if !(Self::MIN..=Self::MAX).contains(&inflight) {
            return Err(Anomaly::fault(INVALID_ERASE_INFLIGHT, format!("An erase recorded T_INFLIGHT {inflight:?}, outside its bounds")));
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
    Err(Anomaly::new(AnomalyCategory::Busy, ERASED_SINCE_BASIS, format!(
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

/// What one piece of work in flight reads under: the head it was opened at and the masks it holds.
#[derive(Clone, Debug)]
pub struct InflightBasis {
    position: u64,
    masks: Arc<LineageErasures>,
}

impl InflightBasis {
    pub fn of(basis: &impl EraseBasis) -> Self {
        Self { position: basis.erase_position(), masks: basis.erase_masks() }
    }

    /// The erases `current` holds that this basis does not: those of a ledger its masks read through an earlier
    /// entry, by their earliest recorded deadline, `unrecorded` giving one for an erase that recorded none, and the
    /// database's own folded above its position, whose recorded bounds its ledger holds.
    pub fn missed(&self, current: &impl EraseHead, unrecorded: EraseInflight) -> Option<Missed> {
        let masks = current.erase_masks();
        let ledgers = if Arc::ptr_eq(&masks, &self.masks) { None } else {
            masks.earliest_unheld_deadline(&self.masks, |t_e| unrecorded.deadline(t_e))
        };
        let own = current.erases_above(self.position);
        (ledgers.is_some() || !own.is_empty()).then_some(Missed { ledgers, own })
    }
}

/// The erases a piece of work in flight misses.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Missed {
    /// The earliest in-flight deadline of those its chain's ledgers hold.
    pub ledgers: Option<Timestamp>,
    /// Its own database's, by position, with their admission times.
    pub own: Vec<(u64, Timestamp)>,
}

impl Missed {
    /// The earliest deadline of every missed erase, `bound` giving each own erase's recorded bound by its position.
    pub fn deadline(&self, mut bound: impl FnMut(u64) -> Result<EraseInflight>) -> Result<Timestamp> {
        let mut earliest = self.ledgers;
        for (position, t_e) in &self.own {
            let deadline = bound(*position)?.deadline(*t_e);
            earliest = Some(earliest.map_or(deadline, |earliest| earliest.min(deadline)));
        }
        earliest.ok_or_else(|| Anomaly::fault("rtdb.index/no-missed-erase", "Work missed no erase"))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use rtdb_types::{Iid, TableRef};

    use super::*;
    use rtdb_fold::erase_mask::ErasedSubjects;

    const HOUR: Duration = Duration::from_secs(60 * 60);

    fn erased(t_e: i64, iids: &[u8]) -> ErasedSubjects {
        let table = TableRef::new("public", "docs");
        ErasedSubjects { t_e: Timestamp(t_e), tables: BTreeMap::from([(table, iids.iter().map(|byte| (Iid([*byte; 16]), u64::MAX)).collect())]) }
    }

    #[test]
    fn t_inflight_lies_between_a_minute_and_a_day_and_is_an_hour_unless_a_cell_names_one() {
        assert_eq!(EraseInflight::default().duration(), HOUR);
        assert!(EraseInflight::new(Duration::from_secs(60), ERASE_REWRITE_BOUND).is_ok());
        assert!(EraseInflight::new(24 * HOUR, ERASE_REWRITE_BOUND).is_ok());
        assert_eq!(EraseInflight::new(Duration::from_secs(59), ERASE_REWRITE_BOUND).unwrap_err().code, INVALID_ERASE_INFLIGHT);
        assert_eq!(EraseInflight::new(24 * HOUR + Duration::from_secs(1), ERASE_REWRITE_BOUND).unwrap_err().code, INVALID_ERASE_INFLIGHT);
    }

    #[test]
    fn a_config_whose_in_flight_and_rewrite_bounds_pass_the_legal_bound_is_refused() {
        let rewrite = LEGAL_ERASURE_BOUND - 12 * HOUR;
        assert!(EraseInflight::new(12 * HOUR, rewrite).is_ok());
        assert_eq!(EraseInflight::new(12 * HOUR + Duration::from_secs(1), rewrite).unwrap_err().code, INVALID_ERASE_INFLIGHT);
        assert_eq!(EraseInflight::new(HOUR, Duration::MAX).unwrap_err().code, INVALID_ERASE_INFLIGHT);
    }

    #[test]
    fn a_read_finishing_within_the_deadline_is_served_and_one_past_it_is_refused_retryably() {
        let inflight = EraseInflight::new(HOUR, ERASE_REWRITE_BOUND).unwrap();
        let hour = i64::try_from(HOUR.as_micros()).unwrap();
        let t_e = Timestamp(1_000);
        assert!(require_within(inflight.deadline(t_e), Timestamp(1_000 + hour)).is_ok());
        let refused = require_within(inflight.deadline(t_e), Timestamp(1_000 + hour + 1)).unwrap_err();
        assert_eq!((refused.code.as_str(), refused.category), (ERASED_SINCE_BASIS, AnomalyCategory::Busy));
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
        assert_eq!(held.earliest_unheld_deadline(&current, unrecorded), None, "older masks hold nothing newer ones miss");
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
        assert_eq!(current.earliest_unheld_deadline(&held, unrecorded), Some(Timestamp(100 + hour)),
            "the iid keeps only the later t_e, and the earlier erase's shorter bound still holds the read");
        assert_eq!(require_within(Timestamp(100 + hour), Timestamp(100 + hour + 1)).unwrap_err().code, ERASED_SINCE_BASIS);

        let mut through_first = held.clone();
        through_first.add(&erased(100, &[1]));
        assert_eq!(current.earliest_unheld_deadline(&through_first, unrecorded), Some(Timestamp(200 + day)),
            "masks that hold the earlier erase miss only the later one");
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
        assert_eq!(deadline, Timestamp(100 + hour), "a later raise of T_INFLIGHT does not extend an earlier erase's bound");
        assert_eq!(require_within(deadline, Timestamp(100 + hour + 1)).unwrap_err().code, ERASED_SINCE_BASIS);

        let missed = Missed { ledgers: None, own: vec![(7, Timestamp(100))] };
        let recorded = EraseInflight::recorded(HOUR).unwrap();
        assert_eq!(missed.deadline(|position| { assert_eq!(position, 7); Ok(recorded) }).unwrap(), Timestamp(100 + hour));
        assert_eq!(Missed { ledgers: Some(Timestamp(50)), ..missed }.deadline(|_| Ok(recorded)).unwrap(), Timestamp(50));
    }
}
