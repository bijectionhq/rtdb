//! Deployment-wide erasure policy: legal deadline bound, rewrite bound, in-flight read bound,
//! and the deployment-wide valid-time grain (35 days).

use std::{sync::Arc, time::Duration};

use {rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp}, rtdb_domain::lapse::{self, WitnessedUpper}};

use rtdb_domain::erasure_time::LEGAL_ERASURE_BOUND;

use super::{LineageErasures, bound_step};

/// How long a read begun before an erase may still hold its rows by default.
pub const DEFAULT_ERASE_INFLIGHT: Duration = Duration::from_secs(60 * 60);

/// What the erase job is given past an erase's in-flight deadline to land its rewrite and its punctures.
pub const ERASE_REWRITE_BOUND: Duration = Duration::from_secs(28 * 24 * 60 * 60);

/// The deployment-wide valid-time grain held outside a sealed unit: 35 days, whatever the history window.
pub const VALID_TIME_GRAIN_MICROS: i64 = 35 * 86_400_000_000;

/// The deadline window `W` the physical-removal job collects its erases over (SHARD-v2 §5.1 K11): once per window it
/// reads each file's Bloom filter and rewrites the files that truly hold a closed unit.
pub const ERASE_WINDOW: Duration = Duration::from_secs(24 * 60 * 60);

/// The throughput the physical-removal job is assumed to rewrite at, in bytes per second, when it projects whether its
/// rewrites finish by their deadlines (64 MiB/s).
pub const ERASE_REWRITE_THROUGHPUT: u64 = 64 << 20;

/// Deployment-wide erasure policy fixed per storage root.
///
/// `legal_bound` is `LEGAL_ERASURE_BOUND`, a stated setting configurable per regime: [`LEGAL_ERASURE_BOUND`] (30 days) is its
/// default and no code path assumes it. `rewrite_bound` is the longest a rewrite may take: the physical-removal job must
/// have taken up every file holding a closed unit by `erase_by - rewrite_bound`, so that its rewrite lands by `erase_by`.
/// `window` is `W`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ErasurePolicy {
    pub legal_bound: Duration,
    pub rewrite_bound: Duration,
    pub window: Duration,
    /// Bytes per second the removal job rewrites at, as its projection of the finish assumes.
    pub rewrite_throughput: u64,
    pub inflight: EraseInflight,
    pub valid_time_grain_micros: i64,
}

impl ErasurePolicy {
    pub fn new(inflight: EraseInflight) -> Self {
        Self {
            legal_bound: LEGAL_ERASURE_BOUND,
            rewrite_bound: ERASE_REWRITE_BOUND,
            window: ERASE_WINDOW,
            rewrite_throughput: ERASE_REWRITE_THROUGHPUT,
            inflight,
            valid_time_grain_micros: VALID_TIME_GRAIN_MICROS,
        }
    }

    /// This policy under the bounds a regime states. Refuses [`crate::errors::INVALID_ERASURE_BOUNDS`] where a bound is zero,
    /// or where the in-flight bound, the rewrite bound and a window do not fit in the legal bound.
    pub fn with_bounds(self, legal_bound: Duration, rewrite_bound: Duration, window: Duration, rewrite_throughput: u64) -> Result<Self> {
        if !bound_step::admits_regime(
            self.inflight.duration().as_nanos(), rewrite_bound.as_nanos(), window.as_nanos(), legal_bound.as_nanos(), rewrite_throughput,
        ) {
            return Err(Anomaly::from_code(crate::errors::INVALID_ERASURE_BOUNDS, format!(
                "The legal bound {legal_bound:?} must cover T_INFLIGHT {:?}, the rewrite bound {rewrite_bound:?} and a window of {window:?}, \
                 and the window and the rewrite throughput must be positive", self.inflight.duration())));
        }
        Ok(Self { legal_bound, rewrite_bound, window, rewrite_throughput, ..self })
    }

    /// The time by which the removal job must have taken up every file holding a unit closed by an erase due at `erase_by`
    /// and ordered its rewrite: the legal deadline less the rewrite bound. Rewrites run in the order of it.
    /// A planning instant for the removal job's progress, never judged against keeper time: it decides when work starts,
    /// not whether anything is served or released.
    pub fn rewrite_deadline(&self, erase_by: Timestamp) -> Timestamp {
        bound_step::plan_before(erase_by, self.rewrite_bound.as_micros())
    }

    /// The deadline a window's collection is keyed by: the rewrite deadline less one window, so that an erase whose key falls
    /// in the next window is collected in time to be taken up by its rewrite deadline.
    pub fn collection_deadline(&self, erase_by: Timestamp) -> Timestamp {
        bound_step::collection_key(erase_by, self.rewrite_bound.as_micros(), self.window.as_micros())
    }

    /// Whether an erase due at `erase_by` belongs to the window that starts at `now`: its collection deadline falls at or
    /// before the window's end, so an erase already late belongs to every window.
    /// The window's end is armed by the one rule ([`lapse::arm`]); a window whose end passes the timestamp range collects
    /// every erase.
    pub fn collected_in_window(&self, erase_by: Timestamp, now: Timestamp) -> bool {
        bound_step::collects(self.collection_deadline(erase_by), lapse::arm(now, self.window))
    }

    pub fn valid_time_grain_micros(&self) -> i64 {
        self.valid_time_grain_micros
    }
}

/// `T_INFLIGHT`: a cell's bound on how long after an erase's admission work opened before it may still read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EraseInflight(Duration);

impl EraseInflight {
    pub const DEFAULT: Self = Self(DEFAULT_ERASE_INFLIGHT);
    pub const MIN: Duration = Duration::from_secs(60);
    pub const MAX: Duration = Duration::from_secs(24 * 60 * 60);
    /// The share of `T_INFLIGHT` an erase's acknowledgement leaves to the delivery of answers captured before the erase
    /// was visible, in true time. Delivery's window fits inside it on the slowest host clock X-5 admits (asserted where
    /// both are visible, `rtdb-database` `delivery.rs`). Shorter than [`Self::MIN`], so every bound leaves time to
    /// acknowledge.
    pub const DELIVERY_MARGIN: Duration = Duration::from_secs(45);

    fn is_offered(inflight: Duration) -> bool {
        bound_step::within(inflight.as_nanos(), Self::MIN.as_nanos(), Self::MAX.as_nanos())
    }

    /// Refuses [`crate::errors::INVALID_ERASE_INFLIGHT`] outside [`Self::MIN`]..=[`Self::MAX`], and where `inflight` and `rewrite`
    /// together pass [`LEGAL_ERASURE_BOUND`].
    pub fn new(inflight: Duration, rewrite: Duration) -> Result<Self> {
        if !Self::is_offered(inflight) {
            return Err(Anomaly::from_code(crate::errors::INVALID_ERASE_INFLIGHT,
                format!("T_INFLIGHT is {inflight:?}; it lies between {:?} and {:?}", Self::MIN, Self::MAX)));
        }
        if !bound_step::fits(inflight.as_nanos(), rewrite.as_nanos(), 0, LEGAL_ERASURE_BOUND.as_nanos()) {
            return Err(Anomaly::from_code(crate::errors::INVALID_ERASE_INFLIGHT, format!(
                "T_INFLIGHT {inflight:?} and the rewrite bound {rewrite:?} together pass the legal erasure bound {LEGAL_ERASURE_BOUND:?}")));
        }
        Ok(Self(inflight))
    }

    /// The bound an erase recorded when it was admitted, read back: it held then, whatever the cell's bound is now.
    /// Refuses [`crate::errors::RECORDED_ERASE_INFLIGHT`] outside [`Self::MIN`]..=[`Self::MAX`].
    pub fn recorded(inflight: Duration) -> Result<Self> {
        if !Self::is_offered(inflight) {
            return Err(Anomaly::from_code(crate::errors::RECORDED_ERASE_INFLIGHT, format!("An erase recorded T_INFLIGHT {inflight:?}, outside its bounds")));
        }
        Ok(Self(inflight))
    }

    pub fn duration(self) -> Duration { self.0 }

    /// The keeper-witnessed instant from which work whose masks miss the erase admitted at `t_e` is no longer served: it is
    /// served only while a witness places its round strictly before this instant less [`Self::DELIVERY_MARGIN`]
    /// ([`require_within`]). `T_INFLIGHT` armed on the erase's history stamp `t_e` by the one arming rule ([`lapse::arm`],
    /// Logkeeper `arm_deadline`, rounded up; Lean `RTDB.Erase.Inflight.deadline`). Where the rule refuses, past the
    /// timestamp range, the in-flight window is refused: the cutoff is `t_e` itself, so work that misses the erase is
    /// served by no witness at all. A refusal never holds the window open to the end of time (Phase 20 G3). The window is measured from
    /// the stamp `t_e`, which is a Logkeeper `Stamp`: the upper bound of the keeper witness the erase was granted under,
    /// admitted only at that ceiling (`rtdb_tx::time_window::erase_stamp`). So the deadline is never early and never later
    /// than the ceiling plus `T_INFLIGHT` (Lean `RTDB.Erase.Inflight.cutoff_from_stamp`, Logkeeper `Stamp.cutoff_bounded`):
    /// a fast writer clock delays an erase's admission, never its cutoff.
    pub fn deadline(self, t_e: Timestamp) -> Timestamp {
        bound_step::inflight_cutoff(t_e, lapse::arm(t_e, self.0))
    }

    /// The keeper time strictly before which the erase admitted at `t_e` must have become visible to every capture for
    /// it to be acknowledged: `T_INFLIGHT` less [`Self::DELIVERY_MARGIN`] armed on `t_e` ([`lapse::arm_less`], Logkeeper
    /// `arm_deadline`). The subtraction is of two budgets, never of a time: [`Self::MIN`] exceeds the margin, so it never
    /// underflows. The budget is taken in whole microseconds rounded down, and [`Self::deadline`] rounds `T_INFLIGHT` up,
    /// so the bound never passes the deadline less the margin. `None` where the timestamp range does not hold the deadline
    /// itself, which refuses the acknowledgement.
    pub fn acknowledge_by(self, t_e: Timestamp) -> Option<Timestamp> {
        lapse::arm_less(t_e, self.recorded_micros(), Self::MARGIN_MICROS)
    }

    const MARGIN_MICROS: u64 = Self::DELIVERY_MARGIN.as_micros() as u64;

    /// `T_INFLIGHT` in whole microseconds, as an erase's entry records it. One that did not fit would leave no time.
    fn recorded_micros(self) -> u64 { bound_step::recorded_budget(self.0.as_micros()) }

    /// The erase acknowledgement bound (formerly Premise ledger X-16), checked: `witnessed_upper` is the upper bound of
    /// a fresh keeper round started after the erase became visible, so true time at visibility is at or below it (X-7).
    /// Passes only when it lies strictly before [`Self::acknowledge_by`]: every answer captured before the erase was
    /// visible is then released by the erase's in-flight deadline. Refuses
    /// [`crate::errors::ERASE_ACKNOWLEDGED_LATE`] otherwise: the erase stands, but no receipt states a bound that was
    /// not met.
    ///
    /// The judgement is Logkeeper's "not yet" at the ceiling ([`lapse::before_reserve`], `Logkeeper.WitnessedTime.before`),
    /// and link area `erase_acknowledgement` ties it to Lean `RTDB.Erase.Inflight.acknowledgeable`.
    pub fn require_acknowledged(self, t_e: Timestamp, witnessed_upper: WitnessedUpper) -> Result<()> {
        if lapse::before_reserve(t_e, self.recorded_micros(), Self::MARGIN_MICROS, witnessed_upper) { return Ok(()); }
        Err(Anomaly::from_code(crate::errors::ERASE_ACKNOWLEDGED_LATE, format!(
            "The erase admitted at {} became visible no earlier than {}, past its in-flight deadline {} less the delivery margin {:?}: \
             it stands, but its in-flight bound is not certified",
            t_e.0, witnessed_upper.as_timestamp().0, self.deadline(t_e).0, Self::DELIVERY_MARGIN)))
    }
}

const _: () = assert!(EraseInflight::DELIVERY_MARGIN.as_micros() < EraseInflight::MIN.as_micros());

fn micros(duration: Duration) -> u64 { bound_step::bounded_micros(duration.as_micros()) }

/// Serves work in flight only while `witnessed_upper`, the upper bound of a fresh keeper witness, lies strictly before
/// `deadline` less [`EraseInflight::DELIVERY_MARGIN`], where `deadline` is the earliest in-flight deadline of an erase
/// the work's masks miss; refuses [`crate::errors::ERASED_SINCE_BASIS`] otherwise, both when the cutoff has passed and
/// when the witness straddles it.
///
/// Leaving [`EraseInflight::DELIVERY_MARGIN`] before `deadline` matches [`EraseInflight::require_acknowledged`]: an
/// answer admitted by this check still has up to one delivery window (covered by `DELIVERY_MARGIN` on the slowest host
/// clock X-5 admits) to finish delivery before `deadline`, leaving no race where an answer is released past `deadline`.
///
/// Under X-7 the witnessed upper bound is at or after the instant its round began, whichever `f` answering keepers are
/// faulty, so served work was judged in a round that began before the cutoff. A lower bound gives no such bound: one
/// slow faulty answer drags it arbitrarily far back, and work would be served long after its deadline.
///
/// The judgement is Logkeeper's "not yet" at the ceiling ([`lapse::before`], `Logkeeper.WitnessedTime.before`, Lean
/// `RTDB.System.Assumptions.inflightServed`). It is true only at its witness (`before_forget_false`), so every serve
/// judges a fresh one.
pub fn require_within(deadline: Timestamp, witnessed_upper: WitnessedUpper) -> Result<()> {
    let cutoff = deadline.before_or_never(micros(EraseInflight::DELIVERY_MARGIN));
    if cutoff.is_some_and(|cutoff| lapse::before(cutoff, witnessed_upper)) { return Ok(()); }
    Err(Anomaly::from_code(crate::errors::ERASED_SINCE_BASIS, format!(
        "This work's basis predates an acknowledged erase whose in-flight deadline {} less the delivery margin {:?} \
         no keeper witness places it before: re-open it",
        deadline.0, EraseInflight::DELIVERY_MARGIN)))
}

impl Default for EraseInflight {
    fn default() -> Self { Self::DEFAULT }
}

/// The applied head and masks captured by work in flight.
pub trait EraseBasis {
    /// Database, applied version and newest restore marker, independent of the selected row prefix.
    fn erase_head(&self) -> (rtdb_storage_encoding::coord::Cut, Option<rtdb_storage_encoding::coord::Version>);
    fn erase_masks(&self) -> Arc<LineageErasures>;
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use rtdb_storage_encoding::id::Iid;
    use rtdb_storage_encoding::id::TableRef;

    use super::*;
    use crate::erasure::ErasedSubjects;

    const HOUR: Duration = Duration::from_secs(60 * 60);

    const fn upper(micros: i64) -> WitnessedUpper { WitnessedUpper::from_widened(Timestamp(micros)) }

    fn erased(t_e: i64, iids: &[u8]) -> ErasedSubjects {
        let table = TableRef::new("public", "docs");
        ErasedSubjects { t_e: Timestamp(t_e), version: 0, tables: BTreeMap::from([(table, iids.iter().map(|byte| (Iid([*byte; 16]), u64::MAX)).collect())]), versions: BTreeMap::new() }
    }

    #[test]
    fn t_inflight_lies_between_a_minute_and_a_day_and_is_an_hour_unless_a_cell_names_one() {
        assert_eq!(EraseInflight::default().duration(), HOUR);
        assert!(EraseInflight::new(Duration::from_secs(60), ERASE_REWRITE_BOUND).is_ok());
        assert!(EraseInflight::new(24 * HOUR, ERASE_REWRITE_BOUND).is_ok());
        assert_eq!(EraseInflight::new(Duration::from_secs(59), ERASE_REWRITE_BOUND).unwrap_err().code, crate::errors::INVALID_ERASE_INFLIGHT);
        assert_eq!(EraseInflight::new(24 * HOUR + Duration::from_secs(1), ERASE_REWRITE_BOUND).unwrap_err().code, crate::errors::INVALID_ERASE_INFLIGHT);
    }

    #[test]
    fn an_erase_is_acknowledged_only_strictly_before_its_deadline_less_the_delivery_margin() {
        let margin = i64::try_from(EraseInflight::DELIVERY_MARGIN.as_micros()).unwrap();
        for inflight in [EraseInflight::recorded(EraseInflight::MIN).unwrap(), EraseInflight::DEFAULT] {
            let t_e = Timestamp(1_000);
            let by = inflight.deadline(t_e).0 - margin;
            assert_eq!(inflight.acknowledge_by(t_e), Some(Timestamp(by)));
            assert!(inflight.require_acknowledged(t_e, upper(by - 1)).is_ok());
            assert_eq!(inflight.require_acknowledged(t_e, upper(by)).unwrap_err().code, crate::errors::ERASE_ACKNOWLEDGED_LATE);
            assert_eq!(inflight.require_acknowledged(t_e, upper(inflight.deadline(t_e).0)).unwrap_err().code, crate::errors::ERASE_ACKNOWLEDGED_LATE);
        }
    }

    #[test]
    fn an_acknowledgement_bound_past_the_timestamp_range_refuses() {
        let t_e = Timestamp(i64::MAX - 1);
        assert_eq!(EraseInflight::DEFAULT.acknowledge_by(t_e), None);
        assert_eq!(EraseInflight::DEFAULT.require_acknowledged(t_e, upper(i64::MIN)).unwrap_err().code, crate::errors::ERASE_ACKNOWLEDGED_LATE);
        let within_the_margin = Timestamp(i64::MAX - i64::try_from(EraseInflight::DEFAULT.duration().as_micros()).unwrap() + 1);
        assert_eq!(EraseInflight::DEFAULT.acknowledge_by(within_the_margin), None, "the deadline itself is past the range");
        assert_eq!(EraseInflight::DEFAULT.deadline(within_the_margin), within_the_margin);
        let low = Timestamp(i64::MIN);
        assert!(EraseInflight::DEFAULT.acknowledge_by(low).is_some(), "the bound is armed on t_e, so no time is subtracted");
    }

    #[test]
    fn a_config_whose_in_flight_and_rewrite_bounds_pass_the_legal_bound_is_refused() {
        let rewrite = LEGAL_ERASURE_BOUND - 12 * HOUR;
        assert!(EraseInflight::new(12 * HOUR, rewrite).is_ok());
        assert_eq!(EraseInflight::new(12 * HOUR + Duration::from_secs(1), rewrite).unwrap_err().code, crate::errors::INVALID_ERASE_INFLIGHT);
        assert_eq!(EraseInflight::new(HOUR, Duration::MAX).unwrap_err().code, crate::errors::INVALID_ERASE_INFLIGHT);
    }

    #[test]
    fn a_read_witnessed_wholly_before_the_deadline_is_served_and_one_reaching_it_is_refused_retryably() {
        let inflight = EraseInflight::new(HOUR, ERASE_REWRITE_BOUND).unwrap();
        let hour = i64::try_from(HOUR.as_micros()).unwrap();
        let margin = i64::try_from(EraseInflight::DELIVERY_MARGIN.as_micros()).unwrap();
        let t_e = Timestamp(1_000);
        let deadline = inflight.deadline(t_e);
        let cutoff = 1_000 + hour - margin;
        assert!(require_within(deadline, upper(cutoff - 1)).is_ok());
        for at in [cutoff, 1_000 + hour - 1, 1_000 + hour] {
            let refused = require_within(deadline, upper(at)).unwrap_err();
            assert_eq!((refused.code.name, refused.category()), ("rtdb/erased-since-basis", AnomalyCategory::Busy));
        }
        let underflow = require_within(Timestamp(i64::MIN), upper(i64::MIN)).unwrap_err();
        assert_eq!(underflow.code, crate::errors::ERASED_SINCE_BASIS);
    }

    #[test]
    fn a_witness_straddling_the_deadline_is_refused_however_early_its_lower_bound() {
        let hour = i64::try_from(HOUR.as_micros()).unwrap();
        let deadline = Timestamp(1_000 + hour);
        let slow_faulty_lower = Timestamp(1_000);
        let honest_upper = Timestamp(1_000 + 2 * hour);
        assert!(slow_faulty_lower < deadline);
        assert_eq!(require_within(deadline, upper(honest_upper.0)).unwrap_err().code, crate::errors::ERASED_SINCE_BASIS);
    }

    #[test]
    fn masks_miss_an_erase_they_hold_through_an_earlier_admission_or_not_at_all() {
        let mut held = LineageErasures::default();
        held.add(&erased(10, &[1]));
        let mut current = held.clone();
        assert_eq!(current.earliest_unheld_deadline(&held).unwrap(), None);
        current.add(&erased(30, &[1]));
        current.add(&erased(20, &[2]));
        current.record_inflight_until(Timestamp(30), Timestamp(1_030));
        assert_eq!(current.earliest_unheld_deadline(&held).unwrap_err().code, crate::errors::ERASED_SINCE_BASIS);
        current.record_inflight_until(Timestamp(20), Timestamp(1_020));
        assert_eq!(current.earliest_unheld_deadline(&held).unwrap(), Some(Timestamp(1_020)));
        assert_eq!(held.earliest_unheld_deadline(&current).unwrap(), None);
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
        assert_eq!(current.earliest_unheld_deadline(&held).unwrap(), Some(Timestamp(100 + hour)));
        assert_eq!(require_within(Timestamp(100 + hour), upper(100 + hour + 1)).unwrap_err().code, crate::errors::ERASED_SINCE_BASIS);

        let mut through_first = held.clone();
        through_first.add(&erased(100, &[1]));
        assert_eq!(current.earliest_unheld_deadline(&through_first).unwrap(), Some(Timestamp(200 + day)));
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
        let deadline = current.earliest_unheld_deadline(&held).unwrap().unwrap();
        assert_eq!(deadline, Timestamp(100 + hour));
        assert_eq!(require_within(deadline, upper(100 + hour + 1)).unwrap_err().code, crate::errors::ERASED_SINCE_BASIS);
    }

    #[test]
    fn the_legal_bound_is_a_stated_setting_whose_default_is_thirty_days() {
        let policy = ErasurePolicy::new(EraseInflight::DEFAULT);
        assert_eq!(policy.legal_bound, LEGAL_ERASURE_BOUND);
        assert!(policy.with_bounds(policy.legal_bound, policy.rewrite_bound, policy.window, policy.rewrite_throughput).is_ok(), "the default is itself admissible");
        let regime = policy.with_bounds(90 * 24 * HOUR, ERASE_REWRITE_BOUND, ERASE_WINDOW, 1).unwrap();
        assert_eq!(
            rtdb_domain::erasure_time::legal_erase_by_bound(Timestamp(5), regime.legal_bound),
            Some(Timestamp(5 + 90 * 24 * 3_600_000_000)),
        );
    }

    /// Phase 20 G3: the in-flight deadline arms by the one rule and is refused, not saturated, past the timestamp range.
    /// A refused window is empty: the cutoff is the erase's own stamp, so nothing that misses the erase is served, where
    /// a saturated deadline would have served it to the end of time.
    #[test]
    fn an_in_flight_window_past_the_range_is_refused_not_held_open() {
        let inflight = EraseInflight::DEFAULT;
        let hour = i64::try_from(HOUR.as_micros()).unwrap();
        assert_eq!(super::bound_step::recorded_budget(u64::MAX as u128), u64::MAX);
        assert_eq!(super::bound_step::recorded_budget(u64::MAX as u128 + 1), 0);
        assert_eq!(inflight.deadline(Timestamp(5)), Timestamp(5 + hour));
        assert_eq!(inflight.deadline(Timestamp(i64::MAX - hour)), Timestamp(i64::MAX));
        let late = Timestamp(i64::MAX - hour + 1);
        assert_eq!(inflight.deadline(late), late);
        assert_eq!(require_within(inflight.deadline(late), upper(late.0)).unwrap_err().code, crate::errors::ERASED_SINCE_BASIS);
    }

    #[test]
    fn a_regime_whose_bounds_do_not_fit_its_legal_bound_is_refused() {
        let policy = ErasurePolicy::new(EraseInflight::DEFAULT);
        for (legal, rewrite, window, rate) in [
            (10 * 24 * HOUR, ERASE_REWRITE_BOUND, ERASE_WINDOW, 1),
            (30 * 24 * HOUR, ERASE_REWRITE_BOUND, Duration::ZERO, 1),
            (30 * 24 * HOUR, ERASE_REWRITE_BOUND, ERASE_WINDOW, 0),
            (30 * 24 * HOUR, 29 * 24 * HOUR + HOUR, ERASE_WINDOW, 1),
        ] {
            assert_eq!(policy.with_bounds(legal, rewrite, window, rate).unwrap_err().code, crate::errors::INVALID_ERASURE_BOUNDS);
        }
    }

    #[test]
    fn collection_includes_the_last_instant_and_saturates_only_at_the_first() {
        let policy = ErasurePolicy::new(EraseInflight::DEFAULT)
            .with_bounds(2 * HOUR, Duration::from_micros(1), Duration::from_micros(1), 1).unwrap();
        let due = Timestamp(i64::MAX);
        assert!(!policy.collected_in_window(due, Timestamp(i64::MAX - 4)));
        assert!(policy.collected_in_window(due, Timestamp(i64::MAX - 3)));
        assert!(policy.collected_in_window(due, Timestamp(i64::MAX)));
        assert_eq!(policy.collection_deadline(Timestamp(i64::MIN + 1)), Timestamp(i64::MIN));

        let wide = policy.with_bounds(Duration::MAX, Duration::from_secs(u64::MAX / 2), policy.window, 1).unwrap();
        assert_eq!(wide.rewrite_deadline(due), Timestamp(i64::MIN));
        assert_eq!(wide.collection_deadline(due), Timestamp(i64::MIN));
    }

    #[test]
    fn an_erase_is_collected_in_the_window_before_its_rewrite_deadline_and_every_window_once_late() {
        let policy = ErasurePolicy::new(EraseInflight::DEFAULT).with_bounds(10 * 24 * HOUR, 5 * 24 * HOUR, 24 * HOUR, 1).unwrap();
        let day = i64::try_from((24 * HOUR).as_micros()).unwrap();
        let erase_by = Timestamp(10 * day);
        assert_eq!(policy.rewrite_deadline(erase_by), Timestamp(5 * day));
        assert_eq!(policy.collection_deadline(erase_by), Timestamp(4 * day));
        assert!(!policy.collected_in_window(erase_by, Timestamp(2 * day)), "its key lies two windows past this one");
        assert!(policy.collected_in_window(erase_by, Timestamp(3 * day)), "its key falls in the next window");
        assert!(policy.collected_in_window(erase_by, Timestamp(9 * day)), "a late erase is in every window");
    }
}
