#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match previous {
        Some(last) => last < candidate,
        None => true,
    },
))]
pub(crate) fn advances(previous: Option<i64>, candidate: i64) -> bool {
    match previous {
        Some(last) => last < candidate,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match previous {
        Some(last) if candidate <= last =>
            if last == i64::MAX { None } else { Some((last + 1) as i64) },
        _ => Some(candidate),
    },
))]
pub(crate) fn automatic_time(previous: Option<i64>, candidate: i64) -> Option<i64> {
    match previous {
        Some(last) if !advances(previous, candidate) => last.checked_add(1),
        _ => Some(candidate),
    }
}

/// An external writer's time: its supplied time, or now when it supplies none,
/// stepped one tick past the predecessor when it does not advance it. As in
/// XTDB, a supplied time may lie ahead of now.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match previous {
        Some(last) if (match supplied { Some(candidate) => candidate, None => now }) <= last =>
            if last < i64::MAX { Some((last + 1) as i64) } else { None },
        _ => Some(match supplied { Some(candidate) => candidate, None => now }),
    },
))]
#[cfg(verus_keep_ghost)]
pub(crate) fn external_time(previous: Option<i64>, supplied: Option<i64>, now: i64) -> Option<i64> {
    automatic_time(previous, match supplied { Some(candidate) => candidate, None => now })
}

pub const DEFAULT_SYSTEM_TIME_LEAD_MICROS: u64 = 0;

#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) enum TimeReq {
    Observed(i64),
    Hint { hint: i64, observed: i64 },
    Explicit { requested: i64, observed: i64 },
}

#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) enum TimeRefusal {
    NotAfterPredecessor { predecessor: i64 },
    LeadsTooFar,
    Exhausted,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn time_bound(lead: Option<u64>, observed: i64) -> int {
        match lead {
            Some(micros) => observed as int + micros as int,
            None => i64::MAX as int,
        }
    }

    pub open spec fn clamped_hint(lead: Option<u64>, hint: i64, observed: i64) -> int {
        if hint as int <= time_bound(lead, observed) { hint as int }
        else { time_bound(lead, observed) }
    }

    pub open spec fn step_past(previous: Option<i64>, candidate: int) -> int {
        match previous {
            Some(predecessor) if candidate <= predecessor as int => predecessor as int + 1,
            _ => candidate,
        }
    }

    pub open spec fn addressable_time(time: int) -> Result<i64, TimeRefusal> {
        if i64::MIN as int <= time < i64::MAX as int { Ok(time as i64) } else { Err(TimeRefusal::Exhausted) }
    }

    pub open spec fn spec_assign(
        lead: Option<u64>, previous: Option<i64>, request: TimeReq,
    ) -> Result<i64, TimeRefusal> {
        match request {
            TimeReq::Observed(observed) => addressable_time(step_past(previous, observed as int)),
            TimeReq::Hint { hint, observed } =>
                addressable_time(step_past(previous, clamped_hint(lead, hint, observed))),
            TimeReq::Explicit { requested, observed } => {
                match previous {
                    Some(predecessor) if requested <= predecessor =>
                        Err(TimeRefusal::NotAfterPredecessor { predecessor }),
                    _ if requested as int > time_bound(lead, observed) => Err(TimeRefusal::LeadsTooFar),
                    _ => addressable_time(requested as int),
                }
            }
        }
    }

    pub open spec fn after(previous: Option<i64>, requested: i64) -> bool {
        match previous {
            Some(last) => last < requested,
            None => true,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == spec_assign(lead, previous, request),
        match out {
            Ok(t) => after(previous, t) && t < i64::MAX,
            Err(_) => true,
        },
))]
pub(crate) fn assign(
    lead: Option<u64>,
    previous: Option<i64>,
    request: TimeReq,
) -> Result<i64, TimeRefusal> {
    let candidate = match request {
        TimeReq::Observed(observed) => observed,
        TimeReq::Hint { hint, observed } => {
            let bound = supplied_bound(lead, observed);
            if hint < bound { hint } else { bound }
        }
        TimeReq::Explicit {
            requested,
            observed,
        } => {
            if let Some(predecessor) = previous {
                if requested <= predecessor {
                    return Err(TimeRefusal::NotAfterPredecessor { predecessor });
                }
            }
            if requested > supplied_bound(lead, observed) {
                return Err(TimeRefusal::LeadsTooFar);
            }
            return finish_assignment(requested);
        }
    };
    match automatic_time(previous, candidate) {
        Some(assigned) => finish_assignment(assigned),
        None => Err(TimeRefusal::Exhausted),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out as int == if time_bound(lead, observed) < i64::MAX as int {
            time_bound(lead, observed)
        } else { i64::MAX as int },
))]
fn supplied_bound(lead: Option<u64>, observed: i64) -> i64 {
    match lead {
        Some(micros) => {
            let bound = observed as i128 + micros as i128;
            if bound < i64::MAX as i128 {
                bound as i64
            } else {
                i64::MAX
            }
        }
        None => i64::MAX,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == addressable_time(assigned as int),
))]
fn finish_assignment(assigned: i64) -> Result<i64, TimeRefusal> {
    if assigned == i64::MAX {
        Err(TimeRefusal::Exhausted)
    } else {
        Ok(assigned)
    }
}

#[cfg(not(verus_keep_ghost))]
pub(crate) fn time_refusal(reason: TimeRefusal) -> rtdb_types::Anomaly {
    use rtdb_types::Anomaly;
    match reason {
        TimeRefusal::NotAfterPredecessor { predecessor } => Anomaly::incorrect(
            "invalid-system-time",
            "Specified system time must be later than the predecessor",
        ).with_context("predecessor-system-time-micros", predecessor.into()),
        TimeRefusal::LeadsTooFar => Anomaly::incorrect(
            "rtdb/system-time-lead",
            "Specified system time exceeds the configured lead",
        ),
        TimeRefusal::Exhausted => Anomaly::incorrect(
            "xtdb/time-overflow",
            "System time has no addressable assignment",
        ),
    }
}

const CLOCK_SLOT_WIDTH: i64 = 1_000_000;
const CLOCK_SLOT_LEAD: i64 = 500_000;

#[cfg(not(verus_keep_ghost))]
/// `next_grid_reading` places a slot's reading in `[observed + LEAD, observed + LEAD + WIDTH)`.
const MAX_CLOCK_SLOT_WAIT_MICROS: i64 = CLOCK_SLOT_WIDTH + CLOCK_SLOT_LEAD;

/// The one rule every submit path applies before appending a transaction that
/// consumes an offered clock slot: how long to wait for the local clock to
/// reach `reading`, or `None` when the reading lies further ahead than any
/// slot this node issues.
#[cfg(not(verus_keep_ghost))]
pub fn clock_slot_wait(reading: rtdb_types::Timestamp, now: rtdb_types::Timestamp) -> Option<std::time::Duration> {
    let delay = reading.0.saturating_sub(now.0);
    if delay > MAX_CLOCK_SLOT_WAIT_MICROS { return None; }
    Some(std::time::Duration::from_micros(delay.max(0) as u64))
}

#[cfg(not(verus_keep_ghost))]
pub fn clock_slot_reading(observed: rtdb_types::Timestamp) -> Option<rtdb_types::Timestamp> {
    next_grid_reading(observed.0).map(rtdb_types::Timestamp)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(reading) => observed >= 0 && reading as int >= observed as int + 500000
            && (reading as int) < observed as int + 1500000
            && reading % 1000000 == 0 && reading <= i64::MAX - 1000000,
        None => true,
    },
))]
pub(crate) fn next_grid_reading(observed: i64) -> Option<i64> {
    if observed < 0 { return None; }
    let candidate = observed.checked_add(CLOCK_SLOT_LEAD)?;
    let remainder = candidate % CLOCK_SLOT_WIDTH;
    let adjustment = if remainder == 0 { 0 } else { CLOCK_SLOT_WIDTH - remainder };
    let reading = candidate.checked_add(adjustment)?;
    reading.checked_add(CLOCK_SLOT_WIDTH)?;
    Some(reading)
}

#[cfg_attr(verus_keep_ghost, verus_spec(live =>
    ensures live == (observed < exclusive_deadline),
))]
pub(crate) fn owned_deadline_is_live(observed: i64, exclusive_deadline: i64) -> bool {
    observed < exclusive_deadline
}

/// Selects the origin for explicit acceptance-relative terms. Local receivers
/// without hosted clock evidence use the original append sample.
#[cfg_attr(verus_keep_ghost, verus_spec(selected =>
    ensures selected == match (slot, observed) {
        (Some(reading), _) | (None, Some(reading)) => reading,
        (None, None) => appended,
    },
))]
pub(crate) fn acceptance_relative_time(slot: Option<i64>, observed: Option<i64>, appended: i64) -> i64 {
    match (slot, observed) {
        (Some(reading), _) | (None, Some(reading)) => reading,
        (None, None) => appended,
    }
}

/// Compares the full assertion identity. History is authenticated separately
/// because it still supplies the business-time projection used by some guards.
#[cfg_attr(verus_keep_ghost, verus_spec(matches =>
    ensures matches == (actual == expected),
))]
pub(crate) fn owned_point_matches(
    actual: Option<(i64, u64, i64)>, expected: Option<(i64, u64, i64)>,
) -> bool {
    match (actual, expected) {
        (None, None) => true,
        (Some(actual), Some(expected)) =>
            actual.0 == expected.0 && actual.1 == expected.1 && actual.2 == expected.2,
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(admitted =>
    ensures admitted == (through <= predecessor && reading <= appended && reading <= observed
        && reading >= 0 && reading % 1000000 == 0
        && reading as int + 1000000 <= i64::MAX as int && (observed as int) < reading as int + 1000000),
))]
pub(crate) fn clock_slot_admits(
    through: i64, predecessor: i64, reading: i64, appended: i64, observed: i64,
) -> bool {
    through <= predecessor && reading <= appended && clock_slot_contains(reading, observed)
}

#[cfg_attr(verus_keep_ghost, verus_spec(admitted =>
    ensures admitted == (reading >= 0 && reading % 1000000 == 0
        && reading <= observed && reading as int + 1000000 <= i64::MAX as int
        && (observed as int) < reading as int + 1000000),
))]
pub(crate) fn clock_slot_contains(reading: i64, observed: i64) -> bool {
    let Some(until) = reading.checked_add(CLOCK_SLOT_WIDTH) else { return false; };
    reading >= 0 && reading % CLOCK_SLOT_WIDTH == 0 && reading <= observed && observed < until
}

#[cfg_attr(verus_keep_ghost, verus_spec(admitted =>
    ensures admitted == (same_domain && earlier_epoch <= epoch && earlier_seq <= seq && earlier_time <= time
        && (earlier_seq == seq ==> earlier_epoch == epoch && earlier_time == time)),
))]
pub(crate) fn accepts_clock_lineage(
    same_domain: bool, epoch: u64, earlier_epoch: u64, seq: u64, earlier_seq: u64, time: i64, earlier_time: i64,
) -> bool {
    same_domain && earlier_epoch <= epoch && earlier_seq <= seq && earlier_time <= time
        && (earlier_seq != seq || (earlier_epoch == epoch && earlier_time == time))
}

// The receipt carries the same booking commitment as the ordered seat.
#[cfg_attr(verus_keep_ghost, verus_spec(admitted => ensures
    admitted == (receipt == reading && reading as int + 1_000_000 == seat_until as int
        && seat_check && same_booking),
))]
pub(crate) fn original_funded_seat(
    reading: i64, receipt: i64, seat_until: i64, seat_check: bool, same_booking: bool,
) -> bool {
    receipt == reading && reading.checked_add(CLOCK_SLOT_WIDTH) == Some(seat_until)
        && seat_check && same_booking
}

#[cfg(not(verus_keep_ghost))]
pub(crate) fn clock_slot_time(
    slot: crate::OwnedClockSlot,
    head: Option<rtdb_types::TransactionKey>,
    appended: rtdb_types::Timestamp,
    observed: crate::DecisionObservation,
) -> Option<rtdb_types::Timestamp> {
    let head = head?;
    (observed.covers(slot.issued) && clock_slot_reading(slot.issued.instant) == Some(slot.reading)
        && clock_slot_admits(slot.through.0, head.tx_id.0, slot.reading.0, appended.0, observed.instant.0))
        .then_some(slot.reading)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[path = "system_time/trace_tests.rs"]
mod trace_tests;

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use rtdb_types::{Timestamp, TransactionKey, TxId};

    use super::{
        TimeRefusal, TimeReq, assign, clock_slot_reading, clock_slot_time, clock_slot_wait,
    };
    use crate::{DecisionObservation, OwnedClockSlot};

    #[test]
    fn system_time_rejects_the_open_endpoint_and_exhaustion() {
        let open = i64::MAX;
        assert_eq!(
            assign(None, None, TimeReq::Observed(open)),
            Err(TimeRefusal::Exhausted)
        );
        assert_eq!(
            assign(None, Some(open - 1), TimeReq::Observed(0)),
            Err(TimeRefusal::Exhausted)
        );
        assert_eq!(
            assign(
                None,
                None,
                TimeReq::Explicit {
                    requested: open,
                    observed: 0
                }
            ),
            Err(TimeRefusal::Exhausted)
        );
        assert_eq!(
            assign(None, Some(open - 2), TimeReq::Observed(0)),
            Ok(open - 1)
        );
        assert_eq!(
            assign(None, None, TimeReq::Observed(i64::MIN)),
            Ok(i64::MIN)
        );
    }

    #[test]
    fn supplied_time_lead_is_inclusive_and_never_relaxes_predecessor_order() {
        let explicit = |requested| TimeReq::Explicit {
            requested,
            observed: 100,
        };
        let hint = |hint| TimeReq::Hint {
            hint,
            observed: 100,
        };
        assert_eq!(assign(Some(10), Some(90), explicit(110)), Ok(110));
        assert_eq!(
            assign(Some(10), Some(90), explicit(111)),
            Err(TimeRefusal::LeadsTooFar)
        );
        assert_eq!(
            assign(Some(10), Some(110), explicit(110)),
            Err(TimeRefusal::NotAfterPredecessor { predecessor: 110 })
        );
        assert_eq!(assign(Some(10), Some(90), hint(200)), Ok(110));
        assert_eq!(assign(Some(10), Some(110), hint(200)), Ok(111));
        assert_eq!(
            assign(
                Some(u64::MAX),
                None,
                TimeReq::Explicit {
                    requested: 0,
                    observed: i64::MIN
                }
            ),
            Ok(0),
        );
    }

    #[test]
    fn clock_slot_wait_admits_every_reading_a_slot_can_offer() {
        let now = Timestamp(10_000_000);
        let ahead = |micros: i64| Timestamp(now.0 + micros);
        assert_eq!(clock_slot_wait(ahead(1_200_000), now), Some(std::time::Duration::from_millis(1_200)));
        assert_eq!(clock_slot_wait(ahead(1_500_000), now), Some(std::time::Duration::from_millis(1_500)));
        assert_eq!(clock_slot_wait(ahead(1_500_001), now), None);
        assert_eq!(clock_slot_wait(ahead(0), now), Some(std::time::Duration::ZERO));
        assert_eq!(clock_slot_wait(ahead(-5), now), Some(std::time::Duration::ZERO));
        for observed in [0, 1, 499_999, 500_000, 500_001, 999_999, 7_654_321] {
            let reading = clock_slot_reading(Timestamp(observed)).unwrap();
            assert!(clock_slot_wait(reading, Timestamp(observed)).is_some(), "{observed}");
        }
    }

    #[test]
    fn clock_slot_tests_position_and_independent_half_open_window() {
        let reading = clock_slot_reading(Timestamp(100)).unwrap();
        assert_eq!(reading, Timestamp(1_000_000));
        let issued = DecisionObservation { domain: [3; 16], epoch: 2, sequence: 4, instant: Timestamp(100) };
        let slot = OwnedClockSlot { through: TxId(8), reading, issued, funded: false };
        let observe = |instant| DecisionObservation { sequence: 5, instant, ..issued };
        let behind = TransactionKey { tx_id: TxId(7), system_time: Timestamp(100) };
        let carried = TransactionKey { tx_id: TxId(9), system_time: Timestamp(301) };
        let later_history = TransactionKey { tx_id: TxId(9), system_time: Timestamp(1_100_000) };

        assert_eq!(clock_slot_time(slot, Some(carried), reading, observe(reading)), Some(reading));
        assert_eq!(clock_slot_time(slot, Some(behind), reading, observe(reading)), None);
        assert_eq!(clock_slot_time(slot, Some(carried), Timestamp(500_099), observe(reading)), None);
        assert_eq!(clock_slot_time(slot, Some(carried), reading, observe(Timestamp(500_099))), None);
        assert_eq!(clock_slot_time(slot, Some(carried), reading, observe(Timestamp(2_000_000))), None);
        assert_eq!(clock_slot_time(slot, Some(later_history), reading, observe(reading)), Some(reading));
        let foreign = DecisionObservation { domain: [7; 16], ..observe(reading) };
        assert_eq!(clock_slot_time(slot, Some(carried), reading, foreign), None);
        let successor = DecisionObservation { epoch: 3, ..observe(reading) };
        assert_eq!(clock_slot_time(slot, Some(carried), reading, successor), Some(reading));
    }
}
