//! Projection from whole seconds and fractional nanoseconds to the
//! smallest representable lease that does not shorten the requested span.

#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn nanoseconds(duration: (u64, u32)) -> int {
    duration.0 as int * 1_000_000_000 + duration.1 as int
}

pub open spec fn fence(ceiling: Timestamp, duration: (u64, u32)) -> int {
    ceiling.0 as int + (nanoseconds(duration) + 999) / 1_000
}

pub open spec fn covering_wait(duration: (u64, u32), rate: u32) -> int {
    let factor = 1_000_000 - rate as int;
    (((nanoseconds(duration) + 999) / 1_000) * 1_000_000 + factor - 1) / factor + 1_002
}

/// The same checked arming rule now covers a database drop as well as an erase.
/// A longer bound cannot give an earlier representable deadline or repair overflow.
pub proof fn a_deadline_grows_with_its_bound(at: Timestamp, bound: (u64, u32), longer: (u64, u32))
    requires nanoseconds(bound) <= nanoseconds(longer),
    ensures
        fence(at, bound) <= fence(at, longer),
        fence(at, bound) > i64::MAX ==> fence(at, longer) > i64::MAX,
{
    assert((nanoseconds(bound) + 999) / 1_000 <= (nanoseconds(longer) + 999) / 1_000);
}

/// A claim that starts at `start` ends by `horizon`, at most `duration` later.
pub open spec fn within(start: Timestamp, duration: (u64, u32), horizon: Timestamp) -> bool {
    horizon.0 <= fence(start, duration)
}

/// The deadline `recorded` after `ceiling` is one that the range holds, and `upper` leaves more than `reserve` before it.
// lean-link: erase_acknowledgement = RTDB.Erase.Inflight.acknowledgeable
pub open spec fn in_reserve(ceiling: int, recorded: nat, reserve: nat, upper: int) -> bool {
    ceiling + recorded as int <= i64::MAX && upper < ceiling + recorded as int - reserve as int
}

/// Delivery can reserve at most the interval originally recorded.
// lean-link: erase_acknowledgement = RTDB.Erase.Inflight.acknowledgeable
pub open spec fn before_reserve_spec(ceiling: int, recorded: nat, reserve: nat, upper: int) -> bool {
    reserve <= recorded && in_reserve(ceiling, recorded, reserve, upper)
}

pub open spec fn due(ceiling: Timestamp, duration: (u64, u32), witnessed: Option<Timestamp>) -> Option<Timestamp> {
    let end = fence(ceiling, duration);
    match witnessed {
        Some(lo) if end <= lo.0 => Some(Timestamp(end as i64)),
        _ => None,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (nanoseconds(duration) <= u64::MAX as int * 1_000),
        out matches Some(us) ==> {
            &&& us as int == (nanoseconds(duration) + 999) / 1_000
            &&& (us as int - 1) * 1_000 < nanoseconds(duration)
            &&& nanoseconds(duration) <= us as int * 1_000
        },
))]
pub(super) fn checked_micros_up(duration: (u64, u32)) -> Option<u64> {
    let micros = duration.0 as u128 * 1_000_000 + (duration.1 as u128 + 999) / 1_000;
    if micros > u64::MAX as u128 { None } else { Some(micros as u64) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (fence(ceiling, duration) <= i64::MAX),
        out matches Some(deadline) ==> deadline.0 == fence(ceiling, duration),
))]
pub(super) fn arm(ceiling: Timestamp, duration: (u64, u32)) -> Option<Timestamp> {
    let length = checked_micros_up(duration)?;
    Some(Timestamp(ceiling.0.checked_add_unsigned(length)?))
}

/// The instant `reserve` before the deadline that is `recorded` after `ceiling`, both in whole microseconds. `None` where
/// the range does not hold that deadline, or where the reserve is longer than the whole bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (reserve <= recorded && ceiling.0 as int + recorded as int <= i64::MAX),
        out matches Some(by) ==> by.0 as int == ceiling.0 as int + recorded as int - reserve as int,
))]
pub fn arm_less(ceiling: Timestamp, recorded: u64, reserve: u64) -> Option<Timestamp> {
    if recorded < reserve { return None; }
    ceiling.0.checked_add_unsigned(recorded)?;
    Some(Timestamp(ceiling.0.checked_add_unsigned(recorded - reserve)?))
}

/// Whether a witnessed upper bound leaves more than `reserve` before the deadline that is `recorded` after `ceiling`.
/// A deadline that the range does not hold leaves nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == before_reserve_spec(ceiling.0 as int, recorded as nat, reserve as nat, witnessed_upper.0 as int),
))]
pub(super) fn before_reserve(ceiling: Timestamp, recorded: u64, reserve: u64, witnessed_upper: Timestamp) -> bool {
    match arm_less(ceiling, recorded, reserve) {
        Some(by) => before(by, witnessed_upper),
        None => false,
    }
}

/// The precision of the timer that ends a wait, in microseconds of true time.
#[cfg_attr(verus_keep_ghost, verus_spec)]
pub const LEASE_PRECISION_US: u64 = 1_002;

/// Maximum true time represented by a local count under a one-sided rate bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (rate_ppm < 1_000_000 && {
        let factor = 1_000_000 - rate_ppm as int;
        (counted_us as int * 1_000_000 + factor - 1) / factor <= u64::MAX
    }),
    out matches Some(us) ==> {
        let factor = 1_000_000 - rate_ppm as int;
        us as int == (counted_us as int * 1_000_000 + factor - 1) / factor
    },
))]
pub fn elapsed_ceiling_us(counted_us: u64, rate_ppm: u32) -> Option<u64> {
    if rate_ppm >= 1_000_000 { return None; }
    let rate = 1_000_000u128 - rate_ppm as u128;
    let ceil = (counted_us as u128 * 1_000_000 + rate - 1) / rate;
    if ceil > u64::MAX as u128 { None } else { Some(ceil as u64) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (rate < 1_000_000 && {
        let factor = 1_000_000 - rate as int;
        (length as int * 1_000_000 + factor - 1) / factor + 1_002 <= u64::MAX
    }),
    out matches Some(us) ==> {
        let factor = 1_000_000 - rate as int;
        us as int == (length as int * 1_000_000 + factor - 1) / factor + 1_002
    },
))]
pub(super) fn wait_us(length: u64, rate: u32) -> Option<u64> {
    elapsed_ceiling_us(length, rate)?.checked_add(LEASE_PRECISION_US)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (rate < 1_000_000 &&
            nanoseconds(duration) <= u64::MAX as int * 1_000 &&
            ceiling.0 as int + covering_wait(duration, rate) <= i64::MAX),
        out matches Some(deadline) ==> {
            &&& deadline.0 == ceiling.0 as int + covering_wait(duration, rate)
            &&& fence(ceiling, duration) + 1_000 <= deadline.0
        },
))]
pub(super) fn with_rate_margin(
    ceiling: Timestamp, duration: (u64, u32), rate: u32,
) -> Option<Timestamp> {
    let length = checked_micros_up(duration)?;
    let wait = wait_us(length, rate)?;
    #[cfg(verus_keep_ghost)]
    proof! {
        let factor = 1_000_000 - rate as int;
        assert((length as int * 1_000_000 + factor - 1) / factor >= length as int) by (nonlinear_arith)
            requires length >= 0, 0 < factor <= 1_000_000;
    }
    Some(Timestamp(ceiling.0.checked_add_unsigned(wait)?))
}

/// Whether a holder still excludes every successor `elapsed` after its claim, in whole microseconds: the wait that covers
/// `elapsed` where both clocks may err by `max_rate_ppm` ends before what the skew budget leaves of the lease.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (2 * max_rate_ppm < 1_000_000 && {
            let factor = 1_000_000 - 2 * max_rate_ppm;
            (elapsed as int * 1_000_000 + factor - 1) / factor + 1_002 < lease - skew_budget <= i64::MAX
        }),
        out ==> elapsed + skew_budget < lease,
))]
pub(super) fn holder_stands(elapsed: u64, lease: u64, skew_budget: u64, max_rate_ppm: u32) -> bool {
    let Some(rate) = max_rate_ppm.checked_mul(2) else { return false };
    #[cfg(verus_keep_ghost)]
    proof! {
        if rate < 1_000_000 {
            let factor = 1_000_000 - rate as int;
            assert((elapsed as int * 1_000_000 + factor - 1) / factor >= elapsed as int) by (nonlinear_arith)
                requires elapsed >= 0, 0 < factor <= 1_000_000;
        }
    }
    let Some(available) = lease.checked_sub(skew_budget) else { return false };
    if available > i64::MAX as u64 { return false; }
    match wait_us(elapsed, rate) {
        Some(held) => held < available,
        None => false,
    }
}

/// Whether kept evidence can still be asked for.
#[derive(Clone, Copy, Debug)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Answering {
    /// Every claim on it has lapsed.
    Ended,
    /// A claim on it can be live. It ends at the instant, or at none the timestamp range holds.
    Until(Option<Timestamp>),
}

/// Evidence for claims that each start at or before `last` and last at most `duration` ends only when all of them have
/// lapsed at the same witness. Neither silence nor an unrepresentable deadline ends it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ended ==> forall|start: Timestamp, horizon: Timestamp|
            start.0 <= last.0 && #[trigger] within(start, duration, horizon) ==>
                (witnessed matches Some(lo) && horizon.0 <= lo.0),
        (out is Ended) == (due(last, duration, witnessed) is Some),
        out matches Answering::Until(Some(at)) ==> at.0 == fence(last, duration),
        out matches Answering::Until(None) ==> fence(last, duration) > i64::MAX,
))]
pub(super) fn answering(last: Timestamp, duration: (u64, u32), witnessed: Option<Timestamp>) -> Answering {
    let Some(until) = arm(last, duration) else { return Answering::Until(None) };
    if lapsed(until, witnessed) { Answering::Ended } else { Answering::Until(Some(until)) }
}

/// The end half of Logkeeper's lease. Silence never ends a claim.
/// A witnessed lower bound ends it at the deadline, including equality.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match witnessed_lo { Some(t) => deadline.0 <= t.0, None => false },
))]
pub(super) fn lapsed(deadline: Timestamp, witnessed_lo: Option<Timestamp>) -> bool {
    match witnessed_lo { Some(lo) => lo.0 >= deadline.0, None => false }
}

/// The holder half of Logkeeper's lease. A use is allowed only at a
/// fresh witnessed upper bound strictly before the first arming.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (witnessed_upper.0 < deadline.0),
))]
pub(super) fn before(deadline: Timestamp, witnessed_upper: Timestamp) -> bool {
    witnessed_upper.0 < deadline.0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == due(ceiling, duration, witnessed),
))]
pub(super) fn expired_deadline(
    ceiling: Timestamp, duration: (u64, u32), witnessed: Option<Timestamp>,
) -> Option<Timestamp> {
    let deadline = arm(ceiling, duration)?;
    if lapsed(deadline, witnessed) { Some(deadline) } else { None }
}
