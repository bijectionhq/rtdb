//! When a witnessed interval of time stands, how a second clock widens it, and what a cutoff may answer from it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why a witness is refused.
#[derive(Clone, Copy)]
pub(super) enum Fault {
    /// Its lower bound lies past its upper one.
    Inverted,
    /// The bounds of the round do not cover the policy that each answer was held to.
    Uncovered,
}

/// What the receipts of a target are forgotten by.
#[derive(Clone, Copy)]
pub(super) enum Cutoff {
    /// The witness does not cover the policy of the target.
    Uncovered,
    BeforeEpoch,
    Through(i64),
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn within(lo: i64, hi: i64, time: i64) -> bool { lo <= time && time <= hi }

}

/// A length in milliseconds, held at the longest that a register can say.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        millis <= i64::MAX ==> out == millis,
        millis > i64::MAX ==> out == i64::MAX,
))]
pub(super) fn held_millis(millis: u128) -> i64 {
    if millis <= i64::MAX as u128 { millis as i64 } else { i64::MAX }
}

/// The wall clock as a register takes it, which knows no time before the epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        0 <= out,
        0 <= millis ==> out == millis,
        millis < 0 ==> out == 0,
))]
pub(super) fn since_epoch(millis: i64) -> i64 {
    if millis < 0 { 0 } else { millis }
}

/// Why the interval from `lo` to `hi` is no witness, or `None` where it is one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> lo <= hi && covered,
        out == Some(Fault::Inverted) <==> lo > hi,
))]
pub(super) fn fault(lo: i64, hi: i64, covered: bool) -> Option<Fault> {
    if lo > hi {
        Some(Fault::Inverted)
    } else if !covered {
        Some(Fault::Uncovered)
    } else {
        None
    }
}

/// Whether a lower bound lies further ahead of `wall` than a clock that is `behind` microseconds slow can explain.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires behind <= 0xffff_ffff_ffff_ffff_ffff_ffffu128,
    ensures out <==> lo > wall + behind,
))]
pub(super) fn is_ahead(lo: i64, wall: i64, behind: u128) -> bool {
    lo as i128 > wall as i128 + behind as i128
}

/// The lower end of an interval that also holds `clock`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= lo && out <= clock,
        out == lo || out == clock,
))]
pub(super) fn lower_with(lo: i64, clock: i64) -> i64 {
    if clock < lo { clock } else { lo }
}

/// The upper end of an interval that also holds `clock`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= hi && out >= clock,
        out == hi || out == clock,
))]
pub(super) fn upper_with(hi: i64, clock: i64) -> i64 {
    if clock > hi { clock } else { hi }
}

/// How far a stamp of the target can lie from true time, on either side.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= behind && out >= ahead,
        out == behind || out == ahead,
))]
pub(super) fn margin(behind: u64, ahead: u64) -> u64 {
    if behind >= ahead { behind } else { ahead }
}

/// What a target forgets by. A witness that does not cover its policy moves nothing, whatever time it gives.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Uncovered <==> !covered,
        out matches Cutoff::Through(through) ==> expired == Some(through),
        out is BeforeEpoch <==> covered && expired is None,
))]
pub(super) fn cutoff(covered: bool, expired: Option<i64>) -> Cutoff {
    if !covered {
        return Cutoff::Uncovered;
    }
    match expired {
        Some(through) => Cutoff::Through(through),
        None => Cutoff::BeforeEpoch,
    }
}

/// Whether a clock sampled under the rate `sampled` can witness a policy that allows `rate`. A higher rate needs the length
/// of the round, which the sample no longer has.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> rate <= sampled,
))]
pub(super) fn covers_rate(rate: u32, sampled: u32) -> bool { rate <= sampled }

/// The window from `lo` to `hi`, sampled under the skews `sampled_ahead` and `sampled_behind`, widened to one that allows for
/// `ahead` and `behind`. `None` for a skew below the sampled one, and where an end leaves the range of a time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some((low, high)) => ahead >= sampled_ahead && behind >= sampled_behind
            && low == lo - (ahead - sampled_ahead) && high == hi + (behind - sampled_behind),
        None => ahead < sampled_ahead || behind < sampled_behind
            || lo - (ahead - sampled_ahead) < i64::MIN || hi + (behind - sampled_behind) > i64::MAX,
    },
))]
pub(super) fn widened(
    lo: i64, hi: i64, ahead: u64, sampled_ahead: u64, behind: u64, sampled_behind: u64,
) -> Option<(i64, i64)> {
    if ahead < sampled_ahead || behind < sampled_behind { return None; }
    let low = lo as i128 - (ahead - sampled_ahead) as i128;
    let high = hi as i128 + (behind - sampled_behind) as i128;
    if low < i64::MIN as i128 || high > i64::MAX as i128 { return None; }
    Some((low as i64, high as i64))
}
