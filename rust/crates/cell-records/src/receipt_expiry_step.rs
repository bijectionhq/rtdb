//! When a receipt may be forgotten. A receipt that goes too early lets a repeated order act a second time, so each bound
//! here is one that the keepers' time has certainly passed, and it only rises.
//! Verus area `receipt_expiry`.

#![allow(unexpected_cfgs)]

use rtdb_store::register::Ruling;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a lifecycle receipt says of its own end, in milliseconds since the epoch.
#[derive(Clone, Copy)]
pub(crate) struct SettledReceipt {
    pub(crate) issued_at: i64,
    pub(crate) finished: bool,
    /// The end of the fork that the receipt reserves.
    pub(crate) fork_until: Option<i64>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The whole milliseconds that hold so many microseconds.
pub open spec fn millis_of_micros(micros: int) -> int {
    micros / 1_000 + (if micros % 1_000 != 0 { 1int } else { 0int })
}

/// The whole milliseconds that hold so many nanoseconds.
pub open spec fn millis_of_nanos(nanos: int) -> int {
    nanos / 1_000_000 + (if nanos % 1_000_000 != 0 { 1int } else { 0int })
}

/// The milliseconds for which a receipt is kept: the time for repeats, and what a stamp can lie ahead.
pub open spec fn kept_millis(retry_secs: u64, retry_nanos: u32, skew_millis: i64, margin_micros: u64) -> int {
    let margin = millis_of_micros(margin_micros as int);
    retry_secs * 1_000 + millis_of_nanos(retry_nanos as int)
        + (if skew_millis > margin { skew_millis as int } else { margin })
}

pub open spec fn later(held: Option<i64>, bound: i64) -> i64 {
    match held { Some(held) => if held > bound { held } else { bound }, None => bound }
}

}

/// The last millisecond at which an expired receipt was issued, by the keepers' lower bound `lo_micros` of the time. None
/// is expired where the bound lies before the first millisecond.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(through) ==> 0 <= through
        && through + kept_millis(retry_secs, retry_nanos, skew_millis, margin_micros) == lo_micros as int / 1_000,
    out is None <==> lo_micros < 0
        || lo_micros as int / 1_000 < kept_millis(retry_secs, retry_nanos, skew_millis, margin_micros),
))]
pub(crate) fn expired_through(
    lo_micros: i64, retry_secs: u64, retry_nanos: u32, skew_millis: i64, margin_micros: u64,
) -> Option<i64> {
    if lo_micros < 0 {
        return None;
    }
    let lower: u128 = lo_micros as u128 / 1_000;
    let part: u128 = if retry_nanos % 1_000_000 != 0 { 1 } else { 0 };
    let retry: u128 = retry_secs as u128 * 1_000 + (retry_nanos / 1_000_000) as u128 + part;
    let skew: u128 = if skew_millis > 0 { skew_millis as u128 } else { 0 };
    let part: u128 = if margin_micros % 1_000 != 0 { 1 } else { 0 };
    let margin: u128 = (margin_micros / 1_000) as u128 + part;
    let kept: u128 = retry + (if skew > margin { skew } else { margin });
    if lower < kept { None } else { Some((lower - kept) as i64) }
}

/// Raises the floor below which every binding is expired. Without the keepers' word under the policy that is required
/// (`covered`) it stays. `policy_stands` says that the row records that policy already.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Refuse <==> !covered,
    out is Keep <==> covered && policy_stands && (held matches Some(held) && held >= witnessed),
    out matches Ruling::Write(floor) ==> floor == later(held, witnessed),
))]
pub(crate) fn advancing(held: Option<i64>, policy_stands: bool, covered: bool, witnessed: i64) -> Ruling<i64, ()> {
    if !covered {
        return Ruling::Refuse(());
    }
    match held {
        Some(held) if held >= witnessed => if policy_stands { Ruling::Keep } else { Ruling::Write(held) },
        Some(_) | None => Ruling::Write(witnessed),
    }
}

/// Registers the clock bounds `asked`. What stands is only widened, so a cutoff that was computed under it stays safe.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|a: B, b: B| call_requires(covers, (a, b)),
        forall|a: B, b: B| call_requires(join, (a, b)),
    ensures match out {
        Ruling::Keep => held matches Some(held) && call_ensures(covers, (held, asked), true),
        Ruling::Write(next) => match held {
            Some(held) => call_ensures(join, (held, asked), next),
            None => next == asked,
        },
        Ruling::Refuse(_) => false,
    },
))]
pub(crate) fn widening<B: Copy, C: Fn(B, B) -> bool, J: Fn(B, B) -> B, R>(
    held: Option<B>, asked: B, covers: C, join: J,
) -> Ruling<B, R> {
    match held {
        None => Ruling::Write(asked),
        Some(held) => if covers(held, asked) { Ruling::Keep } else { Ruling::Write(join(held, asked)) },
    }
}

/// Whether the receipt is finished, and it and the fork that it reserves ended at `through` or before.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> receipt.finished && receipt.issued_at <= through
        && (receipt.fork_until matches Some(until) ==> until <= through),
))]
pub(crate) fn is_over(receipt: SettledReceipt, through: i64) -> bool {
    let fork_is_over = match receipt.fork_until {
        Some(until) => until <= through,
        None => true,
    };
    receipt.finished && receipt.issued_at <= through && fork_is_over
}

/// The bound that a pass over the receipts can answer for: the one that it began with, and never a later one, because the
/// pages before were judged by the earlier one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= bound,
    begun matches Some(begun) ==> out <= begun,
    out == bound || begun == Some(out),
))]
pub(crate) fn pass_bound(begun: Option<i64>, bound: i64) -> i64 {
    match begun {
        Some(begun) if begun < bound => begun,
        Some(_) | None => bound,
    }
}

/// The bound through which nothing is left, after a pass that ended. A pass that left a receipt says nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if left_none { Some(later(swept, bound)) } else { swept }),
))]
pub(crate) fn swept_through(swept: Option<i64>, bound: i64, left_none: bool) -> Option<i64> {
    if !left_none {
        return swept;
    }
    match swept {
        Some(swept) if swept > bound => Some(swept),
        Some(_) | None => Some(bound),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_floor_rises_only_on_covered_evidence() {
        assert_eq!(advancing(Some(5), true, false, 9), Ruling::Refuse(()));
        assert_eq!(advancing(Some(5), true, true, 5), Ruling::Keep);
        assert_eq!(advancing(Some(5), true, true, 9), Ruling::Write(9));
        assert_eq!(advancing(Some(9), false, true, 5), Ruling::Write(9), "the wider policy is recorded, the floor stays");
        assert_eq!(advancing(None, false, true, 5), Ruling::Write(5));
    }

    #[test]
    fn a_receipt_is_over_with_its_fork() {
        let receipt = SettledReceipt { issued_at: 5, finished: true, fork_until: Some(8) };
        assert!(!is_over(receipt, 7));
        assert!(is_over(receipt, 8));
        assert!(!is_over(SettledReceipt { finished: false, ..receipt }, 8));
        assert!(!is_over(SettledReceipt { fork_until: None, ..receipt }, 4));
    }

    #[test]
    fn a_pass_answers_for_the_bound_that_it_began_with() {
        assert_eq!(pass_bound(Some(5), 9), 5);
        assert_eq!(pass_bound(None, 9), 9);
        assert_eq!(swept_through(Some(3), 5, true), Some(5));
        assert_eq!(swept_through(Some(7), 5, true), Some(7));
        assert_eq!(swept_through(None, 5, false), None);
    }
}
