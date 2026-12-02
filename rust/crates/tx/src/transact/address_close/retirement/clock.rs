//! The Original clock and the declared window must fit under the retirement fence.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.is_some() <==> (close_micros >= 0 && hold_window_micros > 0
        && close_micros as int + hold_window_micros as int <= i64::MAX as int
        && (close_micros as int + hold_window_micros as int) * 1000 <= retire_ns as int),
    out matches Some(cutoff) ==> cutoff as int == (close_micros as int + hold_window_micros as int) * 1000,
))]
pub(super) fn hold_cutoff_ns(
    close_micros: i64,
    hold_window_micros: i64,
    retire_ns: u64,
) -> Option<u64> {
    if close_micros < 0 || hold_window_micros <= 0 {
        return None;
    }
    let cutoff_micros = close_micros.checked_add(hold_window_micros)?;
    let cutoff_ns = (cutoff_micros as u64).checked_mul(1_000)?;
    if cutoff_ns <= retire_ns {
        Some(cutoff_ns)
    } else {
        None
    }
}
