#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (final_position < close_position && final_time < close_time
        && predecessor == Some((final_position, final_time))),
))]
pub(crate) fn retains_ordered_predecessor(
    final_position: u64, final_time: i64, close_position: u64, close_time: i64,
    predecessor: Option<(u64, i64)>,
) -> bool {
    final_position < close_position && final_time < close_time
        && match predecessor {
            Some((position, time)) => position == final_position && time == final_time,
            None => false,
        }
}
