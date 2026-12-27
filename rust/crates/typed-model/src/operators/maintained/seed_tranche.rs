//! How many bytes a seed reserves for its next page.
//!
//! The Verus area is `typed_steps`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The least bytes that one row is taken to need.
const ROW_BYTES: u64 = 512;
/// The bytes of a page beside its rows.
const PAGE_BYTES: u64 = 4096;

/// `first` before any row is held, then the mean of the `held` rows for each row that is still `wanted`, and at least `least`.
/// It is never more than the `room` that is left.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= room,
        held == 0 || retained == 0 ==> out == (if first <= room { first } else { room }),
        held > 0 && retained > 0 ==> out >= (if least <= room { least } else { room }),
))]
pub(super) fn tranche(room: u64, retained: u64, held: usize, wanted: usize, first: u64, least: u64) -> u64 {
    if held == 0 || retained == 0 {
        return if first <= room { first } else { room };
    }
    let mean = retained / (held as u64);
    let mean = if mean < ROW_BYTES { ROW_BYTES } else { mean };
    let estimated = match mean.checked_mul(wanted as u64) {
        Some(rows) => if rows <= u64::MAX - PAGE_BYTES { rows + PAGE_BYTES } else { u64::MAX },
        None => u64::MAX,
    };
    if estimated > room {
        room
    } else if estimated >= least {
        estimated
    } else if least <= room {
        least
    } else {
        room
    }
}
