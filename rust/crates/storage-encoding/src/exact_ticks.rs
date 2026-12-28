//! The count of ticks that is exactly a number of nanoseconds.
//!
//! A literal is held in microseconds, and in nanoseconds only where it names a part of a microsecond. One that neither
//! holds is refused, so no reader cuts what a client wrote. Verus area `exact_ticks` checks the code.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use crate::logical::units;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use {rtdb_scalar::division::{quotient, remainder}, crate::logical::TimeUnit};

#[cfg(verus_keep_ghost)]
verus! {

/// `ticks` of `unit` are exactly `nanos` nanoseconds.
pub open spec fn counts(ticks: int, unit: TimeUnit, nanos: int) -> bool { ticks * 1_000_000_000 == nanos * units(unit) }

}

/// Choose the coarsest exact literal unit before testing the capacity of a stored tick count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    counts(out.0 as int, out.1, nanos as int),
    out.1 is Microsecond || out.1 is Nanosecond,
    out.1 is Microsecond ==> out.0 * 1_000 == nanos,
    out.1 is Nanosecond ==> out.0 == nanos,
    out.1 is Nanosecond ==> forall|micros: int| !#[trigger] counts(micros, TimeUnit::Microsecond, nanos as int),
))]
pub(crate) fn exact_count(nanos: i128) -> (i128, TimeUnit) {
    match (quotient(nanos, 1_000), remainder(nanos, 1_000)) {
        (Ok(micros), Ok(0)) => (micros, TimeUnit::Microsecond),
        _ => (nanos, TimeUnit::Nanosecond),
    }
}

/// `nanos` as a count of microseconds, or of nanoseconds where a microsecond is too long. None where the count of that unit
/// is past 64 bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(held) ==> counts(held.0 as int, held.1, nanos as int) && (held.1 is Microsecond || held.1 is Nanosecond),
    out matches Some(held) && held.1 is Nanosecond ==>
        forall|micros: int| !#[trigger] counts(micros, TimeUnit::Microsecond, nanos as int),
    out is None ==> forall|micros: i64| !#[trigger] counts(micros as int, TimeUnit::Microsecond, nanos as int),
    out is None ==> forall|ticks: i64| !#[trigger] counts(ticks as int, TimeUnit::Nanosecond, nanos as int),
))]
pub fn exact_ticks(nanos: i128) -> Option<(i64, TimeUnit)> {
    let (count, unit) = exact_count(nanos);
    if -0x8000_0000_0000_0000 <= count && count <= 0x7fff_ffff_ffff_ffff { Some((count as i64, unit)) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_count_is_exact_or_refused() {
        for (nanos, expected) in [
            (0, Some((0, TimeUnit::Microsecond))),
            (-1_000, Some((-1, TimeUnit::Microsecond))),
            (-1, Some((-1, TimeUnit::Nanosecond))),
            (1_999, Some((1_999, TimeUnit::Nanosecond))),
            (i128::from(i64::MAX) * 1_000, Some((i64::MAX, TimeUnit::Microsecond))),
            (i128::from(i64::MAX) * 1_000 + 1, None),
            (i128::MIN, None),
        ] {
            assert_eq!(exact_ticks(nanos), expected, "{nanos}");
        }
    }
}
