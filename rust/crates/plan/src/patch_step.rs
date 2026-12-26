//! Representing PATCH literals without truncating negative instants or wrapping dates.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum DateLiteral { Days(i32), Millis(i64) }

/// Prefer a day count when it fits, then try the millisecond count at midnight.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out matches Some(DateLiteral::Days(_))) <==> (i32::MIN <= day <= i32::MAX),
    out matches Some(DateLiteral::Days(days)) ==> days == day,
    out matches Some(DateLiteral::Millis(ticks)) ==> ticks == day * millis_per_day,
    out is None <==> (!(i32::MIN <= day <= i32::MAX)
        && !(i64::MIN <= day * millis_per_day <= i64::MAX)),
))]
pub(crate) fn date_literal(day: i64, millis_per_day: i64) -> Option<DateLiteral> {
    if i32::MIN as i64 <= day && day <= i32::MAX as i64 {
        Some(DateLiteral::Days(day as i32))
    } else {
        match day.checked_mul(millis_per_day) {
            Some(ticks) => Some(DateLiteral::Millis(ticks)),
            None => None,
        }
    }
}

/// A fractional instant belongs to the second starting at or before it, even before 1970.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (i64::MIN * 1_000_000_000 <= nanos < (i64::MAX + 1) * 1_000_000_000),
    out matches Some(parts) ==> parts.1 < 1_000_000_000
        && parts.0 * 1_000_000_000 + parts.1 == nanos,
))]
pub(crate) fn timestamp_parts(nanos: i128) -> Option<(i64, u32)> {
    let Some(seconds) = nanos.checked_div_euclid(1_000_000_000) else { return None };
    #[cfg(verus_keep_ghost)]
    proof! {
        vstd::arithmetic::div_mod::lemma_fundamental_div_mod(nanos as int, 1_000_000_000);
        vstd::arithmetic::div_mod::lemma_mod_bound(nanos as int, 1_000_000_000);
    }
    if seconds < i64::MIN as i128 || seconds > i64::MAX as i128 {
        return None;
    }
    let fraction = nanos - seconds * 1_000_000_000;
    Some((seconds as i64, fraction as u32))
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Clock { Now, End(i64) }

/// Only an omitted upper bound reaches the end of time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Now <==> (explicit || lower),
    out matches Clock::End(micros) ==> micros == i64::MAX,
))]
pub(crate) fn clock(explicit: bool, lower: bool) -> Clock {
    if !explicit && !lower { Clock::End(i64::MAX) } else { Clock::Now }
}
