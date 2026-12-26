//! Parameter slots and retained payloads of a prepared query's settings.

use crate::{catalog_step::checked_bytes_add, control::parameter_bound};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An omitted setting consumes no argument slots.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match width { Some(n) => n, None => 0usize },
))]
pub(crate) fn setting_width(width: Option<usize>) -> usize {
    match width { Some(n) => n, None => 0 }
}

/// The token and time settings refer to a single parameter array.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    token matches Some(n) ==> n <= out,
    time matches Some(n) ==> n <= out,
    out == 0 || token == Some(out) || time == Some(out),
))]
pub(crate) fn snapshot_width(token: Option<usize>, time: Option<usize>) -> usize {
    parameter_bound(setting_width(token), setting_width(time))
}

/// The smallest arity covering all three settings, even when the same slot occurs in several.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    clock matches Some(n) ==> n <= out,
    token matches Some(n) ==> n <= out,
    time matches Some(n) ==> n <= out,
    out == 0 || clock == Some(out) || token == Some(out) || time == Some(out),
))]
pub(crate) fn query_width(clock: Option<usize>, token: Option<usize>, time: Option<usize>) -> usize {
    parameter_bound(setting_width(clock), snapshot_width(token, time))
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Charge<E> {
    Literal(Result<usize, E>),
    Timestamp(usize),
    Inline,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn owned<E>(item: Charge<E>) -> Result<usize, E> {
    match item {
        Charge::Literal(result) => result,
        Charge::Timestamp(capacity) => Ok(capacity),
        Charge::Inline => Ok(0usize),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == owned(item)))]
pub(crate) fn payload<E>(item: Charge<E>) -> Result<usize, E> {
    match item {
        Charge::Literal(size) => size,
        Charge::Timestamp(capacity) => Ok(capacity),
        Charge::Inline => Ok(0),
    }
}

/// A literal's own refusal survives the fold. A distinct missing size signals addition overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match owned(item) {
        Err(error) => Err(error),
        Ok(bytes) => if prior + bytes <= usize::MAX { Ok(Some((prior + bytes) as usize)) } else { Ok(None) },
    },
))]
pub(crate) fn retain<E>(prior: usize, item: Charge<E>) -> Result<Option<usize>, E> {
    match payload(item) {
        Ok(bytes) => Ok(checked_bytes_add(prior, bytes)),
        Err(error) => Err(error),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_payload_refusal_is_distinct_from_a_size_overflow() {
        assert_eq!(retain(usize::MAX, Charge::Literal(Err(7))), Err(7));
        assert_eq!(retain::<u32>(usize::MAX, Charge::Timestamp(1)), Ok(None));
        assert_eq!(retain::<u32>(usize::MAX - 3, Charge::Literal(Ok(3))), Ok(Some(usize::MAX)));
        assert_eq!(retain::<u32>(usize::MAX, Charge::Inline), Ok(Some(usize::MAX)));
    }
}
