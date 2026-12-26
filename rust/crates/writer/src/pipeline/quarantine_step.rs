//! Local refusal, incident publication and the lowercase rendering of seal bytes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn digit(n: int) -> int {
    if n < 10 { 48 + n } else { 87 + n }
}

pub open spec fn held<T>(seal: Option<T>, bounded: bool) -> Option<T> {
    if !bounded { None } else { seal }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match regression { Some(error) => Err(error), None => Ok(()) },
))]
pub(crate) fn local_result<E>(regression: Option<E>) -> Result<(), E> {
    match regression { Some(error) => Err(error), None => Ok(()) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == held(seal, bounded),
))]
pub(crate) fn reportable<T>(seal: Option<T>, bounded: bool) -> Option<T> {
    if bounded { seal } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !quarantined,
))]
pub(crate) fn first_report(quarantined: bool) -> bool {
    !quarantined
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (true, false),
))]
pub(crate) fn new_incident() -> (bool, bool) {
    (true, false)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match (report, sink) {
        (Some(r), Some(s)) => Some((r, s)), _ => None,
    },
))]
pub(crate) fn recording<R, S>(report: Option<R>, sink: Option<S>) -> Option<(R, S)> {
    match (report, sink) {
        (Some(r), Some(s)) => Some((r, s)),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires n < 16,
    ensures out as int == digit(n as int),
))]
pub(crate) fn seal_digit(n: u8) -> u8 {
    if n < 10 { n + 48 } else { n + 87 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == byte as int / 16, out.1 == byte as int % 16,
        out.0 < 16, out.1 < 16,
))]
pub(crate) fn seal_nibbles(byte: u8) -> (u8, u8) {
    (byte / 16, byte % 16)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 as int == digit(byte as int / 16),
        out.1 as int == digit(byte as int % 16),
))]
pub(crate) fn seal_pair(byte: u8) -> (u8, u8) {
    let (high, low) = seal_nibbles(byte);
    (seal_digit(high), seal_digit(low))
}
