//! The times and generation numbers of a recovery bucket, and when it may be used.
//!
//! The bucket of epoch `e` covers one class width from `(e - 1) * width` and expires one class window after its start. It
//! owns the generations `3e - 2`, `3e - 1` and `3e`, so no two epochs of a database share one.
//!
//! The Verus area `recovery_bucket` proves this file. It has no Lean counterpart.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The times of one bucket in microseconds. It covers `start..end`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Term {
    pub(super) start: i64,
    pub(super) end: i64,
    pub(super) expires_at: i64,
}

/// What the witness time says of using a bucket.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Admission {
    Open,
    /// The time precedes the bucket, or is none.
    TooEarly,
    Expired,
}

/// The epoch whose bucket covers `at`, `None` for a time before the first epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires width > 0,
    ensures
        out is None <==> at < 0,
        out matches Some(out) ==> out == at as int / width as int + 1,
))]
pub(super) fn epoch_at(at: i64, width: u64) -> Option<u64> {
    if at < 0 {
        return None;
    }
    let whole = at as u64 / width;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(whole <= at) by (nonlinear_arith) requires whole == at as int / width as int, at >= 0, width > 0;
    }
    Some(whole + 1)
}

/// The start of the bucket of `epoch`, `None` past the range of the clock.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires epoch > 0,
    ensures
        out is Some <==> (epoch - 1) * width <= i64::MAX,
        out matches Some(out) ==> out == (epoch - 1) * width,
))]
pub(super) fn start_of(epoch: u64, width: u64) -> Option<i64> {
    let before = epoch - 1;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(0 <= before * width <= 0xffff_ffff_ffff_ffff * 0xffff_ffff_ffff_ffff) by (nonlinear_arith)
            requires 0 <= before <= 0xffff_ffff_ffff_ffff, 0 <= width <= 0xffff_ffff_ffff_ffff;
    }
    let start = before as u128 * width as u128;
    if start > i64::MAX as u128 { None } else { Some(start as i64) }
}

/// A schedule needs two distinct named regions and a representable first bucket.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (class_len > 0 && first_len > 0 && second_len > 0 && !same_region
        && width <= window && window <= i64::MAX),
))]
pub(super) fn schedule_allowed(
    class_len: usize, first_len: usize, second_len: usize, same_region: bool, width: u64, window: u64,
) -> bool {
    class_len != 0 && first_len != 0 && second_len != 0 && !same_region && term(0, width, window).is_some()
}

/// The times of a bucket that starts at `start`, `None` for a policy whose window is shorter than its width or for times
/// past the range of the clock.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> i64::MIN < start && width <= window && start + window <= i64::MAX && window <= i64::MAX,
        out matches Some(out) ==> out.start == start && out.end == start + width && out.expires_at == start + window,
))]
pub(super) fn term(start: i64, width: u64, window: u64) -> Option<Term> {
    if start == i64::MIN || window < width || window > i64::MAX as u64 {
        return None;
    }
    let expires_at = start as i128 + window as i128;
    if expires_at > i64::MAX as i128 {
        return None;
    }
    Some(Term { start, end: (start as i128 + width as i128) as i64, expires_at: expires_at as i64 })
}

/// The generation numbers of a bucket: those of its two regions, and its escrow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires epoch > 0,
    ensures
        out is Some <==> 3 * epoch <= u64::MAX,
        out matches Some(out) ==> out.0 == 3 * epoch - 2 && out.1 == 3 * epoch - 1 && out.2 == 3 * epoch,
))]
pub(super) fn generation_numbers(epoch: u64) -> Option<(u64, u64, u64)> {
    if epoch > u64::MAX / 3 {
        return None;
    }
    let last = 3 * epoch;
    Some((last - 2, last - 1, last))
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum GenerationCheck {
    Exhausted,
    Mismatch,
    Matched,
}

/// Check the regional pair and escrow against the epoch itself, including the last complete triple.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires epoch > 0,
    ensures
        out is Exhausted <==> 3 * epoch > u64::MAX,
        out is Matched <==> (3 * epoch <= u64::MAX
            && database != 0 && first_len > 0 && ordered
            && first.0 == database && second.0 == database && escrow.0 == database
            && first.1 == 3 * epoch - 2 && second.1 == 3 * epoch - 1 && escrow.1 == 3 * epoch),
))]
pub(super) fn generations_match(
    database: u128, first_len: usize, ordered: bool, epoch: u64,
    first: (u128, u64), second: (u128, u64), escrow: (u128, u64),
) -> GenerationCheck {
    let expected = match generation_numbers(epoch) {
        Some(numbers) => numbers,
        None => return GenerationCheck::Exhausted,
    };
    if database != 0 && first_len != 0 && ordered
        && first.0 == database && first.1 == expected.0
        && second.0 == database && second.1 == expected.1
        && escrow.0 == database && escrow.1 == expected.2
    {
        GenerationCheck::Matched
    } else {
        GenerationCheck::Mismatch
    }
}

/// The entire interval of an epoch must fit, including its exclusive expiry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires epoch > 0,
    ensures
        out is Some <==> width <= window && (epoch - 1) * width + window <= i64::MAX,
        out matches Some(t) ==> t.start == (epoch - 1) * width
            && t.end == t.start + width && t.expires_at == t.start + window,
))]
pub(super) fn epoch_term(epoch: u64, width: u64, window: u64) -> Option<Term> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert((epoch - 1) * width >= 0) by (nonlinear_arith)
            requires epoch > 0, width >= 0;
    }
    match start_of(epoch, width) {
        Some(start) => term(start, width, window),
        None => None,
    }
}

/// Whether a bucket of `start` and `expires_at` may be used at the witness time `now`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Open <==> i64::MIN < now && start <= now && now < expires_at,
        out is Expired <==> i64::MIN < now && start <= now && expires_at <= now,
))]
pub(super) fn admission(start: i64, expires_at: i64, now: i64) -> Admission {
    if now == i64::MIN || now < start {
        Admission::TooEarly
    } else if now >= expires_at {
        Admission::Expired
    } else {
        Admission::Open
    }
}
