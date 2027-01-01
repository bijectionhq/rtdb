//! What a stated `grpc-timeout` means, and what a call may still do at its end.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How often a request states its timeout.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Stated {
    Never,
    Once,
    /// More than once, which is refused.
    Again,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn digit(byte: u8) -> bool { 48 <= byte <= 57 }

pub(crate) open spec fn all_digits(digits: Seq<u8>) -> bool {
    forall|i: int| 0 <= i < digits.len() ==> digit(#[trigger] digits[i])
}

/// The number that decimal digits write.
pub(crate) open spec fn decimal(digits: Seq<u8>) -> int
    decreases digits.len(),
{
    if digits.len() == 0 { 0 } else { decimal(digits.drop_last()) * 10 + (digits.last() - 48) }
}

/// The units of a timeout: `H`, `M`, `S`, `m`, `u` and `n`.
pub(crate) open spec fn unit_known(unit: u8) -> bool {
    unit == 72 || unit == 77 || unit == 83 || unit == 109 || unit == 117 || unit == 110
}

/// The nanoseconds of `amount` units.
pub(crate) open spec fn stated_nanos(unit: u8, amount: int) -> int {
    if unit == 72 {
        amount * 3_600_000_000_000
    } else if unit == 77 {
        amount * 60_000_000_000
    } else if unit == 83 {
        amount * 1_000_000_000
    } else if unit == 109 {
        amount * 1_000_000
    } else if unit == 117 {
        amount * 1_000
    } else {
        amount
    }
}

/// The longest time of whole seconds in 64 bits and a rest of nanoseconds.
pub(crate) open spec fn longest_nanos() -> int { u64::MAX * 1_000_000_000 + 999_999_999 }

/// The first digits of a number never write a larger one.
pub(crate) proof fn a_prefix_is_no_larger(digits: Seq<u8>, count: int)
    requires 0 <= count <= digits.len(), all_digits(digits),
    ensures 0 <= decimal(digits.take(count)) <= decimal(digits),
    decreases digits.len(),
{
    reveal_with_fuel(decimal, 2);
    if digits.len() == 0 {
        assert(digits.take(count) =~= digits);
    } else {
        let shorter = digits.drop_last();
        assert forall|i: int| 0 <= i < shorter.len() implies digit(#[trigger] shorter[i]) by {
            assert(shorter[i] == digits[i]);
        }
        assert(digit(digits[digits.len() - 1]));
        if count == digits.len() {
            a_prefix_is_no_larger(shorter, shorter.len() as int);
            assert(digits.take(count) =~= digits);
            assert(shorter.take(shorter.len() as int) =~= shorter);
        } else {
            a_prefix_is_no_larger(shorter, count);
            assert(shorter.take(count) =~= digits.take(count));
        }
    }
}

}

/// How often the header stands, by whether it has a first and a second value.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Never <==> !first,
    out is Once <==> first && !second,
    out is Again <==> first && second,
))]
pub(crate) fn stated(first: bool, second: bool) -> Stated {
    if !first {
        Stated::Never
    } else if second {
        Stated::Again
    } else {
        Stated::Once
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> digit(byte)))]
pub(crate) fn is_digit(byte: u8) -> bool {
    48 <= byte && byte <= 57
}

/// The number that `digits` write, if they are only digits and it has 64 bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(amount) ==> digits@.len() > 0 && all_digits(digits@) && amount as int == decimal(digits@),
    out is None ==> digits@.len() == 0 || !all_digits(digits@) || decimal(digits@) > u64::MAX,
))]
pub(crate) fn amount(digits: &[u8]) -> Option<u64> {
    if digits.len() == 0 {
        return None;
    }
    let mut total = 0u64;
    let mut at = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(digits@.take(0) =~= Seq::<u8>::empty()); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            digits@.len() > 0,
            at <= digits@.len(),
            forall|i: int| 0 <= i < at ==> digit(#[trigger] digits@[i]),
            total as int == decimal(digits@.take(at as int)),
        decreases digits@.len() - at,
    ))]
    while at < digits.len() {
        let byte = digits[at];
        if !is_digit(byte) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!digit(digits@[at as int])); }
            return None;
        }
        let units = (byte - 48) as u64;
        #[cfg(verus_keep_ghost)]
        proof! {
            let read = digits@.take(at + 1);
            assert(read.drop_last() =~= digits@.take(at as int));
            assert(read.last() == byte);
            assert(decimal(read) == total * 10 + units);
        }
        if total > (u64::MAX - units) / 10 {
            #[cfg(verus_keep_ghost)]
            proof! {
                if all_digits(digits@) { a_prefix_is_no_larger(digits@, at + 1); }
            }
            return None;
        }
        total = total * 10 + units;
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(digits@.take(at as int) =~= digits@); }
    Some(total)
}

/// The whole seconds of `amount` units and the nanoseconds after them. None for an unknown unit or too long a time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (!unit_known(unit) || stated_nanos(unit, amount as int) > longest_nanos()),
    out matches Some((seconds, nanos)) ==>
        nanos < 1_000_000_000 && seconds * 1_000_000_000 + nanos == stated_nanos(unit, amount as int),
))]
pub(crate) fn span(unit: u8, amount: u64) -> Option<(u64, u32)> {
    if unit == 72 {
        if amount <= u64::MAX / 3_600 { Some((amount * 3_600, 0)) } else { None }
    } else if unit == 77 {
        if amount <= u64::MAX / 60 { Some((amount * 60, 0)) } else { None }
    } else if unit == 83 {
        Some((amount, 0))
    } else if unit == 109 {
        Some((amount / 1_000, ((amount % 1_000) * 1_000_000) as u32))
    } else if unit == 117 {
        Some((amount / 1_000_000, ((amount % 1_000_000) * 1_000) as u32))
    } else if unit == 110 {
        Some((amount / 1_000_000_000, (amount % 1_000_000_000) as u32))
    } else {
        None
    }
}

/// The nanoseconds of a limit, or the most that 64 bits hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    nanos <= u64::MAX ==> out == nanos,
    nanos > u64::MAX ==> out == u64::MAX,
))]
pub(crate) fn limit_nanos(nanos: u128) -> u64 {
    if nanos <= u64::MAX as u128 { nanos as u64 } else { u64::MAX }
}

/// Whether an end has come, by how the present compares with it. It has come at its very instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> now != Ordering::Less))]
pub(crate) fn has_come(now: Ordering) -> bool {
    !matches!(now, Ordering::Less)
}

/// Whether a ready frame still goes out. Only data is held back once the end has come, so an answer keeps its own trailers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (over ==> !data)))]
pub(crate) fn frame_passes(over: bool, data: bool) -> bool {
    !over || !data
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum FrameAction {
    Forward,
    WatchTimer,
    Expire,
}

/// A pending body has no data flag.
/// A ready error, end or trailer keeps its own outcome even at the deadline.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Forward <==> (data == Some(false) || (!over && data == Some(true))),
    out is WatchTimer <==> (!over && data is None),
    out is Expire <==> (over && data != Some(false)),
))]
pub(super) fn frame_action(over: bool, data: Option<bool>) -> FrameAction {
    match data {
        Some(is_data) if frame_passes(over, is_data) => FrameAction::Forward,
        Some(_) => FrameAction::Expire,
        None if over => FrameAction::Expire,
        None => FrameAction::WatchTimer,
    }
}

/// Whether a stream has nothing left, by whether the body that it still holds has ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held != Some(false)))]
pub(crate) fn stream_ended(held: Option<bool>) -> bool {
    match held {
        Some(ended) => ended,
        None => true,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_a_pending_body_before_the_deadline_needs_the_timer() {
    use FrameAction::{Expire, Forward, WatchTimer};

    assert_eq!(frame_action(false, None), WatchTimer);
    assert_eq!(frame_action(true, None), Expire);
    assert_eq!(frame_action(false, Some(true)), Forward);
    assert_eq!(frame_action(true, Some(true)), Expire);
    assert_eq!(frame_action(false, Some(false)), Forward);
    assert_eq!(frame_action(true, Some(false)), Forward);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> ready is None,
        out == Some(true) <==> ready == Some(Some(true)),
        out == Some(false) <==> ready == Some(None) || ready == Some(Some(false)),
))]
pub(super) fn frame_data(ready: Option<Option<bool>>) -> Option<bool> {
    match ready { None => None, Some(Some(data)) => Some(data), Some(None) => Some(false) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if now == Ordering::Less { None } else { Some(None) },
))]
pub(super) fn pending_work<T>(now: Ordering) -> Option<Option<T>> {
    if has_come(now) { Some(None) } else { None }
}
