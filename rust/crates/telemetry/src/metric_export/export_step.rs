//! What a metric export reserves, when each destination samples, and which of them still owe a step.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The memory that so many configured destinations take.
pub open spec fn reserved(modules: int) -> int { modules * 4_096 + 4_096 }

/// The memory that a stream takes whose names have so many bytes in all.
pub open spec fn streamed(text: int) -> int { text * 8 + 65_536 }

/// The step of one minute that an instant lies in. Nothing lies before the first one.
pub open spec fn step_at(ms: int) -> int { if ms <= 0 { 0 } else { ms / 60_000 } }

/// The delay that a random number gives a destination, in milliseconds.
pub open spec fn delayed(random: int) -> int {
    if random % 48_000 < 2 { 60_002 } else { 60_000 + random % 48_000 }
}

pub open spec fn owes(busy: bool, rolled: Option<i64>, published: i64) -> bool {
    !busy && (rolled matches Some(step) && step > published)
}

}

/// Whether there is a destination to export to.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> destinations > 0))]
pub(super) fn exports(destinations: usize) -> bool {
    destinations > 0
}

/// The bytes to reserve for the configured destinations, or none where no memory holds them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> bytes == reserved(modules as int),
        out is None ==> reserved(modules as int) > usize::MAX,
))]
pub(super) fn reserved_bytes(modules: usize) -> Option<usize> {
    if modules > (usize::MAX - 4_096) / 4_096 {
        None
    } else {
        Some(modules * 4_096 + 4_096)
    }
}

/// The length of the names so far and of one more, or none where a length does not hold it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(sum) ==> held is Some && sum == held->Some_0 + more,
        out is None ==> held is None || held->Some_0 + more > usize::MAX,
))]
pub(super) fn lengthened(held: Option<usize>, more: usize) -> Option<usize> {
    match held {
        Some(held) if more <= usize::MAX - held => Some(held + more),
        _ => None,
    }
}

/// The bytes to reserve for a stream whose names have the length `text`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> text is Some && bytes == streamed(text->Some_0 as int),
        out is None ==> text is None || streamed(text->Some_0 as int) > usize::MAX,
))]
pub(super) fn stream_bytes(text: Option<usize>) -> Option<usize> {
    match text {
        Some(text) if text <= (usize::MAX - 65_536) / 8 => Some(text * 8 + 65_536),
        _ => None,
    }
}

/// How long a destination waits for its first sample. The random part keeps the processes of a cell apart.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == delayed(random as int)))]
pub(super) fn first_delay_ms(random: u64) -> u64 {
    let part = random % 48_000;
    if part < 2 { 60_002 } else { 60_000 + part }
}

/// The time since the export opened. One past the range of an instant is as long as the range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 0,
        out as int == if elapsed <= i64::MAX as u128 { elapsed as int } else { i64::MAX as int },
))]
pub(super) fn elapsed_ms(elapsed: u128) -> i64 {
    if elapsed <= i64::MAX as u128 { elapsed as i64 } else { i64::MAX }
}

/// The step that an instant lies in.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == step_at(ms as int)))]
pub(super) fn step_of(ms: i64) -> i64 {
    if ms <= 0 { 0 } else { (ms as u64 / 60_000) as i64 }
}

/// Whether a destination samples now. One that is still busy with an earlier sample skips its turn.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> due && !busy))]
pub(super) fn samples_now(due: bool, busy: bool) -> bool {
    due && !busy
}

/// Whether a destination still owes the step that the last roll ended at. One that samples now takes that step with it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> owes(busy, rolled, published)))]
pub(super) fn owes_step(busy: bool, rolled: Option<i64>, published: i64) -> bool {
    match rolled {
        Some(step) => !busy && step > published,
        None => false,
    }
}

pub(super) enum Opening { Disabled, Reserve(usize), Overflow }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Disabled <==> modules == 0,
    out is Overflow <==> reserved(modules as int) > usize::MAX,
    out matches Opening::Reserve(bytes) ==> modules > 0 && bytes == reserved(modules as int),
))]
pub(super) fn opening(modules: usize) -> Opening {
    if !exports(modules) { return Opening::Disabled; }
    match reserved_bytes(modules) {
        Some(bytes) => Opening::Reserve(bytes),
        None => Opening::Overflow,
    }
}
