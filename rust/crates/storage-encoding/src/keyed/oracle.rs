//! Independent list oracle and workload schedules for the keyed collection tests.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if entry.0 == key { Some(entry.1) } else { None }),
))]
pub(super) fn lookup(entry: (u32, u32), key: u32) -> Option<u32> {
    if entry.0 == key { Some(entry.1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match value { Some(v) => Some((key, v)), None => None }),
))]
pub(super) fn replacement(key: u32, value: Option<u32>) -> Option<(u32, u32)> {
    match value { Some(v) => Some((key, v)), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((after is Some ==> after->Some_0 < key)
        && (through is Some ==> key <= through->Some_0)),
))]
pub(super) fn in_range(key: u32, after: Option<u32>, through: Option<u32>) -> bool {
    let above = match after { Some(lo) => lo < key, None => true };
    let within = match through { Some(hi) => key <= hi, None => true };
    above && within
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!odd_only || value % 2 == 1),
))]
pub(super) fn passes_filter(value: u32, odd_only: bool) -> bool {
    !odd_only || value % 2 == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires step < 168,
    ensures out < 24, out == (step * 7) % 24,
))]
pub(super) fn map_key(step: u32) -> u32 {
    step * 7 % 24
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (step % 16 == 0),
))]
pub(super) fn map_snapshot(step: u32) -> bool {
    step % 16 == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires step < 168,
    ensures out < 6, out == (step + step / 24) % 6,
))]
pub(super) fn map_operation(step: u32) -> u32 {
    (step + step / 24) % 6
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match held { Some(v) => Err(v), None => Ok(()) }),
))]
pub(super) fn insert_result(held: Option<u32>) -> Result<(), u32> {
    match held { Some(v) => Err(v), None => Ok(()) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match held { Some(v) => if v % 2 == 0 { held } else { None }, None => None }),
))]
pub(super) fn keep_even(held: Option<u32>) -> Option<u32> {
    match held { Some(v) if v % 2 == 0 => held, _ => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires step < 60,
    ensures out < 11, out == (step * 5) % 11,
))]
pub(super) fn set_item(step: u32) -> u32 {
    step * 5 % 11
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (step % 10 == 0),
))]
pub(super) fn set_snapshot(step: u32) -> bool {
    step % 10 == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (step % 3 == 0),
))]
pub(super) fn set_removal(step: u32) -> bool {
    step % 3 == 0
}
