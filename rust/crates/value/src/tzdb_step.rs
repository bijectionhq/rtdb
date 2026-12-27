//! OpenJDK TZDB count, clock and offset decoding.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One recurring change decoded from the TZDB rules.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Rule { pub month: u8, pub day: i8, pub weekday: u8, pub second: u32, pub end_of_day: bool, pub definition: u8, pub standard: i32, pub before: i32, pub after: i32 }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn legal_offset(seconds: int) -> bool { -64800 <= seconds <= 64800 }

pub open spec fn compact_hour(time: u8) -> int { (time as int % 24) * 3600 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count > maximum),
))]
pub(crate) fn exceeds(count: usize, maximum: usize) -> bool {
    count > maximum
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (33 <= byte && byte <= 126),
))]
pub(crate) fn graphic(byte: u8) -> bool {
    33 <= byte && byte <= 126
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (high * 65536 + middle * 256 + low) * 900 - 4575744000,
))]
pub(crate) fn compact_epoch(high: u8, middle: u8, low: u8) -> i64 {
    ((high as i64 * 256 + middle as i64) * 256 + low as i64) * 900 - 4_575_744_000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == code * 900,
))]
pub(crate) fn quarter_hours(code: i8) -> i32 {
    code as i32 * 900
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (earlier < later),
))]
pub(crate) fn ordered(earlier: i64, later: i64) -> bool {
    earlier < later
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (1 <= month && month <= 12 && -28 <= day && day <= 31 && day != 0),
))]
pub(crate) fn calendar_rule(month: u8, day: i8) -> bool {
    1 <= month && month <= 12 && -28 <= day && day <= 31 && day != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (definition <= 2 && (time <= 24 || time == 31)),
))]
pub(crate) fn clock_rule(time: u8, definition: u8) -> bool {
    definition <= 2 && (time <= 24 || time == 31)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == compact_hour(time) && out < 86400,
))]
pub(crate) fn hour_second(time: u8) -> u32 {
    (time % 24) as u32 * 3600
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (second < 86_400),
))]
pub(crate) fn in_day(second: u32) -> bool {
    second < 86_400
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (code - 128) * 900,
))]
pub(crate) fn standard_offset(code: u8) -> i32 {
    (code as i32 - 128) * 900
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires legal_offset(standard as int),
    ensures out == standard + code * 1800,
))]
pub(crate) fn wall_offset(standard: i32, code: u8) -> i32 {
    standard + code as i32 * 1800
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (legal_offset(seconds as int)),
))]
pub(crate) fn offset_allowed(seconds: i32) -> bool {
    -64_800 <= seconds && seconds <= 64_800
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (-365243219162 * 86400 <= second + offset < 365241780472 * 86400),
))]
pub(crate) fn local_allowed(second: i64, offset: i32) -> bool {
    let local = second as i128 + offset as i128;
    -365_243_219_162i128 * 86_400 <= local && local < 365_241_780_472i128 * 86_400
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (standards == 0 && changes == 0 && rules == 0 && standard == initial),
))]
pub(crate) fn fixed(standards: usize, changes: usize, rules: usize, standard: i32, initial: i32) -> bool {
    standards == 0 && changes == 0 && rules == 0 && standard == initial
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (alias < regions && target < regions),
))]
pub(crate) fn alias_valid(alias: usize, target: usize, regions: usize) -> bool {
    alias < regions && target < regions
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rule < rules),
))]
pub(crate) fn mapping_valid(rule: usize, rules: usize) -> bool {
    rule < rules
}
