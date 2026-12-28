//! EDN collection framing, escapes, numeric metadata and diagnostic lists.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use crate::logical::{IntervalUnit, RunEndWidth, TimeUnit};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Escape { Plain, Short(char), Hex }

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn short(ch: char) -> Option<char> {
    if ch == '"' || ch == '\\' { Some(ch) }
    else if ch == '\n' { Some('n') }
    else if ch == '\r' { Some('r') }
    else if ch == '\t' { Some('t') }
    else if ch == '\u{8}' { Some('b') }
    else if ch == '\u{c}' { Some('f') }
    else { None }
}

pub(crate) open spec fn spelling(ch: char) -> Escape {
    match short(ch) {
        Some(letter) => Escape::Short(letter),
        None => if (ch as u32) < 32 { Escape::Hex } else { Escape::Plain },
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (index != 0),
))]
pub(crate) fn separator(index: usize) -> bool {
    index != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if set { ('{', '}') } else { ('[', ']') },
))]
pub(crate) fn delimiters(set: bool) -> (char, char) {
    if set { ('{', '}') } else { ('[', ']') }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == short(ch),
))]
pub(crate) fn short_escape(ch: char) -> Option<char> {
    match ch {
        '"' => Some('"'),
        '\\' => Some('\\'),
        '\n' => Some('n'),
        '\r' => Some('r'),
        '\t' => Some('t'),
        '\u{8}' => Some('b'),
        '\u{c}' => Some('f'),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == spelling(ch),
))]
pub(crate) fn escape(ch: char) -> Escape {
    match short_escape(ch) {
        Some(letter) => Escape::Short(letter),
        None if (ch as u32) < 32 => Escape::Hex,
        None => Escape::Plain,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index as int + width as int <= usize::MAX,
    ensures out as int == index as int + width as int,
))]
pub(crate) fn after_escape(index: usize, width: usize) -> usize {
    index + width
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (micros && utc),
))]
pub(crate) fn instant(micros: bool, utc: bool) -> bool {
    micros && utc
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (precision as i64, scale as i64, bits as i64),
))]
pub(crate) fn decimal_fields(precision: i32, scale: i32, bits: u16) -> (i64, i64, i64) {
    (precision as i64, scale as i64, bits as i64)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (preceding > 0),
))]
pub(crate) fn needs_conjunction(preceding: usize) -> bool {
    preceding != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    width is I16 ==> out@ == "ree-i16"@,
    width is I32 ==> out@ == "ree"@,
    width is I64 ==> out@ == "ree-i64"@,
))]
pub(super) fn run_keyword(width: RunEndWidth) -> &'static str {
    match width {
        RunEndWidth::I16 => "ree-i16", RunEndWidth::I32 => "ree", RunEndWidth::I64 => "ree-i64",
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    unit is YearMonth ==> out@ == "year-month"@,
    unit is DayTime ==> out@ == "day-time"@,
    unit is MonthDayNano ==> out@ == "month-day-nano"@,
))]
pub(super) fn interval_keyword(unit: IntervalUnit) -> &'static str {
    match unit {
        IntervalUnit::YearMonth => "year-month", IntervalUnit::DayTime => "day-time", IntervalUnit::MonthDayNano => "month-day-nano",
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    unit is Second ==> out@ == "second"@,
    unit is Millisecond ==> out@ == "milli"@,
    unit is Microsecond ==> out@ == "micro"@,
    unit is Nanosecond ==> out@ == "nano"@,
))]
pub(super) fn unit_keyword(unit: TimeUnit) -> &'static str {
    match unit {
        TimeUnit::Second => "second", TimeUnit::Millisecond => "milli", TimeUnit::Microsecond => "micro", TimeUnit::Nanosecond => "nano",
    }
}
