//! Pure temporal literal and rendering decisions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn decimal(byte: u8) -> bool {
    48 <= byte <= 57
}

pub(crate) open spec fn advances(stage: u8, unit: u8) -> bool {
    unit > stage
}

pub(crate) open spec fn fraction_allowed(digits: usize, seconds_marker: bool) -> bool {
    seconds_marker && digits < 10
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if !grouped { 9usize } else if nanos % 1000000 == 0 { 3usize } else if nanos % 1000 == 0 { 6usize } else { 9usize },
))]
pub(crate) fn fraction_width(nanos: u32, grouped: bool) -> usize {
    if grouped && nanos % 1_000_000 == 0 { 3 }
    else if grouped && nanos % 1_000 == 0 { 6 }
    else { 9 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (value >= 0 && value < 86_400_000_000_000),
))]
pub(crate) fn in_day(value: i128) -> bool {
    value >= 0 && value < 86_400_000_000_000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (force || second != 0 || sub != 0),
))]
pub(crate) fn show_seconds(force: bool, second: i128, sub: u32) -> bool {
    force || second != 0 || sub != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (iso && !utc_designator && !numeric),
))]
pub(crate) fn show_zone(iso: bool, utc_designator: bool, numeric: bool) -> bool {
    iso && !utc_designator && !numeric
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!iso && offset == 0),
))]
pub(crate) fn explicit_utc(iso: bool, offset: i32) -> bool {
    !iso && offset == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nanos < 1_000_000_000),
))]
pub(crate) fn normalized_fraction(nanos: u32) -> bool {
    nanos < 1_000_000_000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start <= bytes.len(),
    ensures start <= out <= bytes.len(),
        forall|i: int| start <= i < out ==> decimal(#[trigger] bytes@[i]),
        out < bytes.len() ==> !decimal(bytes@[out as int]),
))]
pub(crate) fn digits_end(bytes: &[u8], start: usize) -> usize {
    let mut end = start;
    #[cfg_attr(verus_keep_ghost, verus_spec(invariant
        start <= end <= bytes.len(),
        forall|i: int| start <= i < end ==> decimal(#[trigger] bytes@[i]),
        decreases bytes.len() - end,
    ))]
    while end < bytes.len() {
        let byte = bytes[end];
        if byte < 48 || byte > 57 { return end; }
        end += 1;
    }
    end
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (advances(stage, unit)),
))]
pub(crate) fn next_unit(stage: u8, unit: u8) -> bool {
    stage < unit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (fraction_allowed(digits, seconds_marker)),
))]
pub(crate) fn valid_fraction(digits: usize, seconds_marker: bool) -> bool {
    digits <= 9 && seconds_marker
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (hours || minutes || seconds || (days && !separator)),
))]
pub(crate) fn complete_duration(days: bool, separator: bool, hours: bool, minutes: bool, seconds: bool) -> bool {
    hours || minutes || seconds || (days && !separator)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (seconds != 0 || remainder != 0 || (hours == 0 && minutes == 0)),
))]
pub(crate) fn write_seconds(hours: i128, minutes: i128, seconds: i128, remainder: i128) -> bool {
    seconds != 0 || remainder != 0 || (hours == 0 && minutes == 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (seconds == 0 && remainder < 0),
))]
pub(crate) fn negative_zero(seconds: i128, remainder: i128) -> bool {
    seconds == 0 && remainder < 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (days != 0 || nanos != 0),
))]
pub(crate) fn has_clock(days: i32, nanos: i64) -> bool {
    days != 0 || nanos != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (decimal(byte) || byte == 45 || byte == 89 || byte == 77 || byte == 87 || byte == 68),
))]
pub(crate) fn date_byte(byte: u8) -> bool {
    (byte >= 48 && byte <= 57) || byte == 45 || byte == 89 || byte == 77 || byte == 87 || byte == 68
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (decimal(byte) || byte == 45 || byte == 72 || byte == 77 || byte == 83 || byte == 46),
))]
pub(crate) fn time_byte(byte: u8) -> bool {
    (byte >= 48 && byte <= 57) || byte == 45 || byte == 72 || byte == 77 || byte == 83 || byte == 46
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (decimal(byte) || byte == 45),
))]
pub(crate) fn signed_digit(byte: u8) -> bool {
    (byte >= 48 && byte <= 57) || byte == 45
}
