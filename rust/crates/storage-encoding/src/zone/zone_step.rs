//! How the spelling of an offset or a zone is read, and how an offset moves a clock.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where the two digits of one part of an offset begin in its spelling, and where the colon before them stands if it has one.
#[derive(Clone, Copy)]
pub(super) struct Place {
    pub(super) colon: Option<usize>,
    pub(super) digits: usize,
}

/// The parts that a spelling writes after its hours, whose digits always follow the sign.
#[derive(Clone, Copy)]
pub(super) struct Form {
    pub(super) minutes: Option<Place>,
    pub(super) seconds: Option<Place>,
}

#[derive(Clone, Copy)]
pub(super) enum Part {
    Hours,
    Minutes,
    Seconds,
}

/// An offset as a clock shows it.
#[derive(Clone, Copy)]
pub(super) struct Clock {
    pub(super) negative: bool,
    pub(super) hours: u32,
    pub(super) minutes: u32,
    pub(super) seconds: u32,
}

/// What follows the prefix of a zone id.
#[derive(Clone, Copy)]
pub(super) enum Suffix {
    Nothing,
    Offset,
    /// The id only begins like the prefix.
    Other,
}

#[cfg(verus_keep_ghost)]
verus! {
/// A part takes a colon right before its digits, or none.
pub(super) open spec fn placed(place: Option<Place>, colons: bool) -> bool {
    match place {
        None => true,
        Some(place) => place.digits >= 1
            && (colons ==> place.colon == Some((place.digits - 1) as usize))
            && (!colons ==> place.colon is None),
    }
}

/// How many units the sign and the parts of a form take.
pub(super) open spec fn units(form: Form) -> int {
    match form.seconds {
        Some(place) => place.digits + 2,
        None => match form.minutes {
            Some(place) => place.digits + 2,
            None => 3,
        },
    }
}

pub(super) open spec fn digit(unit: u16) -> bool { 48 <= unit && unit <= 57 }

pub(super) open spec fn letter(byte: u8) -> bool { (97 <= byte && byte <= 122) || (65 <= byte && byte <= 90) }

pub(super) open spec fn in_region(byte: u8) -> bool {
    letter(byte) || (48 <= byte && byte <= 57) || byte == 47 || byte == 126 || byte == 46 || byte == 95 || byte == 43 || byte == 45
}

pub(super) open spec fn held(second: int) -> bool { i64::MIN <= second && second <= i64::MAX }
}

/// The form of a spelling of `length` units, its hours padded to two digits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> length == 3 || length == 5 || length == 6 || length == 7 || length == 9,
        out is Some ==> units(out->Some_0) == length,
        out is Some ==> placed(out->Some_0.minutes, length == 6 || length == 9),
        out is Some ==> placed(out->Some_0.seconds, length == 9),
        out is Some ==> (out->Some_0.minutes is Some <==> length > 3),
        out is Some ==> (out->Some_0.seconds is Some <==> length > 6),
))]
pub(super) fn form_of(length: usize) -> Option<Form> {
    match length {
        3 => Some(Form { minutes: None, seconds: None }),
        5 => Some(Form { minutes: Some(Place { colon: None, digits: 3 }), seconds: None }),
        6 => Some(Form { minutes: Some(Place { colon: Some(3), digits: 4 }), seconds: None }),
        7 => Some(Form { minutes: Some(Place { colon: None, digits: 3 }), seconds: Some(Place { colon: None, digits: 5 }) }),
        9 => Some(Form { minutes: Some(Place { colon: Some(3), digits: 4 }), seconds: Some(Place { colon: Some(6), digits: 7 }) }),
        _ => None,
    }
}

/// Whether a part has the colon that its form asks for. `unit` is what stands in the place of one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (unit is None || unit == Some(58u16)),
))]
pub(super) fn colon_stands(unit: Option<u16>) -> bool {
    match unit { Some(unit) => unit == 58, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> digit(unit)))]
pub(super) fn is_digit(unit: u16) -> bool {
    48 <= unit && unit <= 57
}

/// The number that two units write, if both are digits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> digit(tens) && digit(ones),
        out is Some ==> out->Some_0 == 10 * (tens - 48) + (ones - 48),
))]
pub(super) fn pair_value(tens: u16, ones: u16) -> Option<i32> {
    if is_digit(tens) && is_digit(ones) {
        Some((tens as i32 - 48) * 10 + (ones as i32 - 48))
    } else {
        None
    }
}

/// `1` for `+` and `-1` for `-`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        unit == 43 ==> out == Some(1i32),
        unit == 45 ==> out == Some(-1i32),
        unit != 43 && unit != 45 ==> out is None,
))]
pub(super) fn sign_of(unit: u16) -> Option<i32> {
    if unit == 43 {
        Some(1)
    } else if unit == 45 {
        Some(-1)
    } else {
        None
    }
}

/// The first part above its greatest value.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> hours <= 18 && minutes <= 59 && seconds <= 59,
        out == Some(Part::Hours) <==> hours > 18,
        out == Some(Part::Minutes) <==> hours <= 18 && minutes > 59,
))]
pub(super) fn first_excess(hours: i32, minutes: i32, seconds: i32) -> Option<Part> {
    if hours > 18 {
        Some(Part::Hours)
    } else if minutes > 59 {
        Some(Part::Minutes)
    } else if seconds > 59 {
        Some(Part::Seconds)
    } else {
        None
    }
}

/// The seconds east of UTC that the parts and the sign of an offset name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        0 <= hours && hours <= 18,
        0 <= minutes && minutes <= 59,
        0 <= seconds && seconds <= 59,
    ensures out == if sign < 0 { 0 - (hours * 3600 + minutes * 60 + seconds) } else { hours * 3600 + minutes * 60 + seconds },
))]
pub(super) fn total_seconds(sign: i32, hours: i32, minutes: i32, seconds: i32) -> i32 {
    let size = hours * 3600 + minutes * 60 + seconds;
    if sign < 0 { -size } else { size }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.negative <==> offset < 0,
        out.minutes < 60 && out.seconds < 60,
        out.hours * 3600 + out.minutes * 60 + out.seconds == if offset < 0 { 0 - offset } else { offset as int },
))]
pub(super) fn clock_of(offset: i32) -> Clock {
    let size: u32 = if offset < 0 { (-(offset as i64)) as u32 } else { offset as u32 };
    let minutes = size / 60;
    Clock { negative: offset < 0, hours: minutes / 60, minutes: minutes % 60, seconds: size % 60 }
}

/// Whether an epoch second is within the range of Java's `Instant`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> -31_557_014_167_219_200 <= second && second <= 31_556_889_864_403_199,
))]
pub(super) fn is_instant(second: i64) -> bool {
    -31_557_014_167_219_200 <= second && second <= 31_556_889_864_403_199
}

/// Whether a fixed zone writes its offset. UTC under a prefix is the prefix alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> utc && prefixed))]
pub(super) fn shows_offset(utc: bool, prefixed: bool) -> bool {
    !utc || !prefixed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Nothing <==> empty,
        out is Offset <==> !empty && signed,
))]
pub(super) fn suffix_of(empty: bool, signed: bool) -> Suffix {
    if empty {
        Suffix::Nothing
    } else if signed {
        Suffix::Offset
    } else {
        Suffix::Other
    }
}

/// A byte that the name of a region can hold after its first letter.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> in_region(byte)))]
pub(super) fn is_region_byte(byte: u8) -> bool {
    matches!(byte, b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'/' | b'~' | b'.' | b'_' | b'+' | b'-')
}

/// Whether a name of `first` and then `rest` is spelled as a region is, known or not.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (letter(first) && forall|i: int| 0 <= i < rest@.len() ==> in_region(#[trigger] rest@[i])),
))]
pub(super) fn is_region_name(first: u8, rest: &[u8]) -> bool {
    if !matches!(first, b'a'..=b'z' | b'A'..=b'Z') {
        return false;
    }
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= rest@.len(),
            letter(first),
            forall|i: int| 0 <= i < next ==> in_region(#[trigger] rest@[i]),
        decreases rest@.len() - next,
    ))]
    while next < rest.len() {
        if !is_region_byte(rest[next]) {
            return false;
        }
        next += 1;
    }
    true
}

/// The local second that a clock `offset` seconds east of UTC shows at `second`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> held(second + offset),
        out is Some ==> out->Some_0 == second + offset,
))]
pub(super) fn clock_at(second: i64, offset: i32) -> Option<i64> {
    let shown = second as i128 + offset as i128;
    if i64::MIN as i128 <= shown && shown <= i64::MAX as i128 { Some(shown as i64) } else { None }
}

/// The instant at which a clock `offset` seconds east of UTC shows `local`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> held(local - offset),
        out is Some ==> out->Some_0 == local - offset,
))]
pub(super) fn instant_of(local: i64, offset: i32) -> Option<i64> {
    let second = local as i128 - offset as i128;
    if i64::MIN as i128 <= second && second <= i64::MAX as i128 { Some(second as i64) } else { None }
}

/// The first instant of a day: its midnight, or the transition that skipped it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires held(midnight - offset),
    ensures out == match skipped { Some(transition) => transition as int, None => midnight - offset },
))]
pub(super) fn day_start(midnight: i64, offset: i32, skipped: Option<i64>) -> i64 {
    match skipped { Some(transition) => transition, None => midnight - offset as i64 }
}
