//! Which options a cast takes, how a decimal option becomes a long, and how a field name is written.
//!
//! `verification/verus/w23_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the constructor of an interval says of its fractional precision.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fraction {
    /// Years and months have none, whatever is written.
    Unused,
    /// It is null, and so is the interval.
    Null,
    Digits(i64),
    Malformed,
}

/// The integer part of a coefficient with a decimal scale.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Whole {
    Zero,
    /// The coefficient without so many of its last digits.
    Without(usize),
    /// The coefficient times this power of ten.
    Times(u64),
}

#[cfg(verus_keep_ghost)]
verus! {

/// A sum of digits as an unsigned long holds it.
pub open spec fn wrapped(value: int) -> int {
    value % 0x1_0000_0000_0000_0000
}

}

/// Whether an option is given. Clojure reads `nil` and `false` as no.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (nil || no)))]
pub(crate) fn is_given(nil: bool, no: bool) -> bool {
    !nil && !no
}

/// Whether the options of a cast are a map, or none are written. `map` and `nil` say what the written form is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> match form { Some((map, nil)) => map || nil, None => true },
))]
pub(crate) fn options_formed(form: Option<(bool, bool)>) -> bool {
    match form {
        Some((map, nil)) => map || nil,
        None => true,
    }
}

/// Whether a target keeps the type as it is written. A type that is nullable or encoded would lose that otherwise.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!nullable && !encoded)))]
pub(crate) fn keeps_layout(nullable: bool, encoded: bool) -> bool {
    nullable || encoded
}

/// Whether the constructor of an interval lacks its start, its leading precision or an end that it names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (start || leading || end == Some(true))))]
pub(crate) fn lacks_part(start: bool, leading: bool, end: Option<bool>) -> bool {
    let ends = match end {
        Some(nil) => nil,
        None => false,
    };
    start || leading || ends
}

/// The fractional precision of a constructor that starts at `year_month` or not. `digits` is the form as an integer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Unused <==> year_month,
    out is Null <==> (!year_month && nil),
    out matches Fraction::Digits(stated) ==> !year_month && !nil && digits == Some(stated),
    out is Malformed <==> (!year_month && !nil && digits is None),
))]
pub(crate) fn fraction(year_month: bool, nil: bool, digits: Option<i64>) -> Fraction {
    if year_month {
        Fraction::Unused
    } else if nil {
        Fraction::Null
    } else {
        match digits {
            Some(stated) => Fraction::Digits(stated),
            None => Fraction::Malformed,
        }
    }
}

/// Whether the alias of an interval cast reads its fractional precision: not for years and months, nor for `false`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!year_month && !no)))]
pub(crate) fn alias_reads_fraction(year_month: bool, no: bool) -> bool {
    !year_month && !no
}

/// The digits read so far with one more, as Java narrows a `BigInteger` to a long: the high bits are lost.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == wrapped(value * 10 + digit)))]
pub(crate) fn with_digit(value: u64, digit: u8) -> u64 {
    ((value as u128 * 10 + digit as u128) % 0x1_0000_0000_0000_0000u128) as u64
}

/// The integer part of a decimal. `digits` counts those of its coefficient, which is zero where `zero` says so.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Zero <==> (if scale >= 0 { scale >= digits } else { zero }),
    out matches Whole::Without(last) ==> scale >= 0 && last == scale && last < digits,
    out matches Whole::Times(power) ==> scale < 0 && !zero && power == -scale,
))]
pub(crate) fn whole(digits: usize, zero: bool, scale: i64) -> Whole {
    if scale >= 0 {
        if scale as u64 >= digits as u64 { Whole::Zero } else { Whole::Without(scale as usize) }
    } else if zero {
        Whole::Zero
    } else {
        Whole::Times((-(scale + 1)) as u64 + 1)
    }
}

/// The power of ten that a long keeps any bit of. From the 64th on each is a multiple of `2^64`, so the product is zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(kept) ==> kept == power,
    out is None <==> power >= 64,
))]
pub(crate) fn kept_power(power: u64) -> Option<u32> {
    if power < 64 { Some(power as u32) } else { None }
}

/// The exact product, or none where a factor or the product is no long.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(value) ==> coefficient is Some && factor is Some
        && value == coefficient->Some_0 * factor->Some_0,
    out is None ==> coefficient is None || factor is None
        || coefficient->Some_0 * factor->Some_0 > i64::MAX || coefficient->Some_0 * factor->Some_0 < i64::MIN,
))]
pub(crate) fn exact_product(coefficient: Option<i64>, factor: Option<i64>) -> Option<i64> {
    match (coefficient, factor) {
        (Some(coefficient), Some(factor)) => coefficient.checked_mul(factor),
        _ => None,
    }
}

/// The letter that stands behind a backslash for a character of a readable string, or none for one that stands for itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    character == '\"' ==> out == Some('\"'),
    character == '\\' ==> out == Some('\\'),
    character == '\n' ==> out == Some('n'),
    character == '\r' ==> out == Some('r'),
    character == '\t' ==> out == Some('t'),
    character == '\u{8}' ==> out == Some('b'),
    character == '\u{c}' ==> out == Some('f'),
    out is Some ==> character == '\"' || character == '\\' || character == '\n' || character == '\r'
        || character == '\t' || character == '\u{8}' || character == '\u{c}',
))]
pub(crate) fn escape_letter(character: char) -> Option<char> {
    match character {
        '\"' => Some('\"'),
        '\\' => Some('\\'),
        '\n' => Some('n'),
        '\r' => Some('r'),
        '\t' => Some('t'),
        '\u{8}' => Some('b'),
        '\u{c}' => Some('f'),
        _ => None,
    }
}

pub(crate) enum Container { List, Set, Struct, Map, Other }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if list { Container::List }
        else if set { Container::Set }
        else if structure { Container::Struct }
        else if map { Container::Map }
        else { Container::Other }),
))]
pub(crate) fn container(list: bool, set: bool, structure: bool, map: bool) -> Container {
    if list { Container::List }
    else if set { Container::Set }
    else if structure { Container::Struct }
    else if map { Container::Map }
    else { Container::Other }
}

pub(crate) enum Width { Standard, Narrow, Wide }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if standard { Some(Width::Standard) }
        else if narrow { Some(Width::Narrow) }
        else if wide { Some(Width::Wide) }
        else { None }),
))]
pub(crate) fn run_width(standard: bool, narrow: bool, wide: bool) -> Option<Width> {
    if standard { Some(Width::Standard) }
    else if narrow { Some(Width::Narrow) }
    else if wide { Some(Width::Wide) }
    else { None }
}

pub(crate) enum ControlChar { Backspace, Formfeed }

pub(crate) enum NamedChar { Newline, Space, Tab, Return, Control(ControlChar) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if value == '\n' { Some(NamedChar::Newline) }
        else if value == ' ' { Some(NamedChar::Space) }
        else if value == '\t' { Some(NamedChar::Tab) }
        else if value == '\r' { Some(NamedChar::Return) }
        else if value == '\u{8}' { Some(NamedChar::Control(ControlChar::Backspace)) }
        else if value == '\u{c}' { Some(NamedChar::Control(ControlChar::Formfeed)) }
        else { None }),
))]
pub(crate) fn named_char(value: char) -> Option<NamedChar> {
    if value == '\n' { Some(NamedChar::Newline) }
    else if value == ' ' { Some(NamedChar::Space) }
    else if value == '\t' { Some(NamedChar::Tab) }
    else if value == '\r' { Some(NamedChar::Return) }
    else if value == '\u{8}' { Some(NamedChar::Control(ControlChar::Backspace)) }
    else if value == '\u{c}' { Some(NamedChar::Control(ControlChar::Formfeed)) }
    else { None }
}
