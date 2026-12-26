//! Which options a cast takes, how a decimal option becomes a long, and how a field name is written.
//!
//! `verification/verus/w23_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the constructor of an interval says of its fractional precision.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Fraction {
    /// Years and months have none, whatever is written.
    Unused,
    /// It is null, and so is the interval.
    Null,
    Digits(i64),
    Malformed,
}

/// The integer part of a coefficient with a decimal scale.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Whole {
    Zero,
    /// The coefficient without so many of its last digits.
    Without(usize),
    /// The coefficient times this power of ten.
    Times(u64),
}

/// Where the point of a decimal stands in its digits.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Point {
    /// Before the digits, with so many zeros between.
    Before(u64),
    Nowhere,
    After(u64),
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

/// Where the point of a plain decimal stands. `digits` counts the digits before it, and is negative for zeros behind it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Point::Before(zeros) ==> digits <= 0 && zeros == -digits,
    out is Nowhere <==> (digits > 0 && scale == 0),
    out matches Point::After(whole) ==> digits > 0 && scale != 0 && whole == digits,
))]
pub(crate) fn point(digits: i64, scale: i64) -> Point {
    if digits == 0 {
        Point::Before(0)
    } else if digits < 0 {
        Point::Before((-(digits + 1)) as u64 + 1)
    } else if scale == 0 {
        Point::Nowhere
    } else {
        Point::After(digits as u64)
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
