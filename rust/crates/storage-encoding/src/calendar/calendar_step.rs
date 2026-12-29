//! How the spelling of a date and of a clock is read, and how a day and a clock reading make one count.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The sign before the digits of a year.
#[derive(Clone, Copy)]
pub(super) enum Sign {
    Unsigned,
    Plus,
    Minus,
}

/// How a year is written.
#[derive(Clone, Copy)]
pub(crate) enum YearForm {
    /// A minus, and at least four digits.
    BeforeZero,
    /// Four digits.
    Plain,
    /// A plus, and more than four digits.
    Extended,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn digit(byte: u8) -> bool { 48 <= byte && byte <= 57 }

pub(crate) open spec fn digits_only(bytes: Seq<u8>) -> bool { forall|i: int| 0 <= i < bytes.len() ==> digit(#[trigger] bytes[i]) }

/// The number that decimal digits write, the first one the greatest.
#[verifier::opaque]
pub(super) open spec fn written(digits: Seq<u8>) -> int
    decreases digits.len(),
{
    if digits.len() == 0 { 0 } else { written(digits.drop_last()) * 10 + (digits.last() - 48) }
}

/// Ten to the power of `n`, for the up to ten digits that a spelling holds.
pub(super) open spec fn tens(n: int) -> int {
    if n <= 0 { 1 }
    else if n == 1 { 10 }
    else if n == 2 { 100 }
    else if n == 3 { 1_000 }
    else if n == 4 { 10_000 }
    else if n == 5 { 100_000 }
    else if n == 6 { 1_000_000 }
    else if n == 7 { 10_000_000 }
    else if n == 8 { 100_000_000 }
    else if n == 9 { 1_000_000_000 }
    else { 10_000_000_000 }
}

/// `number` with `zeros` zeros written after it.
pub(super) open spec fn shifted(number: int, zeros: int) -> int
    decreases zeros,
{
    if zeros <= 0 { number } else { shifted(number, zeros - 1) * 10 }
}

/// Whether a year is spelled as ISO has it. More than four digits need a sign, four have no plus, and there is no year minus
/// zero.
pub(super) open spec fn year_form(sign: Sign, digits: int, zero: bool) -> bool {
    match sign {
        Sign::Unsigned => digits == 4,
        Sign::Plus => 5 <= digits <= 10,
        Sign::Minus => 4 <= digits <= 10 && !zero,
    }
}

/// The nanoseconds from midnight to a clock reading.
pub(super) open spec fn since_midnight(hour: int, minute: int, second: int, nanos: int) -> int {
    (hour * 3600 + minute * 60 + second) * 1_000_000_000 + nanos
}

}

/// The sign that a year begins with, by its first byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Plus <==> first == Some(43u8),
        out is Minus <==> first == Some(45u8),
))]
pub(super) fn sign_of(first: Option<u8>) -> Sign {
    match first {
        Some(byte) => if byte == 43 { Sign::Plus } else if byte == 45 { Sign::Minus } else { Sign::Unsigned },
        None => Sign::Unsigned,
    }
}

/// Whether each byte is an ASCII digit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> digits_only(bytes@)))]
pub(crate) fn all_digits(bytes: &[u8]) -> bool {
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= bytes@.len(),
            forall|i: int| 0 <= i < next ==> digit(#[trigger] bytes@[i]),
        decreases bytes@.len() - next,
    ))]
    while next < bytes.len() {
        if bytes[next] < 48 || bytes[next] > 57 {
            return false;
        }
        next += 1;
    }
    true
}

/// Whether each byte is the digit zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> forall|i: int| 0 <= i < bytes@.len() ==> #[trigger] bytes@[i] == 48,
))]
pub(crate) fn all_zeros(bytes: &[u8]) -> bool {
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= bytes@.len(),
            forall|i: int| 0 <= i < next ==> #[trigger] bytes@[i] == 48,
        decreases bytes@.len() - next,
    ))]
    while next < bytes.len() {
        if bytes[next] != 48 {
            return false;
        }
        next += 1;
    }
    true
}

/// Whether `digits` digits after a sign spell a year. `zero` says whether all of them are zeros.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> year_form(sign, digits as int, zero)))]
pub(super) fn is_year(sign: Sign, digits: usize, zero: bool) -> bool {
    match sign {
        Sign::Unsigned => digits == 4,
        Sign::Plus => 4 < digits && digits <= 10,
        Sign::Minus => 4 <= digits && digits <= 10 && !zero,
    }
}

/// The number that at most ten digits write.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires digits@.len() <= 10, digits_only(digits@),
    ensures out == written(digits@), out < tens(digits@.len() as int),
))]
pub(super) fn number_of(digits: &[u8]) -> u64 {
    let mut value: u64 = 0;
    let mut next: usize = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(written(digits@.take(0)) == 0) by { reveal(written); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            digits@.len() <= 10,
            digits_only(digits@),
            next <= digits@.len(),
            value == written(digits@.take(next as int)),
            value < tens(next as int),
        decreases digits@.len() - next,
    ))]
    while next < digits.len() {
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(written);
            let longer = digits@.take(next as int + 1);
            assert(longer.drop_last() =~= digits@.take(next as int));
            assert(longer.last() == digits@[next as int]);
            assert(tens(next as int + 1) == tens(next as int) * 10);
        }
        value = value * 10 + (digits[next] - 48) as u64;
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(digits@.take(digits@.len() as int) =~= digits@); }
    value
}

/// The year that a sign and a number write, if it fits the type of a year.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires number < 10_000_000_000,
    ensures ({
        let year = if sign is Minus { 0 - number } else { number as int };
        &&& i32::MIN <= year <= i32::MAX ==> out == Some(year as i32)
        &&& !(i32::MIN <= year <= i32::MAX) ==> out is None
    }),
))]
pub(super) fn signed_year(sign: Sign, number: u64) -> Option<i32> {
    let year = match sign {
        Sign::Minus => -(number as i64),
        Sign::Unsigned | Sign::Plus => number as i64,
    };
    if -2_147_483_648 <= year && year <= 2_147_483_647 { Some(year as i32) } else { None }
}

/// How `year` is written.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is BeforeZero <==> year < 0,
        out is Plain <==> 0 <= year <= 9_999,
        out is Extended <==> year > 9_999,
))]
pub(crate) fn form_of(year: i64) -> YearForm {
    if year < 0 {
        YearForm::BeforeZero
    } else if year > 9_999 {
        YearForm::Extended
    } else {
        YearForm::Plain
    }
}

/// Whether these bytes can follow the point of a fraction of a second.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> digits_only(digits@) && digits@.len() <= 9))]
pub(super) fn is_fraction(digits: &[u8]) -> bool {
    digits.len() <= 9 && all_digits(digits)
}

/// Both local and offset clocks read the same decimal fraction, including leading zeroes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (digits_only(digits@) && digits@.len() <= 9),
    out matches Some(nanos) ==> nanos == shifted(written(digits@), 9 - digits@.len()) && nanos < 1_000_000_000,
))]
pub(super) fn read_fraction(digits: &[u8]) -> Option<u32> {
    if !is_fraction(digits) { return None; }
    Some(fraction_nanos(number_of(digits), digits.len()) as u32)
}

/// The nanoseconds that a fraction of `digits` digits writes with `number`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires digits <= 9, number < tens(digits as int),
    ensures out == shifted(number as int, 9 - digits), out < 1_000_000_000,
))]
pub(super) fn fraction_nanos(number: u64, digits: usize) -> u64 {
    #[cfg(verus_keep_ghost)]
    proof! { reveal_with_fuel(shifted, 10); }
    match digits {
        0 => number * 1_000_000_000,
        1 => number * 100_000_000,
        2 => number * 10_000_000,
        3 => number * 1_000_000,
        4 => number * 100_000,
        5 => number * 10_000,
        6 => number * 1_000,
        7 => number * 100,
        8 => number * 10,
        _ => number,
    }
}

/// Whether a clock of one day shows this. There is no leap second.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (hour >= 24 || minute >= 60 || second >= 60),
))]
pub(super) fn is_clock(hour: u32, minute: u32, second: u32) -> bool {
    hour <= 23 && minute <= 59 && second <= 59
}

/// The nanoseconds since midnight at a clock reading.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires hour < 24, minute < 60, second < 60, nanos < 1_000_000_000,
    ensures
        out == since_midnight(hour as int, minute as int, second as int, nanos as int),
        out < 86_400_000_000_000,
))]
pub(super) fn clock_nanos(hour: u32, minute: u32, second: u32, nanos: u64) -> u64 {
    (hour * 3600 + minute * 60 + second) as u64 * 1_000_000_000 + nanos
}

/// Whether a count of nanoseconds stays below one second.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> nanos >= 1_000_000_000))]
pub(crate) fn within_second(nanos: u32) -> bool {
    nanos < 1_000_000_000
}

/// The nanoseconds since midnight at a second of the day and a part of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires second < 86_400, nanos < 1_000_000_000,
    ensures out == second * 1_000_000_000 + nanos, out < 86_400_000_000_000,
))]
pub(super) fn day_nanos(second: u64, nanos: u32) -> u64 {
    second * 1_000_000_000 + nanos as u64
}

/// The whole second of the day that holds this nanosecond.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires nano_of_day < 86_400_000_000_000,
    ensures out < 86_400, out * 1_000_000_000 <= nano_of_day && nano_of_day < (out + 1) * 1_000_000_000,
))]
pub(super) fn second_at(nano_of_day: u64) -> u32 {
    (nano_of_day / 1_000_000_000) as u32
}

/// The nanoseconds of the second that holds this nanosecond.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == nano_of_day % 1_000_000_000))]
pub(super) fn nano_at(nano_of_day: u64) -> u32 {
    (nano_of_day % 1_000_000_000) as u32
}

/// The seconds from the Unix epoch to a second of the day `day`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires -1_000_000_000_000 <= day && day <= 1_000_000_000_000, second < 86_400,
    ensures out == day * 86_400 + second,
))]
pub(super) fn epoch_second_at(day: i64, second: u32) -> i64 {
    day * 86_400 + second as i64
}

/// The nanoseconds from the Unix epoch to a nanosecond of `second`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == second * 1_000_000_000 + nano))]
pub(crate) fn epoch_nanos_at(second: i64, nano: u32) -> i128 {
    second as i128 * 1_000_000_000 + nano as i128
}
