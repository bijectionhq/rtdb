//! Where a number stands in a type, and whether the REAL that was read for it lost it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The signed integer type that a text is read as.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Held { Byte, Short, Int, Long }

/// What a 64-bit integer that was read from a text is for its type.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Parsed {
    Fits,
    /// The text is no number of the type.
    Unread,
    /// The text is a number, and the type does not reach it.
    Outside,
}

/// The binary format of a float cell.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Format { Half, Single, Double }

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn marks_exponent(byte: u8) -> bool { byte == 69 || byte == 101 }

/// A decimal digit that is not below `least`.
pub(super) open spec fn digit_from(byte: u8, least: u8) -> bool { least <= byte <= 57 }

pub(super) open spec fn most(held: Held) -> int {
    match held {
        Held::Byte => 0x7f,
        Held::Short => 0x7fff,
        Held::Int => 0x7fff_ffff,
        Held::Long => 0x7fff_ffff_ffff_ffff,
    }
}

pub(super) open spec fn holds(held: Held, value: int) -> bool { -most(held) - 1 <= value <= most(held) }

/// The number overflowed to an infinity, or it had a size and became zero.
pub(super) open spec fn lost(infinite: bool, numbered: bool, zero: bool, sized: bool) -> bool {
    (infinite && numbered) || (zero && sized)
}

}

/// Whether a REAL lost its number. `numbered` says that the number is finite, and `sized` that it is not zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lost(infinite, numbered, zero, sized)))]
pub(super) fn is_lost(infinite: bool, numbered: bool, zero: bool, sized: bool) -> bool {
    if infinite && numbered { true } else { zero && sized }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == marks_exponent(byte)))]
fn is_exponent(byte: u8) -> bool {
    byte == 69 || byte == 101
}

/// Where the digits of a number end: at its exponent, or at the end of the text.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= text@.len(),
    forall|i: int| 0 <= i < out ==> !marks_exponent(#[trigger] text@[i]),
    out < text@.len() ==> marks_exponent(text@[out as int]),
))]
pub(super) fn mantissa_end(text: &[u8]) -> usize {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= text@.len(),
            forall|i: int| 0 <= i < at ==> !marks_exponent(#[trigger] text@[i]),
        decreases text@.len() - at,
    ))]
    while at < text.len() {
        if is_exponent(text[at]) { return at; }
        at += 1;
    }
    at
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == digit_from(byte, least)))]
fn is_digit_from(byte: u8, least: u8) -> bool {
    least <= byte && byte <= 57
}

/// Whether a digit that is not below `least` stands before `end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires end <= text@.len(),
    ensures out <==> exists|i: int| 0 <= i < end && digit_from(#[trigger] text@[i], least),
))]
pub(super) fn holds_digit(text: &[u8], end: usize, least: u8) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= end,
            end <= text@.len(),
            forall|i: int| 0 <= i < at ==> !digit_from(#[trigger] text@[i], least),
        decreases end - at,
    ))]
    while at < end {
        if is_digit_from(text[at], least) { return true; }
        at += 1;
    }
    false
}

/// Whether the coefficient of a decimal is not zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> exists|i: int| 0 <= i < coefficient@.len() && #[trigger] coefficient@[i] != 0,
))]
pub(super) fn has_size(coefficient: &[u8]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= coefficient@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] coefficient@[i] == 0,
        decreases coefficient@.len() - at,
    ))]
    while at < coefficient.len() {
        if coefficient[at] != 0 { return true; }
        at = at + 1;
    }
    false
}

/// `value` where the 64-bit integers reach it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> holds(Held::Long, value as int),
    out matches Some(kept) ==> kept == value,
))]
pub(super) fn within_long(value: i128) -> Option<i128> {
    if -0x8000_0000_0000_0000 <= value && value <= 0x7fff_ffff_ffff_ffff { Some(value) } else { None }
}

/// What `value` is for the type that its text is read as.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Fits <==> holds(held, value as int),
    out is Unread <==> held is Int && !holds(held, value as int),
))]
pub(super) fn parsed(value: i64, held: Held) -> Parsed {
    match held {
        Held::Byte => if -0x80 <= value && value <= 0x7f { Parsed::Fits } else { Parsed::Outside },
        Held::Short => if -0x8000 <= value && value <= 0x7fff { Parsed::Fits } else { Parsed::Outside },
        Held::Int => if -0x8000_0000 <= value && value <= 0x7fff_ffff { Parsed::Fits } else { Parsed::Unread },
        Held::Long => Parsed::Fits,
    }
}

/// The format of a float cell. A type that is neither the half nor the single one is written as a DOUBLE.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Half <==> half,
    out is Single <==> !half && single,
))]
pub(super) fn format_of(half: bool, single: bool) -> Format {
    if half {
        Format::Half
    } else if single {
        Format::Single
    } else {
        Format::Double
    }
}
