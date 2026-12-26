//! Which decimal annotations a carrier admits, and how a coefficient is spelled in chunks of digits.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn in_precision(value: int) -> bool { 0 <= value <= 255 }

pub open spec fn in_scale(value: int) -> bool { -128 <= value <= 127 }

/// The one spelling of zero.
pub open spec fn bare_zero(text: Seq<u8>) -> bool { text.len() == 1 && text[0] == 48 }

/// Where the digits begin: behind one minus.
pub open spec fn digits_at(text: Seq<u8>) -> int {
    if text.len() > 0 && text[0] == 45 { 1 } else { 0 }
}

/// The digits begin with one that is not zero.
pub open spec fn leads(text: Seq<u8>) -> bool {
    text.len() > digits_at(text) && 49 <= text[digits_at(text)] <= 57
}

pub open spec fn settled(narrow: bool, stored: int, canonical: bool) -> bool {
    !narrow && stored == 1 && canonical
}

pub open spec fn last_digit(chunk: int) -> int { 48 + chunk % 10 }

pub open spec fn other_digits(chunk: int) -> int { chunk / 10 }

pub open spec fn chunk_ended(chunk: int, last: bool, written: int) -> bool {
    chunk == 0 && (last || written == 18)
}

}

/// Whether a field that stores no decimal has a decimal annotation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !storage && (precision || scale)))]
pub(crate) fn is_stray(storage: bool, precision: bool, scale: bool) -> bool {
    !storage && (precision || scale)
}

/// Whether Arrow's own type holds the precision, so that it needs no annotation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> in_precision(value as int)))]
pub(crate) fn fits_precision(value: i32) -> bool {
    0 <= value && value <= 255
}

/// Whether Arrow's own type holds the scale, so that it needs no annotation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> in_scale(value as int)))]
pub(crate) fn fits_scale(value: i32) -> bool {
    -128 <= value && value <= 127
}

/// Whether the text of a number that was parsed is its only spelling: no plus, no leading zero and no minus zero.
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (if zero { bare_zero(text@) } else { leads(text@) })))]
pub(crate) fn is_canonical(text: &[u8], zero: bool) -> bool {
    if zero { return text.len() == 1 && text[0] == 48; }
    let at: usize = if text.len() > 0 && text[0] == 45 { 1 } else { 0 };
    text.len() > at && text[at] >= 49 && text[at] <= 57
}

/// Whether an annotation agrees with its carrier, which holds 1 for a value that it cannot hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> settled(narrow, stored as int, canonical)))]
pub(crate) fn settles(narrow: bool, stored: i32, canonical: bool) -> bool {
    !narrow && stored == 1 && canonical
}

/// Whether a field stores decimals of exactly this precision, scale and width.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stored == Some((precision, scale, bit_width))))]
pub(crate) fn carries(stored: Option<(u8, i8, u16)>, precision: u8, scale: i8, bit_width: u16) -> bool {
    match stored {
        Some((p, s, width)) => p == precision && s == scale && width == bit_width,
        None => false,
    }
}

/// The place before `at` in the buffer of digits. `None` where the buffer is full.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> at == 0,
    out matches Some(before) ==> before + 1 == at,
))]
pub(crate) fn place_before(at: usize) -> Option<usize> {
    if at == 0 { None } else { Some(at - 1) }
}

/// The last digit of a chunk in ASCII, and the digits before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == last_digit(chunk as int),
    out.1 == other_digits(chunk as int),
))]
pub(crate) fn split_digit(chunk: u128) -> (u8, u128) {
    (48 + (chunk % 10) as u8, chunk / 10)
}

/// Whether a chunk is spelled. The first one of a number has no leading zeros, and each other one has all of its 18 digits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> chunk_ended(chunk as int, last, written as int)))]
pub(crate) fn ends_chunk(chunk: u128, last: bool, written: usize) -> bool {
    chunk == 0 && (last || written == 18)
}
