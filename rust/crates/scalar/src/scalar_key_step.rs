//! The tags of the scalar keys, the words of the signed numbers in them, and the bytes of an escaped or decimal payload.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The kinds whose payload has one length.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Fixed { Boolean, Integer, Float, Date, Instant, Duration }

/// The kinds whose payload ends at a mark.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Varied { Decimal, Text, Bytes }

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Kind { Fixed(Fixed), Varied(Varied) }

/// What a zero byte of an escaped payload stands for.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Mark { End, Zero }

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Sign { Negative, Zero, Positive }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn tagged(kind: Kind) -> u8 {
    match kind {
        Kind::Fixed(fixed) => match fixed {
            Fixed::Boolean => 3u8,
            Fixed::Integer => 4u8,
            Fixed::Float => 5u8,
            Fixed::Date => 7u8,
            Fixed::Instant => 8u8,
            Fixed::Duration => 14u8,
        },
        Kind::Varied(varied) => match varied {
            Varied::Decimal => 6u8,
            Varied::Text => 9u8,
            Varied::Bytes => 10u8,
        },
    }
}

/// The unsigned word of a signed number, `half` above it. Its big-endian bytes sort as the numbers do.
pub open spec fn lifted(number: int, half: int) -> int { number + half }

pub open spec fn marked(mark: Mark) -> u8 {
    match mark { Mark::End => 1u8, Mark::Zero => 255u8 }
}

pub open spec fn signed(sign: Sign) -> u8 {
    match sign { Sign::Negative => 0u8, Sign::Zero => 1u8, Sign::Positive => 2u8 }
}

/// The pair of digits that a byte stands for once the flip of a negative number is taken off.
pub open spec fn shown_pair(shown: u8) -> Option<u8> {
    if 1 <= shown && shown <= 100 { Some((shown - 1) as u8) } else { None }
}

/// The weight, the digits and their count of the last pair of a decimal. A zero at its end is padding.
pub open spec fn last_digits(pair: u8) -> (u8, u8, i32) {
    if pair % 10 == 0 { (10u8, (pair / 10) as u8, 1i32) } else { (100u8, pair, 2i32) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == tagged(kind)))]
pub(crate) const fn tag_of(kind: Kind) -> u8 {
    match kind {
        Kind::Fixed(Fixed::Boolean) => 3,
        Kind::Fixed(Fixed::Integer) => 4,
        Kind::Fixed(Fixed::Float) => 5,
        Kind::Varied(Varied::Decimal) => 6,
        Kind::Fixed(Fixed::Date) => 7,
        Kind::Fixed(Fixed::Instant) => 8,
        Kind::Varied(Varied::Text) => 9,
        Kind::Varied(Varied::Bytes) => 10,
        Kind::Fixed(Fixed::Duration) => 14,
    }
}

/// `None` for the tags that belong to whoever composes keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> ((3 <= tag && tag <= 10) || tag == 14),
        out matches Some(kind) ==> tagged(kind) == tag,
))]
pub(crate) fn kind_of(tag: u8) -> Option<Kind> {
    match tag {
        3 => Some(Kind::Fixed(Fixed::Boolean)),
        4 => Some(Kind::Fixed(Fixed::Integer)),
        5 => Some(Kind::Fixed(Fixed::Float)),
        6 => Some(Kind::Varied(Varied::Decimal)),
        7 => Some(Kind::Fixed(Fixed::Date)),
        8 => Some(Kind::Fixed(Fixed::Instant)),
        9 => Some(Kind::Varied(Varied::Text)),
        10 => Some(Kind::Varied(Varied::Bytes)),
        14 => Some(Kind::Fixed(Fixed::Duration)),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if byte == 0 { Some(false) } else if byte == 1 { Some(true) } else { None },
))]
pub(crate) const fn bit_of(byte: u8) -> Option<bool> {
    if byte == 0 { Some(false) } else if byte == 1 { Some(true) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lifted(number as int, 0x8000_0000)))]
pub(crate) const fn word_32(number: i32) -> u32 {
    if number < 0 { (number + 0x7fff_ffff + 1) as u32 } else { number as u32 + 0x8000_0000 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures lifted(out as int, 0x8000_0000) == word))]
pub(crate) const fn number_32(word: u32) -> i32 {
    if word >= 0x8000_0000 { (word - 0x8000_0000) as i32 } else { word as i32 - 0x7fff_ffff - 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lifted(number as int, 0x8000_0000_0000_0000)))]
pub(crate) const fn word_64(number: i64) -> u64 {
    if number < 0 { (number + 0x7fff_ffff_ffff_ffff + 1) as u64 } else { number as u64 + 0x8000_0000_0000_0000 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures lifted(out as int, 0x8000_0000_0000_0000) == word))]
pub(crate) const fn number_64(word: u64) -> i64 {
    if word >= 0x8000_0000_0000_0000 { (word - 0x8000_0000_0000_0000) as i64 } else { word as i64 - 0x7fff_ffff_ffff_ffff - 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == lifted(number as int, 0x8000_0000_0000_0000_0000_0000_0000_0000),
))]
pub(crate) const fn word_128(number: i128) -> u128 {
    if number < 0 {
        (number + 0x7fff_ffff_ffff_ffff_ffff_ffff_ffff_ffff + 1) as u128
    } else {
        number as u128 + 0x8000_0000_0000_0000_0000_0000_0000_0000
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures lifted(out as int, 0x8000_0000_0000_0000_0000_0000_0000_0000) == word,
))]
pub(crate) const fn number_128(word: u128) -> i128 {
    if word >= 0x8000_0000_0000_0000_0000_0000_0000_0000 {
        (word - 0x8000_0000_0000_0000_0000_0000_0000_0000) as i128
    } else {
        word as i128 - 0x7fff_ffff_ffff_ffff_ffff_ffff_ffff_ffff - 1
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (byte == 1 || byte == 255),
        out matches Some(mark) ==> marked(mark) == byte,
))]
pub(crate) fn mark_of(byte: u8) -> Option<Mark> {
    if byte == 1 { Some(Mark::End) } else if byte == 255 { Some(Mark::Zero) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> byte <= 2,
        out matches Some(sign) ==> signed(sign) == byte,
))]
pub(crate) fn sign_of(byte: u8) -> Option<Sign> {
    if byte == 0 { Some(Sign::Negative) } else if byte == 1 { Some(Sign::Zero) } else if byte == 2 { Some(Sign::Positive) } else { None }
}

/// The place of the leading digit of a decimal, from its word.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures lifted(out as int, 0x8000) == word))]
pub(crate) fn place_of(word: u16) -> i32 {
    word as i32 - 0x8000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == shown_pair(byte ^ flip)))]
pub(crate) fn pair_of(byte: u8, flip: u8) -> Option<u8> {
    let shown = byte ^ flip;
    if shown == 0 || shown > 100 { None } else { Some(shown - 1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == last_digits(pair)))]
pub(crate) fn last_pair(pair: u8) -> (u8, u8, i32) {
    if pair % 10 == 0 { (10, pair / 10, 1) } else { (100, pair, 2) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> kind is Instant,
))]
pub(crate) fn instant_kind(kind: Fixed) -> bool {
    matches!(kind, Fixed::Instant)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires coefficient != 0,
    ensures
        coefficient < 0 ==> out == (signed(Sign::Negative), 255u8),
        coefficient > 0 ==> out == (signed(Sign::Positive), 0u8),
))]
pub(crate) fn decimal_prefix(coefficient: i128) -> (u8, u8) {
    if coefficient < 0 { (0, 255) } else { (2, 0) }
}
