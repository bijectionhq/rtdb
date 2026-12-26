//! Pure decisions for PostgreSQL text input: words, digits, escapes, array members and period bounds.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a text says of a float before its digits are read.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum FloatWord {
    Infinity,
    NegativeInfinity,
    NotANumber,
    Digits,
}

/// One step through the escaped form of a byte string.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Escaped {
    End,
    Refused,
    Byte { byte: u8, next: usize },
}

/// The narrowest interval that holds what an input states.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum IntervalShape {
    Months,
    DayMicros,
    DayNanos,
}

/// What a character of an array text does.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ArrayMove {
    /// A strict member goes on after its closing quote.
    Trailing,
    /// A strict member opens a quote, which nothing may stand before.
    Opening,
    Quote,
    Escape,
    Separator,
    Nested,
    Text,
}

/// The readers of a type, by what its text states.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum OidFamily {
    Number,
    Time,
    Plain,
    Array,
    /// The pinned types have it, and its text has no reader.
    Unread,
    /// Every other type is its text.
    Text,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn infinity_at(text: Seq<u8>, at: int) -> bool {
    text.len() == at + 8 && text[at] == b'I' && text[at + 1] == b'n' && text[at + 2] == b'f' && text[at + 3] == b'i'
        && text[at + 4] == b'n' && text[at + 5] == b'i' && text[at + 6] == b't' && text[at + 7] == b'y'
}

pub(crate) open spec fn not_a_number(text: Seq<u8>) -> bool {
    text.len() == 3 && text[0] == b'N' && text[1] == b'a' && text[2] == b'N'
}

/// A beginning of the word `a b c d e`, not empty and of at most `most` letters.
pub(crate) open spec fn begins(text: Seq<u8>, a: u8, b: u8, c: u8, d: u8, e: u8, most: int) -> bool {
    0 < text.len() && text.len() <= most && text[0] == a && (text.len() < 2 || text[1] == b)
        && (text.len() < 3 || text[2] == c) && (text.len() < 4 || text[3] == d) && (text.len() < 5 || text[4] == e)
}

pub(crate) open spec fn says_true(text: Seq<u8>) -> bool {
    begins(text, b't', b'r', b'u', b'e', 0, 4) || begins(text, b'y', b'e', b's', 0, 0, 3)
        || (text.len() == 2 && text[0] == b'o' && text[1] == b'n') || (text.len() == 1 && text[0] == b'1')
}

pub(crate) open spec fn says_false(text: Seq<u8>) -> bool {
    begins(text, b'f', b'a', b'l', b's', b'e', 5) || begins(text, b'n', b'o', 0, 0, 0, 2)
        || (text.len() == 3 && text[0] == b'o' && text[1] == b'f' && text[2] == b'f') || (text.len() == 1 && text[0] == b'0')
}

/// The value of a hexadecimal digit of either case, or -1.
pub(crate) open spec fn hex_value(byte: u8) -> int {
    if b'0' <= byte && byte <= b'9' { byte - b'0' }
    else if b'a' <= byte && byte <= b'f' { byte - b'a' + 10 }
    else if b'A' <= byte && byte <= b'F' { byte - b'A' + 10 }
    else { -1 }
}

pub(crate) open spec fn octal(high: u8, middle: u8, low: u8) -> bool {
    b'0' <= high && high <= b'3' && b'0' <= middle && middle <= b'7' && b'0' <= low && low <= b'7'
}

pub(crate) open spec fn octal_value(high: u8, middle: u8, low: u8) -> int {
    (high - b'0') * 64 + (middle - b'0') * 8 + (low - b'0')
}

pub(crate) open spec fn brackets_agree(from_held: bool, from_open: bool, to_held: bool, to_open: bool) -> bool {
    (from_held || from_open) && (!to_held || to_open)
}
}

/// Whether the text from `at` to its end is `Infinity`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> infinity_at(text@, at as int),
))]
pub(super) fn infinity_from(text: &[u8], at: usize) -> bool {
    text.len() >= at && text.len() - at == 8 && text[at] == b'I' && text[at + 1] == b'n' && text[at + 2] == b'f'
        && text[at + 3] == b'i' && text[at + 4] == b'n' && text[at + 5] == b'i' && text[at + 6] == b't' && text[at + 7] == b'y'
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Infinity <==> infinity_at(text@, 0) || (text@.len() > 0 && text@[0] == b'+' && infinity_at(text@, 1)),
        out is NegativeInfinity <==> text@.len() > 0 && text@[0] == b'-' && infinity_at(text@, 1),
        out is NotANumber <==> not_a_number(text@),
))]
pub(super) fn float_word(text: &[u8]) -> FloatWord {
    if infinity_from(text, 0) || (text.len() > 0 && text[0] == b'+' && infinity_from(text, 1)) {
        FloatWord::Infinity
    } else if text.len() > 0 && text[0] == b'-' && infinity_from(text, 1) {
        FloatWord::NegativeInfinity
    } else if text.len() == 3 && text[0] == b'N' && text[1] == b'a' && text[2] == b'N' {
        FloatWord::NotANumber
    } else {
        FloatWord::Digits
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == begins(text@, a, b, c, d, e, most as int),
))]
pub(super) fn begins_word(text: &[u8], a: u8, b: u8, c: u8, d: u8, e: u8, most: usize) -> bool {
    let length = text.len();
    0 < length && length <= most && text[0] == a && (length < 2 || text[1] == b) && (length < 3 || text[2] == c)
        && (length < 4 || text[3] == d) && (length < 5 || text[4] == e)
}

/// What a trimmed text in lower case says: a beginning of `true`, `yes`, `false` or `no`, or `on`, `off`, `1` or `0`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(true) <==> says_true(text@),
        out == Some(false) <==> says_false(text@),
))]
pub(super) fn boolean_word(text: &[u8]) -> Option<bool> {
    if begins_word(text, b't', b'r', b'u', b'e', 0, 4) || begins_word(text, b'y', b'e', b's', 0, 0, 3)
        || (text.len() == 2 && text[0] == b'o' && text[1] == b'n') || (text.len() == 1 && text[0] == b'1')
    {
        Some(true)
    } else if begins_word(text, b'f', b'a', b'l', b's', b'e', 5) || begins_word(text, b'n', b'o', 0, 0, 0, 2)
        || (text.len() == 3 && text[0] == b'o' && text[1] == b'f' && text[2] == b'f') || (text.len() == 1 && text[0] == b'0')
    {
        Some(false)
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> hex_value(byte) >= 0,
        out matches Some(value) ==> value == hex_value(byte) && value < 16,
))]
pub(super) fn hex_digit(byte: u8) -> Option<u8> {
    if b'0' <= byte && byte <= b'9' {
        Some(byte - b'0')
    } else if b'a' <= byte && byte <= b'f' {
        Some(byte - b'a' + 10)
    } else if b'A' <= byte && byte <= b'F' {
        Some(byte - b'A' + 10)
    } else {
        None
    }
}

/// The byte that two hexadecimal digits write.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> hex_value(high) >= 0 && hex_value(low) >= 0,
        out matches Some(byte) ==> byte == hex_value(high) * 16 + hex_value(low),
))]
pub(super) fn hex_pair(high: u8, low: u8) -> Option<u8> {
    match (hex_digit(high), hex_digit(low)) {
        (Some(high), Some(low)) => Some(high * 16 + low),
        _ => None,
    }
}

/// Whether a byte may stand between the pairs of a hexadecimal text.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (byte == b' ' || byte == b'\t' || byte == b'\n' || byte == b'\r'),
))]
pub(super) fn hex_space(byte: u8) -> bool {
    byte == b' ' || byte == b'\t' || byte == b'\n' || byte == b'\r'
}

/// The byte that three octal digits write.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> octal(high, middle, low),
        out matches Some(byte) ==> byte == octal_value(high, middle, low),
))]
pub(super) fn octal_byte(high: u8, middle: u8, low: u8) -> Option<u8> {
    if b'0' <= high && high <= b'3' && b'0' <= middle && middle <= b'7' && b'0' <= low && low <= b'7' {
        Some((high - b'0') * 64 + (middle - b'0') * 8 + (low - b'0'))
    } else {
        None
    }
}

/// The byte at `at` and where the next one starts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is End <==> at >= input@.len(),
        out matches Escaped::Byte { byte, next } ==> {
            &&& at < next && next <= input@.len()
            &&& next == at + 1 <==> input@[at as int] != b'\\'
            &&& next == at + 1 ==> byte == input@[at as int]
            &&& next == at + 2 ==> byte == b'\\' && input@[at + 1] == b'\\'
            &&& next == at + 4 ==> byte == octal_value(input@[at + 1], input@[at + 2], input@[at + 3])
            &&& next == at + 1 || next == at + 2 || next == at + 4
        },
        out is Refused ==> input@[at as int] == b'\\' && !(at + 1 < input@.len() && input@[at + 1] == b'\\'),
))]
pub(super) fn escaped(input: &[u8], at: usize) -> Escaped {
    if at >= input.len() {
        return Escaped::End;
    }
    let byte = input[at];
    if byte != b'\\' {
        return Escaped::Byte { byte, next: at + 1 };
    }
    let left = input.len() - at;
    if left >= 2 && input[at + 1] == b'\\' {
        return Escaped::Byte { byte, next: at + 2 };
    }
    if left < 4 {
        return Escaped::Refused;
    }
    match octal_byte(input[at + 1], input[at + 2], input[at + 3]) {
        Some(byte) => Escaped::Byte { byte, next: at + 4 },
        None => Escaped::Refused,
    }
}

/// `rest` are the nanoseconds past the last whole microsecond.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is DayNanos <==> rest != 0,
        out is DayMicros <==> (rest == 0 && (nanoseconds != 0 || days != 0)),
        out is Months <==> (rest == 0 && nanoseconds == 0 && days == 0),
))]
pub(super) fn interval_shape(days: i32, nanoseconds: i64, rest: i64) -> IntervalShape {
    if rest != 0 {
        IntervalShape::DayNanos
    } else if nanoseconds != 0 || days != 0 {
        IntervalShape::DayMicros
    } else {
        IntervalShape::Months
    }
}

/// What `character` does to a member, where `after` says that its quote was closed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Trailing <==> (strict && after && character != ',' && !white),
        (out is Opening || out is Quote) ==> character == '"',
        out is Opening ==> strict && !quoted,
        (out is Quote && strict) ==> quoted,
        out is Escape ==> character == '\\',
        out is Separator <==> (character == ',' && !quoted),
        out is Nested ==> !quoted && (character == '{' || character == '}'),
        out is Text ==> character != '"' && character != '\\'
            && (quoted || (character != ',' && character != '{' && character != '}')),
))]
pub(super) fn array_move(character: char, white: bool, quoted: bool, strict: bool, after: bool) -> ArrayMove {
    if strict && after && character != ',' && !white {
        ArrayMove::Trailing
    } else if character == '"' {
        if strict && !quoted { ArrayMove::Opening } else { ArrayMove::Quote }
    } else if character == '\\' {
        ArrayMove::Escape
    } else if quoted {
        ArrayMove::Text
    } else if character == ',' {
        ArrayMove::Separator
    } else if character == '{' || character == '}' {
        ArrayMove::Nested
    } else {
        ArrayMove::Text
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (quoted || escaped),
))]
pub(super) fn unterminated(quoted: bool, escaped: bool) -> bool {
    quoted || escaped
}

/// Whether a member without quotes is `NULL` in any case.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (text@.len() == 4 && (text@[0] == b'N' || text@[0] == b'n') && (text@[1] == b'U' || text@[1] == b'u')
        && (text@[2] == b'L' || text@[2] == b'l') && (text@[3] == b'L' || text@[3] == b'l')),
))]
pub(super) fn null_member(text: &[u8]) -> bool {
    text.len() == 4 && (text[0] == b'N' || text[0] == b'n') && (text[1] == b'U' || text[1] == b'u')
        && (text[2] == b'L' || text[2] == b'l') && (text[3] == b'L' || text[3] == b'l')
}

/// Whether the brackets of a period say what it is: it holds its start and not its end, and an open end has no instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == brackets_agree(from_held, from_open, to_held, to_open),
))]
pub(super) fn period_brackets(from_held: bool, from_open: bool, to_held: bool, to_open: bool) -> bool {
    (from_held || from_open) && (!to_held || to_open)
}

/// Whether a JSON number past the integers is read as a decimal and not as a float.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!fractional && digits <= 64),
))]
pub(super) fn json_decimal(fractional: bool, digits: usize) -> bool {
    !fractional && digits <= 64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Number <==> (oid == 20 || oid == 21 || oid == 23 || oid == 700 || oid == 701 || oid == 1700),
        out is Time <==> (oid == 1082 || oid == 1083 || oid == 1114 || oid == 1184 || oid == 1186 || oid == 11112 || oid == 3910),
        out is Plain <==> (oid == 16 || oid == 17 || oid == 2950 || oid == 114 || oid == 3802),
        out is Array <==> (oid == 1007 || oid == 1009 || oid == 1016),
        out is Unread <==> (oid == 24 || oid == 26 || oid == 2205 || oid == 16384),
))]
pub(super) fn oid_family(oid: u32) -> OidFamily {
    if oid == 20 || oid == 21 || oid == 23 || oid == 700 || oid == 701 || oid == 1700 {
        OidFamily::Number
    } else if oid == 1082 || oid == 1083 || oid == 1114 || oid == 1184 || oid == 1186 || oid == 11112 || oid == 3910 {
        OidFamily::Time
    } else if oid == 16 || oid == 17 || oid == 2950 || oid == 114 || oid == 3802 {
        OidFamily::Plain
    } else if oid == 1007 || oid == 1009 || oid == 1016 {
        OidFamily::Array
    } else if oid == 24 || oid == 26 || oid == 2205 || oid == 16384 {
        OidFamily::Unread
    } else {
        OidFamily::Text
    }
}
