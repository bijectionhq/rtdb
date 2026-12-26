//! How the cells of an array, a boolean and a JSON value are framed for a PostgreSQL client.
//!
//! `verification/verus/w29_c02_steps` mounts this file and `rust/crates/pg-codec` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How an array states a null element.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum NullCell {
    /// The binary reader of integer arrays takes no null.
    Refused,
    /// The length that stands for no value.
    Length,
    /// The unquoted word of the text format.
    Word,
}

/// How an array states an integer element.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum IntegerCell {
    Digits,
    Four,
    Eight,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The deepest value that is still written.
pub(super) open spec fn deepest() -> usize { 128 }

} // verus!

/// Whether a binary array states no dimension at all. An empty array of floats does, one of another type states a count of 0.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> floats && count == 0))]
pub(super) fn omits_dimension(floats: bool, count: usize) -> bool {
    floats && count == 0
}

/// The word of a binary header that tells of null elements. Only an array of floats sets it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == 0 || out == 1,
    out == 1 <==> floats && has_nulls,
))]
pub(super) fn null_flag(floats: bool, has_nulls: bool) -> i32 {
    if floats && has_nulls { 1 } else { 0 }
}

/// Whether a payload written before its nulls were known has to set the word of [`null_flag`] now.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> binary && saw_null && floats))]
pub(super) fn owes_null_flag(binary: bool, saw_null: bool, floats: bool) -> bool {
    binary && saw_null && floats
}

/// How a null element is written. Only the binary form of an integer array has no way to.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Word <==> !binary,
    out is Length <==> binary && (floats || texts),
    out is Refused <==> binary && !floats && !texts,
))]
pub(super) fn null_cell(binary: bool, floats: bool, texts: bool) -> NullCell {
    if !binary {
        NullCell::Word
    } else if floats || texts {
        NullCell::Length
    } else {
        NullCell::Refused
    }
}

/// How an integer element is written, `narrow` if the array holds integers of four bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Digits <==> !binary,
    out is Four <==> binary && narrow,
    out is Eight <==> binary && !narrow,
))]
pub(super) fn integer_cell(binary: bool, narrow: bool) -> IntegerCell {
    if !binary {
        IntegerCell::Digits
    } else if narrow {
        IntegerCell::Four
    } else {
        IntegerCell::Eight
    }
}

/// Whether a comma stands before the element at `index`. The binary form has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !binary && index > 0))]
pub(super) fn is_separated(binary: bool, index: usize) -> bool {
    !binary && index != 0
}

/// Whether a byte of a quoted element needs a backslash: the quote would end the element, and the backslash would escape.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> byte == 92 || byte == 34))]
pub(super) fn is_escaped(byte: u8) -> bool {
    byte == b'\\' || byte == b'"'
}

/// The one byte of a boolean.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    binary && value ==> out == 1,
    binary && !value ==> out == 0,
    !binary && value ==> out == 116,
    !binary && !value ==> out == 102,
))]
pub(super) fn boolean_byte(binary: bool, value: bool) -> u8 {
    match (binary, value) {
        (true, true) => 1,
        (true, false) => 0,
        (false, true) => b't',
        (false, false) => b'f',
    }
}

/// The depth of the members of a JSON value that stands at `depth`, or none if the value is too deep to write.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> depth <= deepest(),
    out matches Some(below) ==> below == depth + 1,
))]
pub(super) fn member_depth(depth: usize) -> Option<usize> {
    if depth <= 128 { Some(depth + 1) } else { None }
}
