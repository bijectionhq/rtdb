//! Which ticket encodings to refuse and what a Flight message takes in memory beside its frame.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A message with strings that Prost copies out of the frame.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum StringHolder {
    Action,
    Descriptor,
}

#[cfg(verus_keep_ghost)]
verus! {

/// An amount of bytes that stops at the end of its range.
pub open spec fn capped(bytes: int) -> int {
    if bytes > usize::MAX { usize::MAX as int } else { bytes }
}

/// A list holds four entries for each of its own while it moves, and an allocation has a header.
pub open spec fn entry(string: int) -> int { capped(4 * string + 64) }

/// The bytes of the string itself are copied, and may be held twice while it grows.
pub open spec fn string_bytes(each: int, span: int) -> int { capped(each + 2 * span) }

pub(super) open spec fn holds_strings_in(holder: StringHolder) -> u32 {
    match holder { StringHolder::Action => 1, StringHolder::Descriptor => 3 }
}

pub open spec fn with_field(held: int, counts: bool, each: int, span: int) -> int {
    if counts { capped(held + string_bytes(each, span)) } else { held }
}

}

/// An absent encoding means identity. Return the original bytes of any other encoding for the refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match encoding {
        None => None,
        Some(raw) => if raw@ == identity@ { None } else { Some(raw) },
    },
))]
pub(super) fn unsupported_encoding<'a>(encoding: Option<&'a [u8]>, identity: &[u8]) -> Option<&'a [u8]> {
    let Some(raw) = encoding else { return None };
    if raw == identity {
        #[cfg(verus_keep_ghost)]
        proof! { assert(raw@ =~= identity@); }
        None
    } else {
        Some(raw)
    }
}

/// The number of the field with the strings of a message.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == holds_strings_in(holder),
))]
pub(super) fn string_field(holder: StringHolder) -> u32 {
    match holder {
        StringHolder::Action => 1,
        StringHolder::Descriptor => 3,
    }
}

/// What each string of a list takes beside its own bytes, where a string value has `string` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == entry(string as int),
))]
pub(super) fn entry_charge(string: usize) -> usize {
    if string > (usize::MAX - 64) / 4 { usize::MAX } else { 4 * string + 64 }
}

/// What one string takes whose field has `span` bytes in the frame.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == string_bytes(each as int, span as int),
))]
pub(super) fn string_charge(each: usize, span: usize) -> usize {
    if span > (usize::MAX - each) / 2 { usize::MAX } else { each + 2 * span }
}

/// Two amounts together. The sum stops at the end of its range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(held + more),
))]
pub(super) fn with_bytes(held: usize, more: usize) -> usize {
    if more > usize::MAX - held { usize::MAX } else { held + more }
}

/// Whether a field is one of the strings that are counted.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> tag == field,
))]
pub(super) fn is_string(tag: u32, field: u32) -> bool {
    tag == field
}

/// The amount once a field with `span` bytes is read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == with_field(held as int, tag == field, each as int, span as int),
))]
pub(super) fn after_field(held: usize, tag: u32, field: u32, each: usize, span: usize) -> usize {
    if is_string(tag, field) {
        with_bytes(held, string_charge(each, span))
    } else {
        held
    }
}

/// How many bytes of the frame a field took.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if before >= after { before - after } else { 0 },
))]
pub(super) fn field_span(before: usize, after: usize) -> usize {
    if before >= after { before - after } else { 0 }
}

/// Whether a field of the data message is its descriptor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (tag == 1 && length_delimited),
))]
pub(super) fn is_descriptor(tag: u32, length_delimited: bool) -> bool {
    tag == 1 && length_delimited
}

/// The length of a field that the rest of the frame holds whole. None for one that is cut off.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out { Some(taken) => taken == length && taken <= rest, None => length > rest },
))]
pub(super) fn whole_field(length: u64, rest: usize) -> Option<usize> {
    if length <= rest as u64 { Some(length as usize) } else { None }
}
