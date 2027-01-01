//! Which Arrow storage writes which PostgreSQL type directly, what an encoding is funded with, and the punctuation of its text.
//!
//! `verification/verus/w16_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a column stores, as far as a cell of it is written without a logical type.
#[derive(Clone, Copy)]
pub(super) enum Stored {
    Null,
    Integer,
    Float,
    Boolean,
    Text,
    Bytes,
    FixedBytes,
    /// Sixteen bytes that their field names a UUID.
    Uuid,
    Other,
}

/// The PostgreSQL types that a cell is written as directly.
#[derive(Clone, Copy)]
pub(super) enum Wanted {
    Integer,
    Float,
    Boolean,
    Text,
    Bytes,
    Uuid,
    Other,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `out` is `total` where a `usize` holds it, and none otherwise.
pub open spec fn held(out: Option<usize>, total: int) -> bool {
    match out {
        Some(bytes) => bytes == total,
        None => total > usize::MAX,
    }
}

/// The one type that a storage is written as, apart from null.
pub(super) open spec fn written_as(stored: Stored) -> Wanted {
    match stored {
        Stored::Integer => Wanted::Integer,
        Stored::Float => Wanted::Float,
        Stored::Boolean => Wanted::Boolean,
        Stored::Text => Wanted::Text,
        Stored::Bytes | Stored::FixedBytes => Wanted::Bytes,
        Stored::Uuid => Wanted::Uuid,
        Stored::Null | Stored::Other => Wanted::Other,
    }
}

/// The lowercase hexadecimal digit of `nibble`, in ASCII.
pub open spec fn digit_of(nibble: int) -> int { if nibble < 10 { 48 + nibble } else { 87 + nibble } }

}

/// Whether a cell of `stored` is written as `wanted` directly. A null column is, for each type, where its field admits null.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        stored is Null ==> out == nullable,
        stored is Other ==> !out,
        !(stored is Null) && !(stored is Other) ==> (out <==> wanted == written_as(stored)),
))]
pub(super) fn fits(stored: Stored, wanted: Wanted, nullable: bool) -> bool {
    match (stored, wanted) {
        (Stored::Null, _) => nullable,
        (Stored::Integer, Wanted::Integer) => true,
        (Stored::Float, Wanted::Float) => true,
        (Stored::Boolean, Wanted::Boolean) => true,
        (Stored::Text, Wanted::Text) => true,
        (Stored::Bytes, Wanted::Bytes) => true,
        (Stored::FixedBytes, Wanted::Bytes) => true,
        (Stored::Uuid, Wanted::Uuid) => true,
        _ => false,
    }
}

/// Whether metadata gives a field a meaning that its storage does not show. A UUID is read as one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!metadata || uuid)))]
pub(super) fn is_annotated(metadata: bool, uuid: bool) -> bool { metadata && !uuid }

/// The hexadecimal digit of the high or the low half of `byte`, in ASCII.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        high ==> out == digit_of(byte as int / 16),
        !high ==> out == digit_of(byte as int % 16),
))]
pub(super) fn hex_digit(byte: u8, high: bool) -> u8 {
    let nibble = if high { byte / 16 } else { byte % 16 };
    if nibble < 10 { 48 + nibble } else { 87 + nibble }
}

/// Two prefix bytes and a pair of hex digits for each input byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures held(out, 2 + 2 * bytes)))]
pub(super) fn hex_bytes(bytes: usize) -> Option<usize> {
    let Some(digits) = bytes.checked_mul(2) else { return None; };
    digits.checked_add(2)
}

/// Where a coefficient of `bits` bits begins in its buffer, at whose end it lies. `None` where the buffer is too short.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(start) => start + bits as int / 8 == buffer,
        None => buffer < bits as int / 8,
    },
))]
pub(super) fn coefficient_start(buffer: usize, bits: u16) -> Option<usize> {
    let width = (bits / 8) as usize;
    if width <= buffer { Some(buffer - width) } else { None }
}

/// The byte that extends a big-endian signed number whose first byte is `first`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == 0 || out == 255,
        out == 255 <==> first is Some && first->0 >= 128,
))]
pub(super) fn sign_byte(first: Option<u8>) -> u8 {
    match first { Some(byte) if byte >= 128 => 255, _ => 0 }
}

/// What a numeric is funded with: its scratch space, and the bytes of its binary form.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures held(out, 8192 + binary)))]
pub(super) fn numeric_bytes(binary: usize) -> Option<usize> { binary.checked_add(8192) }

/// ArrowCell::payload_bytes counts a list slot and a present fixed scalar as 32 bytes each.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures held(out, 32 * elements + 32 * present),
))]
pub(super) fn fixed_array_payload(elements: usize, present: usize) -> Option<usize> {
    let Some(parts) = elements.checked_add(present) else { return None; };
    parts.checked_mul(32)
}

/// Text pays for every slot and the bytes between the offsets of its present rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures held(out, 32 * elements + visible),
))]
pub(super) fn text_array_payload(elements: usize, visible: usize) -> Option<usize> {
    let Some(slots) = elements.checked_mul(32) else { return None; };
    slots.checked_add(visible)
}

/// One length word per element, including nulls. Empty text arrays keep their dimension.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures held(out, (if dimensionless { 12int } else { 20int }) + 4 * count + values),
))]
pub(super) fn array_frame_bytes(count: usize, values: usize, dimensionless: bool) -> Option<usize> {
    let Some(lengths) = count.checked_mul(4) else { return None; };
    let Some(body) = lengths.checked_add(values) else { return None; };
    body.checked_add(if dimensionless { 12 } else { 20 })
}

/// One length word per element, then the payload of each present element.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures held(out, (if dimensionless { 12int } else { 20int }) + 4 * count + (if wide { 8 * present } else { 4 * present })),
))]
pub(super) fn numeric_array_bytes(count: usize, present: usize, wide: bool, dimensionless: bool) -> Option<usize> {
    let Some(values) = present.checked_mul(if wide { 8 } else { 4 }) else { return None; };
    array_frame_bytes(count, values, dimensionless)
}

/// What an array is funded with, by the bytes that it stores and its number of elements. The text of a float can be longer than
/// its storage is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures held(out, 16 * payload + (if floats { 64 * elements } else { 0 }) + 8192),
))]
pub(super) fn array_bytes(payload: usize, elements: usize, floats: bool) -> Option<usize> {
    let Some(stored) = payload.checked_mul(16) else { return None; };
    let printed = if floats {
        let Some(bytes) = elements.checked_mul(64) else { return None; };
        bytes
    } else {
        0
    };
    let Some(both) = stored.checked_add(printed) else { return None; };
    both.checked_add(8192)
}

/// Whether the budget that was reserved covers all that a buffer allocated.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> allocated > reserved))]
pub(super) fn is_funded(allocated: usize, reserved: usize) -> bool { allocated <= reserved }

/// Whether a value nested in `depth` others is written.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> depth < 129))]
pub(super) fn admits_depth(depth: usize) -> bool { depth <= 128 }

/// Whether a comma goes before the member at `index`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> index == 0))]
pub(super) fn needs_comma(index: usize) -> bool { index > 0 }

/// Whether an array is written with the tag that tells a set from a list. Only linked JSON has tags.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(!linked || !set)))]
pub(super) fn tags_set(linked: bool, set: bool) -> bool { linked && set }

/// Whether the text of a time goes without the name of its zone, which only linked JSON keeps.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures linked ==> !out, !linked ==> out == zoned,
))]
pub(super) fn drops_zone(linked: bool, zoned: bool) -> bool { !linked && zoned }

/// Whether a bound primitive column keeps the requested binary wire format.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> binary))]
pub(super) fn is_binary_binding(binary: bool) -> bool { binary }

/// Whether a primitive column row emits a payload (neither an all-null column nor a null row).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        is_null_column ==> !out,
        !out <==> (is_null_column || row_is_null),
))]
pub(super) fn emits_payload(is_null_column: bool, row_is_null: bool) -> bool {
    !is_null_column && !row_is_null
}

/// Validates and preserves the selected child slice bounds for a flat array element run.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (start <= end && end <= len),
        out matches Some((lo, hi)) ==> lo == start && hi == end,
))]
pub(super) fn selected_range(start: usize, end: usize, len: usize) -> Option<(usize, usize)> {
    if start > end || end > len { return None; }
    Some((start, end))
}

/// An empty text slice carries zero present elements and zero visible bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> start >= end,
        out matches Some((present, visible)) ==> present == 0usize && visible == 0usize,
))]
pub(super) fn empty_text_extent(start: usize, end: usize) -> Option<(usize, usize)> {
    if start >= end { Some((0, 0)) } else { None }
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum NumericTarget { Int4, Int8, Float4, Float8, Other }

#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum NumericElement { Integer, Float4, Float8, Unsupported }

/// Maps a target PostgreSQL numeric element type to its array element representation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Integer <==> (!is_float && (target is Int4 || target is Int8)),
        out is Float4 <==> target is Float4,
        out is Float8 <==> target is Float8,
        out is Unsupported <==> (target is Other || (is_float && (target is Int4 || target is Int8))),
))]
pub(super) fn numeric_element_kind(target: NumericTarget, is_float: bool) -> NumericElement {
    match (target, is_float) {
        (NumericTarget::Float4, _) => NumericElement::Float4,
        (NumericTarget::Float8, _) => NumericElement::Float8,
        (NumericTarget::Int4 | NumericTarget::Int8, false) => NumericElement::Integer,
        _ => NumericElement::Unsupported,
    }
}
