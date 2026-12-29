//! Verified field-memory and traversal-limit decisions for [`crate::fields`].
//!
//! Computes what Prost may allocate for a protobuf field by its descriptor type number and repetition label,
//! and decides traversal recursion depth, saturating memory charges, and per-field entry count limits.
//! Mounted by Verus area `wire_rules`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A list grows by doubling, and holds its former part while it moves. Its first entry makes room for up to four.
pub const GROWTH: usize = 4;
/// A map also keeps places free and a byte for each place, which this covers in every entry.
pub const MAP_ENTRY_BYTES: usize = 24;
/// What the allocation of a string or of bytes takes beside them.
pub const TEXT_BYTES: usize = 64;
/// Bound schema traversal before Prost's own recursion checks run.
pub const RECURSION_LIMIT: usize = 100;

/// Protobuf field category for allocation estimation.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum WireFieldKind {
    Map,
    Message,
    String,
    Bytes,
    Fixed64,
    Fixed32,
    Varint64,
    Varint32,
    Bool,
    Group,
}

/// What Prost may allocate for one occurrence of a field, beside what the messages in it take themselves.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct FieldMemory {
    pub each: usize,
    /// For each byte of a body that is no message: the copy of a string, or the numbers of a packed list.
    pub per_byte: usize,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for FieldMemory {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.each == 0, out.per_byte == 0))]
    fn default() -> Self { Self { each: 0, per_byte: 0 } }
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn sat_add(a: usize, b: usize) -> usize {
    if a as int + b as int <= usize::MAX as int { (a + b) as usize } else { usize::MAX }
}

pub open spec fn sat_mul(a: usize, b: usize) -> usize {
    if a as int * b as int <= usize::MAX as int { (a * b) as usize } else { usize::MAX }
}

// lean-link: wire_evidence = RTDB.Read.WireEvidence.nextExceeds
pub open spec fn next_exceeds(prior: usize, most: usize, ceiling: usize) -> bool {
    prior >= most && most < ceiling
}

pub open spec fn ceil_div(n: usize, d: usize) -> usize
    recommends d > 0,
{
    if n == 0 { 0usize } else { ((((n as int) - 1) / (d as int)) + 1) as usize }
}

pub open spec fn listed_spec(repeated: bool, size: usize) -> usize {
    if repeated { sat_mul(GROWTH, size) } else { 0usize }
}

pub open spec fn field_kind_spec(proto_type: i32, map: bool) -> WireFieldKind {
    match proto_type {
        11 => if map { WireFieldKind::Map } else { WireFieldKind::Message },
        9 => WireFieldKind::String,
        12 => WireFieldKind::Bytes,
        1 | 6 | 16 => WireFieldKind::Fixed64,
        2 | 7 | 15 => WireFieldKind::Fixed32,
        3 | 4 | 18 => WireFieldKind::Varint64,
        5 | 13 | 14 | 17 => WireFieldKind::Varint32,
        8 => WireFieldKind::Bool,
        _ => WireFieldKind::Group,
    }
}

pub open spec fn memory_spec(
    kind: WireFieldKind,
    repeated: bool,
    size: usize,
    string_size: usize,
    bytes_size: usize,
) -> FieldMemory {
    match kind {
        WireFieldKind::Map => FieldMemory { each: listed_spec(repeated, sat_add(size, MAP_ENTRY_BYTES)), per_byte: 0 },
        WireFieldKind::Message => {
            let l = listed_spec(repeated, size);
            FieldMemory { each: if l >= size { l } else { size }, per_byte: 0 }
        },
        WireFieldKind::String => FieldMemory { each: sat_add(listed_spec(repeated, string_size), TEXT_BYTES), per_byte: 2 },
        WireFieldKind::Bytes => FieldMemory { each: sat_add(listed_spec(repeated, bytes_size), TEXT_BYTES), per_byte: 2 },
        WireFieldKind::Fixed64 => FieldMemory { each: listed_spec(repeated, 8), per_byte: ceil_div(listed_spec(repeated, 8), 8) },
        WireFieldKind::Fixed32 => FieldMemory { each: listed_spec(repeated, 4), per_byte: ceil_div(listed_spec(repeated, 4), 4) },
        WireFieldKind::Varint64 => FieldMemory { each: listed_spec(repeated, 8), per_byte: listed_spec(repeated, 8) },
        WireFieldKind::Varint32 => FieldMemory { each: listed_spec(repeated, 4), per_byte: listed_spec(repeated, 4) },
        WireFieldKind::Bool => FieldMemory { each: listed_spec(repeated, 2), per_byte: listed_spec(repeated, 1) },
        WireFieldKind::Group => FieldMemory { each: 0, per_byte: 0 },
    }
}

}

/// Maps a protobuf `FieldDescriptorProto::Type` integer discriminant (1..=18) and map-entry flag to a [`WireFieldKind`].
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == field_kind_spec(proto_type, map)))]
pub fn field_kind_of(proto_type: i32, map: bool) -> WireFieldKind {
    match proto_type {
        11 => if map { WireFieldKind::Map } else { WireFieldKind::Message },
        9 => WireFieldKind::String,
        12 => WireFieldKind::Bytes,
        1 | 6 | 16 => WireFieldKind::Fixed64,
        2 | 7 | 15 => WireFieldKind::Fixed32,
        3 | 4 | 18 => WireFieldKind::Varint64,
        5 | 13 | 14 | 17 => WireFieldKind::Varint32,
        8 => WireFieldKind::Bool,
        _ => WireFieldKind::Group,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == listed_spec(repeated, size)))]
fn listed_bytes(repeated: bool, size: usize) -> usize {
    if repeated { GROWTH.saturating_mul(size) } else { 0 }
}

/// Computes the memory budget for a field of `kind`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == memory_spec(kind, repeated, size, string_size, bytes_size)))]
pub fn memory_of(
    kind: WireFieldKind,
    repeated: bool,
    size: usize,
    string_size: usize,
    bytes_size: usize,
) -> FieldMemory {
    match kind {
        WireFieldKind::Map => FieldMemory {
            each: listed_bytes(repeated, size.saturating_add(MAP_ENTRY_BYTES)),
            per_byte: 0,
        },
        WireFieldKind::Message => {
            let l = listed_bytes(repeated, size);
            FieldMemory { each: if l >= size { l } else { size }, per_byte: 0 }
        }
        WireFieldKind::String => FieldMemory {
            each: listed_bytes(repeated, string_size).saturating_add(TEXT_BYTES),
            per_byte: 2,
        },
        WireFieldKind::Bytes => FieldMemory {
            each: listed_bytes(repeated, bytes_size).saturating_add(TEXT_BYTES),
            per_byte: 2,
        },
        WireFieldKind::Fixed64 => {
            let l = listed_bytes(repeated, 8);
            FieldMemory { each: l, per_byte: if l == 0 { 0 } else { (l - 1) / 8 + 1 } }
        }
        WireFieldKind::Fixed32 => {
            let l = listed_bytes(repeated, 4);
            FieldMemory { each: l, per_byte: if l == 0 { 0 } else { (l - 1) / 4 + 1 } }
        }
        WireFieldKind::Varint64 => {
            let l = listed_bytes(repeated, 8);
            FieldMemory { each: l, per_byte: l }
        }
        WireFieldKind::Varint32 => {
            let l = listed_bytes(repeated, 4);
            FieldMemory { each: l, per_byte: l }
        }
        WireFieldKind::Bool => FieldMemory {
            each: listed_bytes(repeated, 2),
            per_byte: listed_bytes(repeated, 1),
        },
        WireFieldKind::Group => FieldMemory { each: 0, per_byte: 0 },
    }
}

/// Consumes one nesting level; returns `None` when depth is exhausted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if depth == 0 { None } else { Some((depth - 1) as usize) },
))]
pub fn descend_depth(depth: usize) -> Option<usize> {
    depth.checked_sub(1)
}

/// Adds a fixed per-occurrence charge without overflowing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == sat_add(memory, each)))]
pub fn charge_each(memory: usize, each: usize) -> usize {
    memory.saturating_add(each)
}

/// Adds a length-delimited per-byte charge without overflowing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == sat_add(memory, sat_mul(per_byte, consumed))))]
pub fn charge_bytes(memory: usize, per_byte: usize, consumed: usize) -> usize {
    memory.saturating_add(per_byte.saturating_mul(consumed))
}

/// What the walk through a message found.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Walked {
    /// At least what Prost allocates for the message, beside its own size and its bytes.
    pub memory: usize,
    /// Whether a field in it has more entries than its rule permits.
    pub too_many: bool,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for Walked {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.memory == 0, !out.too_many))]
    fn default() -> Self { Self { memory: 0, too_many: false } }
}

/// A field and a completed child contribute to the same running bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.memory == sat_add(prior.memory, part.memory),
    out.too_many == (prior.too_many || part.too_many),
))]
pub(crate) fn merge_walks(prior: Walked, part: Walked) -> Walked {
    Walked {
        memory: charge_each(prior.memory, part.memory),
        too_many: prior.too_many || part.too_many,
    }
}

/// Packed and byte fields pay for the entire skipped frame, including its length varint.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if delimited { sat_add(total, sat_mul(per_byte, consumed)) } else { total },
))]
pub(crate) fn charge_skipped(total: usize, per_byte: usize, delimited: bool, consumed: usize) -> usize {
    if delimited { charge_bytes(total, per_byte, consumed) } else { total }
}

/// Advances a repeated field's occurrence counter and reports whether it exceeds `most`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == sat_add(prior, 1),
    out.1 <==> (out.0 > most),
    out.1 == next_exceeds(prior, most, usize::MAX),
))]
pub fn count_step(prior: usize, most: usize) -> (usize, bool) {
    let next = prior.saturating_add(1);
    (next, next > most)
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FrameFault {
    TooLarge,
    Truncated,
}

/// The prefix may consume the last byte, including the empty final frame.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (width <= available),
))]
// lean-link: wire_evidence = RTDB.Read.WireEvidence.frameFits
fn frame_fits(width: usize, available: usize) -> bool {
    width <= available
}

/// Check the full varint value before narrowing it to a slice index.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out == Err(FrameFault::TooLarge)) <==> width as int > usize::MAX as int,
        (out == Err(FrameFault::Truncated)) <==> input@.len() < width && width as int <= usize::MAX as int,
        (out is Ok) <==> width <= input@.len(),
        out matches Ok(pair) ==> pair.0@ == input@.subrange(0, width as int)
            && pair.1@ == input@.subrange(width as int, input@.len() as int),
))]
pub fn nested_frame(input: &[u8], width: u64) -> Result<(&[u8], &[u8]), FrameFault> {
    if width as u128 > usize::MAX as u128 {
        return Err(FrameFault::TooLarge);
    }
    let width = width as usize;
    if !frame_fits(width, input.len()) {
        return Err(FrameFault::Truncated);
    }
    Ok(input.split_at(width))
}

/// The checking walk gives the registered rule the original message. A sizing walk never invokes it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) <==> admits && rule is Some,
    out matches Some(pair) ==> rule == Some(pair.0) && pair.1@ == bytes@,
))]
pub(crate) fn admission_input<T>(admits: bool, rule: Option<T>, bytes: &[u8]) -> Option<(T, &[u8])> {
    match (admits, rule) {
        (true, Some(check)) => Some((check, bytes)),
        (false, _) | (true, None) => None,
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum FieldRoute {
    Skip,
    TooDeep,
    Descend { index: usize, remaining: usize },
}

/// Only a length-delimited child spends a level, before reading its length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Skip <==> !delimited || child is None,
        out is TooDeep <==> delimited && child is Some && depth == 0,
        out matches FieldRoute::Descend { index, remaining } ==>
            delimited && child == Some(index) && remaining as int + 1 == depth,
))]
pub(crate) fn field_route(delimited: bool, child: Option<usize>, depth: usize) -> FieldRoute {
    match (delimited, child) {
        (true, Some(index)) => match descend_depth(depth) {
            Some(remaining) => FieldRoute::Descend { index, remaining },
            None => FieldRoute::TooDeep,
        },
        _ => FieldRoute::Skip,
    }
}
