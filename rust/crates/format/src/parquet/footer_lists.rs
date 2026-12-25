//! Whether a Parquet footer can be given to the Parquet crate, which makes room for as many entries as a list states before
//! it reads the first one.
//!
//! The footer is one struct of the Thrift compact protocol. This walks it as the crate does. The crate reads a field that it
//! knows by the field's number and does not look at the type stored beside it, so a field stored as another type is refused
//! here: the two would read different bytes from there on. A list may state no more entries than bytes follow it, and none is
//! shorter than a byte. `verification/verus/footer_lists` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How deep structs and lists may stand in one another. The deepest that the format names has seven.
const DEPTH: u8 = 16;

/// The structs of a footer that hold others or that this has to tell apart.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) enum Kind {
    File,
    Schema,
    Logical,
    Decimal,
    Clock,
    Integer,
    Variant,
    Geometry,
    Geography,
    /// A choice among structs without a field.
    Choice,
    Empty,
    Group,
    Chunk,
    Column,
    Statistics,
    EncodingStats,
    Sizes,
    Geospatial,
    Box,
    KeyValue,
    Sorting,
    /// A field that the crate skips: whatever its own types say.
    Skipped,
}

/// What a value is made of.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) enum Shape {
    Flag,
    Byte,
    Number,
    Double,
    Text,
    List,
    Struct(Kind),
}

/// Whether a list that states `count` entries may be read where `left` bytes follow its header.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (count <= left)))]
pub(crate) fn entries_fit(count: u64, left: usize) -> bool { count <= left as u64 }

/// The number at `at`, seven bits a byte, and the place after it. `None` past the end and where it does not fit 64 bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at <= bytes@.len(),
    ensures out matches Some(read) ==> at < read.1 <= bytes@.len(),
))]
fn number(bytes: &[u8], at: usize) -> Option<(u64, usize)> {
    let mut value: u64 = 0;
    let mut shift: u32 = 0;
    let mut next = at;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= next <= bytes@.len(), shift <= 70,
        decreases bytes@.len() - next,
    ))]
    while next < bytes.len() {
        let byte = bytes[next];
        next += 1;
        let low = (byte & 0x7f) as u64;
        if shift > 63 || (shift == 63 && low > 1) { return None; }
        value = value | (low << shift);
        if byte & 0x80 == 0 { return Some((value, next)); }
        shift += 7;
    }
    None
}

/// The place after `count` bytes that stand at `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at <= length,
    ensures
        out is Some <==> at + count <= length,
        out matches Some(next) ==> next == at + count,
))]
fn after(length: usize, at: usize, count: u64) -> Option<usize> {
    let left = length - at;
    if entries_fit(count, left) { Some(at + count as usize) } else { None }
}

fn one(shape: Shape) -> Option<(Shape, Shape)> { Some((shape, shape)) }

fn entries(of: Shape) -> Option<(Shape, Shape)> { Some((Shape::List, of)) }

/// What the crate reads for field `id` of `kind`, and what each entry is where that is a list. `None` where it skips the field
/// by its stored type.
pub(crate) fn known(kind: Kind, id: i16) -> Option<(Shape, Shape)> {
    match (kind, id) {
        (Kind::File, 1 | 3) => one(Shape::Number),
        (Kind::File, 2) => entries(Shape::Struct(Kind::Schema)),
        (Kind::File, 4) => entries(Shape::Struct(Kind::Group)),
        (Kind::File, 5) => entries(Shape::Struct(Kind::KeyValue)),
        (Kind::File, 6) => one(Shape::Text),
        (Kind::File, 7) => entries(Shape::Struct(Kind::Choice)),
        (Kind::Schema, 1 | 2 | 3 | 5 | 6 | 7 | 8 | 9) => one(Shape::Number),
        (Kind::Schema, 4) => one(Shape::Text),
        (Kind::Schema, 10) => one(Shape::Struct(Kind::Logical)),
        (Kind::Logical, 1 | 2 | 3 | 4 | 6 | 11 | 12 | 13 | 14 | 15) => one(Shape::Struct(Kind::Empty)),
        (Kind::Logical, 5) => one(Shape::Struct(Kind::Decimal)),
        (Kind::Logical, 7 | 8) => one(Shape::Struct(Kind::Clock)),
        (Kind::Logical, 10) => one(Shape::Struct(Kind::Integer)),
        (Kind::Logical, 16) => one(Shape::Struct(Kind::Variant)),
        (Kind::Logical, 17) => one(Shape::Struct(Kind::Geometry)),
        (Kind::Logical, 18) => one(Shape::Struct(Kind::Geography)),
        (Kind::Decimal, 1 | 2) => one(Shape::Number),
        (Kind::Clock, 1) => one(Shape::Flag),
        (Kind::Clock, 2) => one(Shape::Struct(Kind::Choice)),
        (Kind::Integer, 1) => one(Shape::Byte),
        (Kind::Integer, 2) => one(Shape::Flag),
        (Kind::Variant, 1) => one(Shape::Byte),
        (Kind::Geometry | Kind::Geography, 1) => one(Shape::Text),
        (Kind::Geography, 2) => one(Shape::Number),
        (Kind::Choice, 1 | 2 | 3) => one(Shape::Struct(Kind::Empty)),
        (Kind::Group, 1) => entries(Shape::Struct(Kind::Chunk)),
        (Kind::Group, 2 | 3 | 5 | 7) => one(Shape::Number),
        (Kind::Group, 4) => entries(Shape::Struct(Kind::Sorting)),
        (Kind::Chunk, 1) => one(Shape::Text),
        (Kind::Chunk, 2 | 4 | 5 | 6 | 7) => one(Shape::Number),
        (Kind::Chunk, 3) => one(Shape::Struct(Kind::Column)),
        (Kind::Column, 1 | 4 | 5 | 6 | 7 | 9 | 10 | 11 | 14 | 15) => one(Shape::Number),
        (Kind::Column, 2) => entries(Shape::Number),
        (Kind::Column, 12) => one(Shape::Struct(Kind::Statistics)),
        (Kind::Column, 13) => entries(Shape::Struct(Kind::EncodingStats)),
        (Kind::Column, 16) => one(Shape::Struct(Kind::Sizes)),
        (Kind::Column, 17) => one(Shape::Struct(Kind::Geospatial)),
        (Kind::Statistics, 1 | 2 | 5 | 6) => one(Shape::Text),
        (Kind::Statistics, 3 | 4) => one(Shape::Number),
        (Kind::Statistics, 7 | 8) => one(Shape::Flag),
        (Kind::EncodingStats, 1 | 2 | 3) => one(Shape::Number),
        (Kind::Sizes, 1) => one(Shape::Number),
        (Kind::Sizes, 2 | 3) => entries(Shape::Number),
        (Kind::Geospatial, 1) => one(Shape::Struct(Kind::Box)),
        (Kind::Geospatial, 2) => entries(Shape::Number),
        (Kind::Box, 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8) => one(Shape::Double),
        (Kind::KeyValue, 1 | 2) => one(Shape::Text),
        (Kind::Sorting, 1) => one(Shape::Number),
        (Kind::Sorting, 2 | 3) => one(Shape::Flag),
        _ => None,
    }
}

/// The shape that a stored type names. The crate reads no set and no map.
fn stored(code: u8) -> Option<Shape> {
    match code {
        1 | 2 => Some(Shape::Flag),
        3 => Some(Shape::Byte),
        4 | 5 | 6 => Some(Shape::Number),
        7 => Some(Shape::Double),
        8 => Some(Shape::Text),
        9 => Some(Shape::List),
        12 => Some(Shape::Struct(Kind::Skipped)),
        _ => None,
    }
}

/// Whether a value stored as `stored` is read as `read` reads it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (match (stored, read) {
    (Shape::Struct(_), Shape::Struct(_)) => true,
    _ => stored == read,
})))]
fn read_alike(stored: Shape, read: Shape) -> bool {
    match (stored, read) {
        (Shape::Flag, Shape::Flag) | (Shape::Byte, Shape::Byte) | (Shape::Number, Shape::Number) | (Shape::Double, Shape::Double)
            | (Shape::Text, Shape::Text) | (Shape::List, Shape::List) | (Shape::Struct(_), Shape::Struct(_)) => true,
        _ => false,
    }
}

/// The place after the list at `at`. No list of the format has flags for entries, so a list of them is refused. `entry` is what the crate reads for each entry, or `None` in a field that it skips.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at <= bytes@.len(),
    ensures out matches Some(next) ==> at < next <= bytes@.len(),
    decreases depth, 1nat,
))]
fn list(bytes: &[u8], at: usize, entry: Option<Shape>, depth: u8) -> Option<usize> {
    if at >= bytes.len() { return None; }
    let header = bytes[at];
    let mut next = at + 1;
    if header == 0 { return Some(next); }
    let shape = match (stored(header & 0x0f)?, entry) {
        (found, Some(read)) => if read_alike(found, read) { read } else { return None; },
        (Shape::Flag, None) => return None,
        (found, None) => found,
    };
    let mut count = (header >> 4) as u64;
    if count == 15 {
        let stated = number(bytes, next)?;
        count = stated.0;
        next = stated.1;
    }
    if !entries_fit(count, bytes.len() - next) { return None; }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at < next <= bytes@.len(),
        decreases count,
    ))]
    while count > 0 {
        next = value(bytes, next, shape, None, depth)?;
        count -= 1;
    }
    Some(next)
}

/// The place after the value at `at`. A flag stands in the type of its field and takes no byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at <= bytes@.len(),
    ensures out matches Some(next) ==> at <= next <= bytes@.len(),
    decreases depth, 0nat,
))]
fn value(bytes: &[u8], at: usize, shape: Shape, entry: Option<Shape>, depth: u8) -> Option<usize> {
    match shape {
        Shape::Flag => Some(at),
        Shape::Byte => after(bytes.len(), at, 1),
        Shape::Number => {
            let read = number(bytes, at)?;
            Some(read.1)
        }
        Shape::Double => after(bytes.len(), at, 8),
        Shape::Text => {
            let (count, start) = number(bytes, at)?;
            after(bytes.len(), start, count)
        }
        Shape::List => if depth == 0 { None } else { list(bytes, at, entry, depth - 1) },
        Shape::Struct(kind) => if depth == 0 { None } else { fields(bytes, at, kind, depth - 1) },
    }
}

/// The place after the struct at `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at <= bytes@.len(),
    ensures out matches Some(next) ==> at < next <= bytes@.len(),
    decreases depth, 1nat,
))]
fn fields(bytes: &[u8], at: usize, kind: Kind, depth: u8) -> Option<usize> {
    let mut next = at;
    let mut id: i16 = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= next <= bytes@.len(),
        decreases bytes@.len() - next,
    ))]
    while next < bytes.len() {
        let header = bytes[next];
        next += 1;
        let code = header & 0x0f;
        if code == 0 { return Some(next); }
        let found = stored(code)?;
        let step = (header >> 4) as i16;
        if step == 0 {
            // A number of its own. The writers of this format count up, and none of its fields has a number above 18.
            let (stated, end) = number(bytes, next)?;
            if stated % 2 != 0 || stated > 0xfffe { return None; }
            id = (stated / 2) as i16;
            next = end;
        } else {
            if id > i16::MAX - step { return None; }
            id += step;
        }
        let (shape, entry) = match known(kind, id) {
            Some((read, entry)) => if read_alike(found, read) { (read, Some(entry)) } else { return None; },
            None => (found, None),
        };
        next = value(bytes, next, shape, entry, depth)?;
    }
    None
}

/// Whether every list of `footer` states no more entries than bytes follow it, as the Parquet crate will read it.
pub(crate) fn may_be_parsed(footer: &[u8]) -> bool { fields(footer, 0, Kind::File, DEPTH).is_some() }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_list_that_states_more_than_follows_it_is_refused() {
        // Field 1 is the version; field 2 the schema, whose one entry has a name; then the end.
        assert!(may_be_parsed(&[0x15, 2, 0x19, 0x1c, 0x48, 1, b'a', 0, 0]));
        // The same with a schema of 2^31 - 1 entries, and with nothing after the header of the list.
        assert!(!may_be_parsed(&[0x15, 2, 0x19, 0xfc, 0xff, 0xff, 0xff, 0xff, 7, 0x48, 1, b'a', 0, 0]));
        assert!(!may_be_parsed(&[0x15, 2, 0x19, 0x1c]));
        // Lists that the crate skips are held to it too, and an empty one may have no type.
        assert!(!may_be_parsed(&[0x99, 0xf5, 0xff, 1, 0]));
        assert!(may_be_parsed(&[0x15, 2, 0x19, 0, 0]));
    }

    #[test]
    fn a_field_stored_as_another_type_is_refused() {
        // The crate would read the text of field 1 as a number, and what follows from another byte.
        assert!(!may_be_parsed(&[0x18, 1, b'a', 0]));
        // A field that it does not know is skipped by its own type.
        assert!(may_be_parsed(&[0x95, 2, 0x08, 200, 1, 1, b'a', 0]));
    }

    #[test]
    fn structs_in_structs_end() {
        let deep = [vec![0xac; 1], vec![0x1c; 40], vec![0; 41]].concat();
        assert!(!may_be_parsed(&deep));
    }

    #[test]
    fn every_known_field_has_a_shape_and_no_other() {
        for (kind, last) in [(Kind::File, 7), (Kind::Schema, 10), (Kind::Statistics, 8), (Kind::KeyValue, 2), (Kind::Sorting, 3)] {
            assert!((1..=last).all(|id| known(kind, id).is_some()) && known(kind, last + 1).is_none() && known(kind, 0).is_none());
        }
        assert_eq!([known(Kind::Column, 3), known(Kind::Column, 8), known(Kind::Empty, 1)], [None; 3]);
    }
}
