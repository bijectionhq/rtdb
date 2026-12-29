//! The text of a schema that its id is taken from.
//!
//! A frame of the log names its schema by the id alone, and a reader decodes the frame by the schema that it holds under
//! that id. So two schemas that differ must have two texts: each type has its own number, and a name, a zone, a count and the
//! metadata each stand behind their length. The id is the first half of the SHA-256 of the text.
//! `verification/verus/schema_text` mounts this file, and proves that a text tells its schema.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::column_type::{ColumnKind, ColumnTree, EndWidth, IntervalUnit, KeyWidth, TimeUnit};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
use {rtdb_value::big_endian, rtdb_storage_encoding::field::put};

#[cfg(verus_keep_ghost)]
verus! {

/// The byte of a signed number.
pub open spec fn octet(n: i8) -> u8 { if n >= 0 { n as u8 } else { (n + 256) as u8 } }

pub open spec fn flag(set: bool) -> u8 { if set { 1 } else { 0 } }

pub open spec fn unit_number(unit: TimeUnit) -> u8 {
    match unit { TimeUnit::Second => 0, TimeUnit::Millisecond => 1, TimeUnit::Microsecond => 2, TimeUnit::Nanosecond => 3 }
}

pub open spec fn interval_number(unit: IntervalUnit) -> u8 {
    match unit { IntervalUnit::YearMonth => 0, IntervalUnit::DayTime => 1, IntervalUnit::MonthDayNano => 2 }
}

/// The number of the keys' type.
pub open spec fn key_number(key: KeyWidth) -> u8 {
    match key {
        KeyWidth::Int8 => 2, KeyWidth::Int16 => 3, KeyWidth::Int32 => 4, KeyWidth::Int64 => 5, KeyWidth::UInt8 => 6, KeyWidth::UInt16 => 7, KeyWidth::UInt32 => 8, KeyWidth::UInt64 => 9,
    }
}

pub open spec fn number(kind: ColumnKind) -> u8 {
    match kind {
        ColumnKind::Null => 0,
        ColumnKind::Boolean => 1,
        ColumnKind::Int8 => 2,
        ColumnKind::Int16 => 3,
        ColumnKind::Int32 => 4,
        ColumnKind::Int64 => 5,
        ColumnKind::UInt8 => 6,
        ColumnKind::UInt16 => 7,
        ColumnKind::UInt32 => 8,
        ColumnKind::UInt64 => 9,
        ColumnKind::Float16 => 10,
        ColumnKind::Float32 => 11,
        ColumnKind::Float64 => 12,
        ColumnKind::Timestamp { .. } => 13,
        ColumnKind::Date32 => 14,
        ColumnKind::Date64 => 15,
        ColumnKind::Time32(_) => 16,
        ColumnKind::Time64(_) => 17,
        ColumnKind::Duration(_) => 18,
        ColumnKind::Interval(_) => 19,
        ColumnKind::Binary => 20,
        ColumnKind::FixedSizeBinary(_) => 21,
        ColumnKind::LargeBinary => 22,
        ColumnKind::BinaryView => 23,
        ColumnKind::Utf8 => 24,
        ColumnKind::LargeUtf8 => 25,
        ColumnKind::Utf8View => 26,
        ColumnKind::List => 27,
        ColumnKind::ListView => 28,
        ColumnKind::FixedSizeList(_) => 29,
        ColumnKind::LargeList => 30,
        ColumnKind::LargeListView => 31,
        ColumnKind::Struct => 32,
        ColumnKind::Union { .. } => 33,
        ColumnKind::Dictionary(_) => 34,
        ColumnKind::Decimal32(..) => 35,
        ColumnKind::Decimal64(..) => 36,
        ColumnKind::Decimal128(..) => 37,
        ColumnKind::Decimal256(..) => 38,
        ColumnKind::Map { .. } => 39,
        ColumnKind::RunEnds(_) => 40,
    }
}

/// What the kind states behind its number. The width of run ends is the type of the first child.
pub open spec fn params(kind: ColumnKind) -> Seq<u8> {
    match kind {
        ColumnKind::Timestamp { unit, zoned } => seq![unit_number(unit), flag(zoned)],
        ColumnKind::Time32(unit) => seq![unit_number(unit)],
        ColumnKind::Time64(unit) => seq![unit_number(unit)],
        ColumnKind::Duration(unit) => seq![unit_number(unit)],
        ColumnKind::Interval(unit) => seq![interval_number(unit)],
        ColumnKind::FixedSizeBinary(width) => big_endian::bytes32(width),
        ColumnKind::FixedSizeList(width) => big_endian::bytes32(width),
        ColumnKind::Union { dense } => seq![flag(dense)],
        ColumnKind::Dictionary(key) => seq![key_number(key)],
        ColumnKind::Decimal32(precision, scale) => seq![precision, octet(scale)],
        ColumnKind::Decimal64(precision, scale) => seq![precision, octet(scale)],
        ColumnKind::Decimal128(precision, scale) => seq![precision, octet(scale)],
        ColumnKind::Decimal256(precision, scale) => seq![precision, octet(scale)],
        ColumnKind::Map { sorted } => seq![flag(sorted)],
        _ => Seq::empty(),
    }
}

pub open spec fn head(kind: ColumnKind) -> Seq<u8> { seq![number(kind)] + params(kind) }

/// A part behind its length.
pub open spec fn named(part: &[u8]) -> Seq<u8> { big_endian::bytes(part.len() as u64) + part@ }

#[verifier::opaque]
pub open spec fn pairs_text(pairs: Seq<(&[u8], &[u8])>, count: int) -> Seq<u8>
    decreases count,
{
    if count <= 0 { Seq::empty() }
    else { pairs_text(pairs, count - 1) + named(pairs[count - 1].0) + named(pairs[count - 1].1) }
}

pub open spec fn meta_text(column: ColumnTree<'_>) -> Seq<u8> {
    big_endian::bytes(column.pairs.len() as u64) + pairs_text(column.pairs@, column.pairs.len() as int)
}

pub open spec fn zoned(kind: ColumnKind) -> bool { kind matches ColumnKind::Timestamp { zoned, .. } && zoned }

pub open spec fn zone_text(column: ColumnTree<'_>) -> Seq<u8> {
    if zoned(column.kind) { named(column.zone) } else { Seq::empty() }
}

/// Whether the kind leaves open how many children the column has.
pub open spec fn counted(kind: ColumnKind) -> bool { kind is Struct || kind is Union }

pub open spec fn count_text(column: ColumnTree<'_>) -> Seq<u8> {
    if counted(column.kind) { big_endian::bytes(column.children.len() as u64) } else { Seq::empty() }
}

pub open spec fn type_text(column: ColumnTree<'_>) -> Seq<u8>
    decreases column, 1int, 0int,
{
    head(column.kind) + zone_text(column) + count_text(column) + children_text(column, column.children.len() as int)
}

/// The first `count` children.
#[verifier::opaque]
pub open spec fn children_text(column: ColumnTree<'_>, count: int) -> Seq<u8>
    decreases column, 0int, count,
{
    if count <= 0 || count > column.children.len() { Seq::empty() }
    else { children_text(column, count - 1) + child_text(column.kind, column.children[count - 1]) }
}

/// The values of a dictionary are a type alone, and a leg of a union stands behind its tag.
pub open spec fn child_text(parent: ColumnKind, child: ColumnTree<'_>) -> Seq<u8>
    decreases child, 3int, 0int,
{
    if parent is Dictionary { type_text(child) }
    else if parent is Union { seq![octet(child.tag)] + field_text(child) }
    else { field_text(child) }
}

pub open spec fn field_text(column: ColumnTree<'_>) -> Seq<u8>
    decreases column, 2int, 0int,
{
    named(column.name) + seq![flag(column.nullable)] + type_text(column) + meta_text(column)
}

/// The text of a schema, whose columns are the children of a struct.
pub open spec fn schema_bytes(schema: ColumnTree<'_>) -> Seq<u8> {
    meta_text(schema) + big_endian::bytes(schema.children.len() as u64) + children_text(schema, schema.children.len() as int)
}

pub open spec fn ends_kind(width: EndWidth) -> ColumnKind {
    match width {
        EndWidth::Int16 => ColumnKind::Int16, EndWidth::Int32 => ColumnKind::Int32, EndWidth::Int64 => ColumnKind::Int64,
    }
}

/// The kind says how many children the column has, except of a struct and of a union.
pub open spec fn whole(column: ColumnTree<'_>) -> bool {
    match column.kind {
        ColumnKind::Struct | ColumnKind::Union { .. } => true,
        ColumnKind::List | ColumnKind::ListView | ColumnKind::FixedSizeList(_) | ColumnKind::LargeList
            | ColumnKind::LargeListView | ColumnKind::Map { .. } | ColumnKind::Dictionary(_) => column.children.len() == 1,
        ColumnKind::RunEnds(width) => column.children.len() == 2 && column.children[0].kind == ends_kind(width),
        _ => column.children.len() == 0,
    }
}

/// The column and all below it are whole. Each column that is lent from Arrow's schema is.
#[verifier::opaque]
pub open spec fn well(column: ColumnTree<'_>) -> bool
    decreases column,
{
    whole(column) && forall|at: int| 0 <= at < column.children.len() ==> well(#[trigger] column.children[at])
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == octet(n)))]
fn octet_of(n: i8) -> u8 { if n >= 0 { n as u8 } else { (n as i16 + 256) as u8 } }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == flag(set)))]
fn flag_of(set: bool) -> u8 { if set { 1 } else { 0 } }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == unit_number(unit)))]
fn unit_of(unit: TimeUnit) -> u8 {
    match unit { TimeUnit::Second => 0, TimeUnit::Millisecond => 1, TimeUnit::Microsecond => 2, TimeUnit::Nanosecond => 3 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == interval_number(unit)))]
fn interval_of(unit: IntervalUnit) -> u8 {
    match unit { IntervalUnit::YearMonth => 0, IntervalUnit::DayTime => 1, IntervalUnit::MonthDayNano => 2 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == key_number(key)))]
fn key_of(key: KeyWidth) -> u8 {
    match key {
        KeyWidth::Int8 => 2, KeyWidth::Int16 => 3, KeyWidth::Int32 => 4, KeyWidth::Int64 => 5, KeyWidth::UInt8 => 6, KeyWidth::UInt16 => 7, KeyWidth::UInt32 => 8, KeyWidth::UInt64 => 9,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == number(kind)))]
fn number_of(kind: ColumnKind) -> u8 {
    match kind {
        ColumnKind::Null => 0,
        ColumnKind::Boolean => 1,
        ColumnKind::Int8 => 2,
        ColumnKind::Int16 => 3,
        ColumnKind::Int32 => 4,
        ColumnKind::Int64 => 5,
        ColumnKind::UInt8 => 6,
        ColumnKind::UInt16 => 7,
        ColumnKind::UInt32 => 8,
        ColumnKind::UInt64 => 9,
        ColumnKind::Float16 => 10,
        ColumnKind::Float32 => 11,
        ColumnKind::Float64 => 12,
        ColumnKind::Timestamp { .. } => 13,
        ColumnKind::Date32 => 14,
        ColumnKind::Date64 => 15,
        ColumnKind::Time32(_) => 16,
        ColumnKind::Time64(_) => 17,
        ColumnKind::Duration(_) => 18,
        ColumnKind::Interval(_) => 19,
        ColumnKind::Binary => 20,
        ColumnKind::FixedSizeBinary(_) => 21,
        ColumnKind::LargeBinary => 22,
        ColumnKind::BinaryView => 23,
        ColumnKind::Utf8 => 24,
        ColumnKind::LargeUtf8 => 25,
        ColumnKind::Utf8View => 26,
        ColumnKind::List => 27,
        ColumnKind::ListView => 28,
        ColumnKind::FixedSizeList(_) => 29,
        ColumnKind::LargeList => 30,
        ColumnKind::LargeListView => 31,
        ColumnKind::Struct => 32,
        ColumnKind::Union { .. } => 33,
        ColumnKind::Dictionary(_) => 34,
        ColumnKind::Decimal32(..) => 35,
        ColumnKind::Decimal64(..) => 36,
        ColumnKind::Decimal128(..) => 37,
        ColumnKind::Decimal256(..) => 38,
        ColumnKind::Map { .. } => 39,
        ColumnKind::RunEnds(_) => 40,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(text)@ == old(text)@ + big_endian::bytes32(n)))]
fn put_width(text: &mut Vec<u8>, n: u32) {
    let encoded = [(n >> 24) as u8, (n >> 16) as u8, (n >> 8) as u8, n as u8];
    #[cfg(verus_keep_ghost)]
    proof! { assert(encoded@ =~= big_endian::bytes32(n)); }
    put(text, &encoded);
}

#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(text)@ == old(text)@ + big_endian::bytes(count as u64)))]
fn put_count(text: &mut Vec<u8>, count: usize) { put(text, &big_endian::encode(count as u64)); }

#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(text)@ == old(text)@ + named(part)))]
fn put_named(text: &mut Vec<u8>, part: &[u8]) {
    put_count(text, part.len());
    put(text, part);
    #[cfg(verus_keep_ghost)]
    proof! { assert(text@ =~= old(text)@ + named(part)); }
}

#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(text)@ == old(text)@ + head(kind)))]
fn put_head(text: &mut Vec<u8>, kind: ColumnKind) {
    text.push(number_of(kind));
    match kind {
        ColumnKind::Timestamp { unit, zoned } => { text.push(unit_of(unit)); text.push(flag_of(zoned)); }
        ColumnKind::Time32(unit) => text.push(unit_of(unit)),
        ColumnKind::Time64(unit) => text.push(unit_of(unit)),
        ColumnKind::Duration(unit) => text.push(unit_of(unit)),
        ColumnKind::Interval(unit) => text.push(interval_of(unit)),
        ColumnKind::FixedSizeBinary(width) => put_width(text, width),
        ColumnKind::FixedSizeList(width) => put_width(text, width),
        ColumnKind::Union { dense } => text.push(flag_of(dense)),
        ColumnKind::Dictionary(key) => text.push(key_of(key)),
        ColumnKind::Decimal32(precision, scale) => { text.push(precision); text.push(octet_of(scale)); }
        ColumnKind::Decimal64(precision, scale) => { text.push(precision); text.push(octet_of(scale)); }
        ColumnKind::Decimal128(precision, scale) => { text.push(precision); text.push(octet_of(scale)); }
        ColumnKind::Decimal256(precision, scale) => { text.push(precision); text.push(octet_of(scale)); }
        ColumnKind::Map { sorted } => text.push(flag_of(sorted)),
        _ => {}
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(text@ =~= old(text)@ + head(kind)); }
}

#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(text)@ == old(text)@ + meta_text(*column)))]
fn put_metadata(text: &mut Vec<u8>, column: &ColumnTree<'_>) {
    put_count(text, column.pairs.len());
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost start = text@; }
    let mut at = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(text@ =~= start + pairs_text(column.pairs@, 0)) by { reveal(pairs_text); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= column.pairs.len(), text@ == start + pairs_text(column.pairs@, at as int),
        decreases column.pairs.len() - at,
    ))]
    while at < column.pairs.len() {
        let (key, value) = column.pairs[at];
        put_named(text, key);
        put_named(text, value);
        at += 1;
        #[cfg(verus_keep_ghost)]
        proof! { assert(text@ =~= start + pairs_text(column.pairs@, at as int)) by { reveal(pairs_text); } }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(text@ =~= old(text)@ + meta_text(*column)); }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == whole(*column)))]
fn is_whole(column: &ColumnTree<'_>) -> bool {
    match column.kind {
        ColumnKind::Struct | ColumnKind::Union { .. } => true,
        ColumnKind::List | ColumnKind::ListView | ColumnKind::FixedSizeList(_) | ColumnKind::LargeList
            | ColumnKind::LargeListView | ColumnKind::Map { .. } | ColumnKind::Dictionary(_) => column.children.len() == 1,
        ColumnKind::RunEnds(width) => {
            column.children.len() == 2 && match width {
                EndWidth::Int16 => matches!(column.children[0].kind, ColumnKind::Int16),
                EndWidth::Int32 => matches!(column.children[0].kind, ColumnKind::Int32),
                EndWidth::Int64 => matches!(column.children[0].kind, ColumnKind::Int64),
            }
        }
        _ => column.children.len() == 0,
    }
}

/// Writes the children of a column. `false` where one of them is not whole.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> forall|at: int| 0 <= at < column.children.len() ==> well(#[trigger] column.children[at]),
        out ==> final(text)@ == old(text)@ + children_text(*column, column.children.len() as int),
    decreases *column, 0int,
))]
fn put_children(text: &mut Vec<u8>, column: &ColumnTree<'_>) -> bool {
    let mut at = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(text@ =~= old(text)@ + children_text(*column, 0)) by { reveal(children_text); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= column.children.len(), text@ == old(text)@ + children_text(*column, at as int),
            forall|before: int| 0 <= before < at ==> well(#[trigger] column.children[before]),
        decreases column.children.len() - at,
    ))]
    while at < column.children.len() {
        let child = &column.children[at];
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = text@; }
        #[cfg(verus_keep_ghost)]
        proof! { assert(*child == column.children[at as int]); }
        let told = match column.kind {
            ColumnKind::Dictionary(_) => put_type(text, child),
            ColumnKind::Union { .. } => {
                text.push(octet_of(child.tag));
                #[cfg(verus_keep_ghost)]
                proof! { assert(text@ =~= before + seq![octet(child.tag)]); }
                put_field(text, child)
            }
            _ => put_field(text, child),
        };
        if !told { return false; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(text@ =~= before + child_text(column.kind, *child));
            assert(children_text(*column, at as int + 1) =~= children_text(*column, at as int) + child_text(column.kind, *child)) by {
                reveal(children_text);
            }
        }
        at += 1;
        #[cfg(verus_keep_ghost)]
        proof! { assert(text@ =~= old(text)@ + children_text(*column, at as int)); }
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == well(*column), out ==> final(text)@ == old(text)@ + type_text(*column),
    decreases *column, 1int,
))]
fn put_type(text: &mut Vec<u8>, column: &ColumnTree<'_>) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { reveal(well); }
    if !is_whole(column) { return false; }
    put_head(text, column.kind);
    if let ColumnKind::Timestamp { zoned: true, .. } = column.kind { put_named(text, column.zone); }
    if matches!(column.kind, ColumnKind::Struct | ColumnKind::Union { .. }) { put_count(text, column.children.len()); }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost mid = text@; }
    #[cfg(verus_keep_ghost)]
    proof! { assert(mid =~= old(text)@ + (head(column.kind) + zone_text(*column) + count_text(*column))); }
    let told = put_children(text, column);
    #[cfg(verus_keep_ghost)]
    proof! {
        if told {
            assert(text@ == mid + children_text(*column, column.children.len() as int));
            assert(type_text(*column) == head(column.kind) + zone_text(*column) + count_text(*column) + children_text(*column, column.children.len() as int)) by {
                reveal_with_fuel(type_text, 2);
                reveal(children_text);
            }
            assert(text@ =~= old(text)@ + type_text(*column));
        }
    }
    told
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == well(*column), out ==> final(text)@ == old(text)@ + field_text(*column),
    decreases *column, 2int,
))]
fn put_field(text: &mut Vec<u8>, column: &ColumnTree<'_>) -> bool {
    put_named(text, column.name);
    text.push(flag_of(column.nullable));
    if !put_type(text, column) { return false; }
    put_metadata(text, column);
    #[cfg(verus_keep_ghost)]
    proof! { assert(text@ =~= old(text)@ + field_text(*column)); }
    true
}

/// The text of a schema. `None` where a column has another number of children than its type.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    schema.kind is Struct ==> (out is Some <==> well(*schema)),
    out matches Some(text) ==> text@ == schema_bytes(*schema),
))]
pub fn schema_text(schema: &ColumnTree<'_>) -> Option<Vec<u8>> {
    #[cfg(verus_keep_ghost)]
    proof! { reveal(well); }
    let mut text = Vec::new();
    put_metadata(&mut text, schema);
    put_count(&mut text, schema.children.len());
    if !put_children(&mut text, schema) { return None; }
    #[cfg(verus_keep_ghost)]
    proof! { assert(text@ =~= schema_bytes(*schema)); }
    Some(text)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use std::sync::Arc;

    use arrow_schema::{DataType, Field, Schema};

    use super::*;

    fn text(fields: Vec<Field>) -> Vec<u8> { schema_text(&ColumnTree::of_schema(&Schema::new(fields)).unwrap()).unwrap() }

    /// The bytes are the ones that ids were taken from before the text had its own function.
    #[test]
    fn the_text_of_a_schema_keeps_its_bytes() {
        let zone = DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into()));
        let dictionary = DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8));
        let field = Field::new("a", zone, true).with_metadata([("k", "v")]);
        let word = |n: u64| n.to_be_bytes().to_vec();
        let expected = [
            word(0), word(2),
            word(1), b"a".to_vec(), vec![1, 13, 2, 1], word(3), b"UTC".to_vec(), word(1), word(1), b"k".to_vec(), word(1), b"v".to_vec(),
            word(1), b"b".to_vec(), vec![0, 34, 7, 24], word(0),
        ].concat();
        assert_eq!(text(vec![field, Field::new("b", dictionary, false)]), expected);
    }

    #[test]
    fn a_nested_column_and_two_flat_ones_have_two_texts() {
        let leaf = |name: &str| Field::new(name, DataType::Int64, true);
        let nested = Field::new("a", DataType::Struct(vec![leaf("b")].into()), true);
        let list = Field::new("a", DataType::List(Arc::new(leaf("b"))), true);
        assert_ne!(text(vec![nested.clone()]), text(vec![leaf("a"), leaf("b")]));
        assert_ne!(text(vec![nested]), text(vec![list]));
        assert_ne!(text(vec![Field::new("a", DataType::Decimal128(9, -2), true)]), text(vec![Field::new("a", DataType::Decimal128(9, 2), true)]));
    }
}
