// A stored column reads back as it was written, and bytes that are read are the one stored form of their column.

use crate::column_frame::{
    Column, flags_of, proper, read, read_mask, read_name, read_payload, read_unpacked, written,
};
use crate::field::taken;
use vstd::bytes::*;
use vstd::prelude::*;

verus! {

proof fn a_part_is_taken(part: Seq<u8>, rest: Seq<u8>)
    ensures taken(part + rest, part.len() as int) == Some((part, rest)),
{
    assert((part + rest).take(part.len() as int) =~= part);
    assert((part + rest).skip(part.len() as int) =~= rest);
}

proof fn a_take_splits(input: Seq<u8>, width: int)
    ensures taken(input, width) matches Some((part, rest)) ==> part + rest == input && part.len() == width,
{
    if 0 <= width <= input.len() { assert(input.take(width) + input.skip(width) =~= input); }
}

/// A column that is stored in front of any bytes is read back, and those bytes are what is left.
pub proof fn a_stored_column_reads_back(column: Column, tail: Seq<u8>, rows: u32)
    requires proper(column, rows),
    ensures read(written(column, tail), rows) == Some((column, tail)),
{
    lemma_auto_spec_u16_to_from_le_bytes();
    lemma_auto_spec_u32_to_from_le_bytes();
    let flags = flags_of(column.validity is Some, column.unpacked is Some);
    let kind = seq![column.tag, flags];
    let name_length = spec_u16_to_le_bytes(column.name.len() as u16);
    let payload_length = spec_u32_to_le_bytes(column.payload.len() as u32);

    let at_payload = payload_length + (column.payload + tail);
    a_part_is_taken(payload_length, column.payload + tail);
    a_part_is_taken(column.payload, tail);
    assert(read_payload(at_payload) == Some((column.payload, tail)));

    let at_length = match column.unpacked { Some(length) => spec_u32_to_le_bytes(length) + at_payload, None => at_payload };
    if let Some(length) = column.unpacked { a_part_is_taken(spec_u32_to_le_bytes(length), at_payload); }
    assert(read_unpacked(flags, at_length) == Some((column.unpacked, at_payload)));

    let at_mask = match column.validity { Some(mask) => mask + at_length, None => at_length };
    if let Some(mask) = column.validity { a_part_is_taken(mask, at_length); }
    assert(read_mask(flags, at_mask, rows) == Some((column.validity, at_length)));

    a_part_is_taken(kind, at_mask);
    a_part_is_taken(column.name, kind + at_mask);
    a_part_is_taken(name_length, column.name + (kind + at_mask));
    assert(written(column, tail) == name_length + (column.name + (kind + at_mask)));
    assert(read_name(written(column, tail)) == Some((column.name, kind + at_mask)));
    assert(kind[0] == column.tag && kind[1] == flags);
}

/// Bytes that are read as a column are the stored form of that column in front of what is left, and the column is one
/// that a block may store. So no two stored forms give the same column.
pub proof fn a_column_has_one_stored_form(input: Seq<u8>, rows: u32)
    ensures read(input, rows) matches Some((column, tail)) ==> proper(column, rows) && written(column, tail) == input,
{
    lemma_auto_spec_u16_to_from_le_bytes();
    lemma_auto_spec_u32_to_from_le_bytes();
    if let Some((column, tail)) = read(input, rows) {
        a_take_splits(input, 2);
        let (name_length, at_name) = taken(input, 2)->0;
        a_take_splits(at_name, spec_u16_from_le_bytes(name_length) as int);
        let (name, at_kind) = read_name(input)->0;
        assert(spec_u16_to_le_bytes(spec_u16_from_le_bytes(name_length)) == name_length);
        a_take_splits(at_kind, 2);
        let (kind, at_mask) = taken(at_kind, 2)->0;
        a_take_splits(at_mask, crate::column_frame::mask_len(rows));
        let (validity, at_length) = read_mask(kind[1], at_mask, rows)->0;
        a_take_splits(at_length, 4);
        if let Some((length, _)) = taken(at_length, 4) {
            assert(length.len() == 4 ==> spec_u32_to_le_bytes(spec_u32_from_le_bytes(length)) == length);
        }
        let (unpacked, at_payload) = read_unpacked(kind[1], at_length)->0;
        a_take_splits(at_payload, 4);
        let (payload_length, at_bytes) = taken(at_payload, 4)->0;
        assert(spec_u32_to_le_bytes(spec_u32_from_le_bytes(payload_length)) == payload_length);
        a_take_splits(at_bytes, spec_u32_from_le_bytes(payload_length) as int);
        assert(kind[1] == flags_of(validity is Some, unpacked is Some));
        assert(seq![column.tag, flags_of(validity is Some, unpacked is Some)] =~= kind);
    }
}

}
