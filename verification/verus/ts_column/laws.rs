// A stored column and a stored block read back as they were written, and bytes that are read are the one stored form of what
// they give.

use crate::column_frame::{
    Column, ColumnFrame, flags_of, proper, read, read_column, read_mask, read_name, read_payload, read_unpacked, write_column,
    written,
};
use crate::block_frame::{
    Block, a_header_has_one_stored_form, a_stored_header_reads_back, block_in, columns_in, header_in, proper_block,
    written_block, written_columns, written_header,
};
use crate::field::{a_part_is_taken, a_take_splits, bytes16, bytes32, number16, number32, numbers_have_one_form, taken};
use vstd::prelude::*;

verus! {

/// A column that is stored in front of any bytes is read back, and those bytes are what is left.
pub proof fn a_stored_column_reads_back(column: Column, tail: Seq<u8>, rows: u32)
    requires proper(column, rows),
    ensures read(written(column, tail), rows) == Some((column, tail)),
{
    numbers_have_one_form();
    let flags = flags_of(column.validity is Some, column.unpacked is Some);
    let kind = seq![column.tag, flags];
    let name_length = bytes16(column.name.len() as u16);
    let payload_length = bytes32(column.payload.len() as u32);

    let at_payload = payload_length + (column.payload + tail);
    a_part_is_taken(payload_length, column.payload + tail);
    a_part_is_taken(column.payload, tail);
    assert(read_payload(at_payload) == Some((column.payload, tail)));

    let at_length = match column.unpacked { Some(length) => bytes32(length) + at_payload, None => at_payload };
    if let Some(length) = column.unpacked { a_part_is_taken(bytes32(length), at_payload); }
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
    numbers_have_one_form();
    if let Some((column, tail)) = read(input, rows) {
        a_take_splits(input, 2);
        let (name_length, at_name) = taken(input, 2)->0;
        a_take_splits(at_name, number16(name_length) as int);
        let (name, at_kind) = read_name(input)->0;
        assert(bytes16(number16(name_length)) == name_length);
        a_take_splits(at_kind, 2);
        let (kind, at_mask) = taken(at_kind, 2)->0;
        a_take_splits(at_mask, crate::column_frame::mask_len(rows));
        let (validity, at_length) = read_mask(kind[1], at_mask, rows)->0;
        a_take_splits(at_length, 4);
        if let Some((length, _)) = taken(at_length, 4) {
            assert(length.len() == 4 ==> bytes32(number32(length)) == length);
        }
        let (unpacked, at_payload) = read_unpacked(kind[1], at_length)->0;
        a_take_splits(at_payload, 4);
        let (payload_length, at_bytes) = taken(at_payload, 4)->0;
        assert(bytes32(number32(payload_length)) == payload_length);
        a_take_splits(at_bytes, number32(payload_length) as int);
        assert(kind[1] == flags_of(validity is Some, unpacked is Some));
        assert(seq![column.tag, flags_of(validity is Some, unpacked is Some)] =~= kind);
    }
}

/// What the writer stores the reader takes back.
fn a_written_column_is_read(frame: &ColumnFrame<'_>, rows: u32) {
    let mut out: Vec<u8> = Vec::new();
    if write_column(&mut out, frame, rows) {
        let mut input = out.as_slice();
        let again = read_column(&mut input, rows);
        proof {
            let form = written(frame.column(), Seq::empty());
            assert(Seq::<u8>::empty() + form =~= form);
            a_stored_column_reads_back(frame.column(), Seq::empty(), rows);
        }
        assert(again is Ok && again->Ok_0.column() == frame.column() && input@.len() == 0);
    }
}

proof fn stored_columns_read_back(columns: Seq<Column>, tail: Seq<u8>, rows: u32)
    requires forall|i: int| 0 <= i < columns.len() ==> proper(#[trigger] columns[i], rows),
    ensures columns_in(written_columns(columns, tail), columns.len(), rows) == Some((columns, tail)),
    decreases columns.len(),
{
    if columns.len() == 0 {
        assert(columns =~= Seq::empty());
    } else {
        let more = columns.skip(1);
        assert forall|i: int| 0 <= i < more.len() implies proper(#[trigger] more[i], rows) by {
            assert(more[i] == columns[i + 1]);
        }
        stored_columns_read_back(more, tail, rows);
        assert(proper(columns[0], rows));
        a_stored_column_reads_back(columns[0], written_columns(more, tail), rows);
        assert(seq![columns[0]] + more =~= columns);
    }
}

proof fn columns_have_one_stored_form(input: Seq<u8>, count: nat, rows: u32)
    ensures columns_in(input, count, rows) matches Some((columns, tail)) ==> {
        &&& columns.len() == count
        &&& forall|i: int| 0 <= i < columns.len() ==> proper(#[trigger] columns[i], rows)
        &&& written_columns(columns, tail) == input
    },
    decreases count,
{
    if count > 0 {
        if let Some((columns, tail)) = columns_in(input, count, rows) {
            let (first, rest) = read(input, rows)->0;
            let (more, _) = columns_in(rest, (count - 1) as nat, rows)->0;
            a_column_has_one_stored_form(input, rows);
            columns_have_one_stored_form(rest, (count - 1) as nat, rows);
            assert(columns[0] == first);
            assert(columns.skip(1) =~= more);
            assert forall|i: int| 0 <= i < columns.len() implies proper(#[trigger] columns[i], rows) by {
                if i > 0 { assert(columns[i] == more[i - 1]); }
            }
        }
    }
}

/// A block that is stored is read back.
pub proof fn a_stored_block_reads_back(block: Block)
    requires proper_block(block),
    ensures block_in(written_block(block)) == Some(block),
{
    let tail = match block.retractions { Some(bytes) => bytes, None => Seq::empty() };
    let columns = written_columns(block.columns, tail);
    a_stored_header_reads_back(block.header, block.timestamps + columns);
    a_part_is_taken(block.timestamps, columns);
    stored_columns_read_back(block.columns, tail, block.header.rows);
}

/// Bytes that are read as a block are its one stored form, and the block is one that a writer may store.
pub proof fn a_block_has_one_stored_form(input: Seq<u8>)
    ensures block_in(input) matches Some(block) ==> proper_block(block) && written_block(block) == input,
{
    if let Some(block) = block_in(input) {
        a_header_has_one_stored_form(input);
        let (header, at_timestamps) = header_in(input)->0;
        a_take_splits(at_timestamps, header.ts_len as int);
        let (_, at_columns) = taken(at_timestamps, header.ts_len as int)->0;
        columns_have_one_stored_form(at_columns, header.columns as nat, header.rows);
        let (_, rest) = columns_in(at_columns, header.columns as nat, header.rows)->0;
        if !header.retracted { assert(rest =~= Seq::empty()); }
    }
}

/// Bytes that are refused are the stored form of no block.
pub proof fn a_refused_input_stores_no_block(input: Seq<u8>, block: Block)
    requires block_in(input) is None, proper_block(block),
    ensures written_block(block) != input,
{
    a_stored_block_reads_back(block);
}

}
