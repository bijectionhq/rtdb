// A stored column and a stored block read back as they were written, and bytes that are read are the one stored form of what
// they give.

use crate::column_frame::{
    Column, ColumnFrame, packing, proper, read, read_column, read_name, read_payload, read_unpacked, write_column,
    written,
};
use crate::block_frame::{
    Block, Header, a_header_has_one_stored_form, a_stored_header_reads_back, block_in, columns_in, header_in,
    proper_block, proper_header, read_header, write_header, written_block, written_columns, written_header,
};
use crate::field::{a_part_is_taken, a_take_splits, bytes16, bytes32, number16, number32, numbers_have_one_form, taken};
use vstd::prelude::*;

verus! {

/// A column that is stored in front of any bytes is read back, and those bytes are what is left.
pub proof fn a_stored_column_reads_back(column: Column, tail: Seq<u8>)
    requires proper(column),
    ensures read(written(column, tail)) == Some((column, tail)),
{
    numbers_have_one_form();
    let packed = column.unpacked is Some;
    let kind = seq![column.tag, packing(packed)];
    let name_length = bytes16(column.name.len() as u16);
    let payload_length = bytes32(column.payload.len() as u32);

    let at_payload = payload_length + (column.payload + tail);
    a_part_is_taken(payload_length, column.payload + tail);
    a_part_is_taken(column.payload, tail);
    assert(read_payload(at_payload) == Some((column.payload, tail)));

    let at_length = match column.unpacked { Some(length) => bytes32(length) + at_payload, None => at_payload };
    if let Some(length) = column.unpacked { a_part_is_taken(bytes32(length), at_payload); }
    assert(read_unpacked(packed, at_length) == Some((column.unpacked, at_payload)));

    a_part_is_taken(kind, at_length);
    a_part_is_taken(column.name, kind + at_length);
    a_part_is_taken(name_length, column.name + (kind + at_length));
    assert(written(column, tail) == name_length + (column.name + (kind + at_length)));
    assert(read_name(written(column, tail)) == Some((column.name, kind + at_length)));
    assert(kind[0] == column.tag && kind[1] == packing(packed));
}

/// Bytes that are read as a column are the stored form of that column in front of what is left, and the column is one
/// that a block may store. So no two stored forms give the same column.
pub proof fn a_column_has_one_stored_form(input: Seq<u8>)
    ensures read(input) matches Some((column, tail)) ==> proper(column) && written(column, tail) == input,
{
    numbers_have_one_form();
    if let Some((column, tail)) = read(input) {
        a_take_splits(input, 2);
        let (name_length, at_name) = taken(input, 2)->0;
        a_take_splits(at_name, number16(name_length) as int);
        let (name, at_kind) = read_name(input)->0;
        assert(bytes16(number16(name_length)) == name_length);
        a_take_splits(at_kind, 2);
        let (kind, at_length) = taken(at_kind, 2)->0;
        a_take_splits(at_length, 4);
        if let Some((length, _)) = taken(at_length, 4) {
            assert(length.len() == 4 ==> bytes32(number32(length)) == length);
        }
        let (unpacked, at_payload) = read_unpacked(kind[1] == 1, at_length)->0;
        a_take_splits(at_payload, 4);
        let (payload_length, at_bytes) = taken(at_payload, 4)->0;
        assert(bytes32(number32(payload_length)) == payload_length);
        a_take_splits(at_bytes, number32(payload_length) as int);
        assert(kind[1] == packing(unpacked is Some));
        assert(seq![column.tag, packing(unpacked is Some)] =~= kind);
    }
}

/// What the writer stores the reader takes back.
fn a_written_column_is_read(frame: &ColumnFrame<'_>) {
    let mut out: Vec<u8> = Vec::new();
    if write_column(&mut out, frame) {
        let mut input = out.as_slice();
        let again = read_column(&mut input);
        proof {
            let form = written(frame.column(), Seq::empty());
            assert(Seq::<u8>::empty() + form =~= form);
            a_stored_column_reads_back(frame.column(), Seq::empty());
        }
        assert(again is Ok && again->Ok_0.column() == frame.column() && input@.len() == 0);
    }
}

/// Writing a copy of a borrowed header preserves every field of the original.
fn a_copied_header_reads_back(header: &Header)
    requires proper_header(*header),
{
    let copy = *header;
    let mut out: Vec<u8> = Vec::new();
    write_header(&mut out, &copy);
    let mut input = out.as_slice();
    let again = read_header(&mut input);
    proof {
        let form = written_header(copy, Seq::empty());
        assert(Seq::<u8>::empty() + form =~= form);
        a_stored_header_reads_back(copy, Seq::empty());
    }
    assert(again is Ok && again->Ok_0 == *header && input@.len() == 0);
}

proof fn stored_columns_read_back(columns: Seq<Column>, tail: Seq<u8>)
    requires forall|i: int| 0 <= i < columns.len() ==> proper(#[trigger] columns[i]),
    ensures columns_in(written_columns(columns, tail), columns.len()) == Some((columns, tail)),
    decreases columns.len(),
{
    if columns.len() == 0 {
        assert(columns =~= Seq::empty());
        assert(written_columns(columns, tail) == tail) by { reveal(written_columns); }
        assert(columns_in(tail, 0) == Some((Seq::<Column>::empty(), tail))) by { reveal(columns_in); }
    } else {
        let more = columns.skip(1);
        assert forall|i: int| 0 <= i < more.len() implies proper(#[trigger] more[i]) by {
            assert(more[i] == columns[i + 1]);
        }
        stored_columns_read_back(more, tail);
        let rest_bytes = written_columns(more, tail);
        let all_bytes = written_columns(columns, tail);
        assert(proper(columns[0]));
        assert(all_bytes == written(columns[0], rest_bytes)) by { reveal(written_columns); }
        a_stored_column_reads_back(columns[0], rest_bytes);
        assert(columns_in(all_bytes, columns.len()) == Some((seq![columns[0]] + more, tail))) by {
            reveal(columns_in);
        }
        assert(seq![columns[0]] + more =~= columns);
    }
}

proof fn columns_have_one_stored_form(input: Seq<u8>, count: nat)
    ensures columns_in(input, count) matches Some((columns, tail)) ==> {
        &&& columns.len() == count
        &&& forall|i: int| 0 <= i < columns.len() ==> proper(#[trigger] columns[i])
        &&& written_columns(columns, tail) == input
    },
    decreases count,
{
    reveal(columns_in);
    if count == 0 {
        assert(written_columns(Seq::empty(), input) == input) by { reveal(written_columns); }
    } else {
        if let Some((columns, tail)) = columns_in(input, count) {
            let (first, rest) = read(input)->0;
            let (more, _) = columns_in(rest, (count - 1) as nat)->0;
            a_column_has_one_stored_form(input);
            columns_have_one_stored_form(rest, (count - 1) as nat);
            assert(columns[0] == first);
            assert(columns.skip(1) =~= more);
            assert forall|i: int| 0 <= i < columns.len() implies proper(#[trigger] columns[i]) by {
                if i > 0 { assert(columns[i] == more[i - 1]); }
            }
            assert(written_columns(columns, tail) == input) by { reveal(written_columns); }
        }
    }
}

/// A block that is stored is read back.
pub proof fn a_stored_block_reads_back(block: Block)
    requires proper_block(block),
    ensures block_in(written_block(block)) == Some(block),
{
    let columns = written_columns(block.columns, Seq::empty());
    a_stored_header_reads_back(block.header, block.timestamps + columns);
    a_part_is_taken(block.timestamps, columns);
    stored_columns_read_back(block.columns, Seq::empty());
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
        columns_have_one_stored_form(at_columns, header.columns as nat);
        let (_, rest) = columns_in(at_columns, header.columns as nat)->0;
        assert(rest =~= Seq::empty());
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
