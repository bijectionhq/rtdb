// What a reader of a series block relies on.

use crate::column::{TimeSeriesColumn, read_plain, stored_columns_read_back};
use crate::column_store::{accepted_integers_are_canonical, integers_read_back, write_integers, written_integers};
use crate::column_values::{ends_in, integers_in, read_cells, read_integers};
use crate::int_step::followed;
use crate::varint::{bytes_u128, prepend_u128};
use vstd::prelude::*;

verus! {

/// M59. Re-encoding an accepted integer column reconstructs precisely its consumed bytes.
fn accepted_prefix_rewrites_identically(input: &[u8], rows: usize) {
    let mut rest = input;
    if let Ok(values) = read_integers(&mut rest, rows) {
        proof { accepted_integers_are_canonical(input@, rows as nat, 0); }
        assert(values@.len() == rows);
        let mut encoded = Vec::<u8>::new();
        write_integers(&mut encoded, values.as_slice());
        assert(encoded@ =~= written_integers(values@, 0));
        assert(input@ == encoded@ + rest@);
    }
}

/// M59. Every integer sequence survives a write and read next to any following bytes.
fn integer_column_leaves_its_suffix(values: &[i64], suffix: &[u8]) {
    let mut encoded = Vec::<u8>::new();
    write_integers(&mut encoded, values);
    encoded.extend_from_slice(suffix);
    proof {
        assert(encoded@ =~= written_integers(values@, 0) + suffix@);
        integers_read_back(values@, 0, suffix@);
    }
    let mut rest = encoded.as_slice();
    match read_integers(&mut rest, values.len()) {
        Ok(read) => assert(read@ == values@ && rest@ == suffix@),
        Err(_) => assert(false),
    }
}

/// COLUMN-VALUES-3: the production writer, tag codec and reader agree on every plain column.
/// Floating-point pages have their own codecs.
fn plain_columns_read_back(column: &TimeSeriesColumn)
    requires column.well(), !(*column is Float64),
{
    let rows = column.len();
    let kind = column.value_type();
    let tag = crate::value_tag::tag_of(&kind);
    let mut bytes = Vec::<u8>::new();
    let done = column.write_plain(&mut bytes);
    assert(done);
    assert(bytes@.skip(0) =~= bytes@);
    assert(column.stands_in(bytes@));
    match crate::value_tag::read_tag(tag) {
        Some(decoded) => {
            assert(decoded == kind);
            let out = read_plain(decoded, rows, bytes.as_slice());
            proof { stored_columns_read_back(*column, rows, bytes@, out); }
            assert(out matches Ok(read) && column.same_values(read));
        }
        None => { assert(false); }
    }
}

proof fn each_row_is_read(input: Seq<u8>, rows: nat, before: i64, start: u32)
    ensures
        integers_in(input, rows, before) matches Some((values, _)) ==> values.len() == rows,
        ends_in(input, rows, start) matches Some((ends, _)) ==> ends.len() == rows,
    decreases rows,
{
    reveal(integers_in);
    reveal(ends_in);
    if rows > 0 {
        if let Ok((code, rest)) = crate::varint::parse_u128(input, u128::MAX) {
            if let Some(value) = followed(before, code) { each_row_is_read(rest, (rows - 1) as nat, value, start); }
        }
        if let Ok((length, rest)) = crate::varint::parse(input, u64::MAX) {
            if start + length <= u32::MAX { each_row_is_read(rest, (rows - 1) as nat, before, (start + length) as u32); }
        }
    }
}

/// COLUMN-VALUES-1: a column that is read has a value for each row, no more and no less.
fn each_row_has_its_value(input: &[u8], rows: usize) {
    proof { each_row_is_read(input@, rows as nat, 0, 0); }
    let mut rest = input;
    if let Ok(values) = read_integers(&mut rest, rows) { assert(values@.len() == rows); }
    if let Ok(cells) = read_cells(input, rows) { assert(cells.cells().len() == rows); }
}

/// COLUMN-VALUES-2: two integers are read back from the steps that lead to them, and what follows is left as it was.
fn written_integers_read_back(
    written: &[u8], first: i64, second: i64, codes: Ghost<(u128, u128)>, after: Ghost<Seq<u8>>,
)
    requires
        followed(0, codes@.0) == Some(first), followed(first, codes@.1) == Some(second),
        written@ == bytes_u128(codes@.0) + (bytes_u128(codes@.1) + after@),
{
    let mut rest = written;
    proof {
        prepend_u128(codes@.0, bytes_u128(codes@.1) + after@, u128::MAX);
        prepend_u128(codes@.1, after@, u128::MAX);
        reveal_with_fuel(integers_in, 3);
        assert(seq![first] + (seq![second] + Seq::<i64>::empty()) =~= seq![first, second]);
    }
    match read_integers(&mut rest, 2) {
        Ok(values) => { assert(values@ == seq![first, second] && rest@ == after@); }
        Err(_) => { assert(false); }
    }
}

}
