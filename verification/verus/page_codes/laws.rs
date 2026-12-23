// What a stored series page relies on.

use crate::{bit_lanes::narrow, page_codes::{above, apart_of, code_rows, coded, exceptions_of, gap, lists, names, raised, rows_of, width_of, wrapped}};
use crate::{code_frame::{all_narrow, one_form_of_codes, one_reading_of_codes, pack, packs, unpack}, field};
use vstd::prelude::*;

verus! {

proof fn one_row_follows(before: i64, a: i64, b: i64)
    requires wrapped(a - before) == wrapped(b - before),
    ensures a == b,
{}

/// Two pages with the same first row, step and codes have the same rows.
proof fn a_page_has_one_reading(a: Seq<i64>, b: Seq<i64>, delta: i64, codes: Seq<u64>, at: int)
    requires a.len() == b.len(), 0 <= at < a.len(), a[0] == b[0], coded(a, delta, codes), coded(b, delta, codes),
    ensures a[at] == b[at], at >= 1 ==> gap(a, at) == gap(b, at),
    decreases at,
{
    if at >= 1 {
        a_page_has_one_reading(a, b, delta, codes, at - 1);
        if at >= 2 {
            let k = at - 2;
            assert(codes[k] == codes[k]);
            assert(gap(a, k + 2) == gap(b, k + 2));
        }
        one_row_follows(a[at - 1], a[at], b[at]);
    }
}

fn a_page_reads_back(rows: &[i64])
    requires 1 <= rows@.len() <= 128,
{
    let (delta, codes, _width) = code_rows(rows);
    let read = rows_of(rows[0], delta, &codes, rows.len());
    proof {
        let page = read@.take(rows@.len() as int);
        assert forall|at: int| 0 <= at < page.len() implies page[at] == rows@[at] by {
            a_page_has_one_reading(page, rows@, delta, codes@, at);
        }
        assert(page =~= rows@);
    }
}

/// One list says of each row whether it is stored apart, and with which bits.
proof fn a_list_has_one_reading(listed: Seq<(usize, u64)>, a: Seq<Option<u64>>, b: Seq<Option<u64>>, count: int)
    requires a.len() == b.len(), lists(listed, a, count), lists(listed, b, count),
    ensures a == b,
{
    assert forall|row: int| 0 <= row < a.len() implies a[row] == b[row] by {
        if a[row] is Some || b[row] is Some {
            assert(names(listed, row));
            let i = choose|i: int| 0 <= i < listed.len() && (#[trigger] listed[i]).0 == row;
            assert(a[listed[i].0 as int] == Some(listed[i].1) && b[listed[i].0 as int] == Some(listed[i].1));
        }
    }
    assert(a =~= b);
}

fn the_rows_stored_apart_read_back(apart: &[Option<u64>; 128], count: usize)
    requires count <= 128, forall|row: int| count <= row < 128 ==> (#[trigger] apart@[row]) is None,
{
    let listed = exceptions_of(apart, count);
    let read = apart_of(listed.as_slice(), count);
    assert(read is Some);
    proof { a_list_has_one_reading(listed@, read->Some_0@, apart@, count as int); }
    assert(read->Some_0@ == apart@);
}

fn a_frame_reads_back(low: i64, high: i64, value: i64)
    requires low <= value <= high,
{
    let code = above(low, value);
    let width = width_of(above(low, high));
    assert(narrow(code, width as int));
    let read = raised(low, code);
    assert(read == Some(value));
}

/// Codes that fit their width read back, and the bytes behind them are left.
fn packed_codes_read_back(codes: &[u64; 128], count: usize, width: u8, tail: &[u8])
    requires count <= 128, width <= 64, all_narrow(codes@.take(count as int), width as int),
{
    let mut bytes: Vec<u8> = Vec::new();
    pack(&mut bytes, codes, count, width);
    let ghost page = codes@.take(count as int);
    let ghost data = bytes@;
    field::put(&mut bytes, tail);
    let mut input: &[u8] = bytes.as_slice();
    let read = unpack(&mut input, count, width);
    proof {
        assert(data.skip(0) =~= data);
        assert(packs(data, page, width as int) && bytes@ == data + tail@);
        assert(read is Ok);
    }
    if let Ok(packed) = read {
        let again = packed.codes();
        proof {
            let first = packed.bytes();
            assert(first.len() == data.len());
            assert(first =~= bytes@.take(first.len() as int) && data =~= bytes@.take(data.len() as int));
            assert(input@ =~= bytes@.skip(first.len() as int) && tail@ =~= bytes@.skip(data.len() as int));
            assert(all_narrow(again@.take(count as int), width as int));
            one_reading_of_codes(data, again@.take(count as int), page, width as int);
            assert(again@.take(count as int) == page && input@ == tail@);
        }
    }
}

/// Bytes that are read are the bytes that a writer makes of the codes that were read.
fn codes_have_one_stored_form(input: &[u8], count: usize, width: u8)
    requires count <= 128, width <= 64,
{
    let mut rest: &[u8] = input;
    if let Ok(packed) = unpack(&mut rest, count, width) {
        let codes = packed.codes();
        let mut bytes: Vec<u8> = Vec::new();
        pack(&mut bytes, &codes, count, width);
        proof {
            assert(bytes@.skip(0) =~= bytes@);
            one_form_of_codes(bytes@, packed.bytes(), codes@.take(count as int), width as int);
        }
        assert(input@ == bytes@ + rest@);
    }
}

/// Bytes that are refused do not begin with the form of any codes.
fn a_refused_input_stores_no_codes(input: &[u8], codes: &[u64; 128], count: usize, width: u8, tail: Ghost<Seq<u8>>)
    requires count <= 128, width <= 64,
{
    let mut rest: &[u8] = input;
    let mut bytes: Vec<u8> = Vec::new();
    pack(&mut bytes, codes, count, width);
    proof { assert(bytes@.skip(0) =~= bytes@); }
    if unpack(&mut rest, count, width).is_err() {
        assert(packs(bytes@, codes@.take(count as int), width as int));
        assert(input@ != bytes@ + tail@);
    }
}

}
