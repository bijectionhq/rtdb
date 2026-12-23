// What a stored series page relies on.

use crate::{bit_lanes::narrow, page_codes::{above, apart_of, code_rows, coded, exceptions_of, gap, lists, names, raised, rows_of, width_of, wrapped}};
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

}
