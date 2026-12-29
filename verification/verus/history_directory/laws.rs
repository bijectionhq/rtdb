// What a reader of an entity history relies on.

use crate::directory::{
    a_laid_range_stands, check, counted, laid, laid_root, place, placed, span_at, stands_at, spanned, HistoryRange,
    HistoryRoot, ENTRY_BYTES,
};
use crate::tiling::{end_of, tiles, tiles_at, Span};
use vstd::prelude::*;

verus! {

/// Two ranges that say different things have different bytes.
proof fn bytes_name_one_range(a: HistoryRange, b: HistoryRange)
    requires laid(a) == laid(b),
    ensures a.first.0@ == b.first.0@, a.last.0@ == b.last.0@, spanned(a) == spanned(b), a.digest@ == b.digest@,
{
    a_laid_range_stands(a);
    a_laid_range_stands(b);
}

/// A root that lies in its object reads back from its bytes.
fn a_root_reads_back(root: HistoryRoot, size: i64)
    requires placed(root, size as int),
{
    proof { root.says(); }
    let directory = root.range();
    assert(directory.start == root.offset && directory.end as int == size as int);
    let bytes = root.encode();
    match HistoryRoot::read(bytes.as_slice(), size) {
        Ok(read) => {
            proof {
                crate::directory::a_laid_root_stands(read);
                crate::directory::a_laid_root_stands(root);
            }
            assert(read.offset == root.offset && read.length == root.length && read.digest@ == root.digest@);
        }
        Err(_) => { assert(false); }
    }
}

/// An entry reads back from the bytes that the writer puts behind the others.
fn a_range_reads_back(range: &HistoryRange) {
    let mut bytes: Vec<u8> = Vec::new();
    let entry = *range;
    entry.put(&mut bytes);
    proof { a_laid_range_stands(*range); }
    assert(bytes@ =~= laid(*range));
    let mut rest = bytes.as_slice();
    match HistoryRange::take(&mut rest) {
        Some(read) => {
            assert(spanned(read) == spanned(*range));
            assert(read.first.0@ == range.first.0@ && read.last.0@ == range.last.0@ && read.digest@ == range.digest@);
        }
        None => { assert(false); }
    }
}

proof fn a_range_ends_before(all: Seq<Span>, limit: int, i: int)
    requires tiles(all, limit), 0 <= i < all.len(),
    ensures all[i].offset + all[i].length <= limit,
{
    tiles_at(all, limit, i);
}

/// Every range of an accepted directory is read, and its rows lie before the directory.
fn a_range_of_a_checked_directory_lies_in_its_object(
    bytes: &[u8], magic: &[u8; 8], owner: &[u8; 32], limit: u64, index: usize,
) {
    if let Ok(count) = check(bytes, magic, owner, limit) {
        if index < count {
            assert(place(index as int) + ENTRY_BYTES <= place(count as int));
            match HistoryRange::at(bytes, index) {
                Some(range) => {
                    proof {
                        let all = crate::directory::spans(bytes@, count as int);
                        a_range_ends_before(all, limit as int, index as int);
                        assert(all[index as int] == spanned(range));
                    }
                    proof { range.says(); }
                    let rows = range.range();
                    assert(rows.end <= limit);
                }
                None => { assert(false); }
            }
        }
    }
}

}
