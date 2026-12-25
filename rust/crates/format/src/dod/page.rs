//! One page of a timestamp stream: what of it a range read takes.
//!
//! The entry of the directory says enough of many pages: one whose timestamps are all before the range or all after it is
//! passed over, and one that lies inside is counted without its rows. The rows of any other page are taken from its codes,
//! and refused where they are not what the entry says. `verification/verus/stamp_page` mounts this file.

#![allow(unexpected_cfgs)]

use super::directory::{Entry, holds};
use crate::series_pack::{ROWS, Unpacked, rows_of, unpack};
#[cfg(verus_keep_ghost)]
use {
    super::directory::ascends,
    crate::series_pack::{coded, gap, packs, wrapped},
    rtdb_value::varint,
    vstd::prelude::*,
};

/// What a range read takes of a page.
#[allow(clippy::large_enum_variant, reason = "The rows are read where they stand and are kept nowhere.")]
pub(super) enum Taken {
    /// Every row is earlier than the range.
    Before,
    /// Every row is later.
    After,
    /// Every row is in the range, and only their number was asked for.
    Within,
    /// The rows of the page. What stands after them is no row.
    Rows([i64; ROWS]),
}

/// Why bytes are not the page of an entry.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Misread {
    Codes(Unpacked),
    /// The rows are not what the entry says of them.
    Rows,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `rows` are what `entry` says of its page.
pub(super) open spec fn agrees(rows: Seq<i64>, entry: Entry, ordered: bool) -> bool {
    &&& rows.len() > 0 && rows[0] == entry.first
    &&& forall|i: int| 0 <= i < rows.len() ==> #[trigger] rows[i] <= entry.max
    &&& exists|i: int| 0 <= i < rows.len() && #[trigger] rows[i] == entry.max
    &&& ordered ==> ascends(rows)
}

/// `stored` begins with the codes of `rows`, and `rest` follows them.
pub(super) open spec fn begins_with(stored: Seq<u8>, rows: Seq<i64>, entry: Entry, rest: Seq<u8>) -> bool {
    exists|data: Seq<u8>, codes: Seq<u64>| {
        &&& #[trigger] packs(data, codes, entry.width as int)
        &&& codes.len() == if rows.len() > 2 { rows.len() - 2 } else { 0 }
        &&& stored == data + rest
        &&& coded(rows, entry.delta, codes)
    }
}

}

/// Takes the page of `rows` rows that `entry` names. `counts` says that only the number of its rows in the range is asked
/// for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(Taken::Before) ==> forall|page: Seq<i64>, i: int|
        #[trigger] agrees(page, *entry, ordered) && 0 <= i < page.len() ==> #[trigger] page[i] < from,
    out matches Ok(Taken::After) ==> forall|page: Seq<i64>, i: int|
        #[trigger] agrees(page, *entry, ordered) && 0 <= i < page.len() ==> to < #[trigger] page[i],
    out matches Ok(Taken::Within) ==> counts && forall|page: Seq<i64>, i: int|
        #[trigger] agrees(page, *entry, ordered) && 0 <= i < page.len() ==> from <= #[trigger] page[i] <= to,
    out matches Ok(Taken::Rows(page)) ==> 0 < rows <= 128 && agrees(page@.take(rows as int), *entry, ordered)
        && begins_with((*old(input))@, page@.take(rows as int), *entry, (*final(input))@),
))]
pub(super) fn read_page<'a>(
    input: &mut &'a [u8], entry: &Entry, rows: usize, ordered: bool, from: i64, to: i64, counts: bool,
) -> Result<Taken, Misread> {
    if rows == 0 || rows > ROWS { return Err(Misread::Codes(Unpacked::Shape)); }
    let count = if rows > 2 { rows - 2 } else { 0 };
    let packed = match unpack(input, count, entry.width) {
        Ok(packed) => packed,
        Err(why) => return Err(Misread::Codes(why)),
    };
    if entry.max < from { return Ok(Taken::Before); }
    if ordered && entry.first > to { return Ok(Taken::After); }
    if counts && ordered && entry.first >= from && entry.max <= to { return Ok(Taken::Within); }
    let codes = packed.codes();
    let page = rows_of(entry.first, entry.delta, &codes, rows);
    let whole: &[i64] = &page;
    if !holds(&whole[0..rows], entry.max, ordered) { return Err(Misread::Rows); }
    #[cfg(verus_keep_ghost)]
    proof! {
        let kept = codes@.take(count as int);
        let page = page@.take(rows as int);
        assert(whole@.subrange(0, rows as int) =~= page);
        assert(packs(packed.bytes(), kept, entry.width as int));
        assert forall|k: int| 0 <= k < page.len() - 2 implies
            gap(page, k + 2) == wrapped(gap(page, k + 1) + varint::decoded_signed(#[trigger] kept[k])) by {
            assert(kept[k] == codes@[k]);
        }
        assert(coded(page, entry.delta, kept));
    }
    Ok(Taken::Rows(page))
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use crate::series_pack::{code_rows, pack};

    #[test]
    fn a_page_is_read_only_where_its_entry_leaves_a_row_open() {
        let rows = [10, 12, 15, 20];
        let (delta, codes, width) = code_rows(&rows);
        let mut stored = Vec::new();
        pack(&mut stored, &codes, rows.len() - 2, width);
        stored.push(9);
        let entry = Entry { first: 10, max: 20, offset: 0, delta, width };
        let read = |entry: &Entry, from, to, counts| {
            let mut rest = stored.as_slice();
            let taken = read_page(&mut rest, entry, rows.len(), true, from, to, counts);
            if taken.is_ok() { assert_eq!(rest, [9]); }
            taken
        };
        assert!(matches!(read(&entry, 21, 30, true), Ok(Taken::Before)));
        assert!(matches!(read(&entry, 1, 9, true), Ok(Taken::After)));
        assert!(matches!(read(&entry, 10, 20, true), Ok(Taken::Within)));
        for (from, to, counts) in [(10, 20, false), (11, 20, true), (10, 19, true)] {
            assert!(matches!(read(&entry, from, to, counts), Ok(Taken::Rows(page)) if page[..4] == rows));
        }
        let wrong = Entry { max: 21, ..entry };
        assert!(matches!(read(&wrong, 11, 20, false), Err(Misread::Rows)));
    }
}
