//! One page of a timestamp stream: its rows, as its codes give them.
//!
//! They are refused where they are not what the entry of the directory says of them. `verification/verus/stamp_page` mounts
//! this file.

#![allow(unexpected_cfgs)]

use super::directory::{Entry, holds};
use crate::series_pack::{ROWS, Unpacked, code_rows, pack, rows_of, unpack};
#[cfg(verus_keep_ghost)]
use {
    super::directory::ascends,
    crate::series_pack::{a_page_has_one_reading, all_narrow, coded, gap, one_reading_of_codes, packs, wrapped},
    rtdb_storage_encoding::field,
    rtdb_scalar::{varint, word_bits::narrow},
    vstd::prelude::*,
};

/// Why bytes are not the page of an entry.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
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

/// Exactly the codes needed after the first row and first step fit in the stored width.
pub(super) open spec fn stores(data: Seq<u8>, rows: Seq<i64>, entry: Entry, codes: Seq<u64>) -> bool {
    &&& 1 <= rows.len() <= 128 && entry.width <= 64
    &&& agrees(rows, entry, false)
    &&& codes.len() == if rows.len() > 2 { rows.len() - 2 } else { 0 }
    &&& coded(rows, entry.delta, codes)
    &&& all_narrow(codes, entry.width as int)
    &&& packs(data, codes, entry.width as int)
}

pub(super) open spec fn written(input: Seq<u8>, rows: Seq<i64>, entry: Entry, tail: Seq<u8>) -> bool {
    &&& 1 <= rows.len() <= 128 && entry.width <= 64
    &&& agrees(rows, entry, false)
    &&& exists|data: Seq<u8>, codes: Seq<u64>|
        #[trigger] stores(data, rows, entry, codes) && input == data + tail
}

/// Equal counts and widths fix the byte boundary, even when the page has no codes.
proof fn read_written(
    expected: Seq<i64>, entry: Entry, tail: Seq<u8>, data: Seq<u8>, rest: Seq<u8>, rows: Seq<i64>, codes: Seq<u64>,
)
    requires
        written(data + rest, expected, entry, tail),
        expected.len() == rows.len(), rows[0] == entry.first,
        codes.len() == if rows.len() > 2 { rows.len() - 2 } else { 0 },
        coded(rows, entry.delta, codes), all_narrow(codes, entry.width as int), packs(data, codes, entry.width as int),
    ensures rows == expected, rest == tail,
{
    let (bytes, original) = choose|bytes: Seq<u8>, original: Seq<u64>|
        #[trigger] stores(bytes, expected, entry, original) && data + rest == bytes + tail;
    assert(codes.len() == original.len() && data.len() == bytes.len());
    field::a_part_is_taken(data, rest);
    field::a_part_is_taken(bytes, tail);
    assert(data == bytes && rest == tail);
    one_reading_of_codes(data, codes, original, entry.width as int);
    assert forall|i: int| 0 <= i < rows.len() implies rows[i] == expected[i] by {
        a_page_has_one_reading(rows, expected, entry.delta, codes, i);
    }
    assert(rows =~= expected);
}

}

/// One byte-aligned page. Its entry points just past all the preceding codes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 1 <= rows@.len() <= 128,
    ensures
        out.offset == old(data)@.len(),
        rows@.len() == 1 ==> out.delta == 0 && out.first == out.max,
        rows@.len() <= 2 ==> out.width == 0,
        out.first == rows@[0], agrees(rows@, out, false),
        old(data)@.len() <= final(data)@.len(),
        final(data)@.take(old(data)@.len() as int) == old(data)@,
        exists|codes: Seq<u64>| #[trigger] stores(final(data)@.skip(old(data)@.len() as int), rows@, out, codes),
))]
pub(super) fn write_page(data: &mut Vec<u8>, rows: &[i64]) -> Entry {
    let (delta, codes, width) = code_rows(rows);
    let mut peak = 0usize;
    let mut next = 1usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            peak < next <= rows@.len() <= 128,
            forall|i: int| 0 <= i < next ==> #[trigger] rows@[i] <= rows@[peak as int],
        decreases rows@.len() - next,
    ))]
    while next < rows.len() {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost previous = peak; }
        if rows[next] > rows[peak] { peak = next; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 <= i < next + 1 implies #[trigger] rows@[i] <= rows@[peak as int] by {
                if i < next { assert(rows@[i] <= rows@[previous as int]); }
            }
        }
        next += 1;
    }
    let entry = Entry { first: rows[0], max: rows[peak], offset: data.len() as u64, delta, width };
    let count = rows.len().saturating_sub(2);
    pack(data, &codes, count, width);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(rows@[peak as int] == entry.max);
        assert(agrees(rows@, entry, false));
        let kept = codes@.take(count as int);
        assert forall|k: int| 0 <= k < kept.len() implies narrow(#[trigger] kept[k], width as int) by {
            assert(kept[k] == codes@[k]);
        }
        assert forall|k: int| 0 <= k < rows@.len() - 2 implies
            gap(rows@, k + 2) == wrapped(gap(rows@, k + 1) + varint::decoded_signed(#[trigger] kept[k])) by {
            assert(kept[k] == codes@[k]);
        }
        assert(stores(data@.skip(old(data)@.len() as int), rows@, entry, kept));
    }
    entry
}

/// The page of `rows` rows that `entry` names. What stands after them is no row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(page) ==> 0 < rows <= 128 && agrees(page@.take(rows as int), *entry, ordered)
        && begins_with((*old(input))@, page@.take(rows as int), *entry, (*final(input))@),
    forall|wanted: Seq<i64>, tail: Seq<u8>| wanted.len() == rows
        && #[trigger] written((*old(input))@, wanted, *entry, tail) && (ordered ==> ascends(wanted))
        ==> (out matches Ok(decoded) && decoded@.take(rows as int) == wanted && (*final(input))@ == tail),
))]
pub(super) fn read_page<'a>(input: &mut &'a [u8], entry: &Entry, rows: usize, ordered: bool) -> Result<[i64; ROWS], Misread> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost stream = (*input)@; }
    if rows == 0 || rows > ROWS { return Err(Misread::Codes(Unpacked::Shape)); }
    let count = if rows > 2 { rows - 2 } else { 0 };
    let packed = match unpack(input, count, entry.width) {
        Ok(packed) => packed,
        Err(why) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|wanted: Seq<i64>, tail: Seq<u8>| wanted.len() == rows
                    && #[trigger] written(stream, wanted, *entry, tail) implies false by {
                    let (data, original) = choose|data: Seq<u8>, original: Seq<u64>|
                        #[trigger] stores(data, wanted, *entry, original) && stream == data + tail;
                    assert(original.len() == count && packs(data, original, entry.width as int));
                    assert(stream != data + tail);
                }
            }
            return Err(Misread::Codes(why));
        }
    };
    let codes = packed.codes();
    let page = rows_of(entry.first, entry.delta, &codes, rows);
    let whole: &[i64] = &page;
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
        assert forall|k: int| 0 <= k < kept.len() implies narrow(#[trigger] kept[k], entry.width as int) by {
            assert(kept[k] == codes@[k]);
        }
        assert forall|wanted: Seq<i64>, tail: Seq<u8>| wanted.len() == rows
            && #[trigger] written(stream, wanted, *entry, tail) implies
            page == wanted && (*input)@ == tail && agrees(page, *entry, false) by {
            assert(stream == packed.bytes() + (*input)@);
            assert(page[0] == entry.first);
            read_written(wanted, *entry, tail, packed.bytes(), (*input)@, page, kept);
        }
    }
    if !holds(&whole[0..rows], entry.max, ordered) { return Err(Misread::Rows); }
    Ok(page)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn writing_a_page_preserves_the_byte_cursor_at_both_ends() {
        let rows = [i64::MAX, i64::MIN, 0, i64::MAX, -7];
        for n in 1..=rows.len() {
            let mut data = vec![0x1b, 0xaa];
            let entry = write_page(&mut data, &rows[..n]);
            assert_eq!(entry.offset, 2);
            assert_eq!(&data[..2], &[0x1b, 0xaa]);
            assert_eq!((entry.first, entry.max), (i64::MAX, i64::MAX));
            if n <= 2 { assert_eq!((entry.width, data.len()), (0, 2)); }
            data.extend_from_slice(&[0x91, 0x92]);
            let mut input = &data[entry.offset as usize..];
            let decoded = read_page(&mut input, &entry, n, false).unwrap();
            assert_eq!(&decoded[..n], &rows[..n]);
            assert_eq!(input, &[0x91, 0x92]);
        }
    }

    #[test]
    fn a_page_is_read_only_where_its_rows_are_what_its_entry_says() {
        let rows = [10, 12, 15, 20];
        let (delta, codes, width) = code_rows(&rows);
        let mut stored = Vec::new();
        pack(&mut stored, &codes, rows.len() - 2, width);
        stored.push(9);
        let entry = Entry { first: 10, max: 20, offset: 0, delta, width };
        let read = |entry: &Entry| {
            let mut rest = stored.as_slice();
            let page = read_page(&mut rest, entry, rows.len(), true);
            if page.is_ok() { assert_eq!(rest, [9]); }
            page.map(|page| page[..4] == rows)
        };
        assert_eq!(read(&entry), Ok(true));
        let wrong = Entry { max: 21, ..entry };
        assert_eq!(read(&wrong), Err(Misread::Rows));
    }
}
