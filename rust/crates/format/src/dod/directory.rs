//! Whether the directory of a timestamp stream says what its pages hold.
//!
//! The directory gives each page its first and its greatest timestamp, so a wrong entry would join pages out of order or
//! leave rows out. The stream states in one byte whether it is ordered, then come the entries of 33 bytes, little-endian, and
//! behind them the codes. A directory has one stored form. The Verus area `dod_directory` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::field;
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::field::{each_has, joined};
#[cfg(verus_keep_ghost)]
use vstd::{bytes::*, prelude::*};

/// Three timestamps and an offset in eight bytes each, and the width in one.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const ENTRY: usize = 33;

pub const ROWS: usize = 128;

/// What the directory says of one page.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Entry {
    pub first: i64,
    pub max: i64,
    /// Where the codes of the page start in the data.
    pub offset: u64,
    pub delta: i64,
    pub width: u8,
}

/// Why bytes are no directory.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Misread {
    /// The first byte does not say whether the stream is ordered.
    Order,
    Truncated,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn entry_bytes(entry: Entry) -> Seq<u8> {
    let at_delta = spec_u64_to_le_bytes(entry.delta as u64) + seq![entry.width];
    spec_u64_to_le_bytes(entry.first as u64)
        + (spec_u64_to_le_bytes(entry.max as u64) + (spec_u64_to_le_bytes(entry.offset) + at_delta))
}

pub open spec fn parts(entries: Seq<Entry>) -> Seq<Seq<u8>> { Seq::new(entries.len(), |i: int| entry_bytes(entries[i])) }

pub open spec fn laid_out(entries: Seq<Entry>) -> Seq<u8> { joined(parts(entries)) }

/// The stored form of a directory in front of the codes in `data`.
pub open spec fn stored(ordered: bool, entries: Seq<Entry>, data: Seq<u8>) -> Seq<u8> {
    seq![if ordered { 1u8 } else { 0u8 }] + (laid_out(entries) + data)
}

proof fn laid_out_length(entries: Seq<Entry>)
    ensures each_has(parts(entries), 33), laid_out(entries).len() == 33 * entries.len(),
{
    lemma_auto_spec_u64_to_from_le_bytes();
    assert forall|i: int| 0 <= i < entries.len() implies (#[trigger] parts(entries)[i]).len() == 33 by {
        assert(parts(entries)[i] == entry_bytes(entries[i]));
    }
    field::joined_length(parts(entries), 33);
}

/// An entry is known by its bytes.
proof fn same_entry(a: Entry, b: Entry)
    requires entry_bytes(a) == entry_bytes(b),
    ensures a == b,
{
    lemma_auto_spec_u64_to_from_le_bytes();
    let (first, max, delta) = (a.first, a.max, a.delta);
    assert((first as u64) as i64 == first && (max as u64) as i64 == max && (delta as u64) as i64 == delta) by (bit_vector);
    let (first, max, delta) = (b.first, b.max, b.delta);
    assert((first as u64) as i64 == first && (max as u64) as i64 == max && (delta as u64) as i64 == delta) by (bit_vector);
    let (x, y) = (entry_bytes(a), entry_bytes(b));
    assert(spec_u64_to_le_bytes(a.first as u64) =~= x.subrange(0, 8));
    assert(spec_u64_to_le_bytes(b.first as u64) =~= y.subrange(0, 8));
    assert(spec_u64_to_le_bytes(a.max as u64) =~= x.subrange(8, 16));
    assert(spec_u64_to_le_bytes(b.max as u64) =~= y.subrange(8, 16));
    assert(spec_u64_to_le_bytes(a.offset) =~= x.subrange(16, 24));
    assert(spec_u64_to_le_bytes(b.offset) =~= y.subrange(16, 24));
    assert(spec_u64_to_le_bytes(a.delta as u64) =~= x.subrange(24, 32));
    assert(spec_u64_to_le_bytes(b.delta as u64) =~= y.subrange(24, 32));
    assert(x[32] == a.width && y[32] == b.width);
    assert(a.first as u64 == b.first as u64 && a.max as u64 == b.max as u64 && a.delta as u64 == b.delta as u64) by {
        assert(spec_u64_from_le_bytes(spec_u64_to_le_bytes(a.first as u64)) == a.first as u64);
        assert(spec_u64_from_le_bytes(spec_u64_to_le_bytes(b.first as u64)) == b.first as u64);
        assert(spec_u64_from_le_bytes(spec_u64_to_le_bytes(a.max as u64)) == a.max as u64);
        assert(spec_u64_from_le_bytes(spec_u64_to_le_bytes(b.max as u64)) == b.max as u64);
        assert(spec_u64_from_le_bytes(spec_u64_to_le_bytes(a.delta as u64)) == a.delta as u64);
        assert(spec_u64_from_le_bytes(spec_u64_to_le_bytes(b.delta as u64)) == b.delta as u64);
    }
    assert(spec_u64_from_le_bytes(spec_u64_to_le_bytes(a.offset)) == a.offset);
    assert(spec_u64_from_le_bytes(spec_u64_to_le_bytes(b.offset)) == b.offset);
}

/// Bytes hold one directory of so many entries.
pub proof fn one_reading(a: (bool, Seq<Entry>, Seq<u8>), b: (bool, Seq<Entry>, Seq<u8>))
    requires a.1.len() == b.1.len(), stored(a.0, a.1, a.2) == stored(b.0, b.1, b.2),
    ensures a == b,
{
    let (x, y) = (stored(a.0, a.1, a.2), stored(b.0, b.1, b.2));
    assert(x[0] == if a.0 { 1u8 } else { 0u8 });
    assert(y[0] == if b.0 { 1u8 } else { 0u8 });
    assert(laid_out(a.1) + a.2 =~= x.skip(1));
    assert(laid_out(b.1) + b.2 =~= y.skip(1));
    laid_out_length(a.1);
    laid_out_length(b.1);
    field::a_part_is_taken(laid_out(a.1), a.2);
    field::a_part_is_taken(laid_out(b.1), b.2);
    field::same_entries(parts(a.1), parts(b.1), 33);
    assert forall|i: int| 0 <= i < a.1.len() implies a.1[i] == b.1[i] by {
        assert(parts(a.1)[i] == entry_bytes(a.1[i]) && parts(b.1)[i] == entry_bytes(b.1[i]));
        same_entry(a.1[i], b.1[i]);
    }
    assert(a.1 =~= b.1);
}

/// The next entry stands behind those before it.
proof fn one_more_entry(entries: Seq<Entry>, next: Entry)
    ensures laid_out(entries.push(next)) == laid_out(entries) + entry_bytes(next),
{
    field::one_more_entry(parts(entries), entry_bytes(next));
    assert(parts(entries.push(next)) =~= parts(entries).push(entry_bytes(next)));
}

pub open spec fn ascends(timestamps: Seq<i64>) -> bool {
    forall|i: int, j: int| 0 <= i <= j < timestamps.len() ==> #[trigger] timestamps[i] <= #[trigger] timestamps[j]
}

/// How many rows stand in page `index` of a stream of `count`.
pub open spec fn share(count: int, index: int) -> int {
    if count - index * 128 < 128 { count - index * 128 } else { 128 }
}

}

/// Only a stream read without enclosing block bounds can be unordered.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (ordered || outer is None)))]
pub fn accepts_order(ordered: bool, outer: Option<(usize, i64, i64)>) -> bool {
    ordered || outer.is_none()
}

/// All code bytes must be consumed. A bounded read also checks the directory against the block.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (remaining == 0 && match outer {
        None => true,
        Some(bounds) => bounds == (count, first, match last { None => 0i64, Some(end) => end }),
    }),
))]
pub fn covers_extent(remaining: usize, outer: Option<(usize, i64, i64)>, count: usize, first: i64, last: Option<i64>) -> bool {
    remaining == 0 && match outer {
        None => true,
        Some((rows, low, high)) => count == rows && first == low && high == match last { Some(end) => end, None => 0 },
    }
}

/// Takes the next entry. `None` where fewer bytes are left than it needs.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(entry) ==> (*old(input))@ == entry_bytes(entry) + (*final(input))@
        && (*old(input))@.len() == 33 + (*final(input))@.len(),
    out is None ==> (*old(input))@.len() < 33,
))]
fn read_entry<'a>(input: &mut &'a [u8]) -> Option<Entry> {
    let mut rest: &'a [u8] = *input;
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost whole = rest@; }
    let first = match field::u64_le(&mut rest) { Some(first) => first, None => return None };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost at_max = rest@; }
    let max = match field::u64_le(&mut rest) { Some(max) => max, None => return None };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost at_offset = rest@; }
    let offset = match field::u64_le(&mut rest) { Some(offset) => offset, None => return None };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost at_delta = rest@; }
    let delta = match field::u64_le(&mut rest) { Some(delta) => delta, None => return None };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost at_width = rest@; }
    let width = match field::array::<1>(&mut rest) { Some(width) => width[0], None => return None };
    let entry = Entry { first: first as i64, max: max as i64, offset, delta: delta as i64, width };
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_auto_spec_u64_to_from_le_bytes();
        assert((first as i64) as u64 == first && (max as i64) as u64 == max && (delta as i64) as u64 == delta) by (bit_vector);
        field::a_take_splits(whole, 8);
        field::a_take_splits(at_max, 8);
        field::a_take_splits(at_offset, 8);
        field::a_take_splits(at_delta, 8);
        field::a_take_splits(at_width, 1);
        assert(spec_u64_to_le_bytes(spec_u64_from_le_bytes(whole.take(8))) == whole.take(8));
        assert(spec_u64_to_le_bytes(spec_u64_from_le_bytes(at_max.take(8))) == at_max.take(8));
        assert(spec_u64_to_le_bytes(spec_u64_from_le_bytes(at_offset.take(8))) == at_offset.take(8));
        assert(spec_u64_to_le_bytes(spec_u64_from_le_bytes(at_delta.take(8))) == at_delta.take(8));
        assert(at_width.take(1) =~= seq![width]);
        assert(entry_bytes(entry) + rest@ =~= whole);
    }
    *input = rest;
    Some(entry)
}

/// The directory of `pages` entries that `input` begins with, whether its stream is ordered, and the codes behind it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok((ordered, entries, data)) ==> entries@.len() == pages && input@ == stored(ordered, entries@, data@),
    out is Err ==> forall|ordered: bool, entries: Seq<Entry>, data: Seq<u8>|
        entries.len() == pages ==> input@ != #[trigger] stored(ordered, entries, data),
))]
pub fn read_directory<'a>(input: &'a [u8], pages: usize) -> Result<(bool, Vec<Entry>, &'a [u8]), Misread> {
    let mut rest: &'a [u8] = input;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|ordered: bool, entries: Seq<Entry>, data: Seq<u8>|
            entries.len() == pages && input@ == #[trigger] stored(ordered, entries, data) implies
            input@.len() >= 1 + 33 * pages && input@[0] <= 1 by {
            laid_out_length(entries);
        }
        field::a_take_splits(input@, 1);
    }
    let order = match field::array::<1>(&mut rest) {
        Some(order) => order[0],
        None => return Err(Misread::Truncated),
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(order == input@.take(1)[0]);
        assert(input@.take(1) =~= seq![order]);
    }
    if order > 1 { return Err(Misread::Order); }
    if rest.len() / ENTRY < pages { return Err(Misread::Truncated); }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost body = rest@; }
    let mut entries: Vec<Entry> = Vec::with_capacity(pages);
    #[cfg(verus_keep_ghost)]
    proof! { assert(laid_out(entries@) + rest@ =~= body); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            entries@.len() <= pages,
            rest@.len() >= 33 * (pages - entries@.len()),
            laid_out(entries@) + rest@ == body,
        decreases pages - entries@.len(),
    ))]
    while entries.len() < pages {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = entries@;
            let ghost ahead = rest@;
        }
        let entry = match read_entry(&mut rest) {
            Some(entry) => entry,
            None => return Err(Misread::Truncated),
        };
        entries.push(entry);
        #[cfg(verus_keep_ghost)]
        proof! {
            one_more_entry(before, entry);
            assert(laid_out(entries@) + rest@ =~= laid_out(before) + ahead);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(input@ == stored(order == 1, entries@, rest@)); }
    Ok((order == 1, entries, rest))
}

/// Writes a directory and the codes in `data` behind what `out` holds.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(out)@ == old(out)@ + stored(ordered, entries@, data@)))]
pub fn write_directory(out: &mut Vec<u8>, ordered: bool, entries: &[Entry], data: &[u8]) {
    field::put(out, &[if ordered { 1u8 } else { 0u8 }]);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost front = out@; }
    let mut at = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(front =~= old(out)@ + seq![if ordered { 1u8 } else { 0u8 }]);
        assert(out@ =~= front + laid_out(entries@.take(0)));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= entries@.len(), out@ == front + laid_out(entries@.take(at as int)),
        decreases entries@.len() - at,
    ))]
    while at < entries.len() {
        let entry = entries[at];
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = out@; }
        field::put_u64(out, entry.first as u64);
        field::put_u64(out, entry.max as u64);
        field::put_u64(out, entry.offset);
        field::put_u64(out, entry.delta as u64);
        field::put(out, &[entry.width]);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(out@ =~= before + entry_bytes(entry));
            let written = entries@.take(at as int);
            one_more_entry(written, entry);
            assert(entries@.take(at + 1) =~= written.push(entry));
            assert(out@ =~= front + laid_out(entries@.take(at + 1)));
        }
        at += 1;
    }
    field::put(out, data);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(entries@.take(at as int) =~= entries@);
        assert(out@ =~= old(out)@ + stored(ordered, entries@, data@));
    }
}

/// How many rows stand in page `index` of a stream of `count`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index * 128 < count,
    ensures out == share(count as int, index as int), 0 < out <= 128,
))]
pub fn rows_at(count: usize, index: usize) -> usize {
    let left = count - index * ROWS;
    if left < ROWS { left } else { ROWS }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Entry {
    /// Whether this entry can stand for a page of `rows` rows whose codes start at `at`, behind a page whose greatest
    /// timestamp is `before`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == {
            &&& self.first <= self.max
            &&& self.offset == at
            &&& ordered ==> (before matches Some(greatest) ==> greatest <= self.first)
            &&& rows == 1 ==> self.delta == 0 && self.first == self.max
            &&& rows <= 2 ==> self.width == 0
        },
    ))]
    pub fn stands(&self, rows: usize, at: u64, ordered: bool, before: Option<i64>) -> bool {
        let follows = match before { Some(greatest) => greatest <= self.first, None => true };
        self.first <= self.max && self.offset == at && (!ordered || follows)
            && (rows != 1 || (self.delta == 0 && self.first == self.max))
            && (rows > 2 || self.width == 0)
    }
}

/// Whether `max` is the greatest timestamp of `page`, whose timestamps ascend if the stream is `ordered`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == {
        &&& forall|i: int| 0 <= i < page@.len() ==> #[trigger] page@[i] <= max
        &&& exists|i: int| 0 <= i < page@.len() && #[trigger] page@[i] == max
        &&& ordered ==> ascends(page@)
    },
))]
pub fn holds(page: &[i64], max: i64, ordered: bool) -> bool {
    let mut reached = false;
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= page@.len(),
            forall|i: int| 0 <= i < next ==> #[trigger] page@[i] <= max,
            reached == exists|i: int| 0 <= i < next && #[trigger] page@[i] == max,
            ordered ==> ascends(page@.take(next as int)),
        decreases page@.len() - next,
    ))]
    while next < page.len() {
        let row = page[next];
        if row > max {
            #[cfg(verus_keep_ghost)]
            proof! { assert(page@[next as int] > max); }
            return false;
        }
        if ordered && next > 0 && page[next - 1] > row {
            #[cfg(verus_keep_ghost)]
            proof! { assert(page@[next - 1] > page@[next as int]); }
            return false;
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost was = reached; }
        if row == max { reached = true; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(page@[next as int] == row);
            if was {
                let i = choose|i: int| 0 <= i < next && #[trigger] page@[i] == max;
                assert(0 <= i < next + 1 && page@[i] == max);
            }
            if ordered {
                let (before, after) = (page@.take(next as int), page@.take(next + 1));
                assert forall|i: int, j: int| 0 <= i <= j < after.len() implies #[trigger] after[i] <= #[trigger] after[j] by {
                    assert(after[i] == page@[i] && after[j] == page@[j]);
                    if i < next && j == next {
                        assert(before[i] == page@[i] && before[next - 1] == page@[next - 1]);
                        assert(before[i] <= before[next - 1]);
                    } else if j < next {
                        assert(before[i] == page@[i] && before[j] == page@[j]);
                    }
                }
            }
        }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(page@.take(next as int) =~= page@); }
    reached
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_entry_stands_only_where_its_page_does() {
        let entry = Entry { first: 5, max: 9, offset: 16, delta: 2, width: 3 };
        assert!(entry.stands(3, 16, true, Some(5)) && entry.stands(3, 16, true, None));
        assert!(!entry.stands(3, 16, true, Some(6)) && entry.stands(3, 16, false, Some(6)));
        assert!(!entry.stands(3, 17, true, None) && !entry.stands(2, 16, true, None));
        assert!(!Entry { max: 4, ..entry }.stands(3, 16, true, None));
        let one = Entry { first: 5, max: 5, offset: 0, delta: 0, width: 0 };
        assert!(one.stands(1, 0, true, None));
        assert!(!Entry { delta: 1, ..one }.stands(1, 0, true, None) && !Entry { max: 6, ..one }.stands(1, 0, true, None));
    }

    #[test]
    fn a_directory_is_read_whole_or_not_at_all() {
        let entries = [
            Entry { first: i64::MIN, max: -2, offset: 0, delta: -1, width: 3 },
            Entry { first: 5, max: i64::MAX, offset: 0x0102, delta: 7, width: 64 },
        ];
        let mut bytes = vec![9];
        write_directory(&mut bytes, true, &entries, &[1, 2]);
        assert_eq!((bytes.len(), &bytes[..2]), (1 + 1 + 2 * ENTRY + 2, &[9, 1][..]));
        assert_eq!(bytes[2..35], [0, 0, 0, 0, 0, 0, 0, 0x80, 0xfe, 255, 255, 255, 255, 255, 255, 255, 0, 0, 0, 0, 0, 0, 0, 0,
            255, 255, 255, 255, 255, 255, 255, 255, 3]);
        assert_eq!(read_directory(&bytes[1..], 2), Ok((true, entries.to_vec(), &[1, 2][..])));
        assert_eq!(read_directory(&bytes[1..], 3), Err(Misread::Truncated));
        for end in 1..2 + 2 * ENTRY { assert_eq!(read_directory(&bytes[1..end], 2), Err(Misread::Truncated)); }
        bytes[1] = 2;
        assert_eq!(read_directory(&bytes[1..], 2), Err(Misread::Order));
        assert_eq!(read_directory(&[0], 0), Ok((false, vec![], &[][..])));
    }

    #[test]
    fn a_page_holds_its_greatest_timestamp_and_its_order() {
        assert!(holds(&[1, 3, 3], 3, true) && holds(&[3, 1], 3, false));
        assert!(!holds(&[1, 3], 4, true) && !holds(&[1, 3], 2, true) && !holds(&[3, 1], 3, true) && !holds(&[], 0, true));
        assert_eq!([(1, 0), (128, 0), (129, 1), (300, 1), (300, 2)].map(|(count, index)| rows_at(count, index)), [1, 128, 1, 128, 44]);
    }
}
