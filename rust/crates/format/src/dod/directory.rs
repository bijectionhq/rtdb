//! Whether the directory of a timestamp stream says what its pages hold.
//!
//! The directory gives each page its first and its greatest timestamp, so a wrong entry would join pages out of order or
//! leave rows out. The Verus area `dod_directory` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub const ROWS: usize = 128;

/// What the directory says of one page.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct Entry {
    pub first: i64,
    pub max: i64,
    /// Where the codes of the page start in the data.
    pub offset: u64,
    pub delta: i64,
    pub width: u8,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn ascends(timestamps: Seq<i64>) -> bool {
    forall|i: int, j: int| 0 <= i <= j < timestamps.len() ==> #[trigger] timestamps[i] <= #[trigger] timestamps[j]
}

/// How many rows stand in page `index` of a stream of `count`.
pub open spec fn share(count: int, index: int) -> int {
    if count - index * 128 < 128 { count - index * 128 } else { 128 }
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
    fn a_page_holds_its_greatest_timestamp_and_its_order() {
        assert!(holds(&[1, 3, 3], 3, true) && holds(&[3, 1], 3, false));
        assert!(!holds(&[1, 3], 4, true) && !holds(&[1, 3], 2, true) && !holds(&[3, 1], 3, true) && !holds(&[], 0, true));
        assert_eq!([(1, 0), (128, 0), (129, 1), (300, 1), (300, 2)].map(|(count, index)| rows_at(count, index)), [1, 128, 1, 128, 44]);
    }
}
