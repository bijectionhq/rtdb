//! Where a page of a file ends.
//!
//! A page holds at most the rows and the bytes of its [`PageLimit`]. A row that is larger than the bytes stands alone. The
//! tree of a file parts rows by their ids alone, so the rows of one id stay on one page however many they are, unless the
//! file also parts its rows by recency.

#![allow(unexpected_cfgs)]

use super::partition_step::base4_bucket;
#[cfg(verus_keep_ghost)]
use super::partition_step::digit;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The smallest budget that a read of files has: the views of a cut on a placed node share it.
pub const SMALLEST_READ_BUDGET: usize = 64 * 1024 * 1024;
/// A read of an uncompressed page reserves twice its bytes and an overhead, and of a compressed one at most about nine times.
/// The rest is for what the read holds beside.
const PAGES_IN_A_READ_BUDGET: usize = 16;
/// The bytes at which a page ends.
pub const PAGE_BYTES: usize = SMALLEST_READ_BUDGET / PAGES_IN_A_READ_BUDGET;

/// The most that a page holds.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[derive(Clone, Copy)]
pub struct PageLimit {
    pub rows: usize,
    pub bytes: usize,
}

/// A part of a file's tree. The parts stand in the order in which the file stores them, each child before its branch.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[derive(Clone, Copy)]
pub enum Cut {
    /// A page of the rows from the first place to before the second.
    Page(usize, usize),
    /// A branch, which names each child by its place among the parts.
    Branch([Option<usize>; 4]),
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn weighed(weights: Seq<usize>) -> int
    decreases weights.len(),
{
    if weights.len() == 0 { 0 } else { weighed(weights.drop_last()) + weights.last() }
}

pub open spec fn holds(limit: PageLimit, rows: int, bytes: int) -> bool {
    rows <= 1 || (rows <= limit.rows && bytes <= limit.bytes)
}

/// The rows from `from` to before `to` can be a page.
pub open spec fn stands(ids: Seq<[u8; 16]>, weights: Seq<usize>, limit: PageLimit, from: int, to: int) -> bool {
    &&& 0 <= from < to <= ids.len()
    &&& holds(limit, to - from, weighed(weights.subrange(from, to))) || ids[from]@ == ids[to - 1]@
}

/// Where the pages of `cuts` end that start at `from`, each where the one before it ended. It is -1 if a page leaves out a
/// row, repeats one or cannot be a page.
pub open spec fn reached(ids: Seq<[u8; 16]>, weights: Seq<usize>, limit: PageLimit, cuts: Seq<Cut>, from: int) -> int
    decreases cuts.len(),
{
    if cuts.len() == 0 { from } else {
        let at = reached(ids, weights, limit, cuts.drop_last(), from);
        match cuts.last() {
            Cut::Page(first, end) => if first == at && stands(ids, weights, limit, first as int, end as int) { end as int } else { -1 },
            Cut::Branch(_) => at,
        }
    }
}

pub proof fn weights_only_add(weights: Seq<usize>, count: int)
    requires 0 <= count <= weights.len(),
    ensures 0 <= weighed(weights.take(count)) <= weighed(weights),
    decreases weights.len(),
{
    if count == weights.len() {
        assert(weights.take(count) =~= weights);
        if count > 0 {
            weights_only_add(weights.drop_last(), count - 1);
        }
    } else {
        weights_only_add(weights.drop_last(), count);
        assert(weights.drop_last().take(count) =~= weights.take(count));
    }
}

pub proof fn cuts_go_on(ids: Seq<[u8; 16]>, weights: Seq<usize>, limit: PageLimit, left: Seq<Cut>, right: Seq<Cut>, from: int)
    ensures reached(ids, weights, limit, left + right, from)
        == reached(ids, weights, limit, right, reached(ids, weights, limit, left, from)),
    decreases right.len(),
{
    if right.len() == 0 {
        assert(left + right =~= left);
    } else {
        assert((left + right).drop_last() =~= left + right.drop_last());
        assert((left + right).last() == right.last());
        cuts_go_on(ids, weights, limit, left, right.drop_last(), from);
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PageLimit {
    /// Pages of at most `rows` rows and [`PAGE_BYTES`] bytes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.rows == rows,
            out.bytes == PAGE_BYTES,
            out.bytes as int * 16 == SMALLEST_READ_BUDGET as int,
            9 * (out.bytes as int) < SMALLEST_READ_BUDGET as int,
    ))]
    pub const fn of_rows(rows: usize) -> Self { Self { rows, bytes: PAGE_BYTES } }

    /// Whether one page holds `rows` rows of `bytes` bytes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == holds(*self, rows as int, bytes as int)))]
    pub fn fits(&self, rows: usize, bytes: usize) -> bool {
        rows <= 1 || (rows <= self.rows && bytes <= self.bytes)
    }

    /// How many of the first rows of `weights` go on one page.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out <= weights@.len(),
            weights@.len() > 0 ==> out > 0,
            holds(*self, out as int, weighed(weights@.take(out as int))),
    ))]
    pub fn first_page(&self, weights: &[usize]) -> usize {
        if weights.is_empty() {
            return 0;
        }
        let mut bytes = weights[0];
        let mut rows = 1usize;
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal_with_fuel(weighed, 2);
            assert(weights@.take(1).drop_last() =~= Seq::<usize>::empty());
            assert(weights@.take(1).last() == weights@[0]);
            assert(weighed(weights@.take(1)) == bytes);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                1 <= rows <= weights@.len(),
                bytes as int == weighed(weights@.take(rows as int)),
                holds(*self, rows as int, bytes as int),
            decreases weights@.len() - rows,
        ))]
        while rows < weights.len() {
            if rows >= self.rows || bytes > self.bytes || weights[rows] > self.bytes - bytes {
                return rows;
            }
            #[cfg(verus_keep_ghost)]
            proof! { assert(weights@.take(rows + 1).drop_last() =~= weights@.take(rows as int)); }
            bytes += weights[rows];
            rows += 1;
        }
        rows
    }
}

/// Whether the rows from `from` to before `to` fit on one page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from < to <= weights@.len(),
    ensures out == holds(limit, to - from, weighed(weights@.subrange(from as int, to as int))),
))]
fn fits_between(weights: &[usize], limit: PageLimit, from: usize, to: usize) -> bool {
    if to - from <= 1 {
        return true;
    }
    if to - from > limit.rows {
        return false;
    }
    let mut at = from;
    let mut bytes = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(weights@.subrange(from as int, from as int) =~= Seq::<usize>::empty()); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= at <= to <= weights@.len(),
            from + 1 < to,
            to - from <= limit.rows,
            bytes <= limit.bytes,
            bytes as int == weighed(weights@.subrange(from as int, at as int)),
        decreases to - at,
    ))]
    while at < to {
        #[cfg(verus_keep_ghost)]
        proof! {
            let all = weights@.subrange(from as int, to as int);
            assert(weights@.subrange(from as int, at + 1).drop_last() =~= weights@.subrange(from as int, at as int));
            assert(all.take(at + 1 - from) =~= weights@.subrange(from as int, at + 1));
            weights_only_add(all, at + 1 - from);
        }
        if weights[at] > limit.bytes - bytes {
            return false;
        }
        bytes += weights[at];
        at += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left@ == right@)))]
fn same_id(left: &[u8; 16], right: &[u8; 16]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 16,
            forall |i: int| 0 <= i < at ==> left@[i] == right@[i],
        decreases 16 - at,
    ))]
    while at < 16 {
        if left[at] != right[at] {
            return false;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(left@ =~= right@); }
    true
}

/// Where the rows from `from` end whose digit at `depth` is `bucket`.
#[cfg_attr(verus_keep_ghost, verus_spec(end =>
    requires from <= to <= ids@.len(), depth < 64,
    ensures
        from <= end <= to,
        forall |row: int| from <= row < end ==> digit(#[trigger] ids@[row]@[(depth as int) / 4] as int, (depth as int) % 4) == bucket,
))]
fn bucket_end(ids: &[[u8; 16]], from: usize, to: usize, depth: usize, bucket: u8) -> usize {
    let mut end = from;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= end <= to <= ids@.len(),
            depth < 64,
            forall |row: int| from <= row < end ==> digit(#[trigger] ids@[row]@[(depth as int) / 4] as int, (depth as int) % 4) == bucket,
        decreases to - end,
    ))]
    while end < to {
        match base4_bucket(&ids[end], depth) {
            Some(digit) => {
                if digit != bucket {
                    return end;
                }
            }
            None => return end,
        }
        end += 1;
    }
    end
}

/// Parts the rows `ids`, which share their first `depth` digits, into the pages of a file and the branches above them. The
/// last part is the root. There is none where a row that a branch parts is out of the order of the ids.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ids@.len() == weights@.len(),
    ensures
        out matches Some(cuts) ==> (reached(ids@, weights@, limit, cuts@, 0) == ids@.len()),
))]
pub fn cut_pages(ids: &[[u8; 16]], weights: &[usize], limit: PageLimit, depth: usize) -> Option<Vec<Cut>> {
    let mut cuts = Vec::new();
    if !ids.is_empty() {
        cut_between(ids, weights, limit, 0, ids.len(), depth, &mut cuts)?;
        #[cfg(verus_keep_ghost)]
        proof! { assert(cuts@.skip(0) =~= cuts@); }
    }
    Some(cuts)
}

/// Adds the parts of the rows from `from` to before `to` and gives the place of their root.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from < to <= ids@.len(), ids@.len() == weights@.len(),
    ensures
        out matches Some(root) ==> ({
            &&& old(cuts)@.len() <= root < final(cuts)@.len()
            &&& final(cuts)@.take(old(cuts)@.len() as int) == old(cuts)@
            &&& reached(ids@, weights@, limit, final(cuts)@.skip(old(cuts)@.len() as int), from as int) == to
        }),
    decreases 64 - depth,
))]
fn cut_between(
    ids: &[[u8; 16]], weights: &[usize], limit: PageLimit, from: usize, to: usize, depth: usize, cuts: &mut Vec<Cut>,
) -> Option<usize> {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost before = cuts@;
        let ghost kept = before.len() as int;
    }
    if fits_between(weights, limit, from, to) || same_id(&ids[from], &ids[to - 1]) {
        cuts.push(Cut::Page(from, to));
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(cuts@.take(kept) =~= before);
            reveal_with_fuel(reached, 2);
            assert(cuts@.skip(kept).drop_last() =~= Seq::<Cut>::empty());
            assert(cuts@.skip(kept).last() == Cut::Page(from, to));
            assert(reached(ids@, weights@, limit, cuts@.skip(kept), from as int) == to);
        }
        return Some(cuts.len() - 1);
    }
    if depth >= 64 {
        return None;
    }
    let mut children = [None; 4];
    let mut start = from;
    let mut bucket = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(cuts@.take(kept) =~= before);
        assert(cuts@.skip(kept) =~= Seq::<Cut>::empty());
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= start <= to <= ids@.len(),
            ids@.len() == weights@.len(),
            depth < 64,
            bucket <= 4,
            kept == before.len(),
            kept <= cuts@.len(),
            cuts@.take(kept) == before,
            reached(ids@, weights@, limit, cuts@.skip(kept), from as int) == start,
        decreases 4 - bucket,
    ))]
    while bucket < 4 {
        let end = bucket_end(ids, start, to, depth, bucket as u8);
        if start < end {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost held = cuts@; }
            let child = cut_between(ids, weights, limit, start, end, depth + 1, cuts)?;
            #[cfg(verus_keep_ghost)]
            proof! {
                let added = cuts@.skip(held.len() as int);
                assert(cuts@ =~= held + added);
                assert(cuts@.take(kept) =~= held.take(kept));
                assert(cuts@.skip(kept) =~= held.skip(kept) + added);
                cuts_go_on(ids@, weights@, limit, held.skip(kept), added, from as int);
            }
            children[bucket] = Some(child);
        }
        start = end;
        bucket += 1;
    }
    if start < to {
        return None;
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost held = cuts@; }
    cuts.push(Cut::Branch(children));
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(cuts@.take(kept) =~= held.take(kept));
        assert(cuts@.skip(kept).drop_last() =~= held.skip(kept));
        assert(cuts@.skip(kept).last() == Cut::Branch(children));
    }
    Some(cuts.len() - 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIMIT: PageLimit = PageLimit { rows: 4, bytes: 100 };

    fn ids(firsts: &[u8]) -> Vec<[u8; 16]> {
        firsts.iter().map(|first| { let mut id = [0; 16]; id[0] = *first; id }).collect()
    }

    fn pages(cuts: &[Cut]) -> Vec<(usize, usize)> {
        cuts.iter().filter_map(|cut| if let Cut::Page(from, to) = cut { Some((*from, *to)) } else { None }).collect()
    }

    #[test]
    fn rows_that_fit_are_one_page() {
        let cuts = cut_pages(&ids(&[0, 1, 2, 3]), &[25; 4], LIMIT, 0).unwrap();
        assert!(matches!(cuts[..], [Cut::Page(0, 4)]));
        assert!(cut_pages(&[], &[], LIMIT, 0).unwrap().is_empty());
    }

    #[test]
    fn a_page_ends_at_the_rows_or_at_the_bytes() {
        let spread = ids(&[0x00, 0x40, 0x80, 0xc0]);
        assert_eq!(pages(&cut_pages(&spread, &[26; 4], LIMIT, 0).unwrap()), [(0, 1), (1, 2), (2, 3), (3, 4)]);
        let near = ids(&[0, 1, 2, 3, 0xc0]);
        assert_eq!(pages(&cut_pages(&near, &[1; 5], LIMIT, 0).unwrap()), [(0, 4), (4, 5)]);
    }

    #[test]
    fn a_row_above_the_bytes_stands_alone_between_small_ones() {
        let rows = ids(&[0x00, 0x01, 0x40, 0x80, 0x81]);
        let cuts = cut_pages(&rows, &[10, 10, 5_000, 10, 10], LIMIT, 0).unwrap();
        assert_eq!(pages(&cuts), [(0, 2), (2, 3), (3, 5)]);
        assert!(matches!(cuts.last(), Some(Cut::Branch([Some(0), Some(1), Some(2), None]))));
    }

    #[test]
    fn one_id_stays_on_one_page_and_unordered_ids_give_no_tree() {
        assert!(matches!(cut_pages(&ids(&[7; 9]), &[90; 9], LIMIT, 0).unwrap()[..], [Cut::Page(0, 9)]));
        assert!(cut_pages(&ids(&[0x40, 0]), &[90; 2], LIMIT, 0).is_none());
        assert!(cut_pages(&ids(&[1, 2]), &[90; 2], LIMIT, 64).is_none());
    }

    #[test]
    fn a_page_of_one_id_ends_at_the_limit_and_holds_at_least_one_row() {
        assert_eq!(LIMIT.first_page(&[10; 9]), 4);
        assert_eq!(LIMIT.first_page(&[60, 40, 1]), 2);
        assert_eq!(LIMIT.first_page(&[500, 1]), 1);
        assert_eq!(LIMIT.first_page(&[]), 0);
    }

    #[test]
    fn thousands_of_texts_and_one_large_row_give_pages_within_the_bytes() {
        let limit = PageLimit { rows: 1024, bytes: 4 << 20 };
        let ids: Vec<[u8; 16]> = (0..4_000u32).map(|row| {
            let mut id = [0; 16];
            id[..4].copy_from_slice(&(row * 1_000_003).to_be_bytes());
            id
        }).collect();
        let mut weights: Vec<usize> = (0..4_000).map(|row| (20 << 10) + row * 7_919 % (80 << 10)).collect();
        weights[1_234] = 2 << 20;
        let pages = pages(&cut_pages(&ids, &weights, limit, 0).unwrap());
        assert_eq!((pages[0].0, pages[pages.len() - 1].1), (0, 4_000));
        assert!(pages.windows(2).all(|pair| pair[0].1 == pair[1].0));
        assert!(pages.iter().all(|&(from, to)| weights[from..to].iter().sum::<usize>() <= limit.bytes));
        assert!(pages.len() < 1_000, "{}", pages.len());
    }
}
