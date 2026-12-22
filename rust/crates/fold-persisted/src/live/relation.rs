//! The rows of a live table as a sequence of batches: every row has one address, its place in that sequence, and neither
//! an append nor the joining of small batches moves, drops or repeats one.
//!
//! [`add_group`] is the only edit of a `LiveRelation`. It works on two stacks, the batches with their first addresses
//! and those addresses alone, which a lookup searches. Production gives a persistent vector for the one and a shared
//! vector for the other, and [`Stack`] is what is asked of them.
//!
//! What a batch holds is `rows_of`, which no proof here reads. A joined batch holds the rows of its inputs in order: that
//! is the contract of the Arrow concatenation behind `join`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A tail is joined only within this many rows, so one join copies a bounded amount.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const MAX_PACKED_ROWS: usize = 128;
/// How many batches of one level one join takes.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const FAN_IN: usize = 8;

#[cfg(not(verus_keep_ghost))]
pub trait Contents<T> {}
#[cfg(not(verus_keep_ghost))]
impl<T, S> Contents<T> for S {}

#[cfg(verus_keep_ghost)]
verus! {
    pub trait Contents<T> {
        spec fn contents(&self) -> Seq<T>;
    }
}

/// A sequence that is edited at its end.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait Stack<T>: Contents<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.contents().len()))]
    fn count(&self) -> usize;

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires index < self.contents().len(),
        ensures *out == self.contents()[index as int],
    ))]
    fn at(&self, index: usize) -> &T;

    #[cfg_attr(verus_keep_ghost, verus_spec(ensures final(self).contents() == old(self).contents().push(item)))]
    fn add(&mut self, item: T);

    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).contents().len() > 0,
        ensures final(self).contents() == old(self).contents().drop_last(),
    ))]
    fn remove(&mut self);
}

#[cfg(verus_keep_ghost)]
verus! {
    /// What a batch holds. A row is named by a number, so any reading of rows can stand here.
    pub type RowsOf<B> = spec_fn(B) -> Seq<int>;

    /// The rows of the table, by address.
    pub open spec fn table_rows<B>(batches: Seq<(u32, B)>, rows_of: RowsOf<B>) -> Seq<int>
        decreases batches.len(),
    {
        if batches.len() == 0 {
            Seq::empty()
        } else {
            table_rows(batches.drop_last(), rows_of) + rows_of(batches.last().1)
        }
    }

    /// Each batch starts at the number of rows before it, and `starts` repeats those addresses.
    pub open spec fn placed<B>(batches: Seq<(u32, B)>, starts: Seq<u32>, rows_of: RowsOf<B>) -> bool {
        &&& starts.len() == batches.len()
        &&& follows_on(batches, 0, rows_of)
        &&& forall|i: int| 0 <= i < batches.len() ==> #[trigger] starts[i] == batches[i].0
    }

    /// The batches take consecutive addresses from `first` on.
    pub open spec fn follows_on<B>(batches: Seq<(u32, B)>, first: int, rows_of: RowsOf<B>) -> bool {
        forall|i: int| 0 <= i < batches.len() ==>
            (#[trigger] batches[i]).0 == first + table_rows(batches.take(i), rows_of).len()
    }

    pub proof fn rows_push<B>(batches: Seq<(u32, B)>, one: (u32, B), rows_of: RowsOf<B>)
        ensures table_rows(batches.push(one), rows_of) == table_rows(batches, rows_of) + rows_of(one.1),
    {
        assert(batches.push(one).drop_last() =~= batches);
        assert(batches.push(one).last() == one);
    }

    pub proof fn rows_join<B>(left: Seq<(u32, B)>, right: Seq<(u32, B)>, rows_of: RowsOf<B>)
        ensures table_rows(left + right, rows_of) == table_rows(left, rows_of) + table_rows(right, rows_of),
        decreases right.len(),
    {
        if right.len() == 0 {
            assert(left + right =~= left);
            assert(table_rows(left, rows_of) + table_rows(right, rows_of) =~= table_rows(left, rows_of));
        } else {
            rows_join(left, right.drop_last(), rows_of);
            assert((left + right).drop_last() =~= left + right.drop_last());
            assert((left + right).last() == right.last());
            assert(table_rows(left + right, rows_of) =~= table_rows(left, rows_of) + table_rows(right, rows_of));
        }
    }

    proof fn placed_push<B>(
        batches: Seq<(u32, B)>, starts: Seq<u32>, one: (u32, B), rows_of: RowsOf<B>,
    )
        requires placed(batches, starts, rows_of), one.0 == table_rows(batches, rows_of).len(),
        ensures placed(batches.push(one), starts.push(one.0), rows_of),
    {
        let next = batches.push(one);
        assert forall|i: int| 0 <= i < next.len() implies
            (#[trigger] next[i]).0 == 0 + table_rows(next.take(i), rows_of).len() by {
            assert(next.take(i) =~= batches.take(i));
            if i < batches.len() { assert(next[i] == batches[i]); } else { assert(batches.take(i) =~= batches); }
        }
        assert forall|i: int| 0 <= i < next.len() implies #[trigger] starts.push(one.0)[i] == next[i].0 by {
            if i < batches.len() { assert(starts.push(one.0)[i] == starts[i]); }
        }
    }

    proof fn placed_take<B>(batches: Seq<(u32, B)>, starts: Seq<u32>, count: int, rows_of: RowsOf<B>)
        requires placed(batches, starts, rows_of), 0 <= count <= batches.len(),
        ensures placed(batches.take(count), starts.take(count), rows_of),
    {
        let kept = batches.take(count);
        assert forall|i: int| 0 <= i < kept.len() implies
            (#[trigger] kept[i]).0 == 0 + table_rows(kept.take(i), rows_of).len() by {
            assert(kept.take(i) =~= batches.take(i));
            assert(kept[i] == batches[i]);
        }
        assert forall|i: int| 0 <= i < kept.len() implies #[trigger] starts.take(count)[i] == kept[i].0 by {
            assert(starts.take(count)[i] == starts[i]);
        }
    }

    /// `weigh` tells how many rows a batch holds, and the level it was joined to.
    pub open spec fn weighs<B, Weigh: Fn(&B) -> (usize, u8)>(weigh: Weigh, rows_of: RowsOf<B>) -> bool {
        &&& forall|batch: &B| #[trigger] weigh.requires((batch,))
        &&& forall|batch: &B, out: (usize, u8)| #[trigger] weigh.ensures((batch,), out) ==> out.0 == rows_of(*batch).len()
    }

    /// `join` makes one batch of the ones from an index on, with their rows in order.
    pub open spec fn joins<T: Contents<(u32, B)>, B, Join: Fn(&T, usize) -> Option<B>>(
        join: Join, rows_of: RowsOf<B>,
    ) -> bool {
        &&& forall|batches: &T, first: usize| first < batches.contents().len() ==> #[trigger] join.requires((batches, first))
        &&& forall|batches: &T, first: usize, joined: B| first < batches.contents().len()
                && #[trigger] join.ensures((batches, first), Some(joined))
            ==> rows_of(joined) == table_rows(batches.contents().skip(first as int), rows_of)
    }
}

/// How many batches at the tail one join takes, or none. They have one level, stay within [`MAX_PACKED_ROWS`] together,
/// and hold at least twice the rows of the largest, so a row is copied a bounded number of times over its life.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(rows_of): Ghost<RowsOf<B>>
    requires weighs(weigh, rows_of),
    ensures out matches Some(taken) ==> 2 <= taken <= batches.contents().len(),
))]
fn joinable<B, T: Stack<(u32, B)>, Weigh: Copy + Fn(&B) -> (usize, u8)>(
    batches: &T, weigh: Weigh,
) -> Option<usize> {
    let count = batches.count();
    if count == 0 { return None; }
    let (last, level) = weigh(&batches.at(count - 1).1);
    if last == 0 || last > MAX_PACKED_ROWS / 2 { return None; }
    let mut rows = 0usize;
    let mut largest = 0usize;
    let mut taken = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            weighs(weigh, rows_of),
            count == batches.contents().len(), 0 < count,
            0 < last == rows_of(batches.contents()[count - 1].1).len(),
            taken <= count, taken <= FAN_IN,
            largest <= rows <= MAX_PACKED_ROWS,
            taken == 0 ==> rows == 0,
            taken == 1 ==> rows == largest,
            taken > 0 ==> largest > 0,
        decreases count - taken,
    ))]
    while taken < FAN_IN && taken < count {
        let (held, held_level) = weigh(&batches.at(count - 1 - taken).1);
        if held_level != level || held > MAX_PACKED_ROWS - rows { return None; }
        rows += held;
        if held > largest { largest = held; }
        taken += 1;
        let target = MAX_PACKED_ROWS / largest;
        let target = if target < FAN_IN { target } else { FAN_IN };
        if taken >= target && rows >= largest * 2 { return Some(taken); }
    }
    None
}

/// Joins the last batches of one level into one, when enough small ones stand there. The rows and their addresses stay as
/// they were. Returns whether it joined, after which fewer batches are left.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(rows_of): Ghost<RowsOf<B>>
    requires
        placed(old(batches).contents(), old(starts).contents(), rows_of),
        weighs(weigh, rows_of), joins(join, rows_of),
    ensures
        placed(final(batches).contents(), final(starts).contents(), rows_of),
        table_rows(final(batches).contents(), rows_of) == table_rows(old(batches).contents(), rows_of),
        out ==> final(batches).contents().len() < old(batches).contents().len(),
        !out ==> final(batches).contents() == old(batches).contents(),
))]
fn pack_tail<
    B, T: Stack<(u32, B)>, S: Stack<u32>, Weigh: Copy + Fn(&B) -> (usize, u8), Join: Copy + Fn(&T, usize) -> Option<B>,
>(batches: &mut T, starts: &mut S, weigh: Weigh, join: Join) -> bool {
    #[cfg_attr(verus_keep_ghost, verus_spec(with Ghost(rows_of)))]
    let taken = joinable(&*batches, weigh);
    let Some(taken) = taken else { return false; };
    let count = batches.count();
    let first = count - taken;
    let Some(joined) = join(&*batches, first) else { return false; };
    let start = batches.at(first).0;
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost before = batches.contents();
        let ghost addresses = starts.contents();
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(before.take(first as int) + before.skip(first as int) =~= before);
        rows_join(before.take(first as int), before.skip(first as int), rows_of);
        placed_take(before, addresses, first as int, rows_of);
        assert(before.take(count as int) =~= before);
        assert(addresses.take(count as int) =~= addresses);
    }
    let mut left = count;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            first <= left <= count, count == before.len(), count == addresses.len(),
            batches.contents() == before.take(left as int),
            starts.contents() == addresses.take(left as int),
        decreases left - first,
    ))]
    while left > first {
        batches.remove();
        starts.remove();
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(before.take(left as int).drop_last() =~= before.take(left - 1));
            assert(addresses.take(left as int).drop_last() =~= addresses.take(left - 1));
        }
        left -= 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        placed_push(batches.contents(), starts.contents(), (start, joined), rows_of);
        rows_push(batches.contents(), (start, joined), rows_of);
    }
    batches.add((start, joined));
    starts.add(start);
    true
}

/// How [`add_group`] reads and joins batches.
#[derive(Clone, Copy)]
pub(super) struct Packing<Weigh, Join, Run, Share> {
    /// The rows and the level of a batch.
    pub weigh: Weigh,
    /// The batches from an index to the end, as one.
    pub join: Join,
    /// The new batches from an index on that are worth joining before they are put: the end of the run, and the joined
    /// batch.
    pub run: Run,
    /// Another handle to a batch.
    pub share: Share,
}

/// Puts `incoming` after every row of the table, in order. With `pack` small neighbours are joined, new ones first among
/// themselves. The table then holds the rows it had and after them the rows of every incoming batch.
#[cfg_attr(verus_keep_ghost, verus_spec(
    with Ghost(rows_of): Ghost<RowsOf<B>>
    requires
        placed(old(batches).contents(), old(starts).contents(), rows_of),
        follows_on(incoming@, table_rows(old(batches).contents(), rows_of).len() as int, rows_of),
        weighs(packing.weigh, rows_of), joins(packing.join, rows_of),
        forall|new: &[(u32, B)], from: usize| from < new@.len() ==> #[trigger] packing.run.requires((new, from)),
        forall|new: &[(u32, B)], from: usize, end: usize, joined: B|
            #[trigger] packing.run.ensures((new, from), Some((end, joined))) && from < new@.len() ==>
                from < end <= new@.len()
                    && rows_of(joined) == table_rows(new@.subrange(from as int, end as int), rows_of),
        forall|batch: &B| #[trigger] packing.share.requires((batch,)),
        forall|batch: &B, out: B| #[trigger] packing.share.ensures((batch,), out) ==> rows_of(out) == rows_of(*batch),
    ensures
        placed(final(batches).contents(), final(starts).contents(), rows_of),
        table_rows(final(batches).contents(), rows_of)
            == table_rows(old(batches).contents(), rows_of) + table_rows(incoming@, rows_of),
))]
pub(super) fn add_group<
    B, T: Stack<(u32, B)>, S: Stack<u32>, Weigh: Copy + Fn(&B) -> (usize, u8), Join: Copy + Fn(&T, usize) -> Option<B>,
    Run: Copy + Fn(&[(u32, B)], usize) -> Option<(usize, B)>, Share: Copy + Fn(&B) -> B,
>(
    batches: &mut T, starts: &mut S, incoming: &[(u32, B)], pack: bool, packing: Packing<Weigh, Join, Run, Share>,
) {
    let Packing { weigh, join, run, share } = packing;
    let mut cursor = 0usize;
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost held = table_rows(batches.contents(), rows_of); }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(incoming@.take(0) =~= Seq::<(u32, B)>::empty());
        assert(held + table_rows(incoming@.take(0), rows_of) =~= held);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            cursor <= incoming@.len(),
            held == table_rows(old(batches).contents(), rows_of),
            follows_on(incoming@, held.len() as int, rows_of),
            placed(batches.contents(), starts.contents(), rows_of),
            table_rows(batches.contents(), rows_of) == held + table_rows(incoming@.take(cursor as int), rows_of),
            weighs(weigh, rows_of), joins(join, rows_of),
            forall|new: &[(u32, B)], from: usize| from < new@.len() ==> #[trigger] run.requires((new, from)),
            forall|new: &[(u32, B)], from: usize, end: usize, joined: B|
                #[trigger] run.ensures((new, from), Some((end, joined))) && from < new@.len() ==>
                    from < end <= new@.len()
                        && rows_of(joined) == table_rows(new@.subrange(from as int, end as int), rows_of),
            forall|batch: &B| #[trigger] share.requires((batch,)),
            forall|batch: &B, out: B| #[trigger] share.ensures((batch,), out)
                ==> rows_of(out) == rows_of(*batch),
        decreases incoming@.len() - cursor,
    ))]
    while cursor < incoming.len() {
        let start = incoming[cursor].0;
        let joined = if pack { run(incoming, cursor) } else { None };
        let (end, batch) = match joined {
            Some((end, joined)) => (end, joined),
            None => (cursor + 1, share(&incoming[cursor].1)),
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            let from = cursor as int;
            let part = incoming@.subrange(from, end as int);
            if joined is None {
                assert(part =~= Seq::<(u32, B)>::empty().push(incoming@[from]));
                rows_push(Seq::<(u32, B)>::empty(), incoming@[from], rows_of);
                assert(table_rows(part, rows_of) =~= rows_of(incoming@[from].1));
            }
            assert(rows_of(batch) == table_rows(part, rows_of));
            assert(incoming@.take(from) + part =~= incoming@.take(end as int));
            rows_join(incoming@.take(from), part, rows_of);
            assert(start == held.len() + table_rows(incoming@.take(from), rows_of).len());
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            placed_push(batches.contents(), starts.contents(), (start, batch), rows_of);
            rows_push(batches.contents(), (start, batch), rows_of);
        }
        batches.add((start, batch));
        starts.add(start);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(table_rows(batches.contents(), rows_of)
                =~= held + table_rows(incoming@.take(end as int), rows_of));
        }
        let mut packing = pack;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                placed(batches.contents(), starts.contents(), rows_of),
                weighs(weigh, rows_of), joins(join, rows_of),
                table_rows(batches.contents(), rows_of)
                    == held + table_rows(incoming@.take(end as int), rows_of),
            decreases batches.contents().len() + if packing { 1int } else { 0int },
        ))]
        while packing {
            #[cfg_attr(verus_keep_ghost, verus_spec(with Ghost(rows_of)))]
            let joined = pack_tail(batches, starts, weigh, join);
            packing = joined;
        }
        cursor = end;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(incoming@.take(cursor as int) =~= incoming@); }
}

/// The last batch that starts at or before `row`, and how far `row` lies past its start. In a placed table that is the
/// batch that holds the row (`live_install::a_row_is_found`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        None => starts@.len() == 0 || row < starts@[0],
        Some((index, offset)) => index < starts@.len() && starts@[index as int] + offset == row
            && (index + 1 < starts@.len() ==> row < starts@[index + 1]),
    },
))]
pub(super) fn locate(starts: &[u32], row: u32) -> Option<(usize, u32)> {
    let mut low = 0usize;
    let mut high = starts.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            low <= high <= starts@.len(),
            low > 0 ==> starts@[low - 1] <= row,
            high < starts@.len() ==> row < starts@[high as int],
        decreases high - low,
    ))]
    while low < high {
        let middle = low + (high - low) / 2;
        if starts[middle] <= row { low = middle + 1; } else { high = middle; }
    }
    if low == 0 { return None; }
    Some((low - 1, row - starts[low - 1]))
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{Packing, Stack, add_group, locate};

    impl<T> Stack<T> for Vec<T> {
        fn count(&self) -> usize { self.len() }
        fn at(&self, index: usize) -> &T { &self[index] }
        fn add(&mut self, item: T) { self.push(item); }
        fn remove(&mut self) { self.pop(); }
    }

    #[derive(Clone)]
    struct Batch { rows: Vec<u32>, level: u8 }

    fn joined(parts: &[(u32, Batch)]) -> Batch {
        Batch { rows: parts.iter().flat_map(|(_, part)| part.rows.iter().copied()).collect(), level: parts[0].1.level + 1 }
    }

    #[test]
    fn every_row_keeps_its_address_while_small_batches_join() {
        for (pack, runs) in [(false, false), (true, false), (true, true)] {
            let (mut batches, mut starts, mut rows) = (Vec::<(u32, Batch)>::new(), Vec::<u32>::new(), 0u32);
            for group in [1usize, 9, 1, 1, 20, 3, 1, 1, 1, 1, 1, 1, 1, 1] {
                let mut incoming = Vec::new();
                for size in (0..group).map(|index| index as u32 % 5 + 1) {
                    incoming.push((rows, Batch { rows: (rows..rows + size).collect(), level: 0 }));
                    rows += size;
                }
                add_group(&mut batches, &mut starts, &incoming, pack, Packing {
                    weigh: |batch: &Batch| (batch.rows.len(), batch.level),
                    join: |batches: &Vec<(u32, Batch)>, first: usize| Some(joined(&batches[first..])),
                    run: |incoming: &[(u32, Batch)], from: usize| {
                        (runs && incoming.len() - from >= 8).then(|| (from + 8, joined(&incoming[from..from + 8])))
                    },
                    share: |batch: &Batch| batch.clone(),
                });
                assert_eq!(starts, batches.iter().map(|(start, _)| *start).collect::<Vec<_>>());
                for row in 0..rows {
                    let (index, offset) = locate(&starts, row).unwrap();
                    assert_eq!(batches[index].1.rows[offset as usize], row);
                }
            }
            assert!(!pack || batches.len() < 20);
        }
        assert_eq!(locate(&[], 0), None);
    }
}
