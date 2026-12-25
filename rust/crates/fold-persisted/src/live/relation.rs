//! The rows of a live table as a sequence of batches: every row has one address, its place in that sequence, and neither
//! an append nor the joining of small batches moves, drops or repeats one.
//!
//! [`append`] is the only edit of a `LiveRelation`, and [`add_group`] does its work. It works on two stacks, the batches with their first addresses
//! and those addresses alone, which a lookup searches. Production gives a persistent vector for the one and a shared
//! vector for the other, and [`Stack`] is what is asked of them.
//!
//! What a batch holds is `rows_of`, which no proof here reads. A joined batch holds the rows of its inputs in order: that
//! is the contract of the Arrow concatenation behind `join`.

#![allow(unexpected_cfgs)]

use rtdb_value::algebra::cut;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::algebra::fold;

use super::install::laid;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::install::{follows, holding, rows};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

/// A tail is joined only within this many rows, so one join copies a bounded amount.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub const MAX_PACKED_ROWS: usize = 128;
/// How many batches of one level one join takes.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub const FAN_IN: usize = 8;
/// One join copies at most this many bytes.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub const MAX_PACKED_BYTES: usize = 256 * 1024;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub trait Contents<T> {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<T, S> Contents<T> for S {}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
    pub trait Contents<T> {
        spec fn contents(&self) -> Seq<T>;
    }
}

/// A sequence that is edited at its end.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub trait Stack<T>: Contents<T> {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.contents().len()))]
    fn count(&self) -> usize;

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires index < self.contents().len(),
        ensures *out == self.contents()[index as int],
    ))]
    fn at(&self, index: usize) -> &T;

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures final(self).contents() == old(self).contents().push(item)))]
    fn add(&mut self, item: T);

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        requires old(self).contents().len() > 0,
        ensures final(self).contents() == old(self).contents().drop_last(),
    ))]
    fn remove(&mut self);
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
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
    #[verifier::opaque]
    pub open spec fn follows_on<B>(batches: Seq<(u32, B)>, first: int, rows_of: RowsOf<B>) -> bool {
        forall|i: int| 0 <= i < batches.len() ==>
            (#[trigger] batches[i]).0 == first + table_rows(batches.take(i), rows_of).len()
    }

    proof fn follows_at<B>(batches: Seq<(u32, B)>, first: int, rows_of: RowsOf<B>, i: int)
        requires follows_on(batches, first, rows_of), 0 <= i < batches.len(),
        ensures batches[i].0 == first + table_rows(batches.take(i), rows_of).len(),
    {
        reveal(follows_on);
    }

    pub proof fn rows_push<B>(batches: Seq<(u32, B)>, one: (u32, B), rows_of: RowsOf<B>)
        ensures table_rows(batches.push(one), rows_of) == table_rows(batches, rows_of) + rows_of(one.1),
    {
        assert(batches.push(one).drop_last() =~= batches);
        assert(batches.push(one).last() == one);
    }

    spec fn rows_in<B>(rows_of: RowsOf<B>) -> spec_fn(Seq<(u32, B)>) -> Seq<int> {
        |batches: Seq<(u32, B)>| table_rows(batches, rows_of)
    }

    spec fn rows_of_one<B>(rows_of: RowsOf<B>) -> spec_fn((u32, B)) -> Seq<int> { |one: (u32, B)| rows_of(one.1) }

    pub proof fn rows_join<B>(left: Seq<(u32, B)>, right: Seq<(u32, B)>, rows_of: RowsOf<B>)
        ensures table_rows(left + right, rows_of) == table_rows(left, rows_of) + table_rows(right, rows_of),
    {
        let (total, of) = (rows_in(rows_of), rows_of_one(rows_of));
        assert forall|batches: Seq<(u32, B)>| #[trigger] fold::folds_at(total, fold::joining(), of, batches) by {}
        fold::joining_is_lawful::<int>();
        fold::parts_join(total, fold::joining(), of, left, right);
    }

    proof fn placed_push<B>(
        batches: Seq<(u32, B)>, starts: Seq<u32>, one: (u32, B), rows_of: RowsOf<B>,
    )
        requires placed(batches, starts, rows_of), one.0 == table_rows(batches, rows_of).len(),
        ensures placed(batches.push(one), starts.push(one.0), rows_of),
    {
        reveal(follows_on);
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
        reveal(follows_on);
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

    /// `join` makes one batch of a run, with the rows of the run in order.
    pub open spec fn joins<B, Join: Fn(&[(u32, B)]) -> Option<B>>(join: Join, rows_of: RowsOf<B>) -> bool {
        &&& forall|run: &[(u32, B)]| #[trigger] join.requires((run,))
        &&& forall|run: &[(u32, B)], joined: B| #[trigger] join.ensures((run,), Some(joined))
            ==> rows_of(joined) == table_rows(run@, rows_of)
    }

    /// `share` gives another handle to the same rows.
    pub open spec fn shares<B, Share: Fn(&B) -> B>(share: Share, rows_of: RowsOf<B>) -> bool {
        &&& forall|batch: &B| #[trigger] share.requires((batch,))
        &&& forall|batch: &B, out: B| #[trigger] share.ensures((batch,), out) ==> rows_of(out) == rows_of(*batch)
    }

    /// Two runs whose batches hold the same rows, one by one, hold the same rows.
    proof fn rows_alike<B>(left: Seq<(u32, B)>, right: Seq<(u32, B)>, rows_of: RowsOf<B>)
        requires
            left.len() == right.len(),
            forall|i: int| 0 <= i < left.len() ==> rows_of((#[trigger] left[i]).1) == rows_of(right[i].1),
        ensures table_rows(left, rows_of) == table_rows(right, rows_of),
        decreases left.len(),
    {
        if left.len() > 0 {
            assert forall|i: int| 0 <= i < left.drop_last().len() implies
                rows_of((#[trigger] left.drop_last()[i]).1) == rows_of(right.drop_last()[i].1) by {
                assert(left.drop_last()[i] == left[i]);
            }
            rows_alike(left.drop_last(), right.drop_last(), rows_of);
            assert(rows_of(left[left.len() - 1].1) == rows_of(right[left.len() - 1].1));
        }
    }

    /// The rows of `writes`, one write after the other.
    pub open spec fn flat<W, R>(writes: Seq<W>, rows_of: spec_fn(W) -> Seq<R>) -> Seq<R>
        decreases writes.len(),
    {
        if writes.len() == 0 { Seq::empty() } else { flat(writes.drop_last(), rows_of) + rows_of(writes.last()) }
    }

    /// The rows of a write: those of its batch.
    pub open spec fn write_rows<W, B>(model: spec_fn(W) -> Option<(usize, B)>, rows_of: RowsOf<B>) -> spec_fn(W) -> Seq<int> {
        |write: W| match model(write) { Some(held) => rows_of(held.1), None => Seq::empty() }
    }

    /// A batch says how many rows it holds.
    pub open spec fn counted<W, B>(model: spec_fn(W) -> Option<(usize, B)>, rows_of: RowsOf<B>) -> bool {
        forall|write: W| #[trigger] model(write) matches Some(held) ==> held.0 == rows_of(held.1).len()
    }

    /// The rows of the batches that `laid` places are the rows of the writes, and it counts them.
    proof fn held_rows<W, B>(
        writes: Seq<W>, runs: Seq<(u32, B)>, model: spec_fn(W) -> Option<(usize, B)>, rows_of: RowsOf<B>,
    )
        requires
            counted(model, rows_of), runs.len() == holding(writes, model).len(),
            forall|i: int| 0 <= i < runs.len() ==> (#[trigger] runs[i]).1 == holding(writes, model)[i].1,
        ensures
            table_rows(runs, rows_of) == flat(writes, write_rows(model, rows_of)),
            rows(holding(writes, model)) == table_rows(runs, rows_of).len(),
        decreases writes.len(),
    {
        if writes.len() > 0 {
            let before = holding(writes.drop_last(), model);
            let held = holding(writes, model);
            let of = write_rows(model, rows_of);
            let last = model(writes.last());
            if last is Some && last->Some_0.0 > 0 {
                assert(held == before.push(last->Some_0));
                assert(held.drop_last() =~= before);
                assert forall|i: int| 0 <= i < runs.drop_last().len() implies
                    (#[trigger] runs.drop_last()[i]).1 == before[i].1 by {
                    assert(runs.drop_last()[i] == runs[i]);
                    assert(held[i] == before[i]);
                }
                held_rows(writes.drop_last(), runs.drop_last(), model, rows_of);
                assert(runs.last().1 == held[runs.len() - 1].1);
                assert(of(writes.last()) == rows_of(runs.last().1));
            } else {
                assert(held == before);
                held_rows(writes.drop_last(), runs, model, rows_of);
                assert(of(writes.last()) =~= Seq::<int>::empty());
                assert(flat(writes, of) =~= flat(writes.drop_last(), of));
            }
        }
    }

    /// Every placed batch starts where the rows before it end.
    proof fn laid_follows_on<W, B>(
        writes: Seq<W>, runs: Seq<(u32, B)>, first: u32, end: u32, model: spec_fn(W) -> Option<(usize, B)>,
        rows_of: RowsOf<B>,
    )
        requires counted(model, rows_of), follows(runs, holding(writes, model), first, end),
        ensures follows_on(runs, first as int, rows_of),
    {
        reveal(follows_on);
        assert forall|i: int| 0 <= i < runs.len() implies
            (#[trigger] runs[i]).0 == first + table_rows(runs.take(i), rows_of).len() by {
            prefix_rows(writes, runs, i, model, rows_of);
        }
    }

    proof fn prefix_rows<W, B>(
        writes: Seq<W>, runs: Seq<(u32, B)>, count: int, model: spec_fn(W) -> Option<(usize, B)>, rows_of: RowsOf<B>,
    )
        requires
            counted(model, rows_of), runs.len() == holding(writes, model).len(), 0 <= count <= runs.len(),
            forall|i: int| 0 <= i < runs.len() ==> (#[trigger] runs[i]).1 == holding(writes, model)[i].1,
        ensures rows(holding(writes, model).take(count)) == table_rows(runs.take(count), rows_of).len(),
        decreases writes.len(),
    {
        let held = holding(writes, model);
        if count == runs.len() {
            assert(held.take(count) =~= held);
            assert(runs.take(count) =~= runs);
            held_rows(writes, runs, model, rows_of);
        } else {
            let before = holding(writes.drop_last(), model);
            let last = model(writes.last());
            if last is Some && last->Some_0.0 > 0 {
                assert(held == before.push(last->Some_0));
                let shorter = runs.drop_last();
                assert forall|i: int| 0 <= i < shorter.len() implies (#[trigger] shorter[i]).1 == before[i].1 by {
                    assert(shorter[i] == runs[i]);
                    assert(held[i] == before[i]);
                }
                prefix_rows(writes.drop_last(), shorter, count, model, rows_of);
                assert(shorter.take(count) =~= runs.take(count));
                assert(before.take(count) =~= held.take(count));
            } else {
                assert(held == before);
                prefix_rows(writes.drop_last(), runs, count, model, rows_of);
            }
        }
    }
}

/// What a batch of a run states before the run is joined.
pub struct Part {
    pub rows: usize,
    pub level: u8,
    /// The bytes that a join copies of it.
    pub bytes: usize,
    /// Its rows stand in the plain layout, without an entity key, a commit position or an origin in columns of their own.
    pub plain: bool,
    /// It has the schema and the budget of the first batch of the run.
    pub alike: bool,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
    pub open spec fn rows_in_parts(parts: Seq<Part>) -> int
        decreases parts.len(),
    {
        if parts.len() == 0 { 0 } else { rows_in_parts(parts.drop_last()) + parts.last().rows }
    }

    pub open spec fn bytes_in_parts(parts: Seq<Part>) -> int
        decreases parts.len(),
    {
        if parts.len() == 0 { 0 } else { bytes_in_parts(parts.drop_last()) + parts.last().bytes }
    }

    pub open spec fn may_join(parts: Seq<Part>) -> bool {
        &&& 2 <= parts.len()
        &&& forall|i: int| 0 <= i < parts.len() ==>
            (#[trigger] parts[i]).plain && parts[i].alike && parts[i].level == parts[0].level
        &&& rows_in_parts(parts) <= MAX_PACKED_ROWS
        &&& bytes_in_parts(parts) <= MAX_PACKED_BYTES
    }

    proof fn a_prefix_holds_no_more(parts: Seq<Part>, count: int)
        requires 0 <= count <= parts.len(),
        ensures
            0 <= rows_in_parts(parts.take(count)) <= rows_in_parts(parts),
            0 <= bytes_in_parts(parts.take(count)) <= bytes_in_parts(parts),
        decreases parts.len(),
    {
        if count == parts.len() {
            assert(parts.take(count) =~= parts);
            if count > 0 { a_prefix_holds_no_more(parts.drop_last(), count - 1); }
        } else {
            a_prefix_holds_no_more(parts.drop_last(), count);
            assert(parts.drop_last().take(count) =~= parts.take(count));
        }
    }
}

/// The level of the batch that joins a run, or none where the run stays as it is. A batch with a column of its own beside the
/// plain layout, with another schema or with another budget is never joined: its rows would lose what that column says, or be
/// paid for by nobody.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out == if may_join(parts@) && parts@[0].level < u8::MAX { Some((parts@[0].level + 1) as u8) } else { None },
))]
pub fn joined_level(parts: &[Part]) -> Option<u8> {
    if parts.len() < 2 { return None; }
    let level = parts[0].level;
    let mut rows = 0usize;
    let mut bytes = 0usize;
    let mut at = 0usize;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= parts@.len(), 2 <= parts@.len(), level == parts@[0].level,
            rows == rows_in_parts(parts@.take(at as int)), rows <= MAX_PACKED_ROWS,
            bytes == bytes_in_parts(parts@.take(at as int)), bytes <= MAX_PACKED_BYTES,
            forall|i: int| 0 <= i < at ==> (#[trigger] parts@[i]).plain && parts@[i].alike && parts@[i].level == level,
        decreases parts@.len() - at,
    ))]
    while at < parts.len() {
        let part = &parts[at];
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            let next = parts@.take(at as int + 1);
            assert(next.drop_last() =~= parts@.take(at as int));
            assert(next.last() == parts@[at as int]);
            a_prefix_holds_no_more(parts@, at as int + 1);
        }
        if !part.plain || !part.alike || part.level != level { return None; }
        if part.rows > MAX_PACKED_ROWS - rows || part.bytes > MAX_PACKED_BYTES - bytes { return None; }
        rows += part.rows;
        bytes += part.bytes;
        at += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(parts@.take(at as int) =~= parts@); }
    if level == u8::MAX { None } else { Some(level + 1) }
}

/// How many batches at the tail one join takes, or none. They have one level, stay within [`MAX_PACKED_ROWS`] together,
/// and hold at least twice the rows of the largest, so a row is copied a bounded number of times over its life.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires
        forall|batch: &B| #[trigger] weigh.requires((batch,)),
        forall|batch: &B, a: (usize, u8), b: (usize, u8)|
            #[trigger] weigh.ensures((batch,), a) && #[trigger] weigh.ensures((batch,), b) ==> a.0 == b.0,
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
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            forall|batch: &B| #[trigger] weigh.requires((batch,)),
            forall|batch: &B, a: (usize, u8), b: (usize, u8)|
                #[trigger] weigh.ensures((batch,), a) && #[trigger] weigh.ensures((batch,), b) ==> a.0 == b.0,
            count == batches.contents().len(), 0 < count,
            0 < last,
            forall|out: (usize, u8)| #[trigger] weigh.ensures((&batches.contents()[count - 1].1,), out) ==> out.0 == last,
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
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires
        old(batches).contents().len() == old(starts).contents().len(),
        forall|batch: &B| #[trigger] weigh.requires((batch,)),
        forall|batch: &B, a: (usize, u8), b: (usize, u8)|
            #[trigger] weigh.ensures((batch,), a) && #[trigger] weigh.ensures((batch,), b) ==> a.0 == b.0,
        forall|run: &[(u32, B)]| run@.len() > 0 ==> #[trigger] join.requires((run,)),
        forall|batch: &B| #[trigger] share.requires((batch,)),
    ensures
        final(batches).contents().len() == final(starts).contents().len(),
        out ==> final(batches).contents().len() < old(batches).contents().len(),
        !out ==> final(batches).contents() == old(batches).contents() && final(starts).contents() == old(starts).contents(),
        forall|rows_of: RowsOf<B>|
            #[trigger] placed(old(batches).contents(), old(starts).contents(), rows_of)
            && weighs(weigh, rows_of) && joins(join, rows_of) && shares(share, rows_of) ==> {
            &&& placed(final(batches).contents(), final(starts).contents(), rows_of)
            &&& table_rows(final(batches).contents(), rows_of) == table_rows(old(batches).contents(), rows_of)
        },
))]
fn pack_tail<
    B, T: Stack<(u32, B)>, S: Stack<u32>, Weigh: Copy + Fn(&B) -> (usize, u8),
    Join: Copy + Fn(&[(u32, B)]) -> Option<B>, Share: Copy + Fn(&B) -> B,
>(batches: &mut T, starts: &mut S, weigh: Weigh, join: Join, share: Share) -> bool {
    let taken = joinable(&*batches, weigh);
    let Some(taken) = taken else { return false; };
    let count = batches.count();
    let first = count - taken;
    let mut tail: Vec<(u32, B)> = Vec::with_capacity(taken);
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            forall|batch: &B| #[trigger] share.requires((batch,)),
            first + taken == count, count == batches.contents().len(),
            tail@.len() <= taken,
            forall|i: int| 0 <= i < tail@.len() ==>
                #[trigger] share.ensures((&batches.contents()[first + i].1,), tail@[i].1),
        decreases taken - tail@.len(),
    ))]
    while tail.len() < taken {
        let (start, batch) = batches.at(first + tail.len());
        tail.push((*start, share(batch)));
    }
    let Some(joined) = join(tail.as_slice()) else { return false; };
    let start = batches.at(first).0;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! {
        let ghost before = batches.contents();
        let ghost addresses = starts.contents();
    }
    let mut left = count;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            first <= left <= count, count == before.len(), count == addresses.len(),
            batches.contents() == before.take(left as int),
            starts.contents() == addresses.take(left as int),
        decreases left - first,
    ))]
    while left > first {
        batches.remove();
        starts.remove();
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert(before.take(left as int).drop_last() =~= before.take(left - 1));
            assert(addresses.take(left as int).drop_last() =~= addresses.take(left - 1));
        }
        left -= 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost joined_val = joined; }
    batches.add((start, joined));
    starts.add(start);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|rows_of: RowsOf<B>|
            #[trigger] placed(before, addresses, rows_of)
            && weighs(weigh, rows_of) && joins(join, rows_of) && shares(share, rows_of) implies {
            &&& placed(batches.contents(), starts.contents(), rows_of)
            &&& table_rows(batches.contents(), rows_of) == table_rows(before, rows_of)
        } by {
            follows_at(before, 0, rows_of, first as int);
            assert(before.take(first as int) + before.skip(first as int) =~= before);
            rows_join(before.take(first as int), before.skip(first as int), rows_of);
            assert forall|i: int| 0 <= i < tail@.len() implies
                rows_of((#[trigger] tail@[i]).1) == rows_of(before.skip(first as int)[i].1) by {
                assert(share.ensures((&before[first + i].1,), tail@[i].1));
            }
            rows_alike(tail@, before.skip(first as int), rows_of);
            placed_take(before, addresses, first as int, rows_of);
            assert(before.take(count as int) =~= before);
            assert(addresses.take(count as int) =~= addresses);
            assert(rows_of(joined_val) == table_rows(tail@, rows_of));
            placed_push(before.take(first as int), addresses.take(first as int), (start, joined_val), rows_of);
            rows_push(before.take(first as int), (start, joined_val), rows_of);
        }
    }
    true
}

/// How [`add_group`] reads and joins batches.
#[derive(Clone, Copy)]
pub struct Packing<Weigh, Bytes, Alike, Join, Share> {
    /// The rows and the level of a batch.
    pub weigh: Weigh,
    /// The bytes a batch holds.
    pub bytes: Bytes,
    /// Whether two batches have one schema.
    pub alike: Alike,
    /// The batches of a run as one, or nothing when they cannot be joined.
    pub join: Join,
    /// Another handle to a batch.
    pub share: Share,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
    /// What [`add_group`] asks of the functions it is given.
    pub open spec fn packs<
        B, Weigh: Fn(&B) -> (usize, u8), Bytes: Fn(&B) -> usize, Alike: Fn(&B, &B) -> bool,
        Join: Fn(&[(u32, B)]) -> Option<B>, Share: Fn(&B) -> B,
    >(packing: Packing<Weigh, Bytes, Alike, Join, Share>, rows_of: RowsOf<B>) -> bool {
        &&& weighs(packing.weigh, rows_of)
        &&& forall|batch: &B| #[trigger] packing.bytes.requires((batch,))
        &&& forall|one: &B, other: &B| #[trigger] packing.alike.requires((one, other))
        &&& joins(packing.join, rows_of)
        &&& shares(packing.share, rows_of)
    }

    pub open spec fn packing_ready<
        B, Weigh: Fn(&B) -> (usize, u8), Bytes: Fn(&B) -> usize, Alike: Fn(&B, &B) -> bool,
        Join: Fn(&[(u32, B)]) -> Option<B>, Share: Fn(&B) -> B,
    >(packing: Packing<Weigh, Bytes, Alike, Join, Share>) -> bool {
        &&& forall|batch: &B| #[trigger] packing.weigh.requires((batch,))
        &&& forall|batch: &B, a: (usize, u8), b: (usize, u8)|
            #[trigger] packing.weigh.ensures((batch,), a) && #[trigger] packing.weigh.ensures((batch,), b) ==> a.0 == b.0
        &&& forall|batch: &B| #[trigger] packing.bytes.requires((batch,))
        &&& forall|one: &B, other: &B| #[trigger] packing.alike.requires((one, other))
        &&& forall|run: &[(u32, B)]| run@.len() > 0 ==> #[trigger] packing.join.requires((run,))
        &&& forall|batch: &B| #[trigger] packing.share.requires((batch,))
    }

    pub open spec fn total_batch<W, B, Batch: Fn(&W) -> Option<(usize, B)>>(batch: Batch) -> bool {
        &&& forall|write: &W| #[trigger] batch.requires((write,))
        &&& forall|write: &W, a: Option<(usize, B)>, b: Option<(usize, B)>|
            #[trigger] batch.ensures((write,), a) && #[trigger] batch.ensures((write,), b) ==> a == b
    }

    pub open spec fn model_of<W, B, Batch: Fn(&W) -> Option<(usize, B)>>(batch: Batch) -> super::install::BatchModel<W, B> {
        |write: W| choose|held: Option<(usize, B)>| batch.ensures((&write,), held)
    }

    proof fn total_batch_projects<W, B, Batch: Fn(&W) -> Option<(usize, B)>>(batch: Batch)
        requires total_batch(batch),
        ensures
            forall|write: &W, held: Option<(usize, B)>| #[trigger] batch.ensures((write,), held) ==> held == model_of(batch)(*write),
    {
        assert forall|write: &W, held: Option<(usize, B)>| #[trigger] batch.ensures((write,), held)
            implies held == model_of(batch)(*write) by {
            assert(exists|y: Option<(usize, B)>| batch.ensures((write,), y));
            let c = choose|y: Option<(usize, B)>| batch.ensures((write,), y);
            assert(batch.ensures((write,), c));
            assert(model_of(batch)(*write) == c);
        }
    }
}

/// Where the run of new batches from `from` on ends that is worth joining before it is put, or none. Its batches were
/// never joined, have one schema and stay within the limits of one join. This avoids repeated joins of eight rows while a
/// burst of groups commits.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires
        from < incoming@.len(),
        forall|batch: &B| #[trigger] weigh.requires((batch,)),
        forall|batch: &B| #[trigger] bytes.requires((batch,)),
        forall|one: &B, other: &B| #[trigger] alike.requires((one, other)),
    ensures out matches Some(end) ==> from < end <= incoming@.len(),
))]
fn run_end<
    B, Weigh: Copy + Fn(&B) -> (usize, u8), Bytes: Copy + Fn(&B) -> usize, Alike: Copy + Fn(&B, &B) -> bool,
>(incoming: &[(u32, B)], from: usize, weigh: Weigh, bytes: Bytes, alike: Alike) -> Option<usize> {
    let first = &incoming[from].1;
    let (mut rows, level) = weigh(first);
    let mut held = bytes(first);
    if level != 0 || rows == 0 || rows > MAX_PACKED_ROWS / 2 || held > MAX_PACKED_BYTES { return None; }
    let mut end = from + 1;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            from < end <= incoming@.len(), rows <= MAX_PACKED_ROWS, held <= MAX_PACKED_BYTES,
            forall|batch: &B| #[trigger] weigh.requires((batch,)),
            forall|batch: &B| #[trigger] bytes.requires((batch,)),
            forall|one: &B, other: &B| #[trigger] alike.requires((one, other)),
        decreases incoming@.len() - end,
    ))]
    while end < incoming.len() {
        let next = &incoming[end].1;
        let (next_rows, next_level) = weigh(next);
        let next_bytes = bytes(next);
        if next_level != 0 || next_rows == 0 || next_rows > MAX_PACKED_ROWS - rows
            || next_bytes > MAX_PACKED_BYTES - held || !alike(first, next)
        {
            break;
        }
        rows += next_rows;
        held += next_bytes;
        end += 1;
    }
    if end - from < FAN_IN { None } else { Some(end) }
}

/// Puts `incoming` after every row of the table, in order. With `pack` small neighbours are joined, new ones first among
/// themselves. The table then holds the rows it had and after them the rows of every incoming batch.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires
        old(batches).contents().len() == old(starts).contents().len(),
        packing_ready(packing),
    ensures
        final(batches).contents().len() == final(starts).contents().len(),
        forall|rows_of: RowsOf<B>|
            #[trigger] placed(old(batches).contents(), old(starts).contents(), rows_of)
            && follows_on(incoming@, table_rows(old(batches).contents(), rows_of).len() as int, rows_of)
            && packs(packing, rows_of) ==> {
            &&& placed(final(batches).contents(), final(starts).contents(), rows_of)
            &&& table_rows(final(batches).contents(), rows_of)
                == table_rows(old(batches).contents(), rows_of) + table_rows(incoming@, rows_of)
        },
))]
pub fn add_group<
    B, T: Stack<(u32, B)>, S: Stack<u32>, Weigh: Copy + Fn(&B) -> (usize, u8), Bytes: Copy + Fn(&B) -> usize,
    Alike: Copy + Fn(&B, &B) -> bool, Join: Copy + Fn(&[(u32, B)]) -> Option<B>, Share: Copy + Fn(&B) -> B,
>(
    batches: &mut T, starts: &mut S, incoming: &[(u32, B)], pack: bool,
    packing: Packing<Weigh, Bytes, Alike, Join, Share>,
) {
    let Packing { weigh, bytes, alike, join, share } = packing;
    let mut cursor = 0usize;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert(incoming@.take(0) =~= Seq::<(u32, B)>::empty());
        assert forall|rows_of: RowsOf<B>|
            #[trigger] placed(old(batches).contents(), old(starts).contents(), rows_of)
            && follows_on(incoming@, table_rows(old(batches).contents(), rows_of).len() as int, rows_of)
            && packs(packing, rows_of) implies
            table_rows(batches.contents(), rows_of)
                == table_rows(old(batches).contents(), rows_of) + table_rows(incoming@.take(0), rows_of) by {
            let held = table_rows(old(batches).contents(), rows_of);
            assert(held + table_rows(incoming@.take(0), rows_of) =~= held);
        }
    }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            cursor <= incoming@.len(),
            batches.contents().len() == starts.contents().len(),
            packing_ready(packing),
            weigh == packing.weigh, bytes == packing.bytes, alike == packing.alike,
            join == packing.join, share == packing.share,
            forall|rows_of: RowsOf<B>|
                #[trigger] placed(old(batches).contents(), old(starts).contents(), rows_of)
                && follows_on(incoming@, table_rows(old(batches).contents(), rows_of).len() as int, rows_of)
                && packs(packing, rows_of) ==> {
                &&& placed(batches.contents(), starts.contents(), rows_of)
                &&& table_rows(batches.contents(), rows_of)
                    == table_rows(old(batches).contents(), rows_of) + table_rows(incoming@.take(cursor as int), rows_of)
            },
        decreases incoming@.len() - cursor,
    ))]
    while cursor < incoming.len() {
        let start = incoming[cursor].0;
        let ending = if pack { run_end(incoming, cursor, weigh, bytes, alike) } else { None };
        let joined = match ending {
            Some(end) => {
                let run = incoming.split_at(end).0.split_at(cursor).1;
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! { assert(run@ =~= incoming@.subrange(cursor as int, end as int)); }
                match join(run) { Some(batch) => Some((end, batch)), None => None }
            }
            None => None,
        };
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost single = joined is None; }
        let (end, batch) = match joined {
            Some(joined) => joined,
            None => (cursor + 1, share(&incoming[cursor].1)),
        };
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! {
            let ghost prev_batches = batches.contents();
            let ghost prev_starts = starts.contents();
            let ghost added_batch = batch;
        }
        batches.add((start, batch));
        starts.add(start);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|rows_of: RowsOf<B>|
                #[trigger] placed(old(batches).contents(), old(starts).contents(), rows_of)
                && follows_on(incoming@, table_rows(old(batches).contents(), rows_of).len() as int, rows_of)
                && packs(packing, rows_of) implies {
                &&& placed(batches.contents(), starts.contents(), rows_of)
                &&& table_rows(batches.contents(), rows_of)
                    == table_rows(old(batches).contents(), rows_of) + table_rows(incoming@.take(end as int), rows_of)
            } by {
                let held = table_rows(old(batches).contents(), rows_of);
                let from = cursor as int;
                let part = incoming@.subrange(from, end as int);
                if single {
                    assert(part =~= Seq::<(u32, B)>::empty().push(incoming@[from]));
                    rows_push(Seq::<(u32, B)>::empty(), incoming@[from], rows_of);
                    assert(table_rows(part, rows_of) =~= rows_of(incoming@[from].1));
                }
                assert(rows_of(added_batch) == table_rows(part, rows_of));
                assert(incoming@.take(from) + part =~= incoming@.take(end as int));
                rows_join(incoming@.take(from), part, rows_of);
                follows_at(incoming@, held.len() as int, rows_of, from);
                assert(start == held.len() + table_rows(incoming@.take(from), rows_of).len());
                let prev_rows = table_rows(incoming@.take(from), rows_of);
                let added_rows = table_rows(part, rows_of);
                assert((held + prev_rows) + added_rows =~= held + (prev_rows + added_rows));
                placed_push(prev_batches, prev_starts, (start, added_batch), rows_of);
                rows_push(prev_batches, (start, added_batch), rows_of);
            }
        }
        let mut packing_loop = pack;
        #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
            invariant
                batches.contents().len() == starts.contents().len(),
                packing_ready(packing),
                weigh == packing.weigh, join == packing.join, share == packing.share,
                forall|rows_of: RowsOf<B>|
                    #[trigger] placed(old(batches).contents(), old(starts).contents(), rows_of)
                    && follows_on(incoming@, table_rows(old(batches).contents(), rows_of).len() as int, rows_of)
                    && packs(packing, rows_of) ==> {
                    &&& placed(batches.contents(), starts.contents(), rows_of)
                    &&& table_rows(batches.contents(), rows_of)
                        == table_rows(old(batches).contents(), rows_of) + table_rows(incoming@.take(end as int), rows_of)
                },
            decreases batches.contents().len() + if packing_loop { 1int } else { 0int },
        ))]
        while packing_loop {
            let joined = pack_tail(batches, starts, weigh, join, share);
            packing_loop = joined;
        }
        cursor = end;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(incoming@.take(cursor as int) =~= incoming@); }
}

/// Puts the batches of `writes` after every row of the table, whose row count is `count`: the rows it had, at the
/// addresses they had, and then every row of the writes in order. Gives the batches with their addresses and the new row
/// count, or nothing when the addresses run out, before any edit. A write with no row adds none.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires
        old(batches).contents().len() == old(starts).contents().len(),
        total_batch(batch),
        packing_ready(packing),
    ensures
        final(batches).contents().len() == final(starts).contents().len(),
        out is None ==> final(batches).contents() == old(batches).contents(),
        forall|rows_of: RowsOf<B>|
            #[trigger] packs(packing, rows_of)
            && counted(model_of(batch), rows_of)
            && placed(old(batches).contents(), old(starts).contents(), rows_of)
            && count == table_rows(old(batches).contents(), rows_of).len() ==> {
            &&& placed(final(batches).contents(), final(starts).contents(), rows_of)
            &&& match out {
                Some((incoming, end)) => {
                    let before = table_rows(old(batches).contents(), rows_of);
                    let after = table_rows(final(batches).contents(), rows_of);
                    &&& after == before + flat(writes@, write_rows(model_of(batch), rows_of))
                    &&& end == after.len()
                    &&& forall|row: int| 0 <= row < before.len() ==> #[trigger] after[row] == before[row]
                    &&& table_rows(incoming@, rows_of) == flat(writes@, write_rows(model_of(batch), rows_of))
                },
                None => final(batches).contents() == old(batches).contents(),
            }
        },
))]
pub fn append<
    W, B, Batch: Fn(&W) -> Option<(usize, B)>, T: Stack<(u32, B)>, S: Stack<u32>,
    Weigh: Copy + Fn(&B) -> (usize, u8), Bytes: Copy + Fn(&B) -> usize, Alike: Copy + Fn(&B, &B) -> bool,
    Join: Copy + Fn(&[(u32, B)]) -> Option<B>, Share: Copy + Fn(&B) -> B,
>(
    batches: &mut T, starts: &mut S, count: u32, writes: &[W], batch: Batch, pack: bool,
    packing: Packing<Weigh, Bytes, Alike, Join, Share>,
) -> Option<(Vec<(u32, B)>, u32)> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost model = model_of(batch); }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { total_batch_projects(batch); }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(with Ghost(model)))]
    let placing = super::install::laid(writes, count, batch);
    let Some((incoming, end)) = placing else { return None; };
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|rows_of: RowsOf<B>|
            #[trigger] packs(packing, rows_of)
            && counted(model, rows_of)
            && placed(batches.contents(), starts.contents(), rows_of)
            && count == table_rows(batches.contents(), rows_of).len() implies
            follows_on(incoming@, table_rows(batches.contents(), rows_of).len() as int, rows_of)
                && table_rows(incoming@, rows_of) == flat(writes@, write_rows(model, rows_of))
                && end == count + table_rows(incoming@, rows_of).len() by {
            laid_follows_on(writes@, incoming@, count, end, model, rows_of);
            held_rows(writes@, incoming@, model, rows_of);
            prefix_rows(writes@, incoming@, incoming@.len() as int, model, rows_of);
            assert(holding(writes@, model).take(incoming@.len() as int) =~= holding(writes@, model));
            assert(incoming@.take(incoming@.len() as int) =~= incoming@);
        }
    }
    add_group(batches, starts, incoming.as_slice(), pack, packing);
    Some((incoming, end))
}

/// The last batch that starts at or before `row`, and how far `row` lies past its start. In a placed table that is the
/// batch that holds the row (`live_install::a_row_is_found`).
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures match out {
        None => starts@.len() == 0 || row < starts@[0],
        Some((index, offset)) => index < starts@.len() && starts@[index as int] + offset == row
            && (index + 1 < starts@.len() ==> row < starts@[index + 1]),
    },
))]
pub fn locate(starts: &[u32], row: u32) -> Option<(usize, u32)> {
    let test = {
        #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(held => ensures held == (*start <= row)))]
        |start: &u32| -> bool { *start <= row }
    };
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_with! { Ghost(|start: u32| start <= row) }
    let started = cut::partition_point(starts, test);
    if started == 0 { return None; }
    Some((started - 1, row - starts[started - 1]))
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
    /// Where batch `index` of a relation whose batches start at `starts` ends: the next batch's start, and `end`, the
    /// end of the relation's rows, for the last.
    pub open spec fn batch_end(starts: Seq<u32>, end: u64, index: int) -> int {
        if index + 1 < starts.len() { starts[index + 1] as int } else { end as int }
    }
}

/// The first batch that holds `row` or a later row, in a relation whose batches start at `starts` and whose rows end
/// at `end`: the batch [`locate`] finds while `row` is before `end`, and none (the batch count) from `end` on. Every
/// earlier batch ends at or before `row`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires
        forall|i: int, j: int| 0 <= i <= j < starts@.len() ==> starts@[i] <= starts@[j],
        forall|i: int| 0 <= i < starts@.len() ==> starts@[i] <= end,
    ensures
        out <= starts@.len(),
        out < starts@.len() ==> row < batch_end(starts@, end, out as int),
        forall|i: int| 0 <= i < out ==> batch_end(starts@, end, i) <= row,
))]
pub fn first_from(starts: &[u32], row: u32, end: u64) -> usize {
    if row as u64 >= end {
        return starts.len();
    }
    match locate(starts, row) {
        None => 0,
        Some((index, _)) => index,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{MAX_PACKED_BYTES, MAX_PACKED_ROWS, Packing, Part, Stack, add_group, joined_level, locate};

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
    fn a_run_is_joined_only_from_plain_batches_of_one_kind() {
        let part = || Part { rows: MAX_PACKED_ROWS / 2, level: 3, bytes: MAX_PACKED_BYTES / 2, plain: true, alike: true };
        assert_eq!(joined_level(&[part(), part()]), Some(4));
        for other in [
            Part { rows: MAX_PACKED_ROWS / 2 + 1, ..part() }, Part { bytes: MAX_PACKED_BYTES / 2 + 1, ..part() },
            Part { level: 2, ..part() }, Part { plain: false, ..part() }, Part { alike: false, ..part() },
        ] {
            assert_eq!(joined_level(&[part(), other]), None);
        }
        assert_eq!(joined_level(&[part()]), None);
        assert_eq!(joined_level(&[Part { level: u8::MAX, ..part() }, Part { level: u8::MAX, ..part() }]), None);
    }

    #[test]
    fn every_row_keeps_its_address_while_small_batches_join() {
        for (pack, alike) in [(false, true), (true, false), (true, true)] {
            let (mut batches, mut starts, mut rows) = (Vec::<(u32, Batch)>::new(), Vec::<u32>::new(), 0u32);
            for group in [1usize, 9, 1, 1, 20, 3, 1, 1, 1, 1, 1, 1, 1, 1] {
                let mut incoming = Vec::new();
                for size in (0..group).map(|index| index as u32 % 5 + 1) {
                    incoming.push((rows, Batch { rows: (rows..rows + size).collect(), level: 0 }));
                    rows += size;
                }
                add_group(&mut batches, &mut starts, &incoming, pack, Packing {
                    weigh: |batch: &Batch| (batch.rows.len(), batch.level),
                    bytes: |batch: &Batch| batch.rows.len() * 4,
                    alike: |_: &Batch, _: &Batch| alike,
                    join: |run: &[(u32, Batch)]| Some(joined(run)),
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
