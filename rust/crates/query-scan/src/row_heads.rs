//! The next row of the pages that a scan reads together. Each page stands at one row, and the rows leave in the order of
//! their ranks: row by row, the newest version first. The Verus area is `row_heads`.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::{algebra::{cut, heap}, time::{EventHeader, row_rank::{RowRank, precedes}}};

#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::time::row_rank::{no_later, one_order};
#[cfg(verus_keep_ghost)]
use vstd::{multiset::Multiset, prelude::*};

/// The row at which a page stands. The last three parts of `rank` are the priority of the page's source, the row in the page
/// and the place of the page among those of the task.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Head { pub rank: RowRank, pub header: EventHeader }

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn by_rank() -> heap::Order<Head, RowRank> {
    heap::Order {
        valid: |head: Head| true,
        key: |head: Head| head.rank,
        no_later: |left: RowRank, right: RowRank| no_later(left, right),
    }
}

/// The heads stand so that the first is a least one.
pub open spec fn arranged(heads: Seq<Head>) -> bool { heap::ordered_from(by_rank(), heads, 0) }

/// No head has to be read before `head`.
pub open spec fn first_of(head: Head, heads: Seq<Head>) -> bool {
    forall|i: int| 0 <= i < heads.len() ==> no_later(head.rank, (#[trigger] heads[i]).rank)
}

proof fn ranks_are_ordered()
    ensures heap::lawful(by_rank()),
{
    reveal(heap::lawful);
    let earlier = by_rank().no_later;
    assert forall|a: RowRank, b: RowRank| #[trigger] earlier(a, b) || #[trigger] earlier(b, a) by { one_order(a, b, b); }
    assert forall|a: RowRank, b: RowRank, c: RowRank| #[trigger] earlier(a, b) && #[trigger] earlier(b, c)
        implies earlier(a, c) by { one_order(a, b, c); }
}

/// The head at the front is a first one.
proof fn front_is_first(heads: Seq<Head>)
    requires arranged(heads), heads.len() > 0,
    ensures first_of(heads[0], heads),
{
    ranks_are_ordered();
    heap::root_is_least(by_rank(), heads);
    assert forall|i: int| 0 <= i < heads.len() implies no_later(heads[0].rank, (#[trigger] heads[i]).rank) by {
        assert(heap::no_later(by_rank(), heads[0], heads[i]));
    }
}

pub open spec fn at_row(row: u128) -> spec_fn(Head) -> bool { |head: Head| head.rank.0 == row }

/// How many heads stand at a version of `row`.
pub open spec fn standing_at(heads: Seq<Head>, row: u128) -> nat { heads.to_multiset().filter(at_row(row)).len() }

/// `after` answers `next` of a head, which is always a head of a later row.
pub open spec fn goes_past<E, F: Fn(Head) -> Result<Option<Head>, E>>(after: F, next: spec_fn(Head) -> Option<Head>) -> bool {
    &&& forall|head: Head| #[trigger] call_requires(after, (head,))
    &&& forall|head: Head, out: Result<Option<Head>, E>| #[trigger] call_ensures(after, (head,), out)
        ==> (out matches Ok(following) ==> following == next(head))
    &&& forall|head: Head| (#[trigger] next(head)) matches Some(following) ==> head.rank.0 < following.rank.0
}

/// One step past `gone` leaves one head fewer at its row.
proof fn one_fewer_stands(before: Seq<Head>, gone: Head, next: Option<Head>, after: Seq<Head>)
    requires
        before.len() > 0, gone == before[0],
        next matches Some(following) ==> following.rank.0 != gone.rank.0,
        after.to_multiset() =~= heap::succeeded(before, next),
    ensures standing_at(after, gone.rank.0) + 1 == standing_at(before, gone.rank.0),
{
    broadcast use vstd::multiset::group_multiset_axioms;
    let here = at_row(gone.rank.0);
    before.to_multiset_ensures();
    assert(before.contains(gone));
    assert(before.to_multiset().count(gone) > 0);
    let left = before.to_multiset().filter(here);
    assert(left.count(gone) > 0);
    assert forall|head: Head| #[trigger] after.to_multiset().filter(here).count(head) == left.remove(gone).count(head) by {
        assert(after.to_multiset().count(head) == heap::succeeded(before, next).count(head));
    }
    assert(after.to_multiset().filter(here) =~= left.remove(gone));
    assert(Multiset::singleton(gone).subset_of(left));
}

}

#[cfg(verus_keep_ghost)]
verus! {

pub type NextHead = spec_fn(Head) -> Option<Head>;

/// The ids of the rows of a page never fall.
pub open spec fn ascending(ids: Seq<u128>) -> bool {
    forall|i: int, j: int| 0 <= i <= j < ids.len() ==> #[trigger] ids[i] <= #[trigger] ids[j]
}

/// `id_at` reads the id of a row of the page, or refuses.
pub open spec fn reads_ids<E, F: Fn(usize) -> Result<u128, E>>(id_at: F, ids: Seq<u128>) -> bool {
    &&& forall|row: usize| #[trigger] call_requires(id_at, (row,))
    &&& forall|row: usize, out: Result<u128, E>| #[trigger] call_ensures(id_at, (row,), out)
        ==> (out matches Ok(id) ==> row < ids.len() && id == ids[row as int])
}

}

/// The first row after `row` of another id in a page of `rows` rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        row < rows,
        forall|r: usize| #[trigger] call_requires(id_at, (r,)),
    ensures
        forall|ids: Seq<u128>|
            rows == ids.len() && ascending(ids) && ids[row as int] == id && #[trigger] reads_ids(id_at, ids) ==> {
                &&& out matches Ok(Some(next)) ==> row < next < rows && id < ids[next as int]
                    && forall|i: int| row <= i < next ==> #[trigger] ids[i] == id
                &&& out matches Ok(None) ==> forall|i: int| row <= i < rows ==> #[trigger] ids[i] == id
            },
))]
pub(crate) fn later_row<E, F: Fn(usize) -> Result<u128, E>>(row: usize, rows: usize, id: u128, id_at: F) -> Result<Option<usize>, E> {
    // Most rows have few versions, so the next two places are read before the search.
    let mut from = row + 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            row < from <= rows,
            forall|r: usize| #[trigger] call_requires(id_at, (r,)),
            forall|ids: Seq<u128>|
                rows == ids.len() && ascending(ids) && ids[row as int] == id && #[trigger] reads_ids(id_at, ids) ==>
                forall|i: int| row <= i < from ==> #[trigger] ids[i] == id,
        decreases rows - from,
    ))]
    while from < rows && from - row < 3 {
        let here = match id_at(from) { Ok(here) => here, Err(refusal) => return Err(refusal) };
        if id < here { return Ok(Some(from)); }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|ids: Seq<u128>|
                rows == ids.len() && ascending(ids) && ids[row as int] == id && #[trigger] reads_ids(id_at, ids)
                implies ids[from as int] == id by {
                assert(ids[row as int] <= ids[from as int]);
            }
        }
        from += 1;
    }
    let id_at_ref = &id_at;
    let same = {
        #[cfg_attr(verus_keep_ghost, verus_spec(out =>
            ensures forall|ids: Seq<u128>| rows == ids.len() && #[trigger] reads_ids(*id_at_ref, ids)
                ==> (out matches Ok(held) ==> held == (ids[place as int] <= id))
        ))]
        |place: usize| -> Result<bool, E> { match id_at_ref(place) { Ok(here) => Ok(here <= id), Err(refusal) => Err(refusal) } }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|_place: usize| false) }
    let found = cut::try_partition_places(from, rows, same);
    match found {
        Ok(next) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                let all = cut::places(rows as int);
                assert forall|ids: Seq<u128>|
                    rows == ids.len() && ascending(ids) && ids[row as int] == id && #[trigger] reads_ids(id_at, ids) implies {
                    &&& (next < rows ==> row < next < rows && id < ids[next as int]
                        && forall|i: int| row <= i < next ==> #[trigger] ids[i] == id)
                    &&& (next >= rows ==> forall|i: int| row <= i < rows ==> #[trigger] ids[i] == id)
                } by {
                    let still = |place: usize| ids[place as int] <= id;
                    assert(cut::tries_places(same, still));
                    assert forall|i: int, j: int| from <= i < j < rows && still(#[trigger] all[j]) implies still(#[trigger] all[i]) by {
                        assert(all[i] == i as usize && all[j] == j as usize);
                        assert(ids[i] <= ids[j]);
                    }
                    assert(cut::descends(all, still, from as int, rows as int));
                    assert(cut::cut(all, still, from as int, next as int, rows as int));
                    assert forall|i: int| row <= i < next implies #[trigger] ids[i] == id by {
                        assert(ids[row as int] <= ids[i]);
                        if from <= i { assert(still(all[i]) && all[i] == i as usize); }
                    }
                    if next < rows { assert(!still(all[next as int]) && all[next as int] == next); }
                }
            }
            Ok(if next < rows { Some(next) } else { None })
        }
        Err(refusal) => Err(refusal),
    }
}

/// Puts the first head of the pages in front.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    final(heads)@.to_multiset() =~= old(heads)@.to_multiset(),
    arranged(final(heads)@),
))]
pub(crate) fn arrange(heads: &mut Vec<Head>) {
    let rank_of = {
        #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == head.rank))]
        |head: Head| -> RowRank { head.rank }
    };
    let before = {
        #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !no_later(right, left)))]
        |left: RowRank, right: RowRank| -> bool { precedes(left, right) }
    };
    #[cfg(verus_keep_ghost)]
    proof! { ranks_are_ordered(); }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(by_rank()) }
    heap::arrange(heads, rank_of, before);
}

/// Takes the row to read now. Its page goes on to `next`, or ends. Every other page stays where it stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires old(heads)@.len() > 0, arranged(old(heads)@),
    ensures
        out == old(heads)@[0],
        first_of(out, old(heads)@),
        final(heads)@.to_multiset() =~= heap::succeeded(old(heads)@, next),
        arranged(final(heads)@),
))]
pub(crate) fn take(heads: &mut Vec<Head>, next: Option<Head>) -> Head {
    let rank_of = {
        #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == head.rank))]
        |head: Head| -> RowRank { head.rank }
    };
    let before = {
        #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !no_later(right, left)))]
        |left: RowRank, right: RowRank| -> bool { precedes(left, right) }
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        ranks_are_ordered();
        front_is_first(heads@);
    }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(by_rank()) }
    heap::replace_least(heads, next, rank_of, before)
}

/// Leaves the versions of `row` that are not read yet. Each page that stood at one goes on to what `after` gives it, and no
/// other page moves.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        arranged(old(heads)@),
        forall|head: Head| #[trigger] call_requires(after, (head,)),
        forall|head: Head, res: Result<Option<Head>, E>| #[trigger] call_ensures(after, (head,), res)
            ==> (res matches Ok(Some(following)) ==> head.rank.0 < following.rank.0),
        forall|i: int| 0 <= i < old(heads)@.len() ==> row <= (#[trigger] old(heads)@[i]).rank.0,
    ensures
        out is Ok ==> {
            &&& arranged(final(heads)@)
            &&& forall|i: int| 0 <= i < final(heads)@.len() ==> row < (#[trigger] final(heads)@[i]).rank.0
            &&& forall|head: Head| head.rank.0 != row ==>
                #[trigger] old(heads)@.to_multiset().count(head) <= final(heads)@.to_multiset().count(head)
            &&& forall|next: NextHead| #[trigger] goes_past(after, next) ==>
                forall|head: Head| head.rank.0 == row && #[trigger] old(heads)@.to_multiset().count(head) > 0 ==>
                    (next(head) matches Some(following) ==> final(heads)@.to_multiset().count(following) > 0)
        },
))]
pub(crate) fn leave_row<E, F: Fn(Head) -> Result<Option<Head>, E>>(heads: &mut Vec<Head>, row: u128, after: F) -> Result<(), E> {
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            arranged(heads@),
            forall|head: Head| #[trigger] call_requires(after, (head,)),
            forall|head: Head, res: Result<Option<Head>, E>| #[trigger] call_ensures(after, (head,), res)
                ==> (res matches Ok(Some(following)) ==> head.rank.0 < following.rank.0),
            forall|i: int| 0 <= i < heads@.len() ==> row <= (#[trigger] heads@[i]).rank.0,
            forall|head: Head| head.rank.0 != row ==>
                #[trigger] old(heads)@.to_multiset().count(head) <= heads@.to_multiset().count(head),
            forall|next: NextHead| #[trigger] goes_past(after, next) ==>
                forall|head: Head| head.rank.0 == row && #[trigger] old(heads)@.to_multiset().count(head) > 0 ==>
                    heads@.to_multiset().count(head) > 0
                    || (next(head) matches Some(following) ==> heads@.to_multiset().count(following) > 0),
        decreases standing_at(heads@, row),
    ))]
    while !heads.is_empty() && heads[0].rank.0 == row {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = heads@; }
        let head = heads[0];
        let following = match after(head) {
            Ok(following) => following,
            Err(refusal) => return Err(refusal),
        };
        take(heads, following);
        #[cfg(verus_keep_ghost)]
        proof! {
            broadcast use vstd::multiset::group_multiset_axioms;
            one_fewer_stands(before, head, following, heads@);
            before.to_multiset_ensures();
            heads@.to_multiset_ensures();
            assert(before.contains(head));
            assert forall|i: int| 0 <= i < heads@.len() implies row <= (#[trigger] heads@[i]).rank.0 by {
                let one = heads@[i];
                assert(heads@.contains(one));
                assert(heap::succeeded(before, following).count(one) > 0);
                if following != Some(one) {
                    assert(before.to_multiset().count(one) > 0);
                    assert(before.contains(one));
                }
            }
            assert forall|one: Head| one != head implies
                before.to_multiset().count(one) <= #[trigger] heads@.to_multiset().count(one) by {
                assert(heap::succeeded(before, following).count(one) >= before.to_multiset().count(one));
            }
            if let Some(there) = following {
                assert(heap::succeeded(before, following).count(there) > 0);
                assert(heads@.to_multiset().count(there) > 0);
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        if heads@.len() > 0 {
            front_is_first(heads@);
            assert forall|i: int| 0 <= i < heads@.len() implies row < (#[trigger] heads@[i]).rank.0 by {
                assert(no_later(heads@[0].rank, heads@[i].rank));
            }
        }
        heads@.to_multiset_ensures();
        assert forall|next: NextHead| #[trigger] goes_past(after, next) implies
            forall|head: Head| head.rank.0 == row && #[trigger] old(heads)@.to_multiset().count(head) > 0 ==>
                (next(head) matches Some(following) ==> heads@.to_multiset().count(following) > 0) by {
            assert forall|head: Head| head.rank.0 == row && #[trigger] old(heads)@.to_multiset().count(head) > 0 implies
                (next(head) matches Some(following) ==> heads@.to_multiset().count(following) > 0) by {
                if heads@.to_multiset().count(head) > 0 { assert(heads@.contains(head)); }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use rtdb_storage_encoding::{id::Iid, time::EventOp};
    use rtdb_value::{time::Interval, timestamp::Timestamp};

    use super::*;

    fn head((id, time): (u8, i64), page: usize, row: usize) -> Head {
        let header = EventHeader { position: None, iid: Iid([id; 16]), system_from: Timestamp(time), commit_position: 0,
            valid_time: Interval::ALL, op: EventOp::Put };
        Head { rank: header.rank((0, row, page)), header }
    }

    fn read(pages: &[Vec<(u8, i64)>], leaves: impl Fn(u8) -> bool) -> Vec<(u8, i64)> {
        let at = |page: usize, row: usize| pages[page].get(row).map(|version| head(*version, page, row));
        let mut heads: Vec<Head> = (0..pages.len()).filter_map(|page| at(page, 0)).collect();
        arrange(&mut heads);
        let mut out = Vec::new();
        while let Some(&Head { rank: (id, _, _, _, row, page), header }) = heads.first() {
            take(&mut heads, at(page, row + 1));
            out.push((header.iid.0[0], header.system_from.0));
            if leaves(header.iid.0[0]) {
                leave_row(&mut heads, id, |head| {
                    let (_, _, _, _, row, page) = head.rank;
                    let next = (row..pages[page].len()).find(|row| pages[page][*row].0 > head.header.iid.0[0]);
                    Ok::<_, ()>(next.and_then(|row| at(page, row)))
                }).unwrap();
            }
        }
        out
    }

    #[test]
    fn the_next_row_is_the_first_of_a_later_id() {
        let ids = [1, 1, 3, 3, 3, 3, 3, 8_u128];
        let next = |row: usize| later_row(row, ids.len(), ids[row], |at| ids.get(at).copied().ok_or(())).unwrap();
        let later: Vec<_> = (0..ids.len()).map(next).collect();
        assert_eq!(later, [Some(2), Some(2), Some(7), Some(7), Some(7), Some(7), Some(7), None]);
        assert_eq!(later_row(0, 9, 1, |at| if at < 5 { Ok(1) } else { Err(at) }), Err(6));
    }

    #[test]
    fn pages_are_read_as_one_and_a_row_that_is_left_is_left_in_each() {
        let pages = [vec![(1, 9), (1, 3), (4, 2)], vec![(1, 5), (2, 8), (2, 7)], vec![], vec![(1, 5), (4, 6), (5, 1)]];
        assert_eq!(read(&pages, |_| false), [(1, 9), (1, 5), (1, 5), (1, 3), (2, 8), (2, 7), (4, 6), (4, 2), (5, 1)]);
        assert_eq!(read(&pages, |_| true), [(1, 9), (2, 8), (4, 6), (5, 1)]);
        assert_eq!(read(&pages, |id| id == 1), [(1, 9), (2, 8), (2, 7), (4, 6), (4, 2), (5, 1)]);
    }
}
