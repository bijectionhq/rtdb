use crate::production::{Head, Key, from_pages, initialized, minimum, ordered_from,
    ordered_pages, ordered_rows, rank, readable, readable_lengths, remaining_heads,
    take_minimum, valid_heads};
use rtdb_storage_encoding::time::row_rank::{RowRank, no_later, one_version, precedes};
use vstd::{multiset::{Multiset, axiom_multiset_sub, lemma_insert_other_elements_unchanged}, prelude::*};

verus! {

// LAW COMP-1-HEAP-SIGNED-ORDER.
pub fn an_equal_iid_prefers_the_later_system_time(iid: u128, earlier: i64, later: i64)
    requires earlier < later,
{
    let chosen = precedes((iid, later, (0, 0), 0, 0, 0), (iid, earlier, (u128::MAX, u64::MAX), 0, 0, 0));
    let tie = precedes((iid, later, (0, 0), 0, 0, 0), (iid, later, (0, 0), 0, 0, 0));
    assert(chosen && !tie);
}

pub fn equal_commit_times_prefer_the_later_assertion(iid: u128, time: i64, earlier: (u128, u64), later: (u128, u64))
    requires earlier.0 < later.0 || (earlier.0 == later.0 && earlier.1 < later.1),
{
    let chosen = precedes((iid, time, later, 1, 1, 1), (iid, time, earlier, 0, 0, 0));
    let reverse = precedes((iid, time, earlier, 0, 0, 0), (iid, time, later, 1, 1, 1));
    assert(chosen && !reverse);
}

pub fn equal_assertions_prefer_the_earlier_scan_source(iid: u128, time: i64, position: (u128, u64), first: usize, last: usize)
    requires first < last,
{
    let chosen = precedes((iid, time, position, first, usize::MAX, usize::MAX), (iid, time, position, last, 0, 0));
    let reverse = precedes((iid, time, position, last, 0, 0), (iid, time, position, first, usize::MAX, usize::MAX));
    assert(chosen && !reverse);
}

/// The key of one stored piece comes before that of another: by row, then the newest version first, then by valid time.
// lean-link: compaction_heap = RTDB.Repr.keyFieldsBefore
pub open spec fn key_before(
    left_iid: nat, left_system: int, left_ordinal: nat, left_valid: int,
    right_iid: nat, right_system: int, right_ordinal: nat, right_valid: int,
) -> bool {
    left_iid < right_iid || (left_iid == right_iid &&
        (left_system > right_system || (left_system == right_system &&
            (left_ordinal > right_ordinal ||
                (left_ordinal == right_ordinal && left_valid < right_valid)))))
}

/// A merge reads two versions in the order of their keys, whatever valid times they start at. A key has no transaction, so
/// the two are of one.
pub fn two_versions_are_read_in_key_order(left: RowRank, right: RowRank, left_valid: i64, right_valid: i64)
    requires left.2.0 == right.2.0, !one_version(left, right),
{
    let chosen = precedes(left, right);
    assert(chosen == key_before(left.0 as nat, left.1 as int, left.2.1 as nat, left_valid as int,
        right.0 as nat, right.1 as int, right.2.1 as nat, right_valid as int));
}

// LAW COMP-1-HEAP-INITIAL-HEADS.
pub fn every_nonempty_page_contributes_exactly_one_head<L: Fn(usize) -> usize, K: Fn(Head) -> Key + Copy>(
    count: usize, length_of: L, key_of: K, pages: Ghost<Seq<Seq<Key>>>,
)
    requires
        count == pages@.len(), readable_lengths(length_of, pages@), readable(key_of, pages@),
        ordered_pages(pages@, pages@.len() as int),
{
    let heads = from_pages(count, length_of, key_of).unwrap();
    assert(initialized(heads@, pages@, count as int) && minimum(heads@, pages@));
}

// LAW COMP-1-HEAP-EMITTED-COORDINATE.
pub fn extraction_reports_the_selected_occurrence<K: Fn(Head) -> Key + Copy>(heads: &mut Vec<Head>,
    page_length: usize, key_of: K, pages: Ghost<Seq<Seq<Key>>>,
)
    requires
        old(heads)@.len() > 0, valid_heads(old(heads)@, pages@), readable(key_of, pages@),
        ordered_from(old(heads)@, pages@, 0), page_length == pages@[old(heads)@[0].0 as int].len(),
{
    let ghost original = heads@;
    let emitted = take_minimum(heads, page_length, key_of);
    assert(emitted == original[0]);
}

proof fn remaining_coordinate_came_from_a_page(original: Seq<Head>, page_length: nat, remaining: Head)
    requires
        original.len() > 0, original[0].1 < page_length,
        remaining_heads(original, page_length).count(remaining) > 0,
    ensures original.contains(remaining) || (
        original[0].1 as int + 1 < page_length && remaining == (original[0].0, (original[0].1 as int + 1) as usize)
    ),
{
    let selected = original[0];
    let next = (selected.0, (selected.1 as int + 1) as usize);
    if selected.1 as int + 1 >= page_length || remaining != next {
        let bag = original.to_multiset();
        let other = bag.remove(selected);
        if selected.1 as int + 1 < page_length {
            lemma_insert_other_elements_unchanged(other, next, remaining);
        }
        assert(other.count(remaining) > 0);
        axiom_multiset_sub(bag, Multiset::singleton(selected), remaining);
        original.to_multiset_ensures();
        assert(bag.count(remaining) > 0);
    }
}

proof fn old_head_is_no_earlier(original: Seq<Head>, pages: Seq<Seq<Key>>, remaining: Head)
    requires minimum(original, pages), original.contains(remaining),
    ensures no_later(rank(pages, original[0]), rank(pages, remaining)),
{
    let at = choose|at: int| 0 <= at < original.len() && original[at] == remaining;
    assert(no_later(rank(pages, original[0]), rank(pages, original[at])));
}

proof fn adjacent_rows_are_ordered(page: Seq<Key>, row: int)
    requires 0 <= row && row + 1 < page.len(), ordered_rows(page, page.len() as int),
    ensures no_later(page[row], page[row + 1]),
{
}

// LAW COMP-1-HEAP-EMISSIONS-ORDERED.
pub fn every_remaining_head_is_at_or_after_the_minimum<K: Fn(Head) -> Key + Copy>(heads: &mut Vec<Head>,
    page_length: usize, key_of: K, pages: Ghost<Seq<Seq<Key>>>,
)
    requires
        old(heads)@.len() > 0, valid_heads(old(heads)@, pages@), readable(key_of, pages@),
        ordered_from(old(heads)@, pages@, 0), page_length == pages@[old(heads)@[0].0 as int].len(),
        ordered_pages(pages@, pages@.len() as int),
{
    let ghost original = heads@;
    let emitted = take_minimum(heads, page_length, key_of);
    proof {
        assert(emitted == original[0]);
        heads@.to_multiset_ensures();
        assert forall|i: int| 0 <= i < heads@.len()
            implies no_later(rank(pages@, emitted), rank(pages@, #[trigger] heads@[i])) by {
            let remaining = heads@[i];
            assert(heads@.contains(remaining));
            remaining_coordinate_came_from_a_page(original, page_length as nat, remaining);
            if original.contains(remaining) {
                old_head_is_no_earlier(original, pages@, remaining);
            } else {
                let page = pages@[emitted.0 as int];
                assert(ordered_rows(page, page.len() as int));
                adjacent_rows_are_ordered(page, emitted.1 as int);
            }
        }
    }
}

/// A row of the pages: its stream and its number there.
pub open spec fn is_row(pages: Seq<Seq<Key>>, row: Head) -> bool { row.0 < pages.len() && row.1 < pages[row.0 as int].len() }

/// The run has each row of the pages at one place.
pub open spec fn each_row_once(run: Seq<Head>, pages: Seq<Seq<Key>>) -> bool {
    &&& run.no_duplicates()
    &&& forall|row: Head| #[trigger] run.contains(row) <==> is_row(pages, row)
}

/// No row of the run comes after a later one in the order of the merge.
pub open spec fn runs_in_order(run: Seq<Head>, pages: Seq<Seq<Key>>) -> bool {
    forall|i: int, j: int| 0 <= i < j < run.len()
        ==> no_later(rank(pages, #[trigger] run[i]), rank(pages, #[trigger] run[j]))
}

/// How many rows of the first `n` pages stand from `next` on.
#[verifier::opaque]
spec fn left(pages: Seq<Seq<Key>>, next: Seq<int>, n: int) -> int
    decreases n,
{
    if n <= 0 { 0 } else { left(pages, next, n - 1) + pages[n - 1].len() - next[n - 1] }
}

proof fn one_row_fewer_is_left(pages: Seq<Seq<Key>>, next: Seq<int>, stream: int, n: int)
    requires 0 <= stream < next.len(), next.len() == pages.len(), 0 <= n <= pages.len(),
    ensures left(pages, next.update(stream, next[stream] + 1), n) == left(pages, next, n) - if stream < n { 1int } else { 0 },
    decreases n,
{
    reveal(left);
    if n > 0 { one_row_fewer_is_left(pages, next, stream, n - 1); }
}

proof fn rows_are_left(pages: Seq<Seq<Key>>, next: Seq<int>, n: int)
    requires next.len() == pages.len(), 0 <= n <= pages.len(), forall|s: int| 0 <= s < pages.len() ==> #[trigger] next[s] <= pages[s].len(),
    ensures left(pages, next, n) >= 0,
    decreases n,
{
    reveal(left);
    if n > 0 {
        rows_are_left(pages, next, n - 1);
        assert(next[n - 1] <= pages[n - 1].len());
    }
}

/// The heads are the rows at `next` of each page that has one left, each once.
spec fn heads_stand(heads: Seq<Head>, pages: Seq<Seq<Key>>, next: Seq<int>) -> bool {
    &&& next.len() == pages.len()
    &&& forall|s: int| 0 <= s < pages.len() ==> 0 <= #[trigger] next[s] <= pages[s].len()
    &&& forall|head: Head| #[trigger] heads.to_multiset().count(head)
            == if is_row(pages, head) && head.1 == next[head.0 as int] { 1nat } else { 0nat }
}

/// The run holds the rows before `next` of each page, each once, in order, and before every row that is left.
spec fn taken_before(run: Seq<Head>, pages: Seq<Seq<Key>>, next: Seq<int>) -> bool {
    &&& run.no_duplicates()
    &&& forall|row: Head| #[trigger] run.contains(row) <==> is_row(pages, row) && row.1 < next[row.0 as int]
    &&& runs_in_order(run, pages)
    &&& forall|i: int, row: Head| 0 <= i < run.len() && is_row(pages, row) && next[row.0 as int] <= row.1
            ==> no_later(rank(pages, #[trigger] run[i]), #[trigger] rank(pages, row))
}

proof fn a_page_falls(page: Seq<Key>, from: int, to: int)
    requires 0 <= from <= to < page.len(), ordered_rows(page, page.len() as int),
    ensures no_later(page[from], page[to]),
    decreases to - from,
{
    if from < to {
        a_page_falls(page, from, to - 1);
        adjacent_rows_are_ordered(page, to - 1);
    }
}

/// The least head comes before every row that is left, in whichever page.
proof fn the_least_head_is_the_least_row_left(heads: Seq<Head>, pages: Seq<Seq<Key>>, next: Seq<int>, row: Head)
    requires
        heads.len() > 0, heads_stand(heads, pages, next), minimum(heads, pages), ordered_pages(pages, pages.len() as int),
        is_row(pages, row), next[row.0 as int] <= row.1,
    ensures no_later(rank(pages, heads[0]), rank(pages, row)),
{
    let stream = row.0 as int;
    let head: Head = (row.0, next[stream] as usize);
    assert(0 <= next[stream] <= row.1);
    assert(is_row(pages, head));
    assert(heads.to_multiset().count(head) == 1);
    heads.to_multiset_ensures();
    assert(heads.contains(head));
    old_head_is_no_earlier(heads, pages, head);
    assert(ordered_rows(pages[stream], pages[stream].len() as int));
    a_page_falls(pages[stream], next[stream], row.1 as int);
}

/// Taking the least head moves its page on by one row and leaves the others where they stand.
proof fn the_heads_move_on(heads: Seq<Head>, after: Seq<Head>, pages: Seq<Seq<Key>>, next: Seq<int>)
    requires
        heads.len() > 0, heads_stand(heads, pages, next), is_row(pages, heads[0]),
        pages[heads[0].0 as int].len() <= usize::MAX,
        after.to_multiset() =~= remaining_heads(heads, pages[heads[0].0 as int].len()),
    ensures
        next[heads[0].0 as int] == heads[0].1,
        heads_stand(after, pages, next.update(heads[0].0 as int, heads[0].1 + 1)),
{
    broadcast use vstd::multiset::group_multiset_properties;
    let root = heads[0];
    let stream = root.0 as int;
    let length = pages[stream].len();
    let bag = heads.to_multiset();
    heads.to_multiset_ensures();
    assert(heads.contains(root));
    assert(bag.count(root) > 0);
    assert(next[stream] == root.1);
    let moved = next.update(stream, root.1 + 1);
    let follower: Head = (root.0, (root.1 + 1) as usize);
    assert forall|head: Head| #[trigger] after.to_multiset().count(head)
        == if is_row(pages, head) && head.1 == moved[head.0 as int] { 1nat } else { 0nat } by {
        assert(bag.count(head) == if is_row(pages, head) && head.1 == next[head.0 as int] { 1nat } else { 0nat });
        assert(bag.remove(root).count(head) == if head == root { 0nat } else { bag.count(head) });
        if is_row(pages, head) && head.0 as int == stream {
            assert(moved[head.0 as int] == root.1 + 1);
            if head.1 == root.1 { assert(head == root); }
        }
        if root.1 as int + 1 < length {
            assert(follower.1 == root.1 + 1);
            assert(bag.remove(root).insert(follower).count(head)
                == bag.remove(root).count(head) + if head == follower { 1nat } else { 0nat });
        }
    }
    assert forall|s: int| 0 <= s < pages.len() implies 0 <= #[trigger] moved[s] <= pages[s].len() by {
        assert(0 <= next[s] <= pages[s].len());
    }
}

/// The run after one more row.
proof fn the_run_takes_the_least_row(run: Seq<Head>, heads: Seq<Head>, pages: Seq<Seq<Key>>, next: Seq<int>)
    requires
        heads.len() > 0, heads_stand(heads, pages, next), minimum(heads, pages), ordered_pages(pages, pages.len() as int),
        is_row(pages, heads[0]), next[heads[0].0 as int] == heads[0].1, taken_before(run, pages, next),
    ensures taken_before(run.push(heads[0]), pages, next.update(heads[0].0 as int, heads[0].1 + 1)),
{
    let root = heads[0];
    let stream = root.0 as int;
    let longer = run.push(root);
    let moved = next.update(stream, root.1 + 1);
    assert(!run.contains(root));
    assert forall|i: int, j: int| 0 <= i < longer.len() && 0 <= j < longer.len() && i != j implies longer[i] != longer[j] by {
        if i == run.len() { assert(run.contains(run[j])); }
        if j == run.len() { assert(run.contains(run[i])); }
    }
    assert forall|row: Head| #[trigger] longer.contains(row) <==> is_row(pages, row) && row.1 < moved[row.0 as int] by {
        if run.contains(row) {
            let i = choose|i: int| 0 <= i < run.len() && run[i] == row;
            assert(longer[i] == row);
        }
        assert(longer[run.len() as int] == root);
        if longer.contains(row) && row != root {
            let i = choose|i: int| 0 <= i < longer.len() && longer[i] == row;
            assert(run[i] == row);
            assert(run.contains(row));
        }
        if is_row(pages, row) && row.1 < moved[row.0 as int] && !(row.1 < next[row.0 as int]) { assert(row == root); }
    }
    assert forall|i: int, j: int| 0 <= i < j < longer.len()
        implies no_later(rank(pages, #[trigger] longer[i]), rank(pages, #[trigger] longer[j])) by {
        if j == run.len() { assert(no_later(rank(pages, run[i]), rank(pages, root))); }
    }
    assert forall|i: int, row: Head| 0 <= i < longer.len() && is_row(pages, row) && moved[row.0 as int] <= row.1
        implies no_later(rank(pages, #[trigger] longer[i]), #[trigger] rank(pages, row)) by {
        assert(next[row.0 as int] <= row.1);
        if i == run.len() {
            the_least_head_is_the_least_row_left(heads, pages, next, row);
        } else {
            assert(no_later(rank(pages, run[i]), rank(pages, row)));
        }
    }
}

/// The run of a merge, drawn as `planner::RowHeap::next` draws it: until no head is left, each time from the page of the first
/// one. It holds each row of the pages once and falls in the order of the merge. Pages out of order give no run.
// LAW COMP-1-HEAP-RUN.
pub fn a_run_holds_each_row_once_in_order<L: Fn(usize) -> usize + Copy, K: Fn(Head) -> Key + Copy>(
    count: usize, length_of: L, key_of: K, pages: Ghost<Seq<Seq<Key>>>,
) -> (out: Option<Vec<Head>>)
    requires
        count == pages@.len(), readable_lengths(length_of, pages@), readable(key_of, pages@),
    ensures
        (out is Some) == ordered_pages(pages@, pages@.len() as int),
        out matches Some(run) ==> (each_row_once(run@, pages@) && runs_in_order(run@, pages@)),
{
    let mut heads = match from_pages(count, length_of, key_of) {
        Some(heads) => heads,
        None => return None,
    };
    let mut run: Vec<Head> = Vec::new();
    let ghost mut next: Seq<int> = Seq::new(pages@.len(), |s: int| 0int);
    proof {
        assert forall|head: Head| #[trigger] heads@.to_multiset().count(head)
            == if is_row(pages@, head) && head.1 == next[head.0 as int] { 1nat } else { 0nat } by {
            if is_row(pages@, head) { assert(next[head.0 as int] == 0); }
        }
        assert forall|row: Head| #[trigger] run@.contains(row) <==> is_row(pages@, row) && row.1 < next[row.0 as int] by {
            if is_row(pages@, row) { assert(next[row.0 as int] == 0); }
        }
        rows_are_left(pages@, next, pages@.len() as int);
    }
    while heads.len() > 0
        invariant
            count == pages@.len(), readable_lengths(length_of, pages@), readable(key_of, pages@),
            ordered_pages(pages@, pages@.len() as int), valid_heads(heads@, pages@), ordered_from(heads@, pages@, 0),
            minimum(heads@, pages@), heads_stand(heads@, pages@, next), taken_before(run@, pages@, next),
            left(pages@, next, pages@.len() as int) >= 0,
        decreases left(pages@, next, pages@.len() as int),
    {
        let ghost before = heads@;
        assert(crate::production::valid_head(pages@, before[0]));
        let stream = heads[0].0;
        let length = length_of(stream);
        let head = take_minimum(&mut heads, length, key_of);
        proof {
            the_heads_move_on(before, heads@, pages@, next);
            the_run_takes_the_least_row(run@, before, pages@, next);
            one_row_fewer_is_left(pages@, next, stream as int, pages@.len() as int);
            next = next.update(stream as int, head.1 + 1);
            rows_are_left(pages@, next, pages@.len() as int);
        }
        run.push(head);
    }
    proof {
        assert forall|row: Head| #[trigger] run@.contains(row) <==> is_row(pages@, row) by {
            if is_row(pages@, row) && !run@.contains(row) {
                let head: Head = (row.0, next[row.0 as int] as usize);
                assert(0 <= next[row.0 as int] <= row.1);
                assert(is_row(pages@, head));
                assert(heads@.to_multiset().count(head) == 1);
                heads@.to_multiset_ensures();
                assert(heads@.contains(head));
            }
        }
    }
    Some(run)
}

/// The order of Lean `Event.order`: the position of the commit, then the ordinal of the operation. `left` is the newer.
pub open spec fn newer_event(left: (u128, u64), right: (u128, u64)) -> bool {
    right.0 < left.0 || (right.0 == left.0 && right.1 < left.1)
}

/// PREMISE. Each caller of `system_time::assign` hands over the time of the commit before its own, or a later one. `assign`
/// answers with a later time than the one it is handed, so along the positions of a history the times do not fall, and the
/// rows of one commit share its time. Rows without a position, which stand in bucket zero, are left out.
pub open spec fn each_commit_was_assigned_after_the_one_before(pages: Seq<Seq<Key>>) -> bool {
    forall|a: Head, b: Head| is_row(pages, a) && is_row(pages, b)
        && 0 < (#[trigger] rank(pages, a)).2.0 && rank(pages, a).2.0 <= (#[trigger] rank(pages, b)).2.0
        ==> rank(pages, a).1 <= rank(pages, b).1 && (rank(pages, a).2.0 == rank(pages, b).2.0 ==> rank(pages, a).1 == rank(pages, b).1)
}

/// PREMISE. No two rows of one entity have the same position and ordinal. A commit numbers its operations, and no two inputs
/// hold a row in common. The parts of a split row do share both, and only a row without a position is ever split
/// (`compact::same_time_step::stays_whole`).
pub open spec fn no_event_is_there_twice(pages: Seq<Seq<Key>>) -> bool {
    forall|a: Head, b: Head| is_row(pages, a) && is_row(pages, b) && a != b
        && (#[trigger] rank(pages, a)).0 == (#[trigger] rank(pages, b)).0 && 0 < rank(pages, a).2.0
        ==> rank(pages, a).2 != rank(pages, b).2
}

/// Along the run the events of one entity fall strictly in Lean's `Event.order`.
// LAW COMP-1-HEAP-EVENT-ORDER.
pub proof fn a_run_falls_strictly_in_event_order(run: Seq<Head>, pages: Seq<Seq<Key>>)
    requires
        each_row_once(run, pages), runs_in_order(run, pages), each_commit_was_assigned_after_the_one_before(pages),
        no_event_is_there_twice(pages),
    ensures forall|i: int, j: int| 0 <= i < j < run.len()
        && rank(pages, #[trigger] run[i]).0 == rank(pages, #[trigger] run[j]).0
        && 0 < rank(pages, run[i]).2.0 && 0 < rank(pages, run[j]).2.0
        ==> newer_event(rank(pages, run[i]).2, rank(pages, run[j]).2),
{
    assert forall|i: int, j: int| 0 <= i < j < run.len()
        && rank(pages, #[trigger] run[i]).0 == rank(pages, #[trigger] run[j]).0
        && 0 < rank(pages, run[i]).2.0 && 0 < rank(pages, run[j]).2.0
        implies newer_event(rank(pages, run[i]).2, rank(pages, run[j]).2) by {
        let (left, right) = (rank(pages, run[i]), rank(pages, run[j]));
        assert(run.contains(run[i]) && run.contains(run[j]));
        assert(run[i] != run[j]);
        assert(no_later(left, right));
        assert(left.2 != right.2);
        if left.2.0 <= right.2.0 { assert(left.1 <= right.1); }
    }
}

}
