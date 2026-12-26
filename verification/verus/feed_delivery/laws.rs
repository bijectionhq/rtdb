// What the pages of one feed give together. `rtdb_typed::changes::owed` decides both ends of a page: the page builder
// (`adapter-server/src/protocol/pages.rs`), the scan (`AdapterChangesRequest::retains_event`) and the check of each reply
// (`fields::change_groups`) use it.
use crate::clear_history::{Entry, Leaves, is_clear};
use crate::coverage::{Coverage, Interval, end_spec};
use crate::scoped_number::scoped_number;
use crate::delivery::{Keep, RestoreStep, examined, expired, floor_after, is_expired, is_owed, is_within, keep, owed, restore_step, stays_clear, within};
use crate::line_point::{LinePoint, recorded_version, retained_upper};
use crate::page_end::{FeedStop, GroupStep, PageBound, PageEnd, before_stop, first_stop, group_step, page_bound, page_end};
use crate::page_start::PageStart;
use crate::position::{TransactionKey, rises};
use crate::replaced::{PutOrigin, Replaced, replaced};
use crate::told::{EditKeeps, EditSeen, PutSeen, PutTold, RemovalSeen, edit_keeps, names_series, told_of_end, told_of_put};
use crate::row_commit::RowCommit;
use crate::signers::{Continuation, on_line, passed_on, signer, takes_turn, turns_within};
use crate::signed_line::{Coverage as Addresses, begun, coverage, covers, latest, possible, trimmed};
use vstd::prelude::*;

verus! {

/// One range may advance on either page. Its evidence cannot exceed the delivery prefix.
fn range_union_releases_exactly_the_covered_prefix(prior: u64, offered: u64, same_end: bool, stop: u64, p: u64) {
    let joined = crate::feed_step::extend_range(prior, offered, same_end);
    match joined {
        None => { assert(!same_end); },
        Some(held) => {
            let released = crate::delivery::intersect_source(held, stop);
            assert(same_end);
            assert((p <= released) <==> (p <= stop && (p <= prior || p <= offered)));
        },
    }
}

/// No change strictly after the opening can be acknowledged past a witness or the requested end.
fn invalidation_keeps_a_subwindow(after: u64, upper: u64, head: u64, count: usize, invalidated: u64, p: u64) {
    if crate::feed_step::open_window(after, upper, head, count) {
        let stop = crate::feed_step::witness_end(after, invalidated, upper);
        let valid = crate::feed_step::open_window(after, stop, head, count);
        assert(valid);
        assert(after < p ==> ((p <= stop) <==> (p <= invalidated && p <= upper)));
    }
}

fn restore_requires_a_marker(cap: u64, after: u64, marker: u64, head: u64, through: u64) {
    if crate::feed_step::restore_here(cap, after, marker, head) {
        assert(!stays_clear(after, through, cap, marker));
    }
}

/// With the same measured size, a native reservation fits the reader's limits and spends one slot.
fn funded_delivery_fits_both_counts(
    used: usize, limit: usize, groups: usize, cap: usize, bytes: usize, ceiling: usize, hard: usize,
) {
    let reserved = crate::delivery::native_charge(used, limit, groups, cap, bytes, ceiling, hard);
    if let Some(next) = reserved {
        let fits = crate::delivery::within_limits(next, limit, bytes, ceiling);
        assert(fits && next == used + 1 && groups <= cap && (next == 1 || bytes <= ceiling));
        assert(bytes <= hard);
    }
}

/// No previous database can own a routed receipt above a validated line's cut.
/// A read may see such a receipt only below its placement and without local slots.
fn beyond_the_cut_only_the_current_database_signs(
    held: &[Continuation], version: crate::coord::Version, current: [u8; 16],
    floor: crate::coord::Version, cut: crate::coord::Version, placement: crate::coord::Version, local: bool,
) {
    let ordered = turns_within(held, floor, cut);
    let admitted = on_line(version, floor, cut, placement, local);
    let database = signer(held, version, current);
    let advances = takes_turn(held, version);
    if ordered && admitted && cut.0 < version.0 {
        assert(!local && floor.0 <= version.0 < placement.0);
        proof {
            let at = choose|i: int| #[trigger] passed_on(held@, version.0, i)
                && database == if i < held@.len() { held@[i].database } else { current };
            if at < held@.len() {
                assert(held@[at].through.0 <= cut.0);
            }
            assert(database == current);
            if held@.len() > 0 {
                assert(held@.last() == held@[held@.len() - 1]);
                assert(held@[held@.len() - 1].through.0 <= cut.0);
            }
            assert(advances);
        }
    }
}

/// The scoped scan follows the ordinary cursor rule, and neither order repeats the last group.
fn scoped_resume_excludes_the_last_group(raw: u64, floor: u64, at: u64, after: u64, upper: u64) {
    let admitted = crate::page_step::in_page(raw, floor, at, after, upper);
    assert(admitted == (raw > floor && is_within(at, after, upper, false)));
    if admitted {
        let up = crate::page_step::resume_at(at, false);
        let down = crate::page_step::resume_at(at, true);
        assert(!is_within(at, up, upper, false));
        assert(!is_within(at, after, down, false));
        assert(after <= down < at);
    }
}

fn an_admitted_page_reads_to_the_interval_end(after: u64, until: Option<u64>, head: u64)
    requires after <= head, until matches Some(end) ==> after <= end,
{
    let bound = page_bound(after, until, head);
    assert(bound == PageBound::Through(end_spec(until, head)));
}

/// A delivery is its version and its rank in the version, by receipt and then by interest. A cursor names a whole
/// version, or a delivery in it.
pub type Delivery = (u64, int);
pub type Cursor = (u64, Option<int>);

pub open spec fn lies_after(d: Delivery, c: Cursor) -> bool {
    is_owed(d.0, c.0, match c.1 { Some(rank) => Some(d.1 > rank), None => None })
}

pub open spec fn gives(d: Delivery, cursors: Seq<Cursor>, page: int) -> bool {
    lies_after(d, cursors[page]) && !lies_after(d, cursors[page + 1])
}

/// The cursor a page returns is not before the one it was asked for.
pub open spec fn goes_on(cursors: Seq<Cursor>, page: int) -> bool {
    let (from, to) = (cursors[page], cursors[page + 1]);
    from.0 < to.0 || (from.0 == to.0 && match (from.1, to.1) {
        (_, None) => true,
        (Some(first), Some(next)) => first <= next,
        (None, Some(_)) => false,
    })
}

pub open spec fn feed(cursors: Seq<Cursor>) -> bool {
    forall|page: int| 0 <= page < cursors.len() - 1 ==> #[trigger] goes_on(cursors, page)
}

proof fn a_later_cursor_leaves_less(d: Delivery, cursors: Seq<Cursor>, i: int, j: int)
    requires feed(cursors), 0 <= i <= j < cursors.len(), lies_after(d, cursors[j]),
    ensures lies_after(d, cursors[i]),
    decreases j - i,
{
    if i < j {
        assert(goes_on(cursors, j - 1));
        a_later_cursor_leaves_less(d, cursors, i, j - 1);
    }
}

proof fn some_page_up_to(d: Delivery, cursors: Seq<Cursor>, n: int)
    requires 0 < n < cursors.len(), lies_after(d, cursors[0]), !lies_after(d, cursors[n]),
    ensures exists|page: int| 0 <= page < n && gives(d, cursors, page),
    decreases n,
{
    if lies_after(d, cursors[n - 1]) {
        assert(gives(d, cursors, n - 1));
    } else {
        some_page_up_to(d, cursors, n - 1);
    }
}

/// From the first cursor to the last, some page gives each delivery.
pub proof fn some_page_gives_each_delivery(d: Delivery, cursors: Seq<Cursor>)
    requires cursors.len() > 1, lies_after(d, cursors[0]), !lies_after(d, cursors.last()),
    ensures exists|page: int| 0 <= page < cursors.len() - 1 && gives(d, cursors, page),
{
    some_page_up_to(d, cursors, cursors.len() - 1);
}

/// And no other page gives it.
pub proof fn no_two_pages_give_a_delivery(d: Delivery, cursors: Seq<Cursor>, i: int, j: int)
    requires feed(cursors), 0 <= i < j < cursors.len() - 1,
    ensures !(gives(d, cursors, i) && gives(d, cursors, j)),
{
    if gives(d, cursors, j) {
        a_later_cursor_leaves_less(d, cursors, i + 1, j);
    }
}

/// What a page gives lies before everything a later page gives.
pub proof fn pages_are_in_order(first: Delivery, second: Delivery, cursors: Seq<Cursor>, i: int, j: int)
    requires feed(cursors), 0 <= i < j < cursors.len() - 1, gives(first, cursors, i), gives(second, cursors, j),
    ensures first.0 < second.0 || (first.0 == second.0 && first.1 < second.1),
{
    a_later_cursor_leaves_less(second, cursors, i + 1, j);
}

/// The production check decides the order above.
pub fn production_decides_the_order(at: u64, rank: u64, after: u64, event: Option<u64>) {
    let past = match event { Some(event) => Some(rank > event), None => None };
    let out = owed(at, after, past);
    assert(out == lies_after((at, rank as int), (after, match event { Some(event) => Some(event as int), None => None })));
}

/// The scan skips a stored version by its position alone, before its receipt is known. It skips none that is owed.
pub proof fn the_scan_reads_every_owed_version(at: u64, after: u64, through: u64, past: Option<bool>)
    requires is_owed(at, after, past), at <= through,
    ensures is_within(at, after, through, past is Some),
{}

/// A page that resumes at a receipt it has already given still reaches a new one.
pub fn a_resumed_page_advances(limit: usize) {
    let receipts = examined(limit, true);
    assert(receipts > 1);
}

/// A page holds no version that a restore undid, and does not pass one without naming it.
pub proof fn a_page_holds_no_undone_version(spans: Seq<(u64, u64)>, after: u64, through: u64, at: u64)
    requires
        forall|i: int| 0 <= i < spans.len() ==> stays_clear(after, through, (#[trigger] spans[i]).0, spans[i].1),
        after < at <= through,
    ensures forall|i: int| 0 <= i < spans.len() ==> !((#[trigger] spans[i]).0 < at < spans[i].1),
{}

/// A lower end, set by a later restore of the same scan, keeps what an earlier one was promised.
pub proof fn a_lower_end_stays_clear(after: u64, through: u64, lower: u64, cap: u64, marker: u64)
    requires stays_clear(after, through, cap, marker), lower <= through,
    ensures stays_clear(after, lower, cap, marker),
{}

/// The one way a batch joins the line (`fold-persisted/src/live/boundary.rs`, `stage`).
pub fn a_batch_joins_the_line(Ghost(line): Ghost<Seq<TransactionKey>>, last: TransactionKey, key: TransactionKey)
    requires rises(line), line.len() > 0, line.last() == last,
{
    if key.advances(Some(last)) {
        assert forall|i: int, j: int| 0 <= i < j < line.push(key).len() implies
            (#[trigger] line.push(key)[i]).tx_id.0 < (#[trigger] line.push(key)[j]).tx_id.0
                && line.push(key)[i].system_time.0 <= line.push(key)[j].system_time.0
        by {
            let end = line.len() - 1;
            assert(line[end] == last);
            assert(line.push(key)[i] == line[i]);
            if j < line.len() {
                assert(line.push(key)[j] == line[j]);
            } else if i < end {
                assert(line[i].tx_id.0 < line[end].tx_id.0);
            }
        }
        assert(rises(line.push(key)));
    }
}

/// The time the feed gives a version (`batch_time_at`, `surviving_data_time`): that of the last batch at or below it that the
/// history still holds, and the least time where there is none.
pub open spec fn time_at(line: Seq<TransactionKey>, version: u64) -> i64
    decreases line.len(),
{
    if line.len() == 0 {
        i64::MIN
    } else if line.last().tx_id.0 <= version {
        line.last().system_time.0
    } else {
        time_at(line.drop_last(), version)
    }
}

/// Some batch is older than the floor (`floor_drops_a_version`).
pub open spec fn has_older(line: Seq<TransactionKey>, floor_time: i64) -> bool {
    exists|i: int| 0 <= i < line.len() && (#[trigger] line[i]).system_time.0 < floor_time
}

proof fn no_batch_up_to_it_is_later(line: Seq<TransactionKey>, version: u64, end: i64)
    requires
        forall|i: int| 0 <= i < line.len() && (#[trigger] line[i]).tx_id.0 <= version ==> line[i].system_time.0 <= end,
    ensures time_at(line, version) <= end,
    decreases line.len(),
{
    if line.len() > 0 {
        assert(line.last() == line[line.len() - 1]);
        if line.last().tx_id.0 > version {
            let prior = line.drop_last();
            assert forall|i: int| 0 <= i < prior.len() && (#[trigger] prior[i]).tx_id.0 <= version implies
                prior[i].system_time.0 <= end
            by {
                assert(prior[i] == line[i]);
            }
            no_batch_up_to_it_is_later(prior, version, end);
        }
    }
}

/// Times do not fall along the version line: no batch after a version is older than the version.
pub proof fn a_later_batch_is_no_older(line: Seq<TransactionKey>, version: u64, at: int)
    requires rises(line), 0 <= at < line.len(), version < line[at].tx_id.0,
    ensures time_at(line, version) <= line[at].system_time.0,
{
    let end = line[at].system_time.0;
    assert forall|i: int| 0 <= i < line.len() && (#[trigger] line[i]).tx_id.0 <= version implies
        line[i].system_time.0 <= end
    by {
        if at < i {
            assert(line[at].tx_id.0 < line[i].tx_id.0);
        } else if i < at {
            assert(line[i].system_time.0 <= line[at].system_time.0);
        }
    }
    no_batch_up_to_it_is_later(line, version, end);
}

/// Up to `seen`, no version after `last` is at or below the time floor.
pub open spec fn is_last_passed(line: Seq<TransactionKey>, floor_time: i64, seen: u64, last: u64) -> bool {
    forall|i: int| 0 <= i < line.len() && (#[trigger] line[i]).system_time.0 <= floor_time && line[i].tx_id.0 <= seen
        ==> line[i].tx_id.0 <= last
}

/// The time floor passed a version that a page from the cursor can show (`floor_drops_a_version`).
pub open spec fn passed(line: Seq<TransactionKey>, after: u64, inside: bool, floor_time: i64, last: u64) -> bool {
    has_older(line, floor_time) && is_within(last, after, last, inside)
}

/// A merge removes only a version that ended at or before the time floor. After an admitted cursor the page shows no batch
/// before the floor, so none of their versions can have ended earlier.
pub proof fn an_admitted_cursor_has_every_later_version(
    line: Seq<TransactionKey>, after: u64, inside: bool, floor: u64, floor_time: i64, seen: u64, last: u64, at: int,
)
    requires
        rises(line),
        is_last_passed(line, floor_time, seen, last),
        !is_expired(after, floor, time_at(line, after), floor_time, passed(line, after, inside, floor_time, last)),
        0 <= at < line.len(),
        after < line[at].tx_id.0 <= seen,
    ensures floor <= after, floor_time <= line[at].system_time.0,
{
    a_later_batch_is_no_older(line, after, at);
}

proof fn a_version_is_no_older_than_a_batch_in_it(line: Seq<TransactionKey>, version: u64, at: int)
    requires rises(line), 0 <= at < line.len(), line[at].tx_id.0 <= version,
    ensures line[at].system_time.0 <= time_at(line, version),
    decreases line.len(),
{
    let end = line.len() - 1;
    assert(line.last() == line[end]);
    if line.last().tx_id.0 <= version {
        if at < end {
            assert(line[at].system_time.0 <= line[end].system_time.0);
        }
    } else {
        let prior = line.drop_last();
        assert(at < end);
        assert(prior[at] == line[at]);
        assert forall|i: int, j: int| 0 <= i < j < prior.len() implies
            (#[trigger] prior[i]).tx_id.0 < (#[trigger] prior[j]).tx_id.0 && prior[i].system_time.0 <= prior[j].system_time.0
        by {
            assert(prior[i] == line[i] && prior[j] == line[j]);
        }
        a_version_is_no_older_than_a_batch_in_it(prior, version, at);
    }
}

/// The feed that ends at a cursor is answered at the floor that its end names, while the head stays. `named` is at or above
/// the position floor, and it is the newest version or its time has reached the time floor (`open_window`).
pub fn a_feed_goes_on_from_the_floor_that_it_named(
    after: u64, inside: bool, named: u64, Ghost(line): Ghost<Seq<TransactionKey>>, Ghost(floor): Ghost<u64>,
    Ghost(floor_time): Ghost<i64>, Ghost(seen): Ghost<u64>, Ghost(last): Ghost<u64>,
) -> (out: u64)
    requires rises(line), floor <= named, last <= seen, seen <= named || floor_time <= time_at(line, named),
    ensures
        after <= out,
        !is_expired(out, floor, time_at(line, out), floor_time, passed(line, out, false, floor_time, last)),
{
    let out = floor_after(after, inside, named);
    proof {
        if named < seen {
            let time = time_at(line, out);
            assert forall|i: int| 0 <= i < line.len() && (#[trigger] line[i]).tx_id.0 <= named implies
                line[i].system_time.0 <= time
            by {
                a_version_is_no_older_than_a_batch_in_it(line, out, i);
            }
            no_batch_up_to_it_is_later(line, named, time);
        }
    }
    out
}

/// The same for the embedded engine, which has no time floor. It names its version floor to a cursor below it, and its newest
/// version to a cursor whose feed an erase after it ended. The version named is one that the engine has, so the feed is
/// admitted there.
pub fn a_feed_without_a_time_floor_goes_on_from_the_floor_that_it_named(
    after: u64, inside: bool, floor: u64, named: u64, Ghost(newest): Ghost<u64>,
) -> (out: (u64, bool))
    requires floor <= named <= newest, after < newest || (inside && after == newest),
    ensures after <= out.0 <= newest, !inside ==> after < out.0, !out.1,
{
    let out = floor_after(after, inside, named);
    (out, expired(out, floor, 0, 0, false))
}

/// The step a cursor inside a restore takes is a refusal, never a page.
pub fn an_undone_cursor_reads_no_page(after: u64, through: u64, cap: u64, marker: u64)
    requires cap <= after < marker,
{
    let step = restore_step(after, through, cap, marker, cap < after);
    assert(!(step is Through));
}

/// A page that ends at a restore says so: what follows is never called whole, in either order.
fn a_page_held_back_is_not_whole(after: u64, until: Option<u64>, head: u64, read: u64, descending: bool) -> (out: Option<Coverage>)
    requires after <= read < end_spec(until, head),
    ensures
        descending ==> out is None,
        out matches Some(page) ==> !(page.reach_spec() is Whole),
{
    match Interval::new(after, until, head, read, descending) {
        None => None,
        Some(interval) => {
            let page = interval.page(None);
            proof {
                let end = end_spec(until, head);
                assert(interval.asks(end) && !interval.is_read(end));
            }
            Some(page)
        }
    }
}

/// A restore whose record is at `record` lies between the cuts `early` and `late`. A count is of batches at distinct
/// positions above the last record, so it is at most the distance to the cut. The number of `early` is below that of `late`,
/// whatever the restore took back: no number is given twice.
fn a_restore_gives_no_number_again(first: u64, early: u64, early_seen: u64, record: u64, late: u64, late_seen: u64) -> (out: (u64, u64))
    requires first <= early < record <= late, early_seen <= early - first, late_seen <= late - record,
    ensures out.0 <= early < record <= out.1 <= late,
{
    (scoped_number(first, early_seen), scoped_number(record, late_seen))
}

/// The scan of an index and the judgment of what it finds name the same versions. At the last version of all a commit cursor
/// leaves nothing, and the judgment alone says so.
fn the_scan_starts_where_the_page_does(start: PageStart, through: u64, at: u64) -> (out: (bool, bool))
    requires start.inside || start.after < u64::MAX,
    ensures out.0 == out.1,
{
    let first = start.first();
    assert(is_within(at, start.after, through, start.inside) == (first <= at && at <= through));
    (first <= at && at <= through, within(at, start.after, through, start.inside))
}

/// A page goes past its cursor whenever a version after it is in reach, and never past the head.
fn a_page_with_a_version_in_reach_advances(start: PageStart, asked: Option<u64>, seen: u64, settled: u64, most: u64) -> (out: u64)
    requires start.after < seen, start.after < settled, 0 < most, asked matches Some(end) ==> start.after < end,
    ensures start.after < out <= seen,
{
    let out = start.reach(asked, seen, settled, most);
    proof {
        let next = (start.after + 1) as u64;
        assert(is_within(next, start.after, out, start.inside));
        assert(is_within(out, start.after, out, start.inside));
    }
    out
}

/// The page holds the least of the receipts it has seen, and all of them while it has room. A receipt is a number here:
/// its position in the order.
pub open spec fn least(held: Set<int>, seen: Set<int>, allowance: nat) -> bool {
    &&& held.finite() && held.len() <= allowance && held.subset_of(seen)
    &&& held.len() < allowance ==> held == seen
    &&& forall|kept: int, left: int| held.contains(kept) && seen.contains(left) && !held.contains(left) ==> kept < left
}

/// One more receipt leaves the page with the least of them. `last` is the last one held.
pub fn a_page_keeps_the_least(
    full: bool, later: bool, Ghost(held): Ghost<Set<int>>, Ghost(seen): Ghost<Set<int>>, Ghost(allowance): Ghost<nat>,
    Ghost(last): Ghost<int>, Ghost(new): Ghost<int>,
) -> (out: Keep)
    requires
        least(held, seen, allowance), 0 < allowance, !seen.contains(new),
        full == (held.len() == allowance), later == (new > last),
        full ==> held.contains(last), forall|kept: int| held.contains(kept) ==> kept <= last,
    ensures
        out is Add ==> least(held.insert(new), seen.insert(new), allowance),
        out is Replace ==> least(held.remove(last).insert(new), seen.insert(new), allowance),
        out is Stop ==> least(held, seen.insert(new), allowance),
{
    let out = keep(full, later);
    proof {
        if out is Add {
            assert(held == seen);
            assert(held.insert(new) == seen.insert(new));
        } else if out is Replace {
            assert(new != last);
            assert(held.remove(last).len() == held.len() - 1);
            assert(!held.remove(last).contains(new));
        }
    }
    out
}

/// A full page leaves its last receipt for the next one, and ends at the one before. It has seen no receipt up to its end
/// that it does not hold.
pub proof fn a_full_page_leaves_nothing_before_its_end(held: Set<int>, seen: Set<int>, allowance: nat, last: int, end: int)
    requires least(held, seen, allowance), held.contains(last), held.contains(end), end < last,
    ensures
        forall|at: int| seen.contains(at) && at <= end ==> held.contains(at) && at != last,
        seen.contains(last) && end < last,
{
}

/// Which versions of a line hold a commit, or hold rows a fork inherited, and which of them signed the addresses of their
/// rows.
pub type Versions = spec_fn(u64) -> bool;

/// Every commit from `from` on signed. A line without a start promises nothing.
pub open spec fn whole(written: Versions, signed: Versions, from: Option<u64>) -> bool {
    from is Some ==> forall|at: u64| from->Some_0 <= at && #[trigger] written(at) ==> signed(at)
}

/// An admission and a birth. Whatever the line holds then lies at or below its head and the cut it inherits, so the
/// premise holds although nothing is signed. A fork takes its inherited cut for the head.
pub fn a_line_begins_after_all_it_holds(head: u64, birth: u64, Ghost(written): Ghost<Versions>, Ghost(signed): Ghost<Versions>)
    requires forall|at: u64| #[trigger] written(at) ==> at <= latest(head, birth),
{
    let from = begun(head, birth);
    assert(whole(written, signed, from));
    if let Some(from) = from {
        let stored = possible(from, head, birth, 0);
        assert(stored);
    }
}

/// A commit that signs keeps the premise, on a replacement too: it goes on from the start its source had.
pub proof fn a_signed_commit_keeps_it(written: Versions, signed: Versions, from: Option<u64>, new: u64)
    requires whole(written, signed, from),
    ensures whole(|at: u64| written(at) || at == new, |at: u64| signed(at) || at == new, from),
{
}

/// A restore to `cap` drops the commits after it, with their addresses.
pub proof fn a_restore_keeps_it(written: Versions, signed: Versions, from: Option<u64>, cap: u64)
    requires whole(written, signed, from),
    ensures whole(|at: u64| written(at) && at <= cap, |at: u64| signed(at) && at <= cap, from),
{
}

/// The first eligible edit must still be signed, even after both retention checks pass.
pub fn a_series_requires_both_floors_and_a_signature(history: u64, edits: u64, signed: Option<u64>, at: u64) {
    let floor = trimmed(history, edits);
    let announced = covers(signed, at);
    assert((floor <= at && announced) <==>
        (history <= at && edits <= at && signed is Some && signed->Some_0 <= at));
}

/// A raised floor drops the addresses below it and leaves the commits.
pub fn a_raised_floor_keeps_it(from: u64, floor: u64, Ghost(written): Ghost<Versions>, Ghost(signed): Ghost<Versions>)
    requires whole(written, signed, Some(from)),
{
    let next = trimmed(from, floor);
    assert(whole(written, |at: u64| signed(at) && floor <= at, Some(next)));
}

/// A reader who may not be told of an image hears the same of every put, however many images it replaced. The feed does not
/// tell an erase by keeping silent where it speaks otherwise.
pub fn an_unstated_put_tells_nothing_of_its_images(held: usize, selected: usize, live: usize)
    requires live <= selected <= held,
{
    let told = replaced(PutOrigin::Unstated, held, selected, live);
    let empty = replaced(PutOrigin::Unstated, 0, 0, 0);
    assert(told == empty);
}

/// The mask used for projection agrees with the explanation attached to the put.
pub fn the_mask_explains_a_missing_image(origin: PutOrigin, held: usize, selected: usize, live: usize)
    requires live <= selected <= held,
{
    let mask = origin.masked();
    let told = replaced(origin, held, selected, live);
    assert(mask <==> told is Masked);
    assert(told is Unselected ==> selected < held && live == selected && !mask);
}

/// A put is called new only if its commit wrote it over nothing. A put that an erase repeats shows no image either.
pub fn a_repeated_put_is_not_new(masked: bool) {
    let again = replaced(PutOrigin::Again, 0, 0, 0);
    assert(!(again is Nothing));
    let written = replaced(PutOrigin::Written { masked }, 0, 0, 0);
    assert(written is Nothing <==> !masked);
}

/// A reader that asked for `first` and got leave finds an address for every commit from there on.
pub fn a_covered_window_misses_no_commit(
    from: Option<u64>, first: u64, Ghost(written): Ghost<Versions>, Ghost(signed): Ghost<Versions>,
)
    requires whole(written, signed, from),
{
    if covers(from, first) {
        assert(forall|at: u64| first <= at && #[trigger] written(at) ==> signed(at));
    }
}

/// The firing gate of a reaction (`firing_sources.rs`) asks the matcher only about the commits that the signed addresses of
/// the place name. `matched` are the commits that the matcher would select. The commit path keeps `named`: it refuses an
/// effect that changes a row and signs no address of it, and the matcher reads the same change (`Effect::changed_row`,
/// `db_writer.rs` `owes_an_address`). So a range that the gate judges leaves no matched commit out, and one that shows no
/// commit holds none. An inherited erase beside the commits is no source and does not matter here.
pub fn a_judged_range_leaves_no_matched_commit_out(
    from: Option<u64>, unsigned: Option<u64>, first: u64, through: u64,
    Ghost(matched): Ghost<Versions>, Ghost(signed): Ghost<Versions>, Ghost(named): Ghost<Versions>,
)
    requires
        whole(matched, signed, from),
        forall|at: u64| #[trigger] matched(at) && signed(at) ==> named(at),
{
    match coverage(from, unsigned, first) {
        Addresses::Missing => {},
        Addresses::BesideErases | Addresses::Whole => {
            assert(forall|at: u64| first <= at <= through && #[trigger] matched(at) ==> named(at));
        },
    }
}

/// Every version from `from` on that changed rows without an address lies at or below `unsigned`. `changed` counts the
/// records that are no commits too.
pub open spec fn known(changed: Versions, signed: Versions, from: Option<u64>, unsigned: Option<u64>) -> bool {
    from is Some ==> forall|at: u64| from->Some_0 <= at && #[trigger] changed(at) && !signed(at)
        ==> unsigned is Some && at <= unsigned->Some_0
}

/// A record that reflects an inherited erase keeps the premise, since the line keeps the last of them.
pub proof fn a_recorded_reflection_keeps_it(
    changed: Versions, signed: Versions, from: Option<u64>, unsigned: Option<u64>, new: u64,
)
    requires known(changed, signed, from, unsigned), unsigned is Some ==> unsigned->Some_0 <= new,
    ensures known(|at: u64| changed(at) || at == new, signed, from, Some(new)),
{
}

/// A reader that is told `Whole` finds an address for every row change from `first` on, whatever kind of record made it.
pub fn a_whole_window_misses_no_change(
    from: Option<u64>, unsigned: Option<u64>, first: u64, Ghost(changed): Ghost<Versions>, Ghost(signed): Ghost<Versions>,
)
    requires known(changed, signed, from, unsigned),
{
    if let Addresses::Whole = coverage(from, unsigned, first) {
        assert(forall|at: u64| first <= at && #[trigger] changed(at) ==> signed(at));
    }
}

/// Lean `System.Compose.FeedCopy.told_row`: a follower that applies what a put tells it holds the row exactly if the selection
/// shows it. It held the row before only if the selection took the replaced image, which the reader sees or an erase hides.
pub fn a_follower_of_a_put_holds_what_is_shown(seen: PutSeen, held: bool)
    requires held ==> seen.ended || seen.masked,
{
    let after = match told_of_put(seen) {
        PutTold::Put => true,
        PutTold::Delete | PutTold::Erased => false,
        PutTold::Nothing => held,
    };
    assert(after == seen.shown);
}

/// After a change that leaves no image the follower holds none.
pub fn a_follower_of_an_end_holds_nothing(visible: bool, ended: bool, whole: bool, held: bool)
    requires held ==> ended || (visible && whole),
{
    let after = held && !told_of_end(visible, ended, whole);
    assert(!after);
}

/// The key of a series is told beside an erase only where a sample that stands has the same key, and never from an edit that
/// lost its own.
pub fn a_removal_beside_an_erase_names_only_what_stands(seen: RemovalSeen)
    requires seen.altered || (seen.erased && !seen.stands),
{
    let named = names_series(seen);
    assert(!named);
}

/// What an edit keeps after an erase agrees with what a feed told of it. The feed before the rewrite named an edit that keeps
/// nothing by its table alone, and an edit that keeps everything is named by its series before and after.
pub fn a_rewrite_takes_no_series_that_the_feed_named(seen: EditSeen) {
    let named = names_series(RemovalSeen { altered: false, erased: seen.reached || seen.unseen, stands: seen.stands });
    let keeps = edit_keeps(seen);
    assert(keeps is Commit <==> !named);
    assert(named && !seen.reached ==> keeps is All);
}

/// The series of an edit stays beside an erase only for a sample that stands, and its key only where no erased sample had it.
pub fn an_erased_sample_leaves_no_series_and_no_key(seen: EditSeen)
    requires seen.reached || seen.unseen,
{
    let keeps = edit_keeps(seen);
    assert(!(keeps is Commit) ==> seen.stands);
    assert(keeps is All ==> !seen.reached);
}

/// A reader that may not see a change, and from whose selection it takes no image, is told nothing.
pub fn a_reader_is_told_nothing_of_a_row_that_it_cannot_see(whole: bool) {
    let put = told_of_put(PutSeen { shown: false, ended: false, masked: false });
    let end = told_of_end(false, false, whole);
    assert(put is Nothing && !end);
}

/// An image that an erase hides is told exactly once: by the commit that replaced it, or by the marker of an erase that came no
/// later (Lean `System.Compose.FeedCopy.Awaits`).
fn a_hidden_image_is_ended_once(commit: RowCommit, redacted: bool)
    requires commit.discloses,
{
    let here = commit.replaced_hidden(redacted);
    assert(match commit.newest_erase { Some(erase) => here == !(erase <= commit.at), None => true });
}

/// A put that knows of no hidden image states nothing while an erase at the commit or after it can have taken an image. So `Replaced::Nothing` and `Replaced::Shown` hold of what the commit replaced
/// (Lean `Read.FeedReplaced.nothing_is_said_of_a_new_row`).
fn a_put_states_nothing_that_an_erase_can_have_taken(commit: RowCommit, erase: u64)
    requires
        match commit.newest_erase { Some(newest) => erase <= newest, None => false },
        commit.at <= erase,
{
    let origin = commit.origin(false);
    let settled = commit.is_settled();
    assert(origin is Unstated && !settled);
}

/// `at` and `end` are the versions of two points, recorded or not. Times do not fall along the line
/// (`a_later_batch_is_no_older`).
spec fn on_one_line(event: LinePoint, at: u64, cut: LinePoint, end: u64) -> bool {
    &&& match event.version { Some(version) => version == at, None => true }
    &&& match cut.version { Some(version) => version == end, None => true }
    &&& (at <= end ==> event.time <= cut.time)
    &&& (end <= at ==> cut.time <= event.time)
}

/// Neither a tied timestamp nor a different transaction coordinate displaces the protected written basis.
fn retained_writes_use_the_exact_version(
    cursor: u64, requested: u64, head: u64, written: u64, tx: Option<i64>, time: i64,
) {
    let version = recorded_version(Some(written), tx);
    let point = LinePoint { version, time };
    match retained_upper(cursor, requested, head) {
        Some(end) => {
            let kept = point.in_window(cursor, end, time, time);
            assert(kept <==> cursor < written && written <= requested && written <= head);
        }
        None => { assert(written <= cursor || written > requested || written > head); }
    }
}

/// An erase that puts again what a row holds at its cut leaves out no event through the cut, so a follower lacks no slice.
fn no_event_through_the_cut_is_left_out(event: LinePoint, Ghost(at): Ghost<u64>, cut: LinePoint, Ghost(end): Ghost<u64>)
    requires on_one_line(event, at, cut, end), at <= end,
{
    let kept = event.is_through(cut);
    assert(kept);
}

/// An image counts as earlier only if it is, so no reader is told of an erase by a later image that it can read.
fn no_later_image_counts_as_earlier(event: LinePoint, Ghost(at): Ghost<u64>, cut: LinePoint, Ghost(end): Ghost<u64>)
    requires on_one_line(event, at, cut, end), end <= at,
{
    let earlier = event.is_before(cut);
    assert(!earlier);
}

/// A change that is told as a transition replaced nothing that the reader does not read.
fn a_transition_hides_no_image(at: u64, newer: Option<Option<u64>>, change: Entry, prior: Entry, readable: usize) {
    let clear = is_clear(at, newer, change, Some(prior), readable);
    assert(clear ==> !(prior.leaves is Unknown) && (prior.leaves is Image <==> readable == 1));
}

/// Of two entries that stand next to each other in one commit, neither is told as a transition.
fn a_commit_with_two_entries_tells_no_transition(at: u64, first: Entry, second: Entry, readable: usize)
    requires first.at == Some(at), second.at == Some(at),
{
    let newest = is_clear(at, None, second, Some(first), readable);
    let oldest = is_clear(at, Some(second.at), first, None, readable);
    assert(!newest && !oldest);
}

/// A candidate group must precede both barriers, including when a drop and an erase coincide.
fn a_page_stays_before_both_stops(erase: Option<u64>, drop: Option<u64>, at: u64) {
    let allowed = before_stop(first_stop(erase, drop), at);
    assert(allowed == ((erase matches Some(e) ==> at < e) && (drop matches Some(d) ==> at < d)));
}

/// In the absence of a barrier, a full page followed by one last batch can end at a hidden batch.
fn only_a_visible_successor_continues_the_page(writes: usize, unrestricted: bool, limit: usize)
    requires limit > 0,
{
    let step = group_step(writes, unrestricted, limit, limit);
    let resume = match step {
        GroupStep::Omit => false,
        GroupStep::Resume => true,
        GroupStep::Emit => { assert(false); false },
    };
    let end = page_end(None, resume, false);
    assert(end == (PageEnd::Answers { more: writes > 0 || unrestricted }));
}

/// A feed that an erase or a drop ends never says that a page of it is whole.
fn a_stopped_feed_is_never_whole(erase: Option<u64>, drop: Option<u64>, full: bool, empty: bool)
    requires erase is Some || drop is Some,
{
    let end = page_end(first_stop(erase, drop), full, empty);
    assert(end != (PageEnd::Answers { more: false }));
}

/// A page is refused only where it has nothing to give, so no change before the stop is lost.
fn a_refused_page_had_nothing_to_give(stop: Option<FeedStop>, full: bool, empty: bool) {
    let end = page_end(stop, full, empty);
    assert(!(end is Answers) ==> empty && !full);
}

/// A reader who stands right before the stop is refused and not asked to come again for ever.
fn a_reader_at_the_stop_is_refused(erase: Option<u64>, drop: Option<u64>)
    requires erase is Some || drop is Some,
{
    let end = page_end(first_stop(erase, drop), false, true);
    assert(!(end is Answers));
}

/// An erase before the drop is not told as the drop, and a drop before the erase is.
fn the_first_stop_is_told(erase: u64, drop: u64)
    requires erase != drop,
{
    let end = page_end(first_stop(Some(erase), Some(drop)), false, true);
    assert(end is Dropped <==> drop < erase);
}

/// A lane that stands within a commit reads on in that commit, and one that took it whole reads on after it.
pub fn a_cursor_leaves_the_rest_of_its_commit(version: crate::coord::Version, receipt: [u8; 32])
    requires version.0 < u64::MAX,
{
    let within = crate::writer_cursor::WriterChangeCursor::after(version, Some(receipt)).first_version();
    let whole = crate::writer_cursor::WriterChangeCursor::after(version, None).first_version();
    assert(within == version);
    assert(whole.0 == version.0 + 1);
}

} // verus!
