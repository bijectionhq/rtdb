// What the pages of one feed give together. `rtdb_typed::changes::owed` decides both ends of a page: the page builder
// (`adapter-server/src/protocol/pages.rs`), the scan (`AdapterChangesRequest::retains_event`) and the check of each reply
// (`fields::change_groups`) use it.
use crate::delivery::{RestoreStep, examined, is_expired, is_owed, is_within, owed, restore_step, stays_clear};
use vstd::prelude::*;

verus! {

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

/// A merge removes only a version that ended before the time floor. After an admitted cursor no version is that old, so
/// none can have ended by then. Times do not fall along the line.
pub proof fn an_admitted_cursor_has_every_later_version(
    after: u64, floor: u64, after_time: i64, floor_time: i64, dropped: bool, at_time: i64,
)
    requires
        !is_expired(after, floor, after_time, floor_time, dropped),
        after_time <= at_time,
        !dropped ==> floor_time <= at_time,
    ensures floor <= after, floor_time <= at_time,
{}

/// The step a cursor inside a restore takes is a refusal, never a page.
pub fn an_undone_cursor_reads_no_page(after: u64, through: u64, cap: u64, marker: u64)
    requires cap <= after < marker,
{
    let step = restore_step(after, through, cap, marker, cap < after);
    assert(!(step is Through));
}

} // verus!
