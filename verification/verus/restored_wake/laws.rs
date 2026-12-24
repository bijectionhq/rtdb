// After a restore, a place whose content differs from what its reactions last saw has a wake pending.
//
// A restore takes the slots, the registry and the content back to its cut. The reactions had then consumed the content of the
// cut, or a wake was pending there, which the restore brings back. The erases above the cut are the only records that still
// change the content. So a place differs only by a version of a row that an erase takes now and did not take then.
//
// `place_is_woken` makes the judgement of `consumed_row_keys` (hosted) and `wake_consumed` (in memory) over the rows of one
// place, by reading: a row counts if an erase names it and the history holds a version at or below the cut that may have been
// consumed. What the hosted files hold of a row is a premise: a row whose every version was removed names no key, and is not
// among `rows` (transaction.allium).
use crate::mask_step::{reads, Slot};
use crate::restored_wake::may_have_consumed;
use crate::time::EventOp;
use vstd::prelude::*;

verus! {

/// One version of a row at or below the cut.
pub struct Version {
    /// What the files hold of it, without the masks.
    pub held: EventOp,
    /// An erase names it, by itself or with its row.
    pub named: bool,
}

/// What a reaction reads of a version that was committed as `written`, under the erases `slot`.
pub open spec fn payload(written: EventOp, slot: Option<Slot>, closed: bool) -> bool {
    reads(written, slot, closed) matches Some(op) && op is Put
}

/// The files hold a version as it was committed, or without its payload once a rewrite applied its erase.
pub open spec fn holds(held: EventOp, written: EventOp) -> bool {
    held == written || (written is Put && held is Redacted)
}

/// A version whose payload the reactions saw at the cut is hidden from them now.
pub open spec fn differs(version: Version, written: EventOp, at_cut: Option<Slot>, now: Option<Slot>, closed: bool) -> bool {
    &&& payload(written, at_cut, false)
    &&& !payload(written, now, closed)
    &&& holds(version.held, written)
    &&& version.named <==> now is Some || closed
}

pub open spec fn taken(row: Seq<Version>) -> bool {
    &&& exists|i: int| 0 <= i < row.len() && (#[trigger] row[i]).named
    &&& exists|i: int| 0 <= i < row.len() && ((#[trigger] row[i]).held is Put || row[i].held is Redacted)
}

fn row_is_taken(row: &Vec<Version>) -> (out: bool)
    ensures
        out <==> taken(row@),
{
    let mut named = false;
    let mut consumed = false;
    let mut next = 0;
    while next < row.len()
        invariant
            next <= row.len(),
            named <==> exists|i: int| 0 <= i < next && (#[trigger] row@[i]).named,
            consumed <==> exists|i: int| 0 <= i < next && ((#[trigger] row@[i]).held is Put || row@[i].held is Redacted),
        decreases row.len() - next,
    {
        let here = row[next].named;
        let may = may_have_consumed(row[next].held);
        proof {
            let version = row@[next as int];
            assert(here == version.named);
            assert(may <==> version.held is Put || version.held is Redacted);
        }
        named = named || here;
        consumed = consumed || may;
        next += 1;
    }
    named && consumed
}

/// Whether the restore wakes the reactions of the place that holds `rows`, where `pending` says that a wake was pending at
/// the cut.
pub fn place_is_woken(rows: &Vec<Vec<Version>>, pending: bool) -> (out: bool)
    ensures
        out <==> pending || exists|r: int| 0 <= r < rows@.len() && taken((#[trigger] rows@[r])@),
{
    let mut woken = pending;
    let mut next = 0;
    while next < rows.len()
        invariant
            next <= rows.len(),
            woken <==> pending || exists|r: int| 0 <= r < next && taken((#[trigger] rows@[r])@),
        decreases rows.len() - next,
    {
        let taken_here = row_is_taken(&rows[next]);
        proof { assert(taken_here <==> taken(rows@[next as int]@)); }
        woken = woken || taken_here;
        next += 1;
    }
    woken
}

/// Whichever version of whichever row differs from what the reactions last saw, a wake is pending after the restore, also
/// where a rewrite has already taken the payload out of the files.
pub fn a_restore_wakes_where_an_erase_took_what_was_seen(
    rows: &Vec<Vec<Version>>, pending: bool, Ghost(row): Ghost<int>, Ghost(at): Ghost<int>,
    Ghost(written): Ghost<EventOp>, Ghost(at_cut): Ghost<Option<Slot>>, Ghost(now): Ghost<Option<Slot>>, Ghost(closed): Ghost<bool>,
) -> (out: bool)
    requires
        0 <= row < rows@.len(),
        0 <= at < rows@[row]@.len(),
        differs(rows@[row]@[at], written, at_cut, now, closed),
    ensures
        out,
{
    proof {
        let version = rows@[row]@[at];
        assert(version.named);
        assert(version.held is Put || version.held is Redacted);
        assert(taken(rows@[row]@));
    }
    place_is_woken(rows, pending)
}

/// A restore that no erase concerns wakes nobody whose wake was not pending at its cut.
pub fn a_restore_without_an_erase_wakes_nobody(rows: &Vec<Vec<Version>>) -> (out: bool)
    requires
        forall|r: int, i: int| 0 <= r < rows@.len() && 0 <= i < rows@[r]@.len() ==> !(#[trigger] rows@[r]@[i]).named,
    ensures
        !out,
{
    place_is_woken(rows, false)
}

}
