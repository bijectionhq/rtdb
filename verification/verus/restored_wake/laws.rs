// After a restore, a place whose content differs from what its reactions last saw has a wake pending, or the enrollments on
// its table are told of a loss.
//
// A restore takes the slots, the registry and the content back to its cut. The reactions had then consumed the content of the
// cut, or a wake was pending there, which the restore brings back. The erases above the cut are the only records that still
// change the content. So a place differs only by a version of a row that an erase takes now and did not take then.
//
// `restore_tells` makes the judgement of `rows_consumed_at` (hosted) over the rows of one place, by reading. The engine in
// memory keeps the key of every such row, so there it is the judgement of `wake_consumed`. What the files hold of a row is a
// premise: each version as it was committed, or without its payload, or no longer at all.
use crate::mask_step::{reads, Slot};
use crate::restored_wake::{loses_names, may_have_consumed, settles, told_of, Told};
use crate::time::EventOp;
use vstd::prelude::*;

verus! {

/// One row that had a version at or below the cut.
pub struct Row {
    /// What the files hold of each version, without the masks. A rewrite can have removed one.
    pub versions: Vec<Option<EventOp>>,
    /// The files hold the key.
    pub keyed: bool,
    /// An erase names the row.
    pub named: bool,
    /// One above the cut does.
    pub since_cut: bool,
}

/// What a reaction reads of a version that was committed as `written`, under the erases `slot`.
pub open spec fn payload(written: EventOp, slot: Option<Slot>, closed: bool) -> bool {
    reads(written, slot, closed) matches Some(op) && op is Put
}

/// The files hold a version as it was committed, or without its payload once a rewrite applied its erase, or not at all.
pub open spec fn holds(held: Option<EventOp>, written: EventOp) -> bool {
    held matches Some(op) ==> op == written || (written is Put && op is Redacted)
}

/// A version whose payload the reactions saw at the cut is hidden from them now. So an erase above the cut took it.
pub open spec fn taken(
    row: Row, at: int, written: EventOp, at_cut: Option<Slot>, now: Option<Slot>, closed: bool,
) -> bool {
    &&& 0 <= at < row.versions@.len()
    &&& payload(written, at_cut, false)
    &&& !payload(written, now, closed)
    &&& holds(row.versions@[at], written)
}

/// [`taken`], where the ledger still has the entry of the erase, so the masks name the row.
pub open spec fn differs(
    row: Row, at: int, written: EventOp, at_cut: Option<Slot>, now: Option<Slot>, closed: bool,
) -> bool {
    &&& taken(row, at, written, at_cut, now, closed)
    &&& now is Some || closed ==> row.named
    &&& row.named ==> row.since_cut
}

pub open spec fn seen(held: Option<EventOp>) -> bool { held matches Some(op) && (op is Put || op is Redacted) }

pub open spec fn consumed(versions: Seq<Option<EventOp>>) -> bool {
    exists|i: int| 0 <= i < versions.len() && seen(#[trigger] versions[i])
}

pub open spec fn wakes_place(row: Row) -> bool { row.named && consumed(row.versions@) && row.keyed }

pub open spec fn tells_enrollments(row: Row) -> bool { row.named && !(consumed(row.versions@) && row.keyed) && row.since_cut }

fn row_is_consumed(versions: &Vec<Option<EventOp>>) -> (out: bool)
    ensures
        out <==> consumed(versions@),
{
    let mut consumed_yet = false;
    let mut next = 0;
    while next < versions.len()
        invariant
            next <= versions.len(),
            consumed_yet <==> exists|i: int| 0 <= i < next && seen(#[trigger] versions@[i]),
        decreases versions.len() - next,
    {
        let may = match &versions[next] {
            Some(held) => may_have_consumed(*held),
            None => false,
        };
        proof { assert(may <==> seen(versions@[next as int])); }
        consumed_yet = consumed_yet || may;
        next += 1;
    }
    consumed_yet
}

/// Whether the restore wakes the reactions of the place that holds `rows`, and whether it tells the enrollments of the table,
/// where `pending` says that a wake of the place was pending at the cut.
pub fn restore_tells(rows: &Vec<Row>, pending: bool) -> (out: (bool, bool))
    ensures
        out.0 <==> pending || exists|r: int| 0 <= r < rows@.len() && wakes_place(#[trigger] rows@[r]),
        out.1 <==> exists|r: int| 0 <= r < rows@.len() && tells_enrollments(#[trigger] rows@[r]),
{
    let mut woken = pending;
    let mut told = false;
    let mut next = 0;
    while next < rows.len()
        invariant
            next <= rows.len(),
            woken <==> pending || exists|r: int| 0 <= r < next && wakes_place(#[trigger] rows@[r]),
            told <==> exists|r: int| 0 <= r < next && tells_enrollments(#[trigger] rows@[r]),
        decreases rows.len() - next,
    {
        let row = &rows[next];
        let mut place = false;
        let mut enrollments = false;
        if row.named {
            match told_of(row_is_consumed(&row.versions), row.keyed, row.since_cut) {
                Told::Place => { place = true; }
                Told::Enrollments => { enrollments = true; }
                Told::Nobody => {}
            }
        }
        proof {
            assert(place <==> wakes_place(rows@[next as int]));
            assert(enrollments <==> tells_enrollments(rows@[next as int]));
        }
        woken = woken || place;
        told = told || enrollments;
        next += 1;
    }
    (woken, told)
}

/// Whichever version of whichever row differs from what the reactions last saw, a wake of the place is pending after the
/// restore or the enrollments are told, also where a rewrite has removed the whole row from the files.
pub fn a_restore_tells_where_an_erase_took_what_was_seen(
    rows: &Vec<Row>, pending: bool, Ghost(row): Ghost<int>, Ghost(at): Ghost<int>,
    Ghost(written): Ghost<EventOp>, Ghost(at_cut): Ghost<Option<Slot>>, Ghost(now): Ghost<Option<Slot>>, Ghost(closed): Ghost<bool>,
) -> (out: (bool, bool))
    requires
        0 <= row < rows@.len(),
        differs(rows@[row], at, written, at_cut, now, closed),
    ensures
        out.0 || out.1,
{
    proof {
        assert(rows@[row].named);
        assert(wakes_place(rows@[row]) || tells_enrollments(rows@[row]));
    }
    restore_tells(rows, pending)
}

/// Whether a reading of the masks that forgot the erases through `unnamed` can lack one above `cut`.
pub open spec fn forgets(cut: u64, unnamed: Option<u64>) -> bool { unnamed matches Some(at) && cut <= at }

/// What a restore to `cut` tells ([`restore_tells`]), or that it is refused. `judged` and `read` are the last version at which an
/// erase with a retired entry can have taken effect, in the masks that the refusal is judged on before the record and in those
/// that the wakes are taken from. An entry can retire between the two.
pub fn restore_ends(
    rows: &Vec<Row>, pending: bool, cut: u64, judged: Option<u64>, read: Option<u64>,
) -> (out: Option<(bool, bool)>)
    ensures
        out is None <==> forgets(cut, judged),
        out matches Some(told) ==> {
            &&& told.0 <==> pending || exists|r: int| 0 <= r < rows@.len() && wakes_place(#[trigger] rows@[r])
            &&& told.1 <==> forgets(cut, read) || exists|r: int| 0 <= r < rows@.len() && tells_enrollments(#[trigger] rows@[r])
        },
{
    if let Some(unnamed) = judged {
        if loses_names(cut, unnamed) { return None; }
    }
    let (woken, told) = restore_tells(rows, pending);
    let forgotten = match read {
        Some(unnamed) => loses_names(cut, unnamed),
        None => false,
    };
    Some((woken, told || forgotten))
}

/// After an accepted restore every enrollment whose row a mask takes is told, by a wake of the row's place or without a place.
/// The erase took effect at `effect`, above the cut. Either the masks name its row, or its entry retired and `read` covers it.
pub fn an_accepted_restore_tells_whoever_lost_a_row(
    rows: &Vec<Row>, pending: bool, cut: u64, judged: Option<u64>, read: Option<u64>, Ghost(effect): Ghost<u64>,
    Ghost(row): Ghost<int>, Ghost(at): Ghost<int>, Ghost(written): Ghost<EventOp>, Ghost(at_cut): Ghost<Option<Slot>>,
    Ghost(now): Ghost<Option<Slot>>, Ghost(closed): Ghost<bool>,
) -> (out: Option<(bool, bool)>)
    requires
        0 <= row < rows@.len(),
        taken(rows@[row], at, written, at_cut, now, closed),
        cut < effect,
        rows@[row].named && rows@[row].since_cut || (read matches Some(unnamed) && effect <= unnamed),
    ensures
        out matches Some(told) ==> told.0 || told.1,
{
    proof {
        if rows@[row].named && rows@[row].since_cut {
            assert(wakes_place(rows@[row]) || tells_enrollments(rows@[row]));
        } else {
            assert(forgets(cut, read));
        }
    }
    restore_ends(rows, pending, cut, judged, read)
}

/// A restore that is accepted on the masks that the wakes are taken from lies above every erase that they forgot.
pub fn an_accepted_restore_has_every_erase_named(
    rows: &Vec<Row>, pending: bool, cut: u64, read: Option<u64>, Ghost(effect): Ghost<u64>,
) -> (out: Option<(bool, bool)>)
    requires
        read matches Some(unnamed) && effect <= unnamed,
    ensures
        out is Some ==> effect < cut,
{
    restore_ends(rows, pending, cut, read, read)
}

/// A restore that no erase concerns wakes nobody whose wake was not pending at its cut, and tells no enrollment.
pub fn a_restore_without_an_erase_tells_nobody(rows: &Vec<Row>) -> (out: (bool, bool))
    requires
        forall|r: int| 0 <= r < rows@.len() ==> !(#[trigger] rows@[r]).named,
    ensures
        !out.0,
        !out.1,
{
    restore_tells(rows, false)
}

/// A second restore joins its loss to the one that is still owed, and the larger marker stands. The firing that names the
/// first one is refused, and the one that names the second settles both.
pub fn a_later_loss_stays_owed(first: u64, later: u64) -> (out: (bool, bool))
    requires
        first < later,
    ensures
        !out.0,
        out.1,
{
    (settles(later, first), settles(later, later))
}

}
