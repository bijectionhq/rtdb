// What a restore or a birth reads back of a row's deadlines is what the live index holds.
//
// The live index folds each record in order: the removals first, then the record's own edits (`DeadlineEdits::stage`). The
// folded table keeps the newest entry of each key: the arm of the slot, the marker of its row and the marker of its table
// (`rtdb_tx::transact::db_writer`). `live_folded_slots` and `folded_row_deadlines` read the entries back. `live` and
// `folded` below say the first two in one slot's terms, by reading. The functions that judge are the shipped ones.
use crate::mask_step::{EventMask, Slot};
use crate::removal::{after, beside, names_row, stands, ShownRow, Written};
use crate::time::EventOp;
use vstd::prelude::*;

verus! {

/// What one record does to one slot: whether it removes the row or drops its table, and its own edit, an arm or a cancel.
pub struct Commit<A> {
    pub at: Written,
    pub row: bool,
    pub table: bool,
    pub edit: Option<Option<A>>,
}

/// The newest entries of the folded table that concern the slot.
pub struct Folded<A> {
    pub arm: Option<(Written, A)>,
    pub row: Option<Written>,
    pub table: Option<Written>,
}

pub open spec fn ordered<A>(commits: Seq<Commit<A>>) -> bool {
    forall|i: int, j: int| 0 <= i < j < commits.len() ==> after((#[trigger] commits[j]).at, (#[trigger] commits[i]).at)
}

/// The slot in the live index after `commits`.
pub open spec fn live<A>(commits: Seq<Commit<A>>) -> Option<A>
    decreases commits.len(),
{
    if commits.len() == 0 { None } else {
        let last = commits.last();
        match last.edit {
            Some(edit) => edit,
            None => if last.row || last.table { None } else { live(commits.drop_last()) },
        }
    }
}

/// The entries of the folded table after `commits`.
pub open spec fn folded<A>(commits: Seq<Commit<A>>) -> Folded<A>
    decreases commits.len(),
{
    if commits.len() == 0 { Folded { arm: None, row: None, table: None } } else {
        let last = commits.last();
        let before = folded(commits.drop_last());
        Folded {
            arm: match last.edit { Some(Some(armed)) => Some((last.at, armed)), Some(None) => None, None => before.arm },
            row: if last.row { Some(last.at) } else { before.row },
            table: if last.table { Some(last.at) } else { before.table },
        }
    }
}

pub open spec fn read_back<A>(entries: Folded<A>) -> Option<A> {
    match entries.arm {
        Some((at, armed)) => if beside(at, entries.row) && beside(at, entries.table) { Some(armed) } else { None },
        None => None,
    }
}

/// `entry` was written by one of `commits`.
pub open spec fn written_by<A>(entry: Option<Written>, commits: Seq<Commit<A>>) -> bool {
    entry matches Some(at) ==> exists|i: int| 0 <= i < commits.len() && (#[trigger] commits[i]).at == at
}

proof fn stays_written<A>(entry: Option<Written>, commits: Seq<Commit<A>>)
    requires
        commits.len() > 0,
        ordered(commits),
        written_by(entry, commits.drop_last()),
    ensures
        written_by(entry, commits),
        entry matches Some(at) ==> after(commits.last().at, at),
{
    if let Some(at) = entry {
        let i = choose|i: int| 0 <= i < commits.drop_last().len() && (#[trigger] commits.drop_last()[i]).at == at;
        assert(commits[i].at == at);
        assert(after(commits[commits.len() - 1].at, commits[i].at));
    }
}

pub open spec fn arm_of<A>(entries: Folded<A>) -> Option<Written> {
    match entries.arm { Some((at, _)) => Some(at), None => None }
}

proof fn the_entries_say_what_is_live<A>(commits: Seq<Commit<A>>)
    requires
        ordered(commits),
    ensures
        read_back(folded(commits)) == live(commits),
        written_by(arm_of(folded(commits)), commits),
        written_by(folded(commits).row, commits),
        written_by(folded(commits).table, commits),
    decreases commits.len(),
{
    if commits.len() > 0 {
        let earlier = commits.drop_last();
        assert forall|i: int, j: int| 0 <= i < j < earlier.len() implies
            after((#[trigger] earlier[j]).at, (#[trigger] earlier[i]).at) by {
            assert(after(commits[j].at, commits[i].at));
        }
        the_entries_say_what_is_live(earlier);
        let before = folded(earlier);
        stays_written(arm_of(before), commits);
        stays_written(before.row, commits);
        stays_written(before.table, commits);
        assert(commits[commits.len() - 1].at == commits.last().at);
    }
}

/// The shipped judgement of one slot, as `live_folded_slots` and `folded_row_deadlines` make it one after the other.
fn judged<A>(entries: Folded<A>, shown: ShownRow) -> (out: Option<A>)
    ensures
        out == (if shown is Erased { None } else { read_back(entries) }),
{
    let keeps = shown.keeps_deadlines();
    match entries.arm {
        Some((at, armed)) => if stands(at, entries.row, entries.table) && keeps { Some(armed) } else { None },
        None => None,
    }
}

/// A birth, and a restore that no later erase reaches, reads back what the live index held after the same records. That is
/// so for a deadline that was moved, cancelled or set again, for a removed row and for a dropped table, also where two
/// records have one time.
pub fn a_rebuild_finds_what_live_held<A>(Ghost(commits): Ghost<Seq<Commit<A>>>, entries: Folded<A>, shown: ShownRow) -> (out: Option<A>)
    requires
        ordered(commits),
        entries == folded(commits),
        !(shown is Erased),
    ensures
        out == live(commits),
{
    proof { the_entries_say_what_is_live(commits); }
    judged(entries, shown)
}

/// The live index after an erase that finds the version the row shows as `slot` leaves it. The erase is a record of its own
/// that arms nothing.
pub open spec fn erased_live<A>(commits: Seq<Commit<A>>, at: Written, slot: Option<Slot>) -> Option<A> {
    live(commits.push(Commit { at, row: slot is Some, table: false, edit: None }))
}

/// A restore to a cut before an erase leaves the slot as the erase left it, although the marker of the erase lies above the
/// cut. `slot` is what the erase leaves of the version that the row shows at the cut. Where it is the whole row, no version
/// at or below the erase is left to name the key, and the rebuild leaves the row out.
pub fn a_restore_brings_back_no_deadline_of_an_erased_row<A>(
    Ghost(commits): Ghost<Seq<Commit<A>>>, entries: Folded<A>, Ghost(at): Ghost<Written>, slot: Option<Slot>,
) -> (out: Option<A>)
    requires
        ordered(commits),
        entries == folded(commits),
    ensures
        out == erased_live(commits, at, slot),
        slot is Some ==> out is None,
{
    proof {
        the_entries_say_what_is_live(commits);
        assert(commits.push(Commit { at, row: slot is Some, table: false, edit: None }).drop_last() =~= commits);
    }
    match EventMask::of(EventOp::Put, slot, false) {
        EventMask::Erase => None,
        EventMask::Redact => judged(entries, ShownRow::of_masked(Some(EventOp::Redacted))),
        EventMask::Delete => judged(entries, ShownRow::of_masked(Some(EventOp::Delete))),
        EventMask::Retain => judged(entries, ShownRow::of_masked(Some(EventOp::Put))),
    }
}

/// What a record or a mask leaves of a slot, where `taken` says of each version of the row whether an erase takes it then. No
/// slot is left where every version is taken, so the slots that a review finds name no row that the purged erase took whole.
pub fn no_slot_names_a_row_that_is_gone<A>(slot: Option<A>, taken: &[bool]) -> (out: Option<A>)
    ensures
        (forall|v: int| 0 <= v < taken@.len() ==> #[trigger] taken@[v]) ==> out is None,
        out is Some ==> out == slot && exists|v: int| 0 <= v < taken@.len() && !#[trigger] taken@[v],
{
    if names_row(taken) { slot } else { None }
}

/// The live index and a rebuild ask one question of the version that the row shows, and an erase that does not take it
/// ends nothing.
pub fn live_and_rebuild_judge_alike(slot: Option<Slot>) -> (out: (bool, bool))
    requires
        slot matches Some(left) ==> left is Tombstone,
    ensures
        out.0 == out.1,
        out.0 <==> slot is None,
{
    let taken = match slot { Some(_) => true, None => false };
    let op = match EventMask::of(EventOp::Put, slot, false) {
        EventMask::Redact => EventOp::Redacted,
        _ => EventOp::Put,
    };
    (ShownRow::of_version(Some(taken)).keeps_deadlines(), ShownRow::of_masked(Some(op)).keeps_deadlines())
}

}
