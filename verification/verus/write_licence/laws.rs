// What the check of a record accepts, against what admission clears and what an earlier build replayed. `rtdb_typed_model::client_write::gate::may_touch` is the table by which
// admission judges the operations of a client, and `licensed` the one by which that check judges the writes of a record.
//
// What these laws do not say, so that a decision could still be refused before its append (`rtdb.tx/unrecordable-decision`):
// - `Asked` in `replay.rs` finds the operation that a write was made for. It searches maps by table and row key, by permit and
//   unit, and compares the span of a retract. The laws take its answer as `named`.
// - The frame ends the row of each event that a `FoldExpired` counts, and the event is due.
// - A `SetGlobal` lies in no table, so `licensed` has no row for it. The check admits it in a batch alone, and compares the
//   globals of the record with those that the operations declare.
// - The judge meets the other checks of `check_record`: the results of adds and condition adds, the ids and the count of
//   copies of erases, row deadlines and the cancelled ones, fences, generation floors, the owner counter, instant series, the writes of
//   unit bindings, and the pages of the seed, the sweep, the reclamation and the index expiry.
// The batches of `transact/tests/pairs.rs`, which the model simulation shares, reach puts, adds, erases, holds, bindings, row
// deadlines, folds, globals, condition adds, instant series and generation floors. The pairs alone also raise fences and add to owner
// counters, which need an actor. No batch settles an owner counter.
use crate::gate::{may_touch, Act, Caller, Owner};
use crate::licence::{licensed, names, ruling, Asks, By, Change, Occasion};
use crate::own_write::{Ended, OwnTable};
use vstd::prelude::*;

verus! {

/// The check explains each put that admission clears and an operation names.
fn an_admitted_put_replays(owner: Owner, bare: bool) {
    let admitted = may_touch(Caller::Typed, owner, Act::Put);
    let replayed = licensed(By::Batch, owner, Change::Put, true, bare);
    assert(admitted ==> replayed is Given);
}

/// It explains each removal that admission clears, over every span.
fn an_admitted_removal_replays(owner: Owner, bare: bool) {
    let admitted = may_touch(Caller::Typed, owner, Act::Remove);
    let always = licensed(By::Batch, owner, Change::RemoveAlways, true, bare);
    let from_commit = licensed(By::Batch, owner, Change::RemoveFromCommit, true, bare);
    let interval = licensed(By::Batch, owner, Change::RemoveInterval, true, bare);
    assert(admitted ==> always is Given && from_commit is Given && interval is Given);
}

/// A row that a client may write never changes in a new record without an operation that names it.
fn a_client_s_row_changes_only_by_name(owner: Owner, change: Change, bare: bool) {
    let put = may_touch(Caller::Typed, owner, Act::Put);
    let remove = may_touch(Caller::Typed, owner, Act::Remove);
    let unnamed = ruling(Occasion::BeforeAppend, licensed(By::Batch, owner, change, false, bare));
    assert((put || remove) && !(change is Declare) ==> unnamed is Refuse);
}

/// A row that a client may write stands in a record whose operations do not name it by its key, unless the record has an erase
/// of units of the row or a drop of its table, or RTDB keeps a copy in a table of held rows for an erase under a hold. A
/// change that defines a table touches no row. `Asked` fills `asks` from the operations, which is read and not proved.
fn a_row_that_no_operation_names_stands(owner: Owner, change: Change, asks: Asks, bare: bool) {
    let put = may_touch(Caller::Typed, owner, Act::Put);
    let remove = may_touch(Caller::Typed, owner, Act::Remove);
    let ruled = ruling(Occasion::BeforeAppend, licensed(By::Batch, owner, change, names(change, asks), bare));
    if (put || remove) && !asks.row {
        assert(change is Put && ruled is Pass ==> asks.table || asks.copies);
        assert(change is Erase && ruled is Pass ==> asks.units);
        assert(change is Drop && ruled is Pass ==> asks.table);
        assert(!(change is Put) && !(change is Erase) && !(change is Drop) && ruled is Pass ==> change is Declare);
    }
}

/// A record that applies no arm changes a row that a client may write only by its end, over all valid time and under no unit,
/// and only as a page of the expiry sweep. That the row of the page is past its lifetime is what the judge decides.
fn a_record_without_an_arm_only_ends_rows(by: By, owner: Owner, change: Change, named: bool, bare: bool) {
    let put = may_touch(Caller::Typed, owner, Act::Put);
    let remove = may_touch(Caller::Typed, owner, Act::Remove);
    let ruled = ruling(Occasion::BeforeAppend, licensed(by, owner, change, named, bare));
    assert((put || remove) && !(by is Batch) && ruled is Pass ==>
        by is Sweep && (change is RemoveAlways || change is EndExpiries || change is Fold));
}

/// What the judge writes on its own account lies in tables whose rows no client may put or remove, and names no unit when
/// it removes.
fn the_judge_s_own_change_stays_in_its_own_tables(owner: Owner, change: Change, bare: bool) {
    let put = may_touch(Caller::Typed, owner, Act::Put);
    let remove = may_touch(Caller::Typed, owner, Act::Remove);
    let own = licensed(By::Batch, owner, change, false, bare);
    assert(own is Given && !(change is Declare) ==> !put && !remove && (owner is Bounds || owner is Bindings));
    assert(own is Given && !(change is Put) && !(change is Declare) ==> bare);
}

/// A page of the writer erases and drops nothing, and puts only what a sweep gives back to the ledger of a bound.
fn a_page_puts_only_refunds(sweeps: bool, owner: Owner, bare: bool) {
    let by = if sweeps { By::Sweep } else { By::Reclaim };
    let put = licensed(by, owner, Change::Put, true, bare);
    let erase = licensed(by, owner, Change::Erase, true, bare);
    let drop = licensed(by, owner, Change::Drop, true, bare);
    assert(put is Given ==> sweeps && owner is Bounds && bare);
    assert(!(put is Given) ==> put is Refused);
    assert(erase is Refused && drop is Refused);
}

/// The record of a refusal holds no change that an operation of its arm asked for: whether or not one names the change, it is
/// refused outside the ledgers of the bounds, and no client may write those. So an arm that a bound had no room for wrote
/// none of its operations.
fn a_refusal_writes_no_operation(owner: Owner, change: Change, named: bool, bare: bool) {
    let put = may_touch(Caller::Typed, owner, Act::Put);
    let remove = may_touch(Caller::Typed, owner, Act::Remove);
    let held = licensed(By::Refusal, owner, change, named, bare);
    assert(put || remove ==> held is Refused);
    assert(held is Given ==> owner is Bounds && bare);
    assert(!(held is Given) ==> held is Refused);
}

/// Each change that a batch makes for an operation is appended, in a table where admission clears the operation. A new kind of
/// change has no answer here until one is written. Only a page of the sweep ends expiry postings alone. That the check finds
/// the operation, or the end of the row that a fold counts, is not proved: it searches the operations of the record.
fn a_change_of_an_operation_is_appended(owner: Owner, change: Change, bare: bool) {
    let put = may_touch(Caller::Typed, owner, Act::Put);
    let remove = may_touch(Caller::Typed, owner, Act::Remove);
    let ruled = ruling(Occasion::BeforeAppend, licensed(By::Batch, owner, change, true, bare));
    match change {
        Change::Put => assert(put ==> ruled is Pass),
        Change::RemoveAlways | Change::RemoveFromCommit | Change::RemoveInterval => assert(remove ==> ruled is Pass),
        Change::Erase | Change::Drop | Change::Fold | Change::Declare => assert(ruled is Pass),
        Change::EndExpiries => assert(ruled is Refuse),
    }
}

/// Each put that the judge makes on its own account is appended in a batch, and in a sweep where it goes to the ledger of a
/// bound. No operation has to name it. A batch puts it whatever units the row names, as a binding names one. A `LedgerPut` names
/// none, so a sweep puts it too.
fn a_put_of_the_judge_is_appended(own: OwnTable, bare: bool) {
    let owner = own.owner();
    let batch = ruling(Occasion::BeforeAppend, licensed(By::Batch, owner, Change::Put, false, bare));
    let sweep = ruling(Occasion::BeforeAppend, licensed(By::Sweep, owner, Change::Put, false, true));
    assert(batch is Pass);
    assert(owner is Bounds ==> sweep is Pass);
}

/// Each end that the judge makes on its own account holds over all valid time, and it is appended in every decision that makes it. `owner` is whose row a sweep
/// ends, which can be any. A new reason to end a row has no answer here until one is written.
fn an_end_of_the_judge_is_appended(ended: Ended, owner: Owner) {
    let change = Change::RemoveAlways;
    let before = Occasion::BeforeAppend;
    match ended {
        Ended::Parent | Ended::Block | Ended::Time => {
            let batch = ruling(before, licensed(By::Batch, Owner::Bounds, change, false, true));
            let sweep = ruling(before, licensed(By::Sweep, Owner::Bounds, change, false, true));
            // A refused spend that closes the leases of an account ends the blocks that held headroom alone.
            let refusal = ruling(before, licensed(By::Refusal, Owner::Bounds, change, false, true));
            assert(batch is Pass && sweep is Pass && refusal is Pass);
        }
        // `BindingRef::end_attachment` makes it from the binding that takes its place, and the check looks for that binding.
        Ended::Attachment => {
            let batch = ruling(before, licensed(By::Batch, OwnTable::Attachments.owner(), change, true, true));
            assert(batch is Pass);
        }
        Ended::Swept => {
            let row = ruling(before, licensed(By::Sweep, owner, change, false, true));
            let postings = ruling(before, licensed(By::Sweep, owner, Change::EndExpiries, false, true));
            assert(row is Pass && postings is Pass);
        }
        Ended::Reclaimed => {
            let page = ruling(before, licensed(By::Reclaim, Owner::Bounds, change, false, true));
            assert(page is Pass);
        }
    }
}

/// What the build before this table replayed of a batch, by the arms it had: a removal over all time or over an interval
/// needed its operation, one from the commit on needed it only where it names a unit, and the end of a posting never passed.
/// It looked at no put, erase or drop. Beside a removal over all time from a binding table, whose own match is
/// `check_binding_writes`, and from the ledger of a bound, which that build ended from the commit on alone.
spec fn replayed_before(change: Change, named: bool, bare: bool) -> bool {
    match change {
        Change::Put | Change::Erase | Change::Drop => true,
        Change::RemoveFromCommit => bare || named,
        Change::RemoveAlways | Change::RemoveInterval => named,
        Change::EndExpiries => false,
        Change::Fold => named,
        Change::Declare => true,
    }
}

/// A record that the log holds passes wherever that build replayed it, and nowhere else.
fn a_recorded_change_replays_as_before(owner: Owner, change: Change, named: bool, bare: bool) {
    let now = ruling(Occasion::Recorded, licensed(By::Batch, owner, change, named, bare));
    assert(!((owner is Bindings || owner is Bounds) && change is RemoveAlways) ==> (!(now is Refuse) <==> replayed_before(change, named, bare)));
}

/// What passes without a report in a log passes before an append, and only that.
fn an_append_is_never_reported_later(by: By, owner: Owner, change: Change, named: bool, bare: bool) {
    let licence = licensed(by, owner, change, named, bare);
    let before = ruling(Occasion::BeforeAppend, licence);
    let recorded = ruling(Occasion::Recorded, licence);
    assert(!(before is Report));
    assert(before is Pass <==> recorded is Pass);
}

} // verus!
