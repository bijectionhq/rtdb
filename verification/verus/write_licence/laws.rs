// What the check of a record accepts, against what admission clears and what an earlier build replayed. `rtdb_typed::client_write::gate::may_touch` is the table by which
// admission judges the operations of a client, and `licensed` the one by which that check judges the writes of a record.
use crate::gate::{may_touch, Act, Caller, Owner};
use crate::licence::{licensed, ruling, By, Change, Occasion};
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
    assert(put || remove ==> unnamed is Refuse);
}

/// What the judge writes on its own account lies in tables whose rows no client may put or remove, and names no unit when
/// it removes.
fn the_judge_s_own_change_stays_in_its_own_tables(owner: Owner, change: Change, bare: bool) {
    let put = may_touch(Caller::Typed, owner, Act::Put);
    let remove = may_touch(Caller::Typed, owner, Act::Remove);
    let own = licensed(By::Batch, owner, change, false, bare);
    assert(own is Given ==> !put && !remove && (owner is Bounds || owner is Bindings));
    assert(own is Given && !(change is Put) ==> bare);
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

/// What the build before this table replayed of a batch, by the arms it had: a removal over all time or over an interval
/// needed its operation, one from the commit on needed it only where it names a unit, and the end of a posting never passed.
/// It looked at no put, erase or drop. Beside a removal over all time from a binding table, whose own match is
/// `check_binding_writes`.
pub open spec fn replayed_before(change: Change, named: bool, bare: bool) -> bool {
    match change {
        Change::Put | Change::Erase | Change::Drop => true,
        Change::RemoveFromCommit => bare || named,
        Change::RemoveAlways | Change::RemoveInterval => named,
        Change::EndExpiries => false,
    }
}

/// A record that the log holds passes wherever that build replayed it, and nowhere else.
fn a_recorded_change_replays_as_before(owner: Owner, change: Change, named: bool, bare: bool) {
    let now = ruling(Occasion::Recorded, licensed(By::Batch, owner, change, named, bare));
    assert(!(owner is Bindings && change is RemoveAlways) ==> (!(now is Refuse) <==> replayed_before(change, named, bare)));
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
