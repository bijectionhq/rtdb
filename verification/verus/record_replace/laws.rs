// What replaces a record of a cell.
use crate::{register::Ruling, replace_step::*};
use vstd::prelude::*;

verus! {

/// RECORD-REPLACE-1: nothing follows a name that retires, so its deletion never meets a new binding.
proof fn a_retiring_name_is_final(db: u128, next: NameState)
    ensures !follows(Some(NameState::Retiring(db)), next),
{
}

/// RECORD-REPLACE-2: the end of a binding names the database that the name held. Only a new binding names another one.
proof fn no_other_database_is_ended(held: NameState, next: NameState)
    requires follows(Some(held), next), !(next is Bound),
    ensures next.names() == held.names(),
{
}

/// RECORD-REPLACE-3: a dropped database does not come back under its name in one step, nor in two.
proof fn a_dropped_database_stays_dropped(db: u128, between: NameState, next: NameState)
    requires follows(Some(NameState::Dropped(db)), between), between.names() == db,
    ensures !(between is Bound), !follows(Some(between), next),
{
}

/// RECORD-REPLACE-4: the seal of an earlier park never replaces that of a later one.
fn a_later_park_stays(held: u64, epoch: u64, same: bool)
    requires epoch < held,
{
    let ruling = parking(Some(held), same, epoch);
    assert(!(ruling is Write));
}

/// RECORD-REPLACE-5: a key that the watermark passed is never admitted again, as the watermark only rises.
proof fn an_expired_key_stays_expired(issued: i64, now: i64, later: i64, skew: i64, through: i64, raised: i64)
    requires !admitted(issued, now, skew, through), issued <= through, through <= raised,
    ensures !admitted(issued, later, skew, raised),
{
}

fn an_admitted_receipt_is_inspected(issued: i64, now: i64, skew: i64, through: i64) {
    let admission = key_time(issued, now, skew, through);
    let inspection = inspect_key(Some(issued), through);
    assert(admission is Admitted ==> inspection == Probe::Read(issued));
    assert(inspection is Skip <==> admission is Expired);
}

fn a_usable_terminal_receipt_has_readable_coordinates(separated: Option<bool>, version: u64) {
    let old_name = legacy_evidence(separated);
    let old_receipt = legacy_terminal(Some(version));
    let prior = before_end(version);
    assert(!old_name && !old_receipt ==> separated == Some(true) && prior is Some);
}

}
