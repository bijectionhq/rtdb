// What a reader of the versions relies on.

use crate::advance_step::{Entry, moves_erasure, moves_table, next_version, raise};
use crate::compare_step::{Compared, all_hold, compare};
use crate::cut_selection::select_epoch;
use vstd::prelude::*;

verus! {

/// Equality still admits the last epoch as a cut, but a named expectation needs room to advance.
pub fn a_matching_epoch_must_still_have_room(version: u64) {
    let selected = select_epoch(version, version);
    let named = compare(Some(version), version);
    let unnamed = compare(None, version);
    assert(selected is Admitted);
    assert(unnamed is Holds);
    assert(version == u64::MAX ==> named is Exhausted);
    assert(version < u64::MAX ==> named is Holds);
}

/// A row write or an erase always advances the table of its row.
pub fn a_written_row_moves_its_table() {
    let put = moves_table(Entry::Row);
    let erased = moves_table(Entry::Erases);
    assert(put && erased);
}

/// A closed unit always advances the erasure version.
pub fn a_closure_is_told() {
    let told = moves_erasure(Entry::Closes);
    assert(told);
}

/// A version below its limit that a record moved is another version. A restore moves each of them, so none that a reader
/// observed before it recurs.
pub fn a_moved_version_differs(version: u64)
    requires version < u64::MAX,
{
    let next = next_version(version, true);
    assert(next != version);
}

/// Once a record moved the version that a caller read, no comparison with it holds, at that record or after any later one.
pub fn a_version_that_a_record_moved_never_holds(read: u64, in_force: u64)
    requires in_force >= raise(read as nat, true),
{
    let compared = compare(Some(read), in_force);
    assert(!(compared is Holds));
}

/// One version that is no longer in force, or that is at its limit, refuses the whole expectation, wherever it stands in it.
pub fn one_moved_version_refuses_them_all(sent: &[(Option<u64>, u64)], moved: Ghost<int>)
    requires
        0 <= moved@ < sent@.len(),
        sent@[moved@].0 is Some,
        sent@[moved@].0 != Some(sent@[moved@].1) || sent@[moved@].1 == u64::MAX,
{
    let held = |entry: &(Option<u64>, u64)| -> (out: Result<bool, ()>)
        ensures out == Ok::<bool, ()>(true) ==> entry.0 is None || (entry.0 == Some(entry.1) && entry.1 < u64::MAX),
    {
        match compare(entry.0, entry.1) {
            Compared::Holds => Ok(true),
            Compared::Moved => Ok(false),
            Compared::Exhausted => Err(()),
        }
    };
    let out = all_hold(sent, held);
    proof {
        if out == Ok::<bool, ()>(true) { assert(call_ensures(held, (&sent@[moved@],), Ok::<bool, ()>(true))); }
    }
    assert(out != Ok::<bool, ()>(true));
}

/// A version below its limit that no record moved holds.
pub fn a_version_that_stood_still_holds(read: u64)
    requires read < u64::MAX,
{
    let compared = compare(Some(read), next_version(read, false));
    assert(compared is Holds);
}

}
