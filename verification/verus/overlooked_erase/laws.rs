use crate::decision::FailedRead;
use crate::overlooked::{may_be_ended, reaches_back, took_an_erase, unread_entry};
use vstd::prelude::*;

verus! {

/// A repairable failure or an inconclusive reading cannot pay for an entry without names.
fn only_a_final_read_can_omit_names<T, E>(repairable: bool, kind: FailedRead, error: E) -> (out: Result<Option<T>, E>)
    ensures
        (repairable || kind is NotKnown) ==> out == Err(error),
        !repairable && (kind is Absent || kind is Lost) ==> out == Ok(None),
{
    let finding = FailedRead::classify(repairable, kind);
    unread_entry(finding.is_final(), error)
}

/// A file that holds one version that the erase ended is never passed over. `at` is the time of that version, and no version
/// of the file is older than its `earliest`.
fn a_file_with_an_ended_version_is_visited(earliest: Option<i64>, t_e: i64, last_named: Option<i64>, Ghost(at): Ghost<int>)
    requires
        earliest is Some ==> earliest->0 <= at,
        may_be_ended(at, t_e, last_named),
{
    let visited = reaches_back(earliest, t_e, last_named);
    assert(visited);
}

/// A file is passed over only if no version from its `earliest` on can be one that the erase ended.
fn a_file_passed_over_holds_nothing_erased(earliest: Option<i64>, t_e: i64, last_named: Option<i64>, Ghost(at): Ghost<int>)
    requires
        earliest is Some ==> earliest->0 <= at,
{
    let visited = reaches_back(earliest, t_e, last_named);
    assert(!visited ==> !may_be_ended(at, t_e, last_named));
}

/// An erase of a masking record that the End knew of, past the mark and past the surviving point, is never lost in silence.
fn a_lost_masking_record_is_told(named: bool, last_masking: u64, erased_through: Option<u64>, durable: Option<u64>, Ghost(erase): Ghost<int>)
    requires
        erase <= last_masking,
        0 < erase,
        erased_through is Some ==> erased_through->0 < erase,
        durable is Some ==> durable->0 < erase,
{
    let told = took_an_erase(named, last_masking, erased_through, durable);
    assert(told);
}

}
