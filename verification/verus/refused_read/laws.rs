//! What a caller of a refused read is told of a record that was committed.

use crate::history_step::*;
use vstd::prelude::*;

verus! {

/// What the caller hears.
pub enum Told {
    Uncommitted,
    Released,
    Lost,
    /// The read refuses, so the caller asks again or stops.
    Refused,
}

/// A record that was committed is never told as one that is not there yet. `committed` is the last committed position, and
/// `end` that of a sealed segment, which holds every committed one. A quorum that answers names at least `committed`, and a
/// trim goes no further than `committed`.
pub(crate) fn a_committed_record_is_never_told_as_absent(
    gone: Gone, base: u64, end: Option<u64>, at: u64, committed: u64, answer: Option<u64>,
) -> (told: Told)
    requires
        at <= committed,
        end matches Some(end) ==> committed <= end,
        answer matches Some(answer) ==> committed <= answer,
        gone matches Gone::Trimmed(floor) ==> (end is None ==> at < floor),
    ensures
        !(told is Uncommitted),
        gone is Missing || gone is Lapsed ==> !(told is Released),
        gone is Missing ==> told is Lost,
{
    match read_refused(gone, end, at) {
        Read::Uncommitted => Told::Uncommitted,
        Read::Trim => Told::Released,
        Read::Extent(last) => match extent(matches!(gone, Gone::Dropped), base, last, at) {
            Extent::Released(_) => Told::Released,
            Extent::Lost(_) => Told::Lost,
            Extent::Unsound => Told::Refused,
        },
        Read::Lost(_) => Told::Lost,
        Read::AskEnd => if beyond(at, answer) { Told::Uncommitted } else { Told::Lost },
        Read::Refused => Told::Refused,
    }
}

}
