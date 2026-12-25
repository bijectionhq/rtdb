//! What a finished search for the evidence of a record says.

use crate::{contract::Law, evidence_run::*};
use vstd::prelude::*;

verus! {

/// The answer that a record's evidence is pending is given only of a record that this database committed and this reader
/// applied, and only after the archive and the segment both answered. Whoever hears it may ask again.
proof fn a_pending_record_is_committed_here<F, E>(wanted: Wanted)
    requires
        <EvidenceRun as Law<(Ask, Wanted), Told<F, E>, Result<Found<F>, Refusal<E>>>>::meets(wanted, Ok(Found::Pending)),
    ensures
        wanted.inherited < wanted.at <= wanted.head, archive_lacks(wanted.at), segment_lacks(wanted.at),
{
}

/// Where the archive or the segment has not answered that it lacks the record, the search never says that the record has no
/// evidence or no place in this log.
proof fn a_failed_read_is_no_absence<F, E>(wanted: Wanted, end: Result<Found<F>, Refusal<E>>)
    requires
        <EvidenceRun as Law<(Ask, Wanted), Told<F, E>, Result<Found<F>, Refusal<E>>>>::meets(wanted, end),
        wanted.at <= wanted.head,
        !archive_lacks(wanted.at) || !segment_lacks(wanted.at),
    ensures
        match end {
            Ok(Found::Frame(frame)) => shows(frame, wanted.at),
            Err(Refusal::Failed(_)) | Err(Refusal::Foreign) => true,
            _ => false,
        },
{
}

}
