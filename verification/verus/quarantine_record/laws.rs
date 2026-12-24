// Two reports about one database.
use crate::{register::Ruling, step::{QuarantineRecord, recording}};
use vstd::prelude::*;

verus! {

/// QUARANTINE-1: evidence of an open incident stays, whatever is reported after it.
fn an_open_incident_keeps_its_evidence(held: &QuarantineRecord, later: &QuarantineRecord)
    requires !(held.status is Accepted),
{
    let ruling = recording::<()>(Some(held), later);
    assert(ruling is Keep);
}

/// QUARANTINE-2: a segment that was accepted is not quarantined again, and another one is.
fn an_accepted_segment_stays_accepted(held: &QuarantineRecord, later: &QuarantineRecord)
    requires held.status is Accepted,
{
    let ruling = recording::<()>(Some(held), later);
    assert(ruling is Write <==> held.genesis@ != later.genesis@);
    if let Ruling::Write(next) = ruling { assert(next == later); }
}

}
