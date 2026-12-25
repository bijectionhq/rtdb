use crate::fragment_source::{Refusal, Source, source};
use vstd::prelude::*;

verus! {

/// LAW FRAGMENT-1. A scan gives the rows of a fragment once or ends with an error, whichever node reads them. `own` are the
/// rows of the scan's own snapshot. A node that answers read the same cut, so it sends the same rows.
fn a_fragment_gives_its_rows_once<T, E>(told: Result<Option<Vec<T>>, (E, Refusal)>, own: Vec<T>) -> (out: Result<Vec<T>, E>)
    requires told matches Ok(Some(sent)) ==> sent@ == own@,
    ensures
        out matches Ok(rows) ==> rows@ == own@,
        told matches Err((_, says)) && says.definite ==> out is Err,
        told is Ok ==> out is Ok,
{
    match source(told) {
        Source::Peer(sent) => Ok(sent),
        Source::Own => Ok(own),
        Source::Nobody(error) => Err(error),
    }
}

}
