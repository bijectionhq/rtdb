// The exporter of step metrics (`metric_export/stepping.rs`).
use crate::stepping::{Stepping, SteppingEvent};
use vstd::prelude::*;

verus! {

/// A close that runs out of time ends, however far it came.
pub(crate) fn a_close_out_of_time_ends(finished: bool) -> (out: Stepping)
    ensures out is Ended,
{
    let closing = Stepping::Exporting.turn(SteppingEvent::Close);
    let closing = if finished { closing.turn(SteppingEvent::Done) } else { closing };
    closing.turn(SteppingEvent::Deadline)
}

} // verus!
