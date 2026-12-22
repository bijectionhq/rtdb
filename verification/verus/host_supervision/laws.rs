// The supervisor of a process (`driver/supervision.rs`).
use crate::supervision::{Cause, HostEvent, Supervising};
use vstd::prelude::*;

verus! {

/// Whatever reaches the supervisor after its components stopped, the process stays stopped for the same cause.
pub(crate) fn a_stopped_process_stays_stopped(cause: Cause, event: HostEvent) -> (out: Supervising)
    ensures out == Supervising::Stopped(cause),
{
    Supervising::Stopped(cause).turn(event)
}

} // verus!
