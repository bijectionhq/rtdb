// The writer's turns (`pipeline/writer/turns.rs`).
use crate::turns::{Gates, Turns, WriterEvent};
use vstd::prelude::*;

verus! {

/// Whatever a turn did, the writer hears its sources next by gates that were read after it.
pub(crate) fn every_turn_is_planned(before: Gates, after: Gates) -> (out: Turns)
    ensures out == Turns::Listening(after),
{
    Turns::Listening(before).turn(WriterEvent::Submission).turn(WriterEvent::Done).turn(WriterEvent::Planned(after))
}

} // verus!
