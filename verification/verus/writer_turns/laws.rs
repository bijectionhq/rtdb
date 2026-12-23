// The writer's turns (`pipeline/writer/turns.rs`).
use crate::exclusive::ExclusiveCore;
use crate::turns::{Gates, Turns, WriterEvent, WriterSource};
use vstd::prelude::*;

verus! {

/// Whatever a turn did, the writer hears its sources next by gates that were read after it.
pub(crate) fn every_turn_is_planned(before: Gates, after: Gates) -> (out: Turns)
    ensures out == Turns::Listening(after),
{
    Turns::Listening(before).turn(WriterEvent::Submission).turn(WriterEvent::Done).turn(WriterEvent::Planned(after))
}

/// A writer that takes no submission hears the end of the cut that keeps it from one.
pub(crate) fn a_writer_that_takes_nothing_hears_its_cut(gates: Gates) {
    let turn = Turns::Listening(gates);
    let input = turn.rank(WriterSource::Input);
    let cut = turn.rank(WriterSource::Cut);
    assert(input is None ==> cut is Some);
}

} // verus!
