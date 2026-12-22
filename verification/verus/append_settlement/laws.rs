//! What the judgment of a retained claim decides.

use crate::settlement::*;
use vstd::prelude::*;

verus! {

/// A packet that a quorum acknowledged agrees with an end only as an admitted packet, and a live end covers it.
proof fn an_acknowledged_packet_was_admitted(last: u64, seen: Seen, found: Found)
    requires
        judge_spec(true, last, seen, found) == Judged::Agrees,
    ensures
        found == Found::Admitted,
        seen matches Seen::Live { through } ==> last <= through,
{
}

/// A packet that a live end does not cover agrees with nothing beside that end.
proof fn a_short_live_end_agrees_with_no_packet(acknowledged: bool, last: u64, through: u64, found: Found)
    requires
        through < last,
    ensures
        judge_spec(acknowledged, last, Seen::Live { through }, found) != Judged::Agrees,
{
}

/// After a declared loss the seat never continues.
proof fn a_loss_never_continues(acknowledged: bool, last: u64, seen: Seen, covered: bool)
    ensures
        judge_spec(acknowledged, last, seen, Found::Lost { covered }) != Judged::Agrees,
{
}

}
