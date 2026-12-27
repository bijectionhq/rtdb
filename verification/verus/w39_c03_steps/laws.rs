//! Laws of the ids of a failover, the successors of an ended log and the terminal reply of a Submit.

use crate::settled_children_step::{ChildShown, settled};
use vstd::prelude::*;

verus! {

/// A certificate that leaves an id at zero names nothing by it.
proof fn a_nil_id_names_nothing(bytes: Seq<u8>)
    requires forall|i: int| 0 <= i < bytes.len() ==> #[trigger] bytes[i] == 0,
    ensures !names(bytes),
{
}

/// Records only gain a covered root or a disposal, so a successor that let the log go never asks for it again.
proof fn a_settled_successor_stays_settled(earlier: ChildShown, later: ChildShown)
    requires
        settled(Some(earlier)),
        earlier.disposed ==> later.disposed,
        earlier.own_root is Some ==> later.own_root is Some,
    ensures settled(Some(later)),
{
}

/// After an announced decision, an applied reply that is taken has a decision past genesis and its time.
proof fn an_applied_reply_after_a_decision_records_one(digest: usize, recorded: bool, position: u64, timed: bool)
    requires
        applied(digest, true) == Some(recorded),
        recorded ==> stands(position, timed),
    ensures position > 0, timed,
{
}

/// No decision is both before a window and after it.
proof fn an_early_decision_is_not_late(floor: i64, cap: i64, assigned: i64)
    requires floor <= cap, is_early(floor, assigned),
    ensures assigned < cap,
{
}

}
