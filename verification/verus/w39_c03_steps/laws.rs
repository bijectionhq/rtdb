//! Laws of the ids of a failover, the successors of an ended log and the terminal reply of a Submit.

use crate::{failover_w40_step, submit_stream_w40_step};
use crate::settled_children_step::{ChildShown, settled};
use vstd::prelude::*;

verus! {

/// A certificate cannot name the nil UUID.
fn a_nil_id_names_nothing() -> (named: bool)
    ensures !named,
{
    failover_w40_step::is_named(0)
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
fn an_applied_reply_after_a_decision_records_one(digest: usize, position: u64, timed: bool) -> (accepted: bool)
    ensures accepted ==> digest > 0 && position > 0 && timed,
{
    let recorded = digest > 0;
    submit_stream_w40_step::applied_fits(recorded, true) && submit_stream_w40_step::cut_fits(recorded, position, timed)
}

/// No decision is both before a window and after it.
proof fn an_early_decision_is_not_late(floor: i64, cap: i64, assigned: i64)
    requires floor <= cap, submit_stream_w40_step::below(Some(floor), Some(assigned)),
    ensures assigned < cap,
{
}

}
