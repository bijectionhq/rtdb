//! Accepted replay groups count toward maintenance from the installed checkpoint.
use crate::registered_w41_step::{needs_maintenance, since_checkpoint};
use crate::registered_w46_step::replay_advances;
use vstd::prelude::*;

verus! {

fn replay_maintenance(checkpoint: u64, prior: u64, next: u64, newer: bool, limit: u64) -> (out: Option<bool>)
    requires checkpoint <= prior,
    ensures
        (out is None) <==> (next <= prior || !newer),
        out matches Some(due) ==> (due <==> checkpoint as int + limit <= next),
{
    if !replay_advances(prior, next, newer) { return None; }
    match since_checkpoint(next, checkpoint) {
        Some(count) => Some(needs_maintenance(count, limit)),
        None => None,
    }
}

}
