//! What a client is told is final only as far as somebody confirmed it.

use crate::told_step::{Newest, Told, told};
use vstd::prelude::*;

verus! {

/// LOSS-TOLD-1. A question that no confirmed head answered never ends as a loss for every read.
fn an_unanswered_question_is_never_a_final_loss() -> (out: Told)
    ensures !(out is Loss),
{
    told(false, Newest::Unknown)
}

}
