//! What a client is told is final only as far as somebody confirmed it.

use crate::told_step::{Newest, Told, newest_answer, told};
use vstd::prelude::*;

verus! {

/// LOSS-TOLD-1. A question that no confirmed head answered never ends as a loss for every read.
fn an_unanswered_question_is_never_a_final_loss() -> (out: Told)
    ensures !(out is Loss),
{
    told(false, Newest::Unknown)
}

/// Exactly a confirmation that still names this file makes the reported damage final.
fn a_named_file_follows_the_head<E>(answer: Result<bool, E>) -> (out: Told)
    ensures out == match answer {
        Ok(true) => Told::Loss,
        Ok(false) => Told::Replaced,
        Err(_) => Told::Unsettled,
    },
{
    told(false, newest_answer(answer))
}

}
