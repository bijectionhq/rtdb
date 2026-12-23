// What a node never learns, and never mistakes, about a retry key.
use crate::key_answer::{key_answer, BindingRead, KeyAnswer, KeyAsker};
use vstd::prelude::*;

verus! {

/// A key that was used is never answered as unused, whoever asks and wherever it is bound.
pub fn a_used_key_is_never_unused(asker: KeyAsker, here: bool) {
    let out = key_answer(asker, BindingRead::Bound { here });
    assert(!(out is Unbound));
}

/// The word of a node opens no binding of another pool.
pub fn a_stated_caller_opens_only_the_nodes_pool(binding: BindingRead)
    requires binding != (BindingRead::Bound { here: true }),
{
    let out = key_answer(KeyAsker::Stated, binding);
    assert(!(out is Told));
}

/// The holder of the chain is told of its own binding in every pool.
pub fn a_proved_caller_is_told(here: bool) {
    let out = key_answer(KeyAsker::Proved, BindingRead::Bound { here });
    assert(out is Told);
}

}
