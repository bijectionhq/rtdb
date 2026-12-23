//! One node that is gone, busy or confused does not speak for its pool. A refusal for good does.

use super::repeat_ask::{AskNext, Heard, next_ask};
use vstd::prelude::*;

verus! {

/// ASK-1: a node that gave no answer never ends the request.
fn a_silent_node_ends_nothing() {
    let next = next_ask(Heard::Nothing);
    assert(next is Another);
}

/// ASK-2: a refusal for good is not asked again of the next node.
fn a_refusal_for_good_ends_the_request() {
    let next = next_ask(Heard::Refused { for_good: true });
    assert(next is End);
}

}
