//! One handle and two of its acts.

use crate::reach::*;
use vstd::prelude::*;

verus! {

fn passes(own: bool, ended: bool, act: Act) -> (out: bool)
    ensures out == (own && in_life(ended, act)),
{
    matches!(reach(own, ended, act), Reach::Allowed)
}

/// A handle that may close a log can never bear one, so no birth of its own follows a close.
pub fn no_handle_bears_and_closes(own: (bool, bool), ended: bool) -> (both: bool)
    ensures !both,
{
    passes(own.0, ended, Act::Close) && passes(own.1, ended, Act::Birth)
}

/// A hot successor is the only seal a running node may send.
fn seal_permission(served: bool, probe: bool, ended: bool, hot: bool) {
    let own = own_log(served, probe);
    let act = seal_act(hot);
    let allowed = passes(own, ended, act);
    assert(allowed == ((served || probe) && (hot || ended)));
}

}
