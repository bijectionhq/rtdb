// What a node that left the pool can still do in a session that it opened before.

use vstd::prelude::*;

use crate::relayed_call::Opening;

verus! {

/// RELAYED-CALL-1: of two calls on one session the second is refused.
fn a_second_call_is_refused(mut session: Opening) {
    let _ = session.takes();
    let second = session.takes();
    assert(!second);
}

}
