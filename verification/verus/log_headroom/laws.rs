// What the ceilings leave for the work that empties the log (Lean `RTDB.Writer.LogHeadroom`).
use crate::log_headroom::{Rung, limit, stock};
use vstd::prelude::*;

verus! {

/// Each rung's ceiling is at least the one below it.
pub fn the_ceilings_rise(total: u64) {
    let client = limit(total, Rung::Client);
    let control = limit(total, Rung::Control);
    let settlement = limit(total, Rung::Settlement);
    let flush = limit(total, Rung::Flush);
    assert(client <= control && control <= settlement && settlement <= flush && flush <= total);
}

/// A client group that is admitted leaves a flush the reserve of a small log and more: whatever fits between the client
/// ceiling and the flush ceiling is still admitted after it.
pub fn a_client_group_leaves_a_flush_its_room(total: u64, held: u64, bytes: u64, owed: u64)
    requires bytes > 0,
{
    let client = limit(total, Rung::Client);
    let flush = limit(total, Rung::Flush);
    if let Some(next) = stock(Some(total), held, bytes, Rung::Client) {
        assert(next <= client);
        if owed <= flush - client {
            let after = stock(Some(total), next, owed, Rung::Flush);
            assert(after is Some);
        }
    }
}

}
