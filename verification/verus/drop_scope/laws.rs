// Which end of the log a parked root lets go (`rtdb_writer` `FlushWriter::give_up_parked`).
use crate::drop_scope::{owes_retirement, parked_end, within_limit};
use vstd::prelude::*;

verus! {

/// A parked drop ends where its root was consumed, after the first record and within what the reads released. It runs only
/// for an end above the recorded position or for a debt that an earlier pass left.
pub fn a_parked_drop_is_owed_and_within_the_limit(through: u64, limit: u64, owed: bool, given_up: u64) {
    if let Some(end) = parked_end(through) {
        if within_limit(end, limit) && owes_retirement(owed, Some(end), given_up) {
            assert(end == through && 0 < end <= limit);
            assert(owed || given_up < end);
        }
    }
}

}
