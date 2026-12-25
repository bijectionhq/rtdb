//! What a destroyed series leaves.

use crate::{key_state::RegionalKey, series_runs::{EndRefusal, ended, made, series_ended, stood}};
use vstd::prelude::*;

verus! {

/// No generation was made behind an absent one. So a destroyed series leaves no generation that was made.
proof fn a_destroyed_series_leaves_no_key<E>(end: Result<u64, EndRefusal<E>>, generation: u64)
    requires
        end is Ok,
        series_ended(true, end),
        forall|gap: u64, after: u64| #[trigger] stood(gap, RegionalKey::Absent) && gap <= after ==> !#[trigger] made(after),
        generation >= 1,
        made(generation),
    ensures
        ended(generation),
{
    let first_absent = end->Ok_0;
    assert(stood(first_absent, RegionalKey::Absent));
    assert(generation < first_absent);
}

}
