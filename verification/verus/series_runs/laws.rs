//! What a destroyed series leaves.

use crate::{key_state::RegionalKey, series_runs::{Ask, Call, EndRefusal, dispatch, end_series, ended, made, series_ended, stood}};
use vstd::prelude::*;

verus! {

fn a_retirement_starts_with_the_first_slot_or_no_call(service: bool, series: bool, grant: u64) {
    match end_series::<()>(service, series) {
        crate::plan::Next::Ask(request, _) => {
            let call = dispatch(request, Some(grant));
            assert(service && series && call == Call::Read(1));
        }
        crate::plan::Next::Done(end) => {
            assert(!service || !series);
            assert(end == Err(EndRefusal::Grant));
        }
    }
}

fn a_mint_has_no_destroy_call(ask: Ask) {
    let call = dispatch::<u64>(ask, None);
    assert(!(call is Destroy));
    assert(ask is End ==> call is Stray);
}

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
