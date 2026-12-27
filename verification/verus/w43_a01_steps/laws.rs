//! Consequences of applying the same decisions at successive journal and history cuts.

use crate::purge_w43_step::{advanced, contribution};
use crate::revisions_w43_step::{Rewrite, action, expired};
use crate::section_sizes_w43_step::reservation;
use vstd::prelude::*;

verus! {

proof fn settlement_advances_exactly_the_affected_journals(own: bool, names_keys: bool)
    ensures advanced(contribution(own, names_keys), (0, 0)) <==> (!own || !names_keys),
{
}

proof fn progress_survives_further_settlements(
    prior: (usize, usize), current: (usize, usize), later: (usize, usize),
)
    requires advanced(current, prior), current.0 <= later.0, current.1 <= later.1,
    ensures advanced(later, prior),
{
}

proof fn oldest_surviving_span_stops_the_whole_suffix(first: u64, later: u64, floor: u64)
    requires first <= later, !expired(first, floor),
    ensures !expired(later, floor),
{
}

proof fn trimming_the_last_span_removes_the_revision(first: u64, last: u64, floor: u64)
    requires first <= last, last < floor,
    ensures expired(first, floor), action(last >= floor, false) == Rewrite::Remove,
{
}

proof fn a_retained_rewrite_reuses_only_unchanged_payloads(unchanged: bool)
    ensures
        (action(true, unchanged) == Rewrite::Reuse) <==> unchanged,
        (action(true, unchanged) == Rewrite::Replace) <==> !unchanged,
{
}

proof fn applying_a_reservation_twice_preserves_its_size(bytes: usize)
    ensures
        reservation(bytes) is None <==> bytes == 0,
        reservation(bytes) is Some ==> reservation(reservation(bytes)->Some_0) == Some(bytes),
{
}

}
