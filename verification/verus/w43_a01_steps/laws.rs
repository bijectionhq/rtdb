//! Revision reuse and retirement and resident series reservations.

use crate::revisions_w43_step::{Rewrite, action, expired};
use crate::section_sizes_w43_step::reservation;
use vstd::prelude::*;

verus! {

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
