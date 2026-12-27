//! Composition of the kept-page checks and the two stages of a submission race.

use crate::hedge_w45_step::{Reply, later_wins, priority, settled};
use crate::verifier_w45_step::{canonical_encoding, requested_cut};
use vstd::prelude::*;

verus! {

proof fn a_kept_page_has_one_encoding_and_cut(
    kept: Seq<u8>, first: Seq<u8>, second: Seq<u8>, actual: u64, left: u64, right: u64,
)
    requires
        canonical_encoding(first, kept), requested_cut(actual, left),
        canonical_encoding(second, kept), requested_cut(actual, right),
    ensures first == second, left == right,
{
}

proof fn a_settlement_survives_either_arrival_order(early: Reply, late: Reply)
    ensures
        settled(if settled(early) || !later_wins(early, late) { early } else { late })
            <==> settled(early) || settled(late),
{
    assert(settled(early) <==> priority(early) == 4);
    assert(settled(late) <==> priority(late) == 4);
}

proof fn waiting_preserves_the_strongest_evidence(early: Reply, late: Reply)
    requires !settled(early),
    ensures
        priority(if later_wins(early, late) { late } else { early }) >= priority(early),
        priority(if later_wins(early, late) { late } else { early }) >= priority(late),
        early == Reply::Forgotten && !settled(late) ==> !later_wins(early, late),
{
}

}
