//! Extending the reported ledger and exhausting the process key draw budget.

use crate::served_w45_step::{Incident, distinct, untold};
use crate::signing_key_w45_step::draw_after;
use vstd::prelude::*;

verus! {

proof fn report_one_more(told: Seq<Incident>, previous: Incident, candidate: Incident)
    ensures
        untold(told.push(previous), candidate) <==> (untold(told, candidate) && distinct(previous, candidate)),
{
    let extended = told.push(previous);
    assert(extended[told.len() as int] == previous);
    if untold(extended, candidate) {
        assert forall|i: int| 0 <= i < told.len() implies distinct(#[trigger] told[i], candidate) by {
            assert(extended[i] == told[i]);
        }
    }
    if untold(told, candidate) && distinct(previous, candidate) {
        assert forall|i: int| 0 <= i < extended.len() implies distinct(#[trigger] extended[i], candidate) by {
            if i < told.len() {
                assert(extended[i] == told[i]);
            } else {
                assert(i == told.len());
            }
        }
    }
}

proof fn replay_suppresses_a_reported_claim(told: Seq<Incident>, claim: Incident)
    ensures !untold(told.push(claim), claim),
{
    report_one_more(told, claim, claim);
}

proof fn rejection_spends_one_draw(rejected: u8, draw: u8)
    requires rejected <= 4, draw_after(rejected) == Some(draw),
    ensures
        draw == rejected + 1,
        draw <= 4,
        (draw_after(draw) is None) <==> rejected == 3,
{
}

proof fn four_rejections_exhaust_the_budget()
    ensures
        draw_after(0) == Some(1u8),
        draw_after(1) == Some(2u8),
        draw_after(2) == Some(3u8),
        draw_after(3) == Some(4u8),
        draw_after(4) == None,
{
}

}
