//! Extending the reported ledger and exhausting the process key draw budget.

use crate::signing_key_w45_step::draw_after;
use vstd::prelude::*;

verus! {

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
