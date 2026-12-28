use crate::database::Version;
use crate::router_rules::{
    activated, activation, before_deadline, behind, cells_with, entered, found, hits, retired, significand, tainted,
    RouterGenerationState,
};
use vstd::{arithmetic::power2::pow2, prelude::*};

verus! {

// LAW ROUTER-RULES-1. A stage that ended is over at every later instant.
pub(crate) fn an_ended_stage_stays_ended(now: i64, later: i64, deadline: i64) -> (out: bool)
    requires now <= later, now >= deadline,
    ensures !out,
{
    before_deadline(later, deadline)
}

// LAW ROUTER-RULES-2. A router that lost a row which trained it is never activated again, and serves from no version on:
// it stays tainted or becomes retired.
pub(crate) fn a_tainted_router_never_serves(state: RouterGenerationState, staged_at: Version, at: Version, covered: bool)
    requires state is Tainted || state is Retired,
{
    let again = activated(state, staged_at, at, covered);
    assert(again is Err);
    let from = activation(state);
    assert(from is None);
    if let Some(next) = tainted(state, staged_at, at) {
        assert(next is Tainted && entered(next, staged_at) == entered(state, staged_at));
    }
    if let Some(next) = retired(state, at) {
        assert(next is Retired);
    }
}

// LAW ROUTER-RULES-3. A page of `limit` rows opens so many cells that each measured probe found there at least the part of
// its nearest rows that the page asks for, and no fewer cells would do.
pub(crate) fn a_page_opens_enough_cells(nearest: &[u16], bits: u64) -> (out: u16)
    requires nearest@.len() > 0, bits < 0x3ff0_0000_0000_0000,
    ensures
        found(nearest@, out as int) * pow2(behind(bits) as nat) >= significand(bits) * nearest@.len(),
        forall|fewer: int| 0 <= fewer < out ==>
            #[trigger] found(nearest@, fewer) * pow2(behind(bits) as nat) < significand(bits) * nearest@.len(),
{
    let wanted = hits(nearest.len(), bits);
    proof { wanted_is_no_more(wanted as int, nearest@.len() as int, significand(bits), pow2(behind(bits) as nat) as int, bits); }
    let out = cells_with(nearest, wanted);
    proof {
        let unit = pow2(behind(bits) as nat) as int;
        vstd::arithmetic::power2::lemma_pow2_pos(behind(bits) as nat);
        let held = found(nearest@, out as int);
        assert(held * unit >= wanted * unit) by (nonlinear_arith) requires held >= wanted, unit >= 0;
        assert forall|fewer: int| 0 <= fewer < out implies
            #[trigger] found(nearest@, fewer) * pow2(behind(bits) as nat) < significand(bits) * nearest@.len() by {
            let few = found(nearest@, fewer);
            assert(few * unit <= (wanted - 1) * unit) by (nonlinear_arith) requires few <= wanted - 1, unit >= 0;
        }
    }
    out
}

/// A part below one of `limit` rows is at most all of them.
proof fn wanted_is_no_more(wanted: int, limit: int, significand: int, unit: int, bits: u64)
    requires
        limit > 0, bits < 0x3ff0_0000_0000_0000, unit == pow2(behind(bits) as nat), significand == crate::router_rules::significand(bits),
        (wanted - 1) * unit < significand * limit,
    ensures wanted <= limit,
{
    vstd::arithmetic::power2::lemma2_to64_rest();
    if behind(bits) > 53 { vstd::arithmetic::power2::lemma_pow2_strictly_increases(53, behind(bits) as nat); }
    assert(significand <= unit);
    assert(wanted <= limit) by (nonlinear_arith)
        requires (wanted - 1) * unit < significand * limit, 0 < significand <= unit, limit > 0;
}

}
