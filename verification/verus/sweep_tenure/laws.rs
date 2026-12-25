// A sweep and the sweeper after it.
use crate::sweep_step::*;
use vstd::prelude::*;

verus! {

/// SWEEP-TENURE-1: each claim has a higher number than the one before, so the earlier sweeper finds itself replaced.
fn a_claim_replaces_the_one_before(held: u64, same_authority: bool)
    requires held < u64::MAX,
{
    let next = next_tenure(Some(held), same_authority);
    assert(next matches Some(tenure) && tenure.epoch > held);
}

/// SWEEP-TENURE-2: what another authority swept never spares a sweep.
fn another_authority_spares_nothing(passing: bool, swept: Option<i64>, through: i64) {
    let done = is_swept(passing, false, swept, through);
    assert(!done);
}

/// SWEEP-TENURE-3: a watermark that rises gives a sweep that was finished work again.
fn a_higher_watermark_is_work(swept: i64, through: i64)
    requires swept < through,
{
    let done = is_swept(false, true, Some(swept), through);
    assert(!done);
}

}
