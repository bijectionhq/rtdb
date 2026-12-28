use vstd::prelude::*;

verus! {

/// A quiet selection can narrow the cut after earlier groups have been buffered.
fn shared_page_intersection(current: u64, offered: u64, version: u64) {
    let end = if crate::delivery::shortens(Some(current), offered) { offered } else { current };
    let kept = crate::interest_step::includes(version, end);
    assert(end == crate::delivery::common_bound(current, offered));
    assert(kept <==> (version <= current && version <= offered));
}

}
