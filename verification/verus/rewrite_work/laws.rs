use crate::work::RewriteWork;
use vstd::prelude::*;

verus! {

/// A sum shows a write or a loss exactly where one of its parts does.
fn a_sum_hides_no_write_and_no_loss(left: RewriteWork, right: RewriteWork) {
    let all = left.add(right);
    let wrote = all.wrote();
    assert(wrote == (left.wrote_something() || right.wrote_something()));
    assert(all.lost == (left.lost || right.lost));
}

}
