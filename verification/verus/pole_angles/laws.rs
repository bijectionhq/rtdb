use crate::float::{ieee, in_order};
use crate::poles::{by_their_west, counted_once, in_a_run};
use vstd::prelude::*;

verus! {

/// Several areas that have a pole take together what each of them takes, and no longitude twice: one that lies inside of two
/// pieces would lie past the end of the first and before it.
fn no_longitude_counts_twice(runs: &[(f64, f64)], Ghost(x): Ghost<f64>, Ghost(i): Ghost<int>, Ghost(j): Ghost<int>)
    requires ieee(), by_their_west(runs@), in_a_run(runs@, x), !x.ieee_le(0.0f64),
{
    let pieces = counted_once(runs);
    assert(in_a_run(pieces@, x));
    proof {
        if 0 <= i < j < pieces@.len() && !pieces@[i].1.ieee_le(x) && pieces@[j].0.ieee_le(x) {
            in_order(pieces@[i].1, pieces@[j].0, x);
        }
        assert(0 <= i < j < pieces@.len() && !pieces@[i].1.ieee_le(x) ==> !pieces@[j].0.ieee_le(x));
    }
}

}
