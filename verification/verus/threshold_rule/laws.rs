use vstd::prelude::*;

use crate::threshold_step::{enough, satisfied};

verus! {

/// Where the rule is satisfied, at least `k` different keys have signed: the set of them, not only their list.
proof fn as_many_keys_as_the_rule_asks(signers: Seq<usize>, k: usize, n: usize)
    requires satisfied(signers, k, n),
    ensures signers.to_set().len() >= k,
{
    assert forall|i: int, j: int| 0 <= i < signers.len() && 0 <= j < signers.len() && i != j
        implies signers[i] != signers[j] by {
        if i < j { assert(signers[i] != signers[j]); } else { assert(signers[j] != signers[i]); }
    }
    assert(signers.no_duplicates());
    signers.unique_seq_to_set();
}

/// A threshold of two or more is satisfied neither by one signature nor by two of one key.
fn one_key_is_never_two(once: &[usize], twice: &[usize], k: usize, n: usize)
    requires k >= 2, once@.len() == 1, twice@.len() == 2, twice@[0] == twice@[1],
{
    let one = enough(once, k, n);
    let two = enough(twice, k, n);
    assert(!one);
    assert(!two) by {
        if satisfied(twice@, k, n) { assert(twice@[0] != twice@[1]); }
    }
}

} // verus!
