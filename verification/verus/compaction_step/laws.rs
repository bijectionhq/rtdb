use crate::decision_step::{Key, KeyAdvance, advance, before};
use vstd::prelude::*;

verus! {

pub proof fn strict_key_is_total(left: Key, right: Key)
    ensures
        !before(left, left),
        left != right <==> (before(left, right) || before(right, left)),
        before(left, right) ==> !before(right, left),
{
}

pub proof fn ordered_keys_are_transitive(first: Key, second: Key, third: Key)
    requires before(first, second), before(second, third),
    ensures before(first, third),
{
}

pub fn duplicate_leaves_the_prior_key_unchanged(key: Key) {
    let outcome = advance(Some(key), key);
    assert(outcome == KeyAdvance::DuplicateKey(key));
}

}
