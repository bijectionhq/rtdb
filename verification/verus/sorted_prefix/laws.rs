//! Why the first keys of a sort sort the rows too.

use crate::sorted_prefix::{Key, meets, sorted_by};
use vstd::prelude::*;

verus! {

/// How two rows stand by their first `to` keys: below 0 where the first row comes first. `keys` compares them by one key.
spec fn compared(keys: spec_fn(int) -> int, to: nat) -> int
    decreases to,
{
    if to == 0 { 0 } else {
        let before = compared(keys, (to - 1) as nat);
        if before != 0 { before } else { keys(to - 1) }
    }
}

/// SORTED-PREFIX-1. Two rows that stand in the order of a list of keys stand in the order of each prefix of it.
proof fn sorted_by_a_prefix(keys: spec_fn(int) -> int, short: nat, long: nat)
    requires short <= long, compared(keys, long) <= 0,
    ensures compared(keys, short) <= 0,
    decreases long,
{
    if short < long { sorted_by_a_prefix(keys, short, (long - 1) as nat); }
}

/// Two computed keys are not taken for one, since nothing here compares their expressions.
fn a_computed_key_is_no_proof(keys: &[Key], partition: usize) -> (out: bool)
    requires 0 < keys@.len(), keys@[0].column is None,
    ensures !out,
{
    let out = sorted_by(keys, keys, partition);
    proof { assert(!meets(keys@[0], keys@[0], 0 >= partition)); }
    out
}

}
