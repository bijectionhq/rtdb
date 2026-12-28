//! Refusal codes, birth census generations and the valid time of a fork.

use crate::{coercion::Refusal, counted, errors_step, history_step};
use vstd::prelude::*;

verus! {

/// Where the three answers differ, no two refusals are told alike.
proof fn two_refusals_have_two_answers<T>(one: Refusal, other: Refusal, overflow: T, above: T, outside: T)
    requires
        overflow != above, above != outside, overflow != outside,
        errors_step::told(one, overflow, above, outside) == errors_step::told(other, overflow, above, outside),
    ensures one == other,
{
}

/// Only a bitemporal fork cuts the valid time.
proof fn only_a_bitemporal_fork_cuts_the_valid_time(from: history_step::ForkFrom)
    ensures history_step::valid_bound(from) is Some <==> from is Bitemporal,
{
}

}
