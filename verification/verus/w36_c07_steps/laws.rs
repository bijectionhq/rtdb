//! Composition laws for the walk below a seat and the binding that a refusal names.

use crate::{consumed_w36_step, errors_w36_step};
use vstd::prelude::*;

verus! {

/// The walk stops at the end that a predecessor names unless it goes on from an empty segment.
proof fn a_named_end_is_not_passed_over<S, E>(empty: Option<S>, end: E)
    ensures
        empty is None <==> consumed_w36_step::stands_below(empty, end) == consumed_w36_step::Below::<S, E>::End(end),
{
}

/// Both ordinals that a Stage refusal writes, widened, are the ones that its reader takes.
proof fn a_written_reference_is_read_again(mutation: u32, binding: u32)
    ensures
        errors_w36_step::named(true, errors_w36_step::narrowed(mutation as u64), errors_w36_step::narrowed(binding as u64))
            == Some((mutation, binding)),
{
}

/// A refusal of anything but a closed unit names no reference, whatever its context holds.
proof fn only_a_closed_unit_names_a_reference(mutation: Option<u32>, binding: Option<u32>)
    ensures errors_w36_step::named(false, mutation, binding) is None,
{
}

}
