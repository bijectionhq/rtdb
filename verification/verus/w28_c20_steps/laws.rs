//! Laws of the audience, restore chain, hosted settings and control readiness decisions.

use crate::{audience_step, control_step, floors_step, hosted_step};
use audience_step::Reader;
use control_step::{Presence, Readiness};
use floors_step::PageEnd;
use hosted_step::{Check, Rule, Shape};
use vstd::prelude::*;

verus! {

/// Only the word of the audience ever refuses a read.
proof fn a_refused_reader_is_a_member(reader: Reader)
    requires !audience_step::admitted(reader),
    ensures reader == Reader::Member(false),
{
}

/// No entry of the table lets a value through unchecked, except one plain value under a scalar entry.
proof fn an_accepted_setting_is_empty_or_scalar<M, S, T, F, I, G>(value: Shape<M, S, T>, rule: Rule<F, I, G>)
    requires hosted_step::judged(value, rule) is Accept,
    ensures
        !(rule is Tags),
        value is Null || (value is Scalar && rule is Scalar),
{
}

/// What is checked further is exactly what the setting holds, against exactly what its entry holds.
proof fn a_nested_check_keeps_the_values_and_their_entries<M, S, T, F, I, G>(
    value: Shape<M, S, T>, rule: Rule<F, I, G>, values: M, fields: F,
)
    requires hosted_step::judged(value, rule) == Check::<M, S, T, F, I, G>::Fields(values, fields),
    ensures
        value == Shape::<M, S, T>::Mapping(values),
        rule == Rule::<F, I, G>::Fields(fields),
{
}

/// A tag is refused wherever the table lists none, so an unresolved environment tag never enters the settings.
proof fn a_tag_needs_an_entry_with_tags<M, S, T, F, I, G>(tagged: T, rule: Rule<F, I, G>)
    ensures hosted_step::judged(Shape::<M, S, T>::Tagged(tagged), rule) is Refuse <==> !(rule is Tags),
{
}

}
