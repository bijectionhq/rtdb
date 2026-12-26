//! Laws that hold between the decisions of the production callers.

use crate::{
    cast_step as cast, egress_step as egress, held_keys_step as headings, observed_step as observed,
    sql_argument_table_step as arguments,
};
use vstd::prelude::*;

verus! {

/// Which of two headings was filed first does not matter.
proof fn headings_agree_either_way(one: Seq<String>, two: Seq<String>)
    requires headings::texts_agree(one, two),
    ensures headings::texts_agree(two, one),
{
    assert forall|i: int| 0 <= i < two.len() implies (#[trigger] two[i])@ == one[i]@ by {
        assert(one[i]@ == two[i]@);
    }
}

/// Headings that agree with one heading agree with each other, so one posting stands for all of them.
proof fn headings_agree_through_a_third(one: Seq<String>, two: Seq<String>, three: Seq<String>)
    requires headings::texts_agree(one, two), headings::texts_agree(two, three),
    ensures headings::texts_agree(one, three),
{
    assert forall|i: int| 0 <= i < one.len() implies (#[trigger] one[i])@ == three[i]@ by {
        assert(one[i]@ == two[i]@);
        assert(two[i]@ == three[i]@);
    }
}

/// A stream whose body was taken ends only after it has told its client so.
proof fn a_taken_body_is_no_end(inner: Option<bool>)
    ensures !egress::finished(false, None), egress::finished(true, inner),
{
}

/// Two charges of one total are one charge.
proof fn a_total_has_one_charge(one: Option<usize>, other: Option<usize>, total: int)
    requires observed::charged(one, total), observed::charged(other, total),
    ensures one == other,
{
}

/// What fits in a budget with more in it fits without.
proof fn less_is_charged_where_more_is(more: Option<usize>, less: Option<usize>, total: int, part: int)
    requires part <= total, observed::charged(more, total), observed::charged(less, part), more is Some,
    ensures less is Some, less->Some_0 <= more->Some_0,
{
}

/// The metrics and the batched arguments charge by one rule.
proof fn both_callers_charge_alike(out: Option<usize>, total: int)
    ensures observed::charged(out, total) == arguments::charged(out, total),
{
}

/// A batch that goes on like the first has columns of one kind, as the first had to have.
proof fn a_later_batch_has_one_kind(initial: usize, nulls: usize, rows: usize)
    requires arguments::kind_kept(initial, nulls, rows),
    ensures arguments::one_kind(nulls, rows),
{
}

/// No row turns a column of values into one of nulls, or the other way.
proof fn a_later_batch_keeps_its_nulls(initial: usize, nulls: usize, rows: usize)
    requires rows > 0, arguments::kind_kept(initial, nulls, rows),
    ensures (initial == 0) <==> (nulls == 0),
{
}

/// A number that an unsigned long holds is read as it is written.
proof fn a_long_is_read_as_written(value: int)
    requires 0 <= value < 0x1_0000_0000_0000_0000,
    ensures cast::wrapped(value) == value,
{
}

}
