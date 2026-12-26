//! What a join above gets from the decision.

use crate::filter_carry::{Operator, carry, hands_down, source_column};
use vstd::prelude::*;

verus! {

/// A computed projection output cannot acquire a source merely by sharing an input id.
fn projection_source(output: u32, copied: Option<u32>, passes: bool) -> (source: Option<u32>)
    ensures source == if passes { copied } else { None },
{
    source_column(carry(Operator::Project { copies: passes }), output, copied)
}

/// FILTER-CARRY-1. One row of a set operation, which is a row of its output and of an input. Where a filter of the output passes, it reads
/// the same value of the row in the input.
fn a_set_filter_reads_one_value(row: &Vec<u64>, output: usize, input: usize) -> (read: Option<(u64, u64)>)
    requires output < row@.len(), input < row@.len(),
    ensures (read is Some) == (output == input), read matches Some(both) ==> both.0 == both.1,
{
    if hands_down(carry(Operator::Set), Some(output), Some(input)) { Some((row[output], row[input])) } else { None }
}

/// No filter passes beneath the operators that read a row for the sake of others.
fn a_bound_is_not_crossed(over: Operator, output: Option<usize>, input: Option<usize>) -> (passes: bool)
    requires over is Other || (over matches Operator::Sort { bounded } && bounded),
    ensures !passes,
{
    hands_down(carry(over), output, input)
}

}
