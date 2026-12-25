//! A filter by an implied constant leaves out no row.

use crate::equal_columns::{agrees, shares};
use crate::implied_constants::follows;
use vstd::prelude::*;

verus! {

/// IMPLIED-CONSTANT-1. Where a row holds the equations of the classes and the known equality, it holds each implied one.
/// `value` gives the row by the place of the column. The equations are within one type, so equal cells are one value.
pub proof fn an_implied_constant_holds(
    value: spec_fn(int) -> int, equations: Seq<(usize, usize)>, labels: Seq<usize>, known: Seq<usize>, constants: Seq<int>,
    of: (usize, usize),
)
    requires
        agrees(value, equations, equations.len() as int),
        agrees(value, equations, equations.len() as int) ==> shares(value, labels),
        known.len() == constants.len(),
        follows(labels, known, of),
        value(known[of.1 as int] as int) == constants[of.1 as int],
    ensures value(of.0 as int) == constants[of.1 as int],
{
    assert(labels[of.0 as int] == labels[known[of.1 as int] as int]);
}

} // verus!
