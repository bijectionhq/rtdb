//! A certificate accepted for two orders binds them to the same loss and cell.

use crate::verifier_w49_step::names_loss;
use vstd::prelude::*;

verus! {

proof fn one_certificate_names_one_loss(
    operation: Seq<u8>, cell: Seq<u8>,
    first: Seq<u8>, first_cell: Seq<u8>, second: Seq<u8>, second_cell: Seq<u8>,
)
    requires
        names_loss(operation, first, cell, first_cell),
        names_loss(operation, second, cell, second_cell),
    ensures first == second, first_cell == second_cell,
{
}

}
