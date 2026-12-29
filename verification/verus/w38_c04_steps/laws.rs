//! Laws of the codes that a status carries and of the sorts of an operation.

use crate::plain_step::{Code, names, number_of};
use crate::sorts::{Ask, Sort, answered, is_upkeep, sorts_agree};
use vstd::prelude::*;

verus! {

/// Each code is read back from its own number.
proof fn a_code_is_told_again(code: Code)
    ensures names(number_of(code), code),
{
}

/// A number names one code, so two processes that read one number never differ about its code.
proof fn a_number_names_one_code(number: int, one: Code, other: Code)
    requires names(number, one), names(number, other),
    ensures one == other,
{
}

/// A number that gRPC does not define never passes for success.
proof fn an_unknown_number_is_no_success(number: int, code: Code)
    requires number != 0, names(number, code),
    ensures !(code is Ok),
{
}

/// Upkeep neither touches a caller's counter nor writes unlabelled state or requests a global operation.
proof fn upkeep_writes_nothing_of_a_caller(sort: Sort)
    requires is_upkeep(sort),
    ensures
        !answered(sort, Ask::OwnCounter),
        !answered(sort, Ask::Unlabelled),
        !answered(sort, Ask::Global),
{
    sorts_agree(sort);
}

}
