//! A declared count fixes the number visited, and only the null flag admits a missing value.

use crate::arrays_w47_step::{admitted, agrees, nullable_header};
use vstd::prelude::*;

verus! {

proof fn declared_count_is_unique(count: usize, first: usize, second: usize)
    requires agrees(Some(count), first), agrees(Some(count), second),
    ensures first == second, first == count,
{
}

proof fn binary_null_requires_flag(flags: i32)
    requires flags == 0 || flags == 1,
    ensures
        admitted(nullable_header(flags), true) <==> flags == 1,
        admitted(nullable_header(flags), false),
        !admitted(nullable_header(flags), true) <==> flags == 0,
{
}

}
