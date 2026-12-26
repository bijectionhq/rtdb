//! Equal cells of one kind are equal keys.

use crate::key_kind::keyed;
use crate::rtdb_value::logical::ScalarType;
use crate::scalar_table::as_read;
use vstd::prelude::*;

verus! {

/// KEY-KIND-1. Two types of one kind are one type, but for the name of a time zone. An instant is the same in each zone.
pub proof fn one_kind_is_one_type(a: ScalarType, b: ScalarType)
    requires keyed(a) is Some, keyed(a) == keyed(b),
    ensures as_read(a) == as_read(b),
{
}

/// A sort cannot compare two scalar layouts as one kind unless their physical reads agree.
pub proof fn one_sort_kind_is_one_read(a: ScalarType, b: ScalarType)
    requires crate::sort_kind::sortable(a) is Some, crate::sort_kind::sortable(a) == crate::sort_kind::sortable(b),
    ensures as_read(a) == as_read(b),
{
    if keyed(a) is Some {
        one_kind_is_one_type(a, b);
    }
}

} // verus!
