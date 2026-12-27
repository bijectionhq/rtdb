//! Composition of refusal details, tuple admission and bounded pauses.

use vstd::prelude::*;

verus! {

/// Once a limit or stock has been decoded, the outer refusal cannot erase that choice.
proof fn nested_detail<T>(detail: Option<T>, category: T, unknown: T)
    ensures
        resolved(Some(resolved(detail, category)), unknown) == resolved(detail, category),
        resolved(detail, resolved(Some(category), unknown)) == resolved(detail, category),
{
}

/// Making a column nullable preserves all existing tuples and only adds nulls.
proof fn widen_column(fits: bool, null: bool, other: bool)
    ensures
        (other && storable(Some((fits, true)), null))
            == (other && (storable(Some((fits, false)), null) || null)),
        !storable(None, null),
{
}

/// Resolving an absent column to a failed type check with no null allowance preserves tuple admission.
proof fn missing_column(column: Option<(bool, bool)>, null: bool)
    ensures
        storable(column, null) == storable(Some(resolved(column, (false, false))), null),
{
}

/// A shorter pause cannot pass a longer one when both are converted.
proof fn ordered_pauses(short: u128, long: u128)
    requires short <= long,
    ensures
        bounded(short) <= bounded(long),
        short < long && short < u64::MAX ==> bounded(short) < bounded(long),
        short >= u64::MAX ==> bounded(short) == bounded(long),
{
}

}
